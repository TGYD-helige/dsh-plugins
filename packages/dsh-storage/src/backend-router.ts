/**
 * Backend routing and lease management for dsh-storage.
 *
 * Supports two mutually exclusive modes:
 * - Fixed mode: owns a single DatabaseBackend with shared init + 1s retry barrier.
 * - Dynamic mode: leases host-owned StorageBackends per authorized StorageScope via
 *   `dshStorageResolver`, coalescing concurrent acquisitions per scope and releasing
 *   leases as soon as all in-flight work for that scope settles. Never falls back
 *   to a default/fixed database when scope resolution or leasing fails.
 */

import type {
  DshStorageResolverService,
  StorageBackend,
  StorageBackendLease,
  StorageScope,
} from './types.js';

export function normalizeScope(scope: unknown): StorageScope | undefined {
  return typeof scope === 'string' && scope.trim().length > 0 ? scope : undefined;
}

/** Collision-free internal key for per-(scope, sessionId) state. */
export function scopedSessionKey(scope: StorageScope | undefined, sessionId: string): string {
  return scope === undefined
    ? `fixed:${sessionId}`
    : `scoped:${JSON.stringify([scope, sessionId])}`;
}

interface ScopeLeaseSlot {
  leasePromise: Promise<StorageBackendLease>;
  lease?: StorageBackendLease;
  refCount: number;
  releasing?: Promise<void>;
}

export class BackendRouter {
  readonly isDynamic: boolean;
  private readonly fixedBackend?: StorageBackend;
  private readonly resolver?: DshStorageResolverService;
  private readonly track: (task: Promise<void>) => Promise<void>;

  // Fixed-mode shared init barrier.
  private started: Promise<void> | undefined;
  private retryAt = 0;

  // Dynamic-mode per-scope coalesced leases.
  private readonly slots = new Map<StorageScope, ScopeLeaseSlot>();

  constructor(options: {
    fixedBackend?: StorageBackend;
    resolver?: DshStorageResolverService;
    track: (task: Promise<void>) => Promise<void>;
  }) {
    this.isDynamic = Boolean(options.resolver);
    this.resolver = options.resolver;
    this.fixedBackend = this.isDynamic ? undefined : options.fixedBackend;
    this.track = options.track;
  }

  /** Fixed mode only: ensure the single owned backend is initialized with 1s retry backoff. */
  ensureFixedStarted(): Promise<void> {
    if (this.isDynamic || !this.fixedBackend) return Promise.resolve();
    const backend = this.fixedBackend;
    if (!this.started) {
      const attempt = this.track(
        (async () => {
          const delay = this.retryAt - Date.now();
          if (delay > 0) await new Promise((resolve) => setTimeout(resolve, delay));
          await backend.init?.();
        })(),
      );
      this.started = attempt;
      void attempt.catch(() => {
        if (this.started === attempt) {
          this.retryAt = Date.now() + 1000;
          this.started = undefined;
        }
      });
    }
    return this.started;
  }

  /**
   * Run work against the backend selected for `scope`.
   * In dynamic mode, fails closed if `scope` is missing, leasing fails, or
   * `expectedTargetId` mismatches the leased backend's `targetId`.
   */
  async withBackend<T>(
    scope: StorageScope | undefined,
    work: (backend: StorageBackend, targetId?: string) => Promise<T>,
    options?: { expectedTargetId?: string },
  ): Promise<T> {
    if (!this.isDynamic) {
      if (!this.fixedBackend) throw new Error('dsh-storage backend is not configured');
      await this.ensureFixedStarted();
      return work(this.fixedBackend);
    }

    const validScope = normalizeScope(scope);
    if (!validScope) throw new Error('Unresolved storage scope');

    const { slot, lease } = await this.acquireSlot(validScope);
    try {
      if (options?.expectedTargetId !== undefined && lease.targetId !== options.expectedTargetId) {
        throw new Error(
          `Storage target mismatch for scope: expected '${options.expectedTargetId}', got '${lease.targetId ?? 'unknown'}'`,
        );
      }
      return await work(lease.backend, lease.targetId);
    } finally {
      await this.releaseSlot(validScope, slot);
    }
  }

  private async awaitSlotLease(
    scope: StorageScope,
    slot: ScopeLeaseSlot,
  ): Promise<{ slot: ScopeLeaseSlot; lease: StorageBackendLease }> {
    try {
      const lease = slot.lease ?? (await slot.leasePromise);
      slot.lease = lease;
      return { slot, lease };
    } catch (error) {
      slot.refCount--;
      if (slot.refCount === 0 && this.slots.get(scope) === slot) {
        this.slots.delete(scope);
      }
      throw error;
    }
  }

  private async acquireSlot(
    scope: StorageScope,
  ): Promise<{ slot: ScopeLeaseSlot; lease: StorageBackendLease }> {
    const resolver = this.resolver;
    if (!resolver) throw new Error('dshStorageResolver is not available');

    for (;;) {
      const existing = this.slots.get(scope);
      if (existing?.releasing) {
        // Wait for in-flight eviction/release to complete before re-leasing (rotation safe).
        await existing.releasing;
        continue;
      }

      if (existing) {
        existing.refCount++;
        return this.awaitSlotLease(scope, existing);
      }

      const leasePromise = (async () => {
        const leased = await resolver.leaseBackend(scope);
        if (!leased?.backend || typeof leased.release !== 'function') {
          throw new Error(`Storage resolver returned no backend lease for scope '${scope}'`);
        }
        return leased;
      })();

      const slot: ScopeLeaseSlot = { leasePromise, refCount: 1 };
      this.slots.set(scope, slot);
      return this.awaitSlotLease(scope, slot);
    }
  }

  private ensureReleased(scope: StorageScope, slot: ScopeLeaseSlot): Promise<void> {
    if (slot.releasing) return slot.releasing;
    const releaseWork = (async () => {
      try {
        const lease = slot.lease ?? (await slot.leasePromise.catch(() => undefined));
        await lease?.release();
      } catch (error) {
        console.error('[dsh-storage] lease release error:', error);
      } finally {
        if (this.slots.get(scope) === slot) {
          this.slots.delete(scope);
        }
      }
    })();
    slot.releasing = releaseWork;
    return this.track(releaseWork);
  }

  private async releaseSlot(scope: StorageScope, slot: ScopeLeaseSlot): Promise<void> {
    slot.refCount--;
    if (slot.refCount > 0) return;
    await this.ensureReleased(scope, slot);
  }

  /** Shutdown cleanup: close the owned fixed backend, or release any remaining leases once. */
  async shutdown(): Promise<void> {
    if (!this.isDynamic) {
      if (!this.fixedBackend) return;
      try {
        await this.fixedBackend.close?.();
      } catch (error) {
        console.error(`[dsh-storage] ${this.fixedBackend.name} error:`, error);
      }
      return;
    }

    // Never call backend.close() on host-owned leased backends; only release each lease once.
    const active = [...this.slots.entries()];
    await Promise.allSettled(active.map(([scope, slot]) => this.ensureReleased(scope, slot)));
  }
}
