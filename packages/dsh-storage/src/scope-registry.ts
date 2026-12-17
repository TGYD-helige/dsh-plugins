/**
 * Tracks authorized storage scopes for live Session instances in dynamic mode.
 *
 * Separates three per-session states without retaining strong references:
 * - `boundScopes`: live authorization for admitting new `session/event` writes.
 *   Removed synchronously on `unbind()` or `session/disposed`.
 * - `revokedSessions`: remembers explicit `unbind()` or `session/disposed` so
 *   `resolveSessionScope()` fallback cannot silently re-authorize a revoked session.
 * - `queuedScopes`: remembers the single scope that admitted queued work for a
 *   live Session so `session/flush` and ordered `session/disposed` cleanup always
 *   drain the right queue, and prevents moving a session with queued work to a
 *   different scope.
 */

import { normalizeScope } from './backend-router.js';
import type { DshStorageResolverService, StorageScope } from './types.js';

interface ScopeBinding {
  readonly scope: StorageScope;
}

export class SessionScopeRegistry {
  private readonly boundScopes = new WeakMap<object, ScopeBinding>();
  private readonly queuedScopes = new WeakMap<object, StorageScope>();
  private readonly revokedSessions = new WeakSet<object>();

  constructor(
    private readonly isDynamic: boolean,
    private readonly resolver?: DshStorageResolverService,
  ) {}

  bind(session: object, scope: StorageScope): () => void {
    const validScope = normalizeScope(scope);
    if (!validScope) throw new Error('Storage scope must be a non-empty string');

    const existingBound = this.boundScopes.get(session);
    if (existingBound !== undefined && existingBound.scope !== validScope) {
      throw new Error('Session is already bound to a different storage scope');
    }
    const existingQueued = this.queuedScopes.get(session);
    if (existingQueued !== undefined && existingQueued !== validScope) {
      throw new Error('Session has queued writes under a different storage scope');
    }

    const binding: ScopeBinding = existingBound ?? { scope: validScope };
    this.revokedSessions.delete(session);
    this.boundScopes.set(session, binding);
    let disposed = false;
    return () => {
      if (disposed) return;
      disposed = true;
      if (this.boundScopes.get(session) === binding) {
        this.boundScopes.delete(session);
        this.revokedSessions.add(session);
      }
    };
  }

  getBoundScope(session: object): StorageScope | undefined {
    return this.boundScopes.get(session)?.scope;
  }

  /**
   * Resolve and authorize the scope for an incoming `session/event`.
   * Child sessions are never inferred from `parentSession` IDs alone because IDs
   * can overlap across scopes; the host must confirm the scope via `bindSession`
   * or `resolveSessionScope`.
   */
  resolveForEvent(session: unknown): StorageScope | undefined {
    if (!this.isDynamic || !session || typeof session !== 'object') return undefined;
    if (this.revokedSessions.has(session)) return undefined;

    let scope = this.boundScopes.get(session)?.scope;
    if (!scope && typeof this.resolver?.resolveSessionScope === 'function') {
      try {
        scope = normalizeScope(this.resolver.resolveSessionScope(session));
      } catch (error) {
        console.error('[dsh-storage] scope resolver error:', error);
        return undefined;
      }
      if (!scope) return undefined;
      const existingQueued = this.queuedScopes.get(session);
      if (existingQueued !== undefined && existingQueued !== scope) {
        console.error(
          '[dsh-storage] resolved scope conflicts with queued session scope:',
          (session as { id?: unknown }).id,
        );
        return undefined;
      }
      this.boundScopes.set(session, { scope });
    }

    if (!scope) return undefined;
    this.queuedScopes.set(session, scope);
    return scope;
  }

  /** Read-only lookup for `session/flush`. */
  lookupQueuedScope(session: unknown): StorageScope | undefined {
    if (!this.isDynamic || !session || typeof session !== 'object') return undefined;
    return this.queuedScopes.get(session);
  }

  /**
   * Synchronously revoke live authorization on `session/disposed` and return the
   * captured queued scope (if any) so ordered cache cleanup can run in its chain.
   */
  revokeOnDispose(session: unknown): StorageScope | undefined {
    if (!this.isDynamic || !session || typeof session !== 'object') return undefined;
    this.boundScopes.delete(session);
    this.revokedSessions.add(session);
    return this.queuedScopes.get(session);
  }

  /** Clear queued ownership once the ordered disposal task completes. */
  clearQueuedScope(session: unknown, scope: StorageScope | undefined): void {
    if (!session || typeof session !== 'object' || !scope) return;
    if (this.queuedScopes.get(session) === scope) {
      this.queuedScopes.delete(session);
    }
  }
}
