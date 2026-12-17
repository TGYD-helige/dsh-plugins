/**
 * Tracks authorized storage scopes for live Session instances in dynamic mode.
 *
 * Separates two lifetimes:
 * - Authorization (`boundScopes`): controls whether new `session/event` writes
 *   are admitted. Cleared immediately by `unbind()`.
 * - Queued ownership (`queuedScopes`): remembers the scope that admitted work
 *   for a live Session so `session/flush` and `session/disposed` can always drain
 *   and clean up even after `unbind()` or transient `resolveSessionScope` expiry,
 *   without ever re-registering a disposed session.
 */

import { normalizeScope } from './backend-router.js';
import type { DshStorageResolverService, StorageScope } from './types.js';

export class SessionScopeRegistry {
  private readonly boundScopes = new WeakMap<object, StorageScope>();
  private readonly queuedScopes = new WeakMap<object, StorageScope>();
  private readonly activeBySessionId = new Map<string, Map<StorageScope, Set<object>>>();

  constructor(
    private readonly isDynamic: boolean,
    private readonly resolver?: DshStorageResolverService,
  ) {}

  bind(session: object, scope: StorageScope): () => void {
    const validScope = normalizeScope(scope);
    if (!validScope) throw new Error('Storage scope must be a non-empty string');
    const existing = this.boundScopes.get(session);
    if (existing !== undefined && existing !== validScope) {
      throw new Error('Session is already bound to a different storage scope');
    }
    this.boundScopes.set(session, validScope);
    // Register in active parent index only when dynamic and not conflicting with an
    // already-active parent scope, so a rejected child can never authorize grandchildren.
    if (this.isDynamic && !this.hasParentConflict(session, validScope)) {
      this.registerActive(session, validScope);
    }
    return () => {
      if (this.boundScopes.get(session) === validScope) {
        this.boundScopes.delete(session);
      }
      this.unregisterActive(session, validScope);
    };
  }

  getBoundScope(session: object): StorageScope | undefined {
    return this.boundScopes.get(session);
  }

  /**
   * Resolve and authorize the scope for an incoming `session/event`.
   * Pins the resolved scope on the session and records `queuedScopes` so later
   * flush/disposal callbacks remain deterministic.
   */
  resolveForEvent(session: unknown): StorageScope | undefined {
    if (!this.isDynamic || !session || typeof session !== 'object') return undefined;

    let scope = this.boundScopes.get(session);
    if (!scope && typeof this.resolver?.resolveSessionScope === 'function') {
      try {
        scope = normalizeScope(this.resolver.resolveSessionScope(session));
      } catch (error) {
        console.error('[dsh-storage] scope resolver error:', error);
        return undefined;
      }
    }

    const parentId = this.parentIdOf(session);
    const parentScopes = parentId ? this.activeBySessionId.get(parentId) : undefined;

    if (scope) {
      if (parentScopes && parentScopes.size > 0 && !parentScopes.has(scope)) {
        console.error(
          '[dsh-storage] child session scope conflicts with authorized parent scope:',
          (session as { id?: unknown }).id,
        );
        this.unregisterActive(session, scope);
        return undefined;
      }
      this.boundScopes.set(session, scope);
      this.registerActive(session, scope);
      this.queuedScopes.set(session, scope);
      return scope;
    }

    if (parentId) {
      if (parentScopes && parentScopes.size === 1) {
        const inherited = parentScopes.keys().next().value as StorageScope;
        this.boundScopes.set(session, inherited);
        this.registerActive(session, inherited);
        this.queuedScopes.set(session, inherited);
        return inherited;
      }
      if (parentScopes && parentScopes.size > 1) {
        console.error(
          '[dsh-storage] ambiguous parent scope for child session:',
          (session as { id?: unknown }).id,
        );
        return undefined;
      }
    }

    return undefined;
  }

  /** Read-only lookup for `session/flush` and `session/disposed` — never mutates active indexes. */
  lookupQueuedScope(session: unknown): StorageScope | undefined {
    if (!this.isDynamic || !session || typeof session !== 'object') return undefined;
    return this.queuedScopes.get(session);
  }

  /** Remove all strong active references for a disposed session, even if it was unbound or conflicted. */
  markDisposed(session: unknown, scope?: StorageScope): void {
    if (!session || typeof session !== 'object') return;
    if (scope) this.unregisterActive(session, scope);
    const bound = this.boundScopes.get(session);
    if (bound) this.unregisterActive(session, bound);
    this.queuedScopes.delete(session);
  }

  clear(): void {
    this.activeBySessionId.clear();
  }

  private parentIdOf(session: object): string | undefined {
    const parent = (session as { header?: { parentSession?: unknown } }).header?.parentSession;
    return typeof parent === 'string' && parent ? parent : undefined;
  }

  private hasParentConflict(session: object, scope: StorageScope): boolean {
    const parentId = this.parentIdOf(session);
    if (!parentId) return false;
    const parentScopes = this.activeBySessionId.get(parentId);
    return Boolean(parentScopes && parentScopes.size > 0 && !parentScopes.has(scope));
  }

  private registerActive(session: object, scope: StorageScope): void {
    const id = (session as { id?: unknown }).id;
    if (typeof id !== 'string' || !id) return;
    let byScope = this.activeBySessionId.get(id);
    if (!byScope) {
      byScope = new Map();
      this.activeBySessionId.set(id, byScope);
    }
    let members = byScope.get(scope);
    if (!members) {
      members = new Set();
      byScope.set(scope, members);
    }
    members.add(session);
  }

  private unregisterActive(session: object, scope: StorageScope): void {
    const id = (session as { id?: unknown }).id;
    if (typeof id !== 'string' || !id) return;
    const byScope = this.activeBySessionId.get(id);
    const members = byScope?.get(scope);
    if (!members) return;
    members.delete(session);
    if (members.size === 0) byScope?.delete(scope);
    if (byScope && byScope.size === 0) this.activeBySessionId.delete(id);
  }
}
