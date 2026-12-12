import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, Session } from '@deepseek-ai/dsh-session';
import { SessionId } from '@deepseek-ai/dsh-session/types';
import { expect, it, vi } from 'vitest';
import { apply, withSessionSource } from './persistence.js';

it('loads a scoped database session once through native stat and open, keeping local writes', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dsh-recover-'));
  const ctx = new Context();
  try {
    await ctx.plugin({ apply }, { root, compression: 'none' as const }).await();
    const id = SessionId('child');
    const session = Session.create(id, undefined, {
      version: SESSION_FORMAT_VERSION,
      id,
      cwd: root,
      createdAt: 1,
      isSeeded: false,
      delegationDepth: 1,
      origin: 'subagent',
      parentSession: SessionId('parent'),
    });
    session.append('turn/start', { turn: 1 });
    const load = vi.fn(async () => ({ header: session.header, events: session.snapshotEvents() }));
    const db = ctx.sessionPersistence;
    expect(await db.stat(id)).toBeUndefined();
    await withSessionSource(id, load, async () => {
      expect(await db.stat(SessionId('another'))).toBeUndefined();
      const [snapshot, handle] = await Promise.all([db.stat(id), db.open(id, 'read')]);
      expect(snapshot?.header.parentSession).toBe('parent');
      expect((await handle.read()).events).toEqual(session.snapshotEvents());
      await handle.close();
    });
    expect(load).toHaveBeenCalledOnce();
    expect((await db.stat(id))?.header.origin).toBe('subagent');
    await withSessionSource(id, load, () => db.stat(id));
    expect(load).toHaveBeenCalledOnce();
    const wrong = SessionId('other');
    await expect(withSessionSource(wrong, load, () => db.stat(wrong))).rejects.toThrow(
      /identity mismatch/,
    );
    expect(await db.stat(wrong)).toBeUndefined();
    await ctx.fiber.dispose();
    const fresh = new Context();
    try {
      await fresh.plugin({ apply }, { root, compression: 'none' as const }).await();
      const handle = await fresh.sessionPersistence.open(id, 'read');
      expect((await handle.read()).events).toEqual(session.snapshotEvents());
      await handle.close();
    } finally {
      await fresh.fiber.dispose();
    }
  } finally {
    await ctx.fiber.dispose();
    await rm(root, { recursive: true, force: true });
  }
});
