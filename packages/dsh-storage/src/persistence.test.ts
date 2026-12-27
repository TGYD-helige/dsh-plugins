import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session';
import { SessionId } from '@deepseek-ai/dsh-session/types';
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted';
import { Session } from '@deepseek-ai/dsh-session-store';
import { expect, it, vi } from 'vitest';
import { apply, withSessionSource } from './persistence.js';

it('reserves and deletes local JSONL sessions without invoking scoped recovery', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dsh-delete-'));
  const ctx = new Context();
  try {
    await ctx.plugin({ apply }, { root, compression: 'none' as const }).await();
    const db = ctx.sessionPersistence;
    const id = SessionId('local');
    const flushed = vi.fn();
    ctx.on('session-persistence/flush', flushed);
    const writer = await db.create({
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: 1,
      isSeeded: false,
    });
    await writer.flush();
    await writer.close();
    db.drainFlushed();
    expect(flushed).toHaveBeenCalledWith([id]);
    flushed.mockClear();
    expect(db.capabilities().delete).toBe(true);
    const signal = AbortSignal.abort(new Error('canceled deletion'));
    await expect(db.reserveDeletion(id, { signal })).rejects.toThrow('canceled deletion');
    const reservation = await db.reserveDeletion(id);
    try {
      await expect(db.open(id, 'write')).rejects.toMatchObject({
        name: 'SessionAlreadyOwnedError',
      });
      expect((await db.stat(id))?.header.id).toBe(id);
    } finally {
      await reservation.release();
    }
    const load = vi.fn(async () => undefined);
    await withSessionSource(id, load, async () => {
      const deletion = await db.reserveDeletion(id);
      await deletion.delete();
    });
    expect(load).not.toHaveBeenCalled();
    db.drainFlushed();
    expect(flushed).toHaveBeenCalledWith([id]);
    expect(await db.stat(id)).toBeUndefined();
    expect(await db.list()).toEqual([]);
    await expect(db.open(id, 'read')).rejects.toMatchObject({
      name: 'SessionPersistenceNotFoundError',
    });
  } finally {
    await ctx.fiber.dispose();
    await rm(root, { recursive: true, force: true });
  }
});

it('loads a scoped database session once through native stat and open, keeping local writes', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dsh-recover-'));
  const ctx = new Context();
  try {
    await ctx.plugin({ apply }, { root, compression: 'none' as const }).await();
    const id = SessionId('child');
    const seedCtx = new Context();
    let session: Session;
    try {
      new PersistedSessionDataService(seedCtx);
      session = Session.fromData(
        await seedCtx.sessionData.create({
          version: SESSION_FORMAT_VERSION,
          id,
          cwd: root,
          createdAt: 1,
          isSeeded: false,
          delegationDepth: 1,
          origin: 'subagent',
          parentSession: SessionId('parent'),
        }),
        { mode: 'create' },
      );
    } finally {
      await seedCtx.fiber.dispose();
    }
    session.append('turn/start', { turn: 1 });
    const load = vi.fn(async () => ({ header: session.header, events: session.snapshotEvents() }));
    const db = ctx.sessionPersistence;
    const storeId = db.persistenceId;
    expect(storeId).toBeDefined();
    const controller = new AbortController();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const canceled = withSessionSource(
      id,
      async () => {
        controller.abort(new Error('cancelled read'));
        await gate;
        return { header: session.header, events: session.snapshotEvents() };
      },
      () => db.stat(id, { signal: controller.signal }),
    );
    try {
      await expect(
        Promise.race([canceled, new Promise<void>((resolve) => setTimeout(resolve, 200))]),
      ).rejects.toThrow('cancelled read');
    } finally {
      release();
    }
    await new Promise((resolve) => setImmediate(resolve));
    expect(await db.stat(id)).toBeUndefined();
    await withSessionSource(id, load, async () => {
      expect(await db.stat(SessionId('another'))).toBeUndefined();
      const other = new AbortController();
      const canceledOpen = db.open(id, 'read', { signal: other.signal });
      const peers = Promise.all([db.stat(id), db.open(id, 'read')]);
      other.abort(new Error('cancelled open'));
      await expect(canceledOpen).rejects.toThrow('cancelled open');
      const [snapshot, handle] = await peers;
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
      expect(fresh.sessionPersistence.persistenceId).toBe(storeId);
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
