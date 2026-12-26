import { createHash } from 'node:crypto';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { MessageRow, SessionRow } from '../types.js';
import { createDatabaseBackend, DatabaseBackend } from './database.js';

const prismaMock = vi.hoisted(() => {
  const instances: any[] = [];
  const state = { connectError: undefined as Error | undefined };
  class PrismaClient {
    aiMessage = {
      createMany: vi.fn(),
      create: vi.fn(),
      update: vi.fn(),
      findFirst: vi.fn(),
      findMany: vi.fn(),
      aggregate: vi.fn(),
      updateMany: vi.fn(),
      deleteMany: vi.fn(),
    };
    aiChatHistory = {
      findFirst: vi.fn(),
      findMany: vi.fn(),
      create: vi.fn(),
      update: vi.fn(),
      updateMany: vi.fn(),
    };
    dshSessionArchive = {
      findUnique: vi.fn(),
      create: vi.fn(),
      updateMany: vi.fn(),
    };
    $queryRaw = vi.fn(async () => []);
    $queryRawUnsafe = vi.fn(async () => []);
    $executeRawUnsafe = vi.fn(async () => 0);
    $transaction = vi.fn(async (run: (client: PrismaClient) => Promise<unknown>) => run(this));
    $connect = vi.fn(async () => {
      if (state.connectError) {
        const error = state.connectError;
        state.connectError = undefined;
        throw error;
      }
    });
    $disconnect = vi.fn(async () => {});
    constructor(public options: unknown) {
      instances.push(this);
    }
  }
  return { instances, state, PrismaClient };
});

const adapterMocks = vi.hoisted(() => {
  const calls: Record<string, unknown[]> = { mariadb: [], pg: [], sqlite: [], mssql: [] };
  const make = (key: keyof typeof calls) =>
    class {
      constructor(public arg: unknown) {
        calls[key].push(arg);
      }
    };
  return {
    calls,
    PrismaMariaDb: make('mariadb'),
    PrismaPg: make('pg'),
    PrismaLibSql: make('sqlite'),
    PrismaMssql: make('mssql'),
  };
});

vi.mock('@prisma/adapter-mariadb', () => ({ PrismaMariaDb: adapterMocks.PrismaMariaDb }));
vi.mock('@prisma/adapter-pg', () => ({ PrismaPg: adapterMocks.PrismaPg }));
vi.mock('@prisma/adapter-libsql', () => ({ PrismaLibSql: adapterMocks.PrismaLibSql }));
vi.mock('@prisma/adapter-mssql', () => ({ PrismaMssql: adapterMocks.PrismaMssql }));

const url = 'file:/tmp/dsh.db';
const baseConfig = { provider: 'sqlite', url } as const;

const messageRow: MessageRow = {
  id: 'm1',
  sessionId: 's1',
  historyId: null,
  type: 'user',
  content: 'hello',
  metadata: { event: 'user/message' },
  createdAt: new Date(1700000000000),
};

const sessionRow: SessionRow = {
  sessionId: 's1',
  messageCount: 3,
  totalTokens: 42,
  firstMessageAt: new Date(1700000000000),
  lastMessageAt: new Date(1700000001000),
};

describe('DatabaseBackend', () => {
  let backend: DatabaseBackend;

  beforeEach(() => {
    prismaMock.instances.length = 0;
    prismaMock.state.connectError = undefined;
    for (const calls of Object.values(adapterMocks.calls)) calls.length = 0;
    vi.spyOn(DatabaseBackend.prototype as any, 'loadClient').mockResolvedValue(
      prismaMock.PrismaClient,
    );
    backend = new DatabaseBackend(baseConfig);
  });

  it('connects the generated client with the provider adapter', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    expect(prisma.options).toEqual({ adapter: expect.any(adapterMocks.PrismaLibSql) });
    expect(adapterMocks.calls.sqlite).toEqual([{ url }]);
    expect(prisma.$connect).toHaveBeenCalledTimes(1);
  });

  it.each(['once', 'persistent', 'other'])(
    'bounds transaction retries during assistant replay (%s)',
    async (mode) => {
      await backend.init();
      const prisma = prismaMock.instances[0];
      const model = { ...messageRow, type: 'model', toolCalls: [{ id: 'c' }] };
      const id = createHash('sha256').update('message s1\0m1').digest('hex').slice(0, 36);
      const stored = { ...model, id, metadata: { id: model.id } };
      prisma.aiMessage.findMany.mockResolvedValue([stored]);
      const [snapshot] = await backend.readMessages('s1', 'm1');
      const failure = Object.assign(new Error('transaction aborted'), {
        code: mode === 'other' ? 'P2028' : 'P2034',
      });
      prisma.aiMessage.updateMany.mockImplementationOnce(async () => {
        prisma.aiMessage.findMany.mockResolvedValue([
          { ...stored, toolCalls: [{ id: 'c', result: 'winner' }] },
        ]);
        throw failure;
      });
      if (mode === 'persistent') prisma.aiMessage.updateMany.mockRejectedValue(failure);
      else prisma.aiMessage.updateMany.mockResolvedValue({ count: 1 });
      const work = backend.upsertEvent(model, sessionRow, snapshot);
      if (mode === 'once') {
        await work;
        expect(prisma.aiMessage.updateMany.mock.calls[1][0].data.toolCalls).toEqual([
          { id: 'c', result: 'winner' },
        ]);
      } else await expect(work).rejects.toThrow('transaction aborted');
      expect(prisma.$transaction).toHaveBeenCalledTimes(mode === 'other' ? 1 : 2);
      expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(mode === 'once' ? 1 : 0);
    },
  );

  it('reserves SQL Server keys and scans in the schema reported by the connected adapter', async () => {
    const adapter = {
      provider: 'sqlserver',
      adapterName: 'test',
      connect: async () => ({ getConnectionInfo: () => ({ schemaName: 'tenant]?a' }) }),
    };
    backend = new DatabaseBackend({ provider: 'sqlserver', adapter });
    await backend.init();
    const prisma = prismaMock.instances[0];
    await prisma.options.adapter.connect();
    prisma.$transaction.mockImplementation((fn: any) => fn({ ...prisma }));
    await backend.upsertEvent(messageRow, sessionRow);
    await backend.readToolCallMessages('s1', 'call');
    expect(prisma.$queryRawUnsafe).toHaveBeenCalledTimes(2);
    for (const [query] of prisma.$queryRawUnsafe.mock.calls)
      expect(query).toContain('FROM [tenant]]?a].ai_messages');
  });

  it.each([true, false])(
    'bounds repeated races on one physical tool owner (last write succeeds: %s)',
    async (succeeds) => {
      backend = new DatabaseBackend({ provider: 'postgresql', url: 'postgresql://localhost/test' });
      await backend.init();
      const prisma = prismaMock.instances[0];
      const id = createHash('sha256').update('message s1\0m1').digest('hex').slice(0, 36);
      const stored = {
        ...messageRow,
        id,
        type: 'model',
        metadata: { id: 'm1' },
        toolCalls: [{ id: 'c' }, { id: 'd' }],
      };
      prisma.aiMessage.findMany.mockResolvedValue([stored]);
      const [row] = await backend.readMessages('s1', 'm1', { toolCallId: 'c' });
      row.toolCalls = [{ id: 'c', result: 'mine' }, { id: 'd' }];
      prisma.aiMessage.findFirst
        .mockResolvedValueOnce({ ...stored, metadata: { id: 'm1', seq: 2 } })
        .mockResolvedValue({ ...stored, toolCalls: [{ id: 'c' }, { id: 'd', result: 'theirs' }] });
      prisma.aiMessage.updateMany
        .mockResolvedValueOnce({ count: 0 })
        .mockResolvedValueOnce({ count: 0 })
        .mockResolvedValue({ count: succeeds ? 1 : 0 });
      const work = backend.upsertEvent(row, sessionRow);
      if (succeeds) await work;
      else await expect(work).rejects.toThrow(/source changed/);
      expect(prisma.aiMessage.findFirst).toHaveBeenCalledTimes(2);
      expect(prisma.aiMessage.updateMany).toHaveBeenCalledTimes(3);
      expect(prisma.aiMessage.updateMany.mock.calls[2][0].data.toolCalls).toEqual([
        { id: 'c', result: 'mine' },
        { id: 'd', result: 'theirs' },
      ]);
      expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(succeeds ? 1 : 0);
    },
  );

  it('accepts a zero-change MySQL replay only when the guarded row still matches', async () => {
    backend = new DatabaseBackend({
      provider: 'mysql',
      adapter: { provider: 'mysql', adapterName: 'mock', connect: async () => ({}) },
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const id = createHash('sha256').update('message s1\0m1').digest('hex').slice(0, 36);
    prisma.aiMessage.create.mockRejectedValue({ code: 'P2002' });
    prisma.$queryRawUnsafe.mockResolvedValue([{ id, session_id: 's1', meta_id: 'm1' }]);
    prisma.aiMessage.updateMany.mockResolvedValue({ count: 0 });
    prisma.aiMessage.findFirst
      .mockResolvedValueOnce({ id, sessionId: 's1' })
      .mockResolvedValueOnce(null);
    await backend.upsertEvent(messageRow, sessionRow);
    await expect(backend.upsertEvent(messageRow, sessionRow)).rejects.toThrow(/different session/);
    expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(1);
  });

  it('rejects a lossy SQL Server identity before committing a new row', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host;database=db;user=u;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.dshSessionArchive.findUnique.mockResolvedValue(null);
    prisma.dshSessionArchive.create.mockResolvedValue({ scope: '?', sessionId: 's' });
    await expect(backend.recordArchiveBlocked('甲', 's', 'blocked')).rejects.toThrow(/represent/);
    prisma.aiMessage.create.mockResolvedValue({ id: 'k', sessionId: '?' });
    await expect(backend.upsertMessage({ ...messageRow, sessionId: '甲' })).rejects.toThrow(
      /represent/,
    );
    expect(prisma.$transaction).toHaveBeenCalledTimes(2);
  });

  it('does not retain a failed connection and can initialize again', async () => {
    prismaMock.state.connectError = new Error('connect failed');
    const connecting = backend.init();

    await expect(connecting).rejects.toThrow('connect failed');
    await expect(backend.readSession('s1')).rejects.toThrow('not initialized');

    await backend.init();
    await expect(backend.readSession('s1')).resolves.toBeNull();
    expect(prismaMock.instances).toHaveLength(2);
  });

  it('reads persisted messages with logical ids and SQL Server JSON fields for a projector', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host;database=db;user=u;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiMessage.findMany.mockResolvedValue([
      {
        id: createHash('sha256').update('message s1\0a1').digest('hex').slice(0, 36),
        sessionId: 's1',
        historyId: null,
        type: 'model',
        content: '',
        thoughts: '[{"description":"older reasoning","timestamp":"2026-05-19T17:42:27Z"}]',
        model: 'm',
        tokens: null,
        toolCalls: '[{"id":"call-1","result":null}]',
        agentId: 'main',
        metadata: '{"id":"a1"}',
        createdAt: new Date(1700000000000),
      },
    ]);
    const rows = await backend.readMessages('s1', 'a1');
    expect(prisma.aiMessage.findMany).toHaveBeenCalledWith({
      where: {
        sessionId: 's1',
        deletedAt: null,
        id: createHash('sha256').update('message s1\0a1').digest('hex').slice(0, 36),
      },
      orderBy: { createdAt: 'asc' },
      take: 1,
    });
    expect(rows).toMatchObject([
      {
        id: 'a1',
        type: 'model',
        toolCalls: [{ id: 'call-1', result: null }],
        thoughts: [{ content: 'older reasoning', timestamp: '2026-05-19T17:42:27Z' }],
      },
    ]);
    await backend.readMessages('s1', 'a1');
    expect(prisma.aiMessage.findMany).toHaveBeenLastCalledWith({
      where: {
        sessionId: 's1',
        deletedAt: null,
        id: createHash('sha256').update('message s1\0a1').digest('hex').slice(0, 36),
      },
      orderBy: { createdAt: 'asc' },
      take: 1,
    });
  });

  it.each(['mysql', 'postgresql', 'sqlite', 'sqlserver'] as const)(
    'locates one tool-call row in %s without loading unrelated history',
    async (provider) => {
      backend = new DatabaseBackend({
        provider,
        url: provider === 'sqlserver' ? 'sqlserver://host;database=db;user=u;password=p' : url,
      });
      await backend.init();
      const prisma = prismaMock.instances[0];
      prisma.$queryRawUnsafe.mockResolvedValueOnce([
        {
          id: 'physical-id',
          tool_calls: [{ id: "call-'quoted" }],
          sort_time: '2026-10-29T10:00:00.1234567',
        },
      ]);
      prisma.aiMessage.findMany.mockResolvedValueOnce([]);
      await backend.readToolCallMessages('s1', "call-'quoted");
      const [sql, ...params] = prisma.$queryRawUnsafe.mock.calls[0];
      expect(sql).toContain('SELECT');
      expect(sql).toContain('deleted_at IS NULL');
      expect(sql).toContain('history_id IS NULL');
      expect(sql).toMatch(/LIMIT 100|TOP 100/);
      expect(sql).not.toContain("call-'quoted");
      expect(params).toContain('s1');
      if (provider === 'sqlserver') {
        expect(sql).toContain('session_id = @P1');
        expect(sql).not.toContain('COLLATE');
        expect(sql).not.toContain('DATALENGTH');
        expect(sql).not.toContain('OPENJSON');
      }
      expect(prisma.aiMessage.findMany).toHaveBeenCalledWith({
        where: {
          sessionId: 's1',
          deletedAt: null,
          historyId: null,
          type: 'model',
          id: 'physical-id',
        },
        orderBy: { createdAt: 'asc' },
        omit: { thoughts: true, tokens: true },
        take: 1,
      });
      prisma.aiMessage.findMany.mockClear();
      await expect(backend.readToolCallMessages('s1', 'missing')).resolves.toEqual([]);
      expect(prisma.aiMessage.findMany).not.toHaveBeenCalled();
    },
  );

  it.each(['mysql', 'postgresql', 'sqlite', 'sqlserver'] as const)(
    'pages %s tool-call candidates without nested SQL or losing timestamp precision',
    async (provider) => {
      backend = new DatabaseBackend({
        provider,
        url: provider === 'sqlserver' ? 'sqlserver://host;database=db;user=u;password=p' : url,
      });
      await backend.init();
      const prisma = prismaMock.instances[0];
      const time = '2026-10-29T10:00:00.1234567';
      const pages = prisma.$queryRawUnsafe.mockResolvedValueOnce(
        Array.from({ length: 100 }, (_, i) => ({
          id: `row-${100 - i}`,
          sort_time: time,
          tool_calls: JSON.stringify([{ id: i % 2 ? 'C1' : 'c1 ' }]),
        })),
      );
      if (provider === 'postgresql') pages.mockResolvedValueOnce([]);
      pages.mockResolvedValueOnce([{ id: 'target', sort_time: time, tool_calls: '[{"id":"c1"}]' }]);
      prisma.aiMessage.findMany.mockResolvedValueOnce([]);
      await backend.readToolCallMessages('S1', 'c1');
      expect(prisma.$queryRawUnsafe).toHaveBeenCalledTimes(provider === 'postgresql' ? 3 : 2);
      for (const [sql] of prisma.$queryRawUnsafe.mock.calls) {
        expect(sql).not.toMatch(/JOIN|EXISTS|json_each|OPENJSON|\(SELECT/i);
        expect(sql).toMatch(/LIMIT 100|TOP 100/);
        expect(sql).toContain('tool_calls');
      }
      expect(prisma.$queryRawUnsafe.mock.calls[1].slice(1)).toContain(time);
      expect(prisma.aiMessage.findMany).toHaveBeenCalledExactlyOnceWith({
        where: { sessionId: 'S1', deletedAt: null, historyId: null, type: 'model', id: 'target' },
        orderBy: { createdAt: 'asc' },
        omit: { thoughts: true, tokens: true },
        take: 1,
      });
    },
  );

  it.each(['mysql', 'postgresql', 'sqlite', 'sqlserver'] as const)(
    'discards nonmatching %s pages without loading message bodies',
    async (provider) => {
      backend = new DatabaseBackend({
        provider,
        url: provider === 'sqlserver' ? 'sqlserver://host;database=db;user=u;password=p' : url,
      });
      await backend.init();
      const prisma = prismaMock.instances[0];
      prisma.$queryRawUnsafe
        .mockResolvedValueOnce(
          Array.from({ length: 100 }, (_, i) => ({
            id: `row-${100 - i}`,
            sort_time: '2026-10-29T10:00:00.1234567',
            tool_calls: '[{"id":"c1 "}]',
          })),
        )
        .mockResolvedValueOnce([]);
      await expect(backend.readToolCallMessages('S1', 'c1')).resolves.toEqual([]);
      expect(prisma.$queryRawUnsafe).toHaveBeenCalledTimes(provider === 'postgresql' ? 3 : 2);
      expect(prisma.aiMessage.findMany).not.toHaveBeenCalled();
      const sql = prisma.$queryRawUnsafe.mock.calls[0][0];
      expect(sql).not.toContain('content');
      const exactScope =
        provider === 'sqlserver'
          ? 'session_id = @P1'
          : provider === 'sqlite'
            ? 'session_id COLLATE BINARY = ?'
            : provider === 'mysql'
              ? 'BINARY session_id = BINARY ?'
              : 'session_id = $1';
      expect(sql).toContain(exactScope);
    },
  );

  it.each(['mysql', 'postgresql', 'sqlite', 'sqlserver'] as const)(
    'continues through NULL timestamp %s candidates with a bounded cursor',
    async (provider) => {
      backend = new DatabaseBackend({
        provider,
        url: provider === 'sqlserver' ? 'sqlserver://host;database=db;user=u;password=p' : url,
      });
      await backend.init();
      const prisma = prismaMock.instances[0];
      const pages = prisma.$queryRawUnsafe.mockResolvedValueOnce(
        Array.from({ length: 100 }, (_, i) => ({
          id: `row-${100 - i}`,
          sort_time: null,
          tool_calls: '[{"id":"other"}]',
        })),
      );
      if (provider === 'postgresql') pages.mockResolvedValueOnce([]);
      pages.mockResolvedValueOnce([{ id: 'target', sort_time: null, tool_calls: '[{"id":"c1"}]' }]);
      prisma.aiMessage.findMany.mockResolvedValueOnce([]);
      await backend.readToolCallMessages('s1', 'c1');
      const [sql, ...params] = prisma.$queryRawUnsafe.mock.calls[provider === 'postgresql' ? 2 : 1];
      expect(sql).toContain('created_at IS NULL');
      if (provider === 'postgresql') {
        expect(sql).toContain('ORDER BY id DESC');
        expect(params.at(-1)).toBe('s1');
      } else {
        expect(params.at(-1)).toBe('row-1');
      }
      expect(params).not.toContain(null);
      expect(prisma.aiMessage.findMany.mock.calls[0][0].where.id).toBe('target');
    },
  );

  it('keeps SQL Server datetime2 precision across a same-millisecond page boundary', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host;database=db;user=u;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const boundary = '2026-10-29T10:00:00.1234567';
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce(
        Array.from({ length: 100 }, (_, i) => ({
          id: `row-${i}`,
          sort_time: boundary,
          tool_calls: '[{"id":"other"}]',
        })),
      )
      .mockResolvedValueOnce([
        {
          id: 'target',
          sort_time: '2026-10-29T10:00:00.1234000',
          tool_calls: '[{"id":"c1"}]',
        },
      ]);
    prisma.aiMessage.findMany.mockResolvedValueOnce([]);

    await backend.readToolCallMessages('s1', 'c1');

    expect(prisma.$queryRawUnsafe.mock.calls[0][0]).toContain(
      "FORMAT(created_at, 'yyyy-MM-ddTHH:mm:ss.fffffff') AS sort_time",
    );
    const [nextSql, ...params] = prisma.$queryRawUnsafe.mock.calls[1];
    expect(nextSql).toContain('created_at < @P3');
    expect(nextSql).toContain('VARBINARY');
    expect(params.slice(0, 2)).toEqual(['s1', 's1']);
    expect(params).toContainEqual(boundary);
    expect(prisma.aiMessage.findMany.mock.calls[0][0].where.id).toBe('target');
  });

  it('rejects SQL Server collation near-matches before reading full rows', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host;database=db;user=u;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.$queryRawUnsafe.mockResolvedValueOnce([
      { id: 'near-match', session_id: 'S1', tool_calls: [{ id: 'c1' }] },
    ]);

    await expect(backend.readToolCallMessages('s1', 'c1')).resolves.toEqual([]);
    expect(prisma.aiMessage.findMany).not.toHaveBeenCalled();
  });

  it('switches postgresql from non-null timestamps to the null-id page without duplicates', async () => {
    backend = new DatabaseBackend({ provider: 'postgresql', url });
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce(
        Array.from({ length: 100 }, (_, i) => ({
          id: `non-null-${i}`,
          sort_time: new Date(1700000000000 + i),
          tool_calls: '[{"id":"other"}]',
        })),
      )
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([{ id: 'target', sort_time: null, tool_calls: '[{"id":"c1"}]' }]);
    prisma.aiMessage.findMany.mockResolvedValueOnce([]);

    await backend.readToolCallMessages('s1', 'c1');

    expect(prisma.$queryRawUnsafe.mock.calls[0][0]).toContain('created_at IS NOT NULL');
    expect(prisma.$queryRawUnsafe.mock.calls[2][0]).toContain('created_at IS NULL');
    expect(prisma.$queryRawUnsafe.mock.calls[2][0]).toContain('ORDER BY id DESC');
    expect(prisma.aiMessage.findMany.mock.calls[0][0].where.id).toBe('target');
  });

  it('builds the mysql adapter from a mariadb:// url', async () => {
    backend = new DatabaseBackend({ provider: 'mysql', url: 'mysql://u:p@host:3306/db' });
    await backend.init();
    expect(adapterMocks.calls.mariadb).toEqual(['mariadb://u:p@host:3306/db']);
  });

  it('builds the postgresql adapter from the connection string', async () => {
    backend = new DatabaseBackend({ provider: 'postgresql', url: 'postgresql://u:p@host/db' });
    await backend.init();
    expect(adapterMocks.calls.pg).toEqual([{ connectionString: 'postgresql://u:p@host/db' }]);
  });

  it.each([
    {
      url: 'sqlserver://host:1433;database=dsh;user=sa;password=p%40ss%3A%2F%25;encrypt=false',
      expected: {
        server: 'host',
        port: 1433,
        database: 'dsh',
        user: 'sa',
        password: 'p@ss:/%',
        options: { encrypt: false, trustServerCertificate: false },
      },
    },
    {
      url: 'sqlserver://host:1433;database=dsh;user=sa;password=p;encrypt=true;trustServerCertificate=true',
      expected: {
        server: 'host',
        port: 1433,
        database: 'dsh',
        user: 'sa',
        password: 'p',
        options: { encrypt: true, trustServerCertificate: true },
      },
    },
  ])('parses the sqlserver url into a node-mssql config ($url)', async ({ url, expected }) => {
    backend = new DatabaseBackend({ provider: 'sqlserver', url });
    await backend.init();
    expect(adapterMocks.calls.mssql).toEqual([expected]);
  });

  it('fails fast on a sqlserver url missing keys, without leaking credentials', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host:1433;user=sa;password=s3cret',
    });
    await expect(backend.init()).rejects.toThrow(/missing 'database'/);
    await expect(backend.init()).rejects.not.toThrow(/s3cret/);
  });

  it('rejects reads and writes before init instead of posing as an empty database', async () => {
    await expect(backend.readSession('s1')).rejects.toThrow('not initialized');
    await expect(backend.readMessages('s1', 'a1')).rejects.toThrow('not initialized');
    await expect(backend.readToolCallMessages('s1', 'c1')).rejects.toThrow('not initialized');
    await expect(backend.upsertMessage(messageRow)).rejects.toThrow('not initialized');
    await expect(backend.upsertSession(sessionRow)).rejects.toThrow('not initialized');
    expect(prismaMock.instances).toHaveLength(0);
  });

  it('upserts a message row by a deterministic PK, logical id in metadata', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const message = {
      source: { kind: 'user' },
      content: [{ type: 'image', attachment: { attachmentId: 'image-1' } }],
    };

    await backend.upsertMessage({ ...messageRow, metadata: { ...messageRow.metadata, message } });

    expect(prisma.aiMessage.create).toHaveBeenCalledTimes(1);
    const call = prisma.aiMessage.create.mock.calls[0][0];
    expect(call.data).toMatchObject({
      id: expect.stringMatching(/^[0-9a-f]{36}$/),
      sessionId: 's1',
      historyId: null,
      type: 'user',
      content: 'hello',
      metadata: { id: 'm1', event: 'user/message', message },
      createdAt: new Date(1700000000000),
    });
    expect(prisma.aiMessage.findFirst).not.toHaveBeenCalled();
    expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
  });

  it('rejects a case-only sibling occupying the hashed key without legacy lookup', async () => {
    backend = new DatabaseBackend({ provider: 'mysql', url: 'mysql://localhost/test' });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const id = createHash('sha256').update('message s1\0m1').digest('hex').slice(0, 36);
    prisma.aiMessage.create.mockRejectedValueOnce({ code: 'P2002' });
    prisma.$queryRawUnsafe.mockResolvedValueOnce([{ id, session_id: 'S1' }]);

    await expect(backend.upsertEvent(messageRow, sessionRow)).rejects.toThrow(/different session/);
    expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
    expect(prisma.aiChatHistory.create).not.toHaveBeenCalled();
  });

  it('preserves SQL Server ID types and long IDs on default replay', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host;database=db;user=u;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const longId = 'x'.repeat(4001);
    for (const storedId of [7, longId]) {
      const logicalId = String(storedId);
      const id = createHash('sha256').update(`message s1\0${logicalId}`).digest('hex').slice(0, 36);
      prisma.aiMessage.create.mockRejectedValueOnce({ code: 'P2002' });
      prisma.aiMessage.findFirst.mockResolvedValueOnce({
        id,
        sessionId: 's1',
        metadata: JSON.stringify({ id: storedId }),
        deletedAt: null,
      });
      prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 1 });
      const replay = backend.upsertMessage({ ...messageRow, id: logicalId });
      if (typeof storedId === 'number') await expect(replay).rejects.toThrow(/different logical/);
      else await replay;
    }
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledTimes(1);
  });

  it('replays an owned PostgreSQL message without aborting the event transaction', async () => {
    backend = new DatabaseBackend({ provider: 'postgresql', url: 'postgresql://localhost/test' });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const id = createHash('sha256').update('message s1\0m1').digest('hex').slice(0, 36);
    prisma.$queryRawUnsafe.mockResolvedValueOnce([{ id, session_id: 's1', meta_id: 'm1' }]);
    prisma.aiMessage.createMany.mockResolvedValueOnce({ count: 0 });
    prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 1 });

    await backend.upsertEvent(messageRow, sessionRow);

    const { data, skipDuplicates } = prisma.aiMessage.createMany.mock.calls[0][0];
    expect(skipDuplicates).toBe(true);
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledWith({
      where: { id: data[0].id, sessionId: messageRow.sessionId, deletedAt: null },
      data: expect.objectContaining({ content: messageRow.content }),
    });
    expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(1);
  });

  it('derives a stable PK per (sessionId, messageId)', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];

    await backend.upsertMessage(messageRow);
    await backend.upsertMessage(messageRow);
    await backend.upsertMessage({ ...messageRow, id: 'm2' });
    await backend.upsertMessage({ ...messageRow, sessionId: 's2' });

    const ids = prisma.aiMessage.create.mock.calls.map((c: any) => c[0].data.id);
    expect(ids[0]).toBe(ids[1]);
    expect(ids[0]).not.toBe(ids[2]);
    expect(ids[0]).not.toBe(ids[3]);
    expect(ids[2]).not.toBe(ids[3]);
  });

  it('creates a session row when none exists, with BigInt totalTokens', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiChatHistory.findMany.mockResolvedValue([]);

    await backend.upsertSession(sessionRow);

    expect(prisma.aiChatHistory.findMany).toHaveBeenCalledWith({
      where: { sessionId: 's1', deletedAt: null, messages: { none: {} } },
      orderBy: [{ lastMessageAt: 'desc' }, { id: 'desc' }],
      take: 50,
    });
    expect(prisma.aiChatHistory.create).toHaveBeenCalledWith({
      data: expect.objectContaining({
        sessionId: 's1',
        messageCount: 3,
        totalTokens: BigInt(42),
        firstMessageAt: new Date(1700000000000),
        lastMessageAt: new Date(1700000001000),
      }),
    });
    expect(prisma.aiChatHistory.update).not.toHaveBeenCalled();
  });

  it('updates the existing session row found by sessionId', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiChatHistory.findMany.mockResolvedValue([{ id: 'legacy-cuid' }]);

    await backend.upsertSession(sessionRow);

    expect(prisma.aiChatHistory.update).toHaveBeenCalledWith({
      where: { id: 'legacy-cuid' },
      data: expect.objectContaining({ messageCount: 3 }),
    });
    expect(prisma.aiChatHistory.create).not.toHaveBeenCalled();
  });

  it('writes one event message and its rollup through the Prisma transaction client', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiChatHistory.findMany.mockResolvedValue([]);

    await backend.upsertEvent(messageRow, sessionRow);

    expect(prisma.$transaction).toHaveBeenCalledTimes(1);
    expect(prisma.aiMessage.create).toHaveBeenCalledTimes(1);
    expect(prisma.aiChatHistory.findMany).toHaveBeenCalledTimes(1);
    expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(1);
  });

  it('does not write the rollup when the transactional message write fails', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiMessage.create.mockRejectedValueOnce(new Error('message write failed'));

    await expect(backend.upsertEvent(messageRow, sessionRow)).rejects.toThrow(
      'message write failed',
    );
    expect(prisma.aiChatHistory.findMany).not.toHaveBeenCalled();
    expect(prisma.aiChatHistory.create).not.toHaveBeenCalled();
  });

  it('archives active messages with their rollup in short transactions', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    prisma.aiMessage.aggregate.mockResolvedValue({
      _count: { _all: 2 },
      _min: { createdAt: first },
      _max: { createdAt: last },
    });
    prisma.aiChatHistory.findMany
      .mockResolvedValueOnce([{ id: 'history-1' }])
      .mockResolvedValueOnce([]);
    prisma.aiChatHistory.findFirst.mockResolvedValue({ id: 'history-1' });
    prisma.aiChatHistory.update.mockResolvedValue({ id: 'history-1' });
    prisma.aiMessage.findMany.mockResolvedValue([{ id: 'm1' }, { id: 'm2' }]);
    prisma.aiMessage.updateMany.mockResolvedValue({ count: 2 });

    await expect(backend.archiveSession('s1')).resolves.toBe('history-1');
    expect(prisma.$transaction).toHaveBeenCalledTimes(2);
    expect(prisma.aiMessage.aggregate).toHaveBeenCalledWith({
      where: { sessionId: 's1', historyId: null, deletedAt: null },
      _count: { _all: true },
      _min: { createdAt: true },
      _max: { createdAt: true },
    });
    expect(prisma.aiChatHistory.findMany).toHaveBeenCalledWith({
      where: { sessionId: 's1', deletedAt: null, messages: { none: {} } },
      orderBy: [{ lastMessageAt: 'desc' }, { id: 'desc' }],
      take: 50,
    });
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledWith({
      where: { id: { in: ['m1', 'm2'] }, historyId: null, deletedAt: null },
      data: { historyId: 'history-1' },
    });
    expect(prisma.aiChatHistory.update).toHaveBeenCalledWith({
      where: { id: 'history-1' },
      data: {
        messageCount: 2,
        totalTokens: 0n,
        firstMessageAt: first,
        lastMessageAt: last,
        metadata: { 'dsh-storage:archived-history': true },
      },
    });
  });

  it('does not create an archive when there are no active messages', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiMessage.aggregate.mockResolvedValue({ _count: { _all: 0 } });

    await expect(backend.archiveSession('s1')).resolves.toBeNull();
    expect(prisma.aiChatHistory.create).not.toHaveBeenCalled();
    expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
  });

  it('creates an archive rollup when active messages lack one', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiMessage.aggregate.mockResolvedValue({
      _count: { _all: 1 },
      _min: { createdAt: new Date(1700000000000) },
      _max: { createdAt: new Date(1700000000000) },
    });
    prisma.aiChatHistory.findFirst.mockResolvedValue(null);
    prisma.aiChatHistory.create.mockResolvedValue({ id: 'history-2' });
    prisma.aiMessage.findMany.mockResolvedValue([{ id: 'm1' }]);
    prisma.aiMessage.updateMany.mockResolvedValue({ count: 1 });

    await expect(backend.archiveSession('s1')).resolves.toBe('history-2');
    expect(prisma.aiChatHistory.create).toHaveBeenCalledWith({
      data: {
        sessionId: 's1',
        messageCount: 1,
        totalTokens: 0n,
        firstMessageAt: new Date(1700000000000),
        lastMessageAt: new Date(1700000000000),
        metadata: {
          'dsh-storage:message-count-baseline': 1,
          'dsh-storage:archive-in-progress': true,
        },
      },
      select: { id: true },
    });
  });

  it('archives a long session in bounded batches and finalizes its rollup', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    prisma.aiMessage.aggregate.mockResolvedValue({
      _count: { _all: 205 },
      _min: { createdAt: first },
      _max: { createdAt: last },
    });
    prisma.aiChatHistory.findMany
      .mockResolvedValueOnce([{ id: 'history-1' }])
      .mockResolvedValueOnce([]);
    prisma.aiChatHistory.findFirst.mockResolvedValue({ id: 'history-1' });
    prisma.aiChatHistory.update.mockResolvedValue({ id: 'history-1' });
    prisma.aiMessage.findMany
      .mockResolvedValueOnce(Array.from({ length: 100 }, (_, i) => ({ id: `b0-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 100 }, (_, i) => ({ id: `b1-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 5 }, (_, i) => ({ id: `b2-${i}` })));
    prisma.aiMessage.updateMany
      .mockResolvedValueOnce({ count: 100 })
      .mockResolvedValueOnce({ count: 100 })
      .mockResolvedValueOnce({ count: 5 });

    await expect(backend.archiveSession('s1')).resolves.toBe('history-1');
    expect(prisma.aiMessage.findMany.mock.calls.every((call: any) => call[0].take === 100)).toBe(
      true,
    );
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledTimes(3);
    expect(
      prisma.aiMessage.updateMany.mock.calls.map((call: any) => call[0].where.id.in.length),
    ).toEqual([100, 100, 5]);
    for (const call of prisma.aiMessage.updateMany.mock.calls) {
      expect(call[0].data).toEqual({ historyId: 'history-1' });
    }
    expect(prisma.$transaction).toHaveBeenCalledTimes(2);
    expect(prisma.aiChatHistory.update).toHaveBeenLastCalledWith({
      where: { id: 'history-1' },
      data: {
        messageCount: 205,
        totalTokens: 0n,
        firstMessageAt: first,
        lastMessageAt: last,
        metadata: { 'dsh-storage:archived-history': true },
      },
    });
  });

  it('continues an interrupted archive without creating a duplicate history', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    prisma.aiMessage.aggregate
      .mockResolvedValueOnce({ _count: { _all: 150 }, _min: first, _max: last })
      .mockResolvedValueOnce({ _count: { _all: 50 }, _min: first, _max: last })
      .mockResolvedValueOnce({ _count: { _all: 50 }, _min: first, _max: last });
    prisma.aiChatHistory.findMany.mockResolvedValue([]);
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      metadata: { 'dsh-storage:archive-in-progress': true },
    });
    prisma.aiChatHistory.create
      .mockResolvedValueOnce({ id: 'history-2' })
      .mockResolvedValueOnce({ id: 'history-3' });
    prisma.aiChatHistory.update.mockResolvedValue({ id: 'history-2' });
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([{ id: 'history-2', session_id: 's1' }]);
    prisma.aiMessage.findMany
      .mockResolvedValueOnce(Array.from({ length: 150 }, (_, i) => ({ id: `first-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 50 }, (_, i) => ({ id: `second-${i}` })));
    prisma.aiMessage.updateMany
      .mockRejectedValueOnce(new Error('batch failed'))
      .mockResolvedValueOnce({ count: 50 });

    await expect(backend.archiveSession('s1')).rejects.toThrow('batch failed');
    await expect(backend.archiveSession('s1')).resolves.toBe('history-2');
    expect(prisma.$queryRawUnsafe.mock.calls[1][0]).toContain('dsh-storage:archive-in-progress');
    expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(1);
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledTimes(2);
  });

  it('resumes the interrupted history before a newer active rollup', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    prisma.aiMessage.aggregate
      .mockResolvedValueOnce({ _count: { _all: 150 }, _min: first, _max: last })
      .mockResolvedValueOnce({ _count: { _all: 50 }, _min: first, _max: last })
      .mockResolvedValueOnce({ _count: { _all: 150 }, _min: first, _max: last });
    prisma.aiChatHistory.findFirst.mockImplementation(({ where }: any) =>
      where.id === 'history-1'
        ? { id: 'history-1', metadata: { 'dsh-storage:archive-in-progress': true } }
        : null,
    );
    prisma.aiChatHistory.create
      .mockResolvedValueOnce({ id: 'history-1' })
      .mockResolvedValueOnce({ id: 'history-2' });
    prisma.aiChatHistory.update.mockResolvedValue({ id: 'history-1' });
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([{ id: 'history-1', session_id: 's1' }]);
    prisma.aiMessage.findMany
      .mockResolvedValueOnce(Array.from({ length: 150 }, (_, i) => ({ id: `first-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 50 }, (_, i) => ({ id: `second-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 50 }, (_, i) => ({ id: `third-${i}` })));
    prisma.aiMessage.updateMany
      .mockResolvedValueOnce({ count: 100 })
      .mockRejectedValueOnce(new Error('second batch failed'))
      .mockResolvedValueOnce({ count: 50 });

    await expect(backend.archiveSession('s1')).rejects.toThrow('second batch failed');
    await expect(backend.archiveSession('s1')).resolves.toBe('history-1');
    expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(1);
    expect(prisma.aiMessage.updateMany.mock.calls.map((call: any) => call[0].data)).toEqual([
      { historyId: 'history-1' },
      { historyId: 'history-1' },
      { historyId: 'history-1' },
    ]);
  });

  it('merges accumulated tokens from a real newer active rollup after recovery', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    const newerActive = {
      id: 'newer-active',
      sessionId: 's1',
      title: 'Keep this title',
      messageCount: 50,
      totalTokens: 110n,
      firstMessageAt: first,
      lastMessageAt: last,
      metadata: {
        custom: 'keep-me',
        'dsh-storage:archive-in-progress': true,
        'dsh-storage:token-baseline': 100,
      },
    };
    prisma.aiMessage.aggregate
      .mockResolvedValueOnce({ _count: { _all: 150 }, _min: first, _max: last })
      .mockResolvedValueOnce({ _count: { _all: 50 }, _min: first, _max: last })
      .mockResolvedValueOnce({ _count: { _all: 150 }, _min: first, _max: last });
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      metadata: {
        'dsh-storage:message-count-baseline': 1,
        'dsh-storage:archive-in-progress': true,
      },
      totalTokens: 100n,
    });
    const recovered = { id: 'history-1', totalTokens: 100n };
    prisma.aiChatHistory.create.mockResolvedValueOnce(recovered);
    prisma.aiChatHistory.findMany.mockResolvedValueOnce([]).mockResolvedValue([newerActive]);
    prisma.aiChatHistory.update.mockImplementation(async ({ where, data }: any) => {
      if (where.id === 'newer-active') {
        Object.assign(newerActive, data);
        return newerActive;
      }
      if (data.totalTokens?.increment) recovered.totalTokens += data.totalTokens.increment;
      else if (data.totalTokens !== undefined) recovered.totalTokens = data.totalTokens;
      return recovered;
    });
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([{ id: 'history-1', session_id: 's1' }]);
    prisma.aiMessage.findMany
      .mockResolvedValueOnce(Array.from({ length: 150 }, (_, i) => ({ id: `first-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 50 }, (_, i) => ({ id: `second-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 50 }, (_, i) => ({ id: `third-${i}` })));
    prisma.aiMessage.updateMany
      .mockResolvedValueOnce({ count: 100 })
      .mockRejectedValueOnce(new Error('second batch failed'))
      .mockResolvedValueOnce({ count: 50 });

    await expect(backend.archiveSession('s1')).rejects.toThrow('second batch failed');
    await expect(backend.archiveSession('s1')).resolves.toBe('history-1');
    expect(recovered.totalTokens).toBe(110n);
    const resumed = await backend.readSession('s1');
    expect(resumed).toMatchObject({
      title: 'Keep this title',
      messageCount: 0,
      totalTokens: 0,
      firstMessageAt: null,
      lastMessageAt: null,
    });
    expect(resumed?.metadata).toEqual({ custom: 'keep-me' });
    expect(prisma.aiChatHistory.update).toHaveBeenCalledWith({
      where: { id: 'newer-active' },
      data: {
        messageCount: 0,
        totalTokens: 0n,
        firstMessageAt: null,
        lastMessageAt: null,
        metadata: { custom: 'keep-me' },
      },
    });
  });

  it('adds restart-only token deltas to the interrupted history', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    const newerActive = {
      id: 'restart-active',
      sessionId: 's1',
      title: 'Restarted session',
      messageCount: 1,
      totalTokens: 10n,
      firstMessageAt: first,
      lastMessageAt: last,
      metadata: { 'dsh-storage:token-baseline': 0 },
    };
    prisma.aiMessage.aggregate
      .mockResolvedValueOnce({ _count: { _all: 150 }, _min: first, _max: last })
      .mockResolvedValueOnce({ _count: { _all: 50 }, _min: first, _max: last })
      .mockResolvedValueOnce({ _count: { _all: 150 }, _min: first, _max: last });
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      metadata: {
        'dsh-storage:message-count-baseline': 1,
        'dsh-storage:archive-in-progress': true,
      },
      totalTokens: 100n,
    });
    const recovered = { id: 'history-1', totalTokens: 100n };
    prisma.aiChatHistory.create.mockResolvedValueOnce(recovered);
    prisma.aiChatHistory.findMany.mockResolvedValueOnce([]).mockResolvedValue([newerActive]);
    prisma.aiChatHistory.update.mockImplementation(async ({ where, data }: any) => {
      if (where.id === 'restart-active') {
        Object.assign(newerActive, data);
        return newerActive;
      }
      if (data.totalTokens !== undefined) recovered.totalTokens = data.totalTokens;
      return recovered;
    });
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([{ id: 'history-1', session_id: 's1' }]);
    prisma.aiMessage.findMany
      .mockResolvedValueOnce(Array.from({ length: 150 }, (_, i) => ({ id: `first-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 50 }, (_, i) => ({ id: `second-${i}` })))
      .mockResolvedValueOnce(Array.from({ length: 50 }, (_, i) => ({ id: `third-${i}` })));
    prisma.aiMessage.updateMany
      .mockResolvedValueOnce({ count: 100 })
      .mockRejectedValueOnce(new Error('second batch failed'))
      .mockResolvedValueOnce({ count: 50 });

    await expect(backend.archiveSession('s1')).rejects.toThrow('second batch failed');
    await expect(backend.archiveSession('s1')).resolves.toBe('history-1');
    expect(recovered.totalTokens).toBe(110n);
    const resumed = await backend.readSession('s1');
    expect(resumed).toMatchObject({
      title: 'Restarted session',
      messageCount: 0,
      totalTokens: 0,
      firstMessageAt: null,
      lastMessageAt: null,
      metadata: {},
    });
  });

  it('creates a new history instead of merging into a completed archive', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    prisma.aiMessage.aggregate.mockResolvedValue({
      _count: { _all: 2 },
      _min: { createdAt: first },
      _max: { createdAt: last },
    });
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      metadata: { 'dsh-storage:archive-in-progress': true },
    });
    prisma.aiChatHistory.create.mockResolvedValue({ id: 'history-new' });
    prisma.aiMessage.findMany.mockResolvedValue([{ id: 'a1' }, { id: 'a2' }]);
    prisma.aiMessage.updateMany.mockResolvedValue({ count: 2 });

    await expect(backend.archiveSession('s1')).resolves.toBe('history-new');
    expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(1);
    expect(prisma.aiMessage.updateMany.mock.calls[0][0].data).toEqual({
      historyId: 'history-new',
    });
  });

  it('finalizes an interrupted archive after the active segment is already empty', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    prisma.aiMessage.aggregate
      .mockResolvedValueOnce({
        _count: { _all: 2 },
        _min: { createdAt: first },
        _max: { createdAt: last },
      })
      .mockResolvedValueOnce({
        _count: { _all: 2 },
        _min: { createdAt: first },
        _max: { createdAt: last },
      })
      .mockResolvedValueOnce({
        _count: { _all: 0 },
        _min: { createdAt: null },
        _max: { createdAt: null },
      })
      .mockResolvedValueOnce({
        _count: { _all: 2 },
        _min: { createdAt: first },
        _max: { createdAt: last },
      });
    prisma.aiChatHistory.findFirst.mockImplementation(({ where }: any) =>
      where.id === 'history-1'
        ? { id: 'history-1', metadata: { 'dsh-storage:archive-in-progress': true } }
        : { id: 'history-1', metadata: {} },
    );
    prisma.aiChatHistory.update
      .mockRejectedValueOnce(new Error('final update failed'))
      .mockResolvedValue({ id: 'history-1' });
    prisma.$queryRawUnsafe.mockResolvedValue([{ id: 'history-1', session_id: 's1' }]);
    prisma.aiMessage.findMany.mockResolvedValue([{ id: 'a1' }, { id: 'a2' }]);
    prisma.aiMessage.updateMany.mockResolvedValue({ count: 2 });

    await expect(backend.archiveSession('s1')).rejects.toThrow('final update failed');
    await expect(backend.archiveSession('s1')).resolves.toBe('history-1');
    expect(prisma.aiChatHistory.create).not.toHaveBeenCalled();
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledTimes(1);
    expect(prisma.aiChatHistory.update).toHaveBeenLastCalledWith({
      where: { id: 'history-1' },
      data: {
        messageCount: 2,
        totalTokens: 0n,
        firstMessageAt: first,
        lastMessageAt: last,
        metadata: { 'dsh-storage:archived-history': true },
      },
    });
  });

  it('rejects an archive if the active message set changes inside the transaction', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiMessage.aggregate.mockResolvedValue({
      _count: { _all: 1 },
      _min: { createdAt: new Date(1700000000000) },
      _max: { createdAt: new Date(1700000000000) },
    });
    prisma.aiChatHistory.findMany.mockResolvedValue([{ id: 'history-1' }]);
    prisma.aiChatHistory.update.mockResolvedValue({ id: 'history-1' });
    prisma.aiMessage.findMany.mockResolvedValue([{ id: 'm1' }]);
    prisma.aiMessage.updateMany.mockResolvedValue({ count: 0 });

    await expect(backend.archiveSession('s1')).rejects.toThrow('active messages changed');
  });

  it('keeps SQL Server archive recovery independent of the legacy OPENJSON requirement', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host;database=db;user=u;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    await expect(backend.archiveSession('s1')).resolves.toBeNull();
    expect(prisma.$queryRawUnsafe.mock.calls[1][0]).not.toContain('OPENJSON');
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([
        { id: 'h', session_id: 's1', metadata: '{"dsh-storage:archive-in-progress":"true"}' },
      ]);
    await expect(backend.archiveSession('s1')).rejects.toThrow(/invalid archive marker/);
    expect(prisma.aiChatHistory.update).not.toHaveBeenCalled();
  });

  it('serializes JSON columns as text on sqlserver (derived from provider)', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host:1433;database=dsh;user=sa;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];

    await backend.upsertMessage({
      ...messageRow,
      thoughts: 'thinking…',
      tokens: { inputTokens: 1, outputTokens: 2 },
      toolCalls: [{ callId: 'c1', result: null }],
    });

    const { data } = prisma.aiMessage.create.mock.calls[0][0];
    expect(data.thoughts).toBe('"thinking…"');
    expect(data.tokens).toBe('{"inputTokens":1,"outputTokens":2}');
    expect(data.toolCalls).toBe('[{"callId":"c1","result":null}]');
    expect(data.metadata).toBe(JSON.stringify({ id: 'm1', event: 'user/message' }));
    expect(data.content).toBe('hello');
  });

  it('reads a stored session row for resume seeding', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiChatHistory.findMany.mockResolvedValue([
      {
        sessionId: 's1',
        title: 'old',
        messageCount: 50,
        totalTokens: 1000n,
        firstMessageAt: new Date(1600000000000),
        lastMessageAt: new Date(1600000100000),
      },
    ]);

    const row = await backend.readSession('s1');

    expect(prisma.aiChatHistory.findMany).toHaveBeenCalledWith({
      where: { sessionId: 's1', deletedAt: null, messages: { none: {} } },
      orderBy: [{ lastMessageAt: 'desc' }, { id: 'desc' }],
      take: 50,
    });
    expect(row).toEqual({
      sessionId: 's1',
      title: 'old',
      messageCount: 50,
      totalTokens: 1000,
      firstMessageAt: new Date(1600000000000),
      lastMessageAt: new Date(1600000100000),
    });
  });

  it('returns null from readSession when no row exists', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiChatHistory.findMany.mockResolvedValue([]);
    await expect(backend.readSession('s1')).resolves.toBeNull();
  });

  it('stores the archive token baseline as a JSON-safe number on sqlserver', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host:1433;database=dsh;user=sa;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const first = new Date(1700000000000);
    const last = new Date(1700000001000);
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([{ cnt: 1, min_at: first, max_at: last }])
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([{ id: 'm1' }]);
    prisma.aiMessage.aggregate.mockResolvedValue({
      _count: { _all: 1 },
      _min: { createdAt: first },
      _max: { createdAt: last },
    });
    prisma.aiChatHistory.findMany
      .mockResolvedValueOnce([
        { id: 'history-1', sessionId: 's1', metadata: {}, totalTokens: 100n },
      ])
      .mockResolvedValueOnce([]);
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({ metadata: {} });
    prisma.aiMessage.updateMany.mockResolvedValue({ count: 1 });

    await expect(backend.archiveSession('s1')).resolves.toBe('history-1');
    const startUpdate = prisma.aiChatHistory.update.mock.calls[0][0];
    const metadata =
      typeof startUpdate.data.metadata === 'string'
        ? JSON.parse(startUpdate.data.metadata)
        : startUpdate.data.metadata;
    expect(metadata['dsh-storage:token-baseline']).toBe(100);
    expect(() => JSON.stringify(metadata)).not.toThrow();
  });

  it('serializes session metadata as text on sqlserver', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host:1433;database=dsh;user=sa;password=p',
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiChatHistory.findMany.mockResolvedValue([]);

    await backend.upsertSession({
      ...sessionRow,
      metadata: { usageByStep: { '0:0': { input: 100, output: 20 } } },
    });

    const call = prisma.aiChatHistory.create.mock.calls[0][0];
    expect(call.data.metadata).toBe(
      JSON.stringify({ usageByStep: { '0:0': { input: 100, output: 20 } } }),
    );
  });

  it('parses string-stored metadata back on readSession (sqlserver)', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.aiChatHistory.findMany.mockResolvedValue([
      {
        sessionId: 's1',
        title: null,
        messageCount: 5,
        totalTokens: 120n,
        firstMessageAt: null,
        lastMessageAt: null,
        metadata: JSON.stringify({ usageByStep: { '0:0': { input: 100, output: 20 } } }),
      },
    ]);

    const row = await backend.readSession('s1');
    expect(row?.metadata).toEqual({ usageByStep: { '0:0': { input: 100, output: 20 } } });
  });

  it('ignores archived histories whose linked messages were deleted across read, write, and archiveSession', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const archivedHistory = {
      id: 'history-pruned',
      sessionId: 's1',
      title: 'Archived segment',
      messageCount: 12,
      totalTokens: 500n,
      firstMessageAt: new Date(1600000000000),
      lastMessageAt: new Date(1600000100000),
      metadata: { 'dsh-storage:archived-history': true },
    };

    prisma.aiChatHistory.findMany.mockResolvedValue([archivedHistory]);

    // readSession must NOT treat the pruned archived history as the active rollup.
    await expect(backend.readSession('s1')).resolves.toBeNull();

    // upsertSession must create a fresh active rollup instead of overwriting the archived history.
    await backend.upsertSession(sessionRow);
    expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(1);
    expect(prisma.aiChatHistory.update).not.toHaveBeenCalled();
  });

  it('preserves lifetime counts and timestamps in archiveSession when earlier messages were pruned', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    const lifetimeFirst = new Date(1600000000000);
    const remainingFirst = new Date(1700000000000);
    const remainingLast = new Date(1700000001000);
    prisma.aiMessage.aggregate.mockResolvedValue({
      _count: { _all: 2 },
      _min: { createdAt: remainingFirst },
      _max: { createdAt: remainingLast },
    });
    const activeRollup = {
      id: 'active-1',
      messageCount: 10,
      totalTokens: 900n,
      firstMessageAt: lifetimeFirst,
      lastMessageAt: remainingLast,
      metadata: {},
    };
    prisma.aiChatHistory.findMany.mockResolvedValueOnce([activeRollup]).mockResolvedValueOnce([]);
    prisma.aiChatHistory.findFirst.mockResolvedValue(activeRollup);
    prisma.aiChatHistory.update.mockResolvedValue(activeRollup);
    prisma.aiMessage.findMany.mockResolvedValue([{ id: 'm9' }, { id: 'm10' }]);
    prisma.aiMessage.updateMany.mockResolvedValue({ count: 2 });

    await expect(backend.archiveSession('s1')).resolves.toBe('active-1');
    expect(prisma.aiChatHistory.update).toHaveBeenLastCalledWith({
      where: { id: 'active-1' },
      data: {
        messageCount: 10,
        totalTokens: 900n,
        firstMessageAt: lifetimeFirst,
        lastMessageAt: remainingLast,
        metadata: { 'dsh-storage:archived-history': true },
      },
    });
  });

  it('prunes only verified covered rows guarded by revision CAS, write-lock serialization, and SQL checkpoint durability', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];

    // 1. Revision mismatch or coveredSeq mismatch -> refuses pruning (only CAS winner can prune).
    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      revision: 2,
      status: 'committed',
      objectKey: 'k2',
      coveredSeq: 10,
      cleanupWatermark: 1,
    });
    await expect(
      backend.pruneArchivedMessages({
        scope: 'scope-a',
        sessionId: 's1',
        expectedRevision: 1,
        coveredSeq: 10,
        pruneActiveBeforeCheckpoint: { compactionId: 'cp1', seq: 6 },
        verifiedMessageEvents: [],
      }),
    ).resolves.toEqual({
      prunedCount: 0,
      cleanupWatermark: 1,
      skippedReason: 'revision-mismatch',
    });
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();

    // 1b. Caller passing coveredSeq > archiveRow.coveredSeq -> rejected by backend boundary.
    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      revision: 2,
      status: 'committed',
      objectKey: 'k2',
      coveredSeq: 10,
      cleanupWatermark: 1,
    });
    await expect(
      backend.pruneArchivedMessages({
        scope: 'scope-a',
        sessionId: 's1',
        expectedRevision: 2,
        coveredSeq: 20,
        verifiedMessageEvents: [],
      }),
    ).resolves.toEqual({
      prunedCount: 0,
      cleanupWatermark: 1,
      skippedReason: 'revision-mismatch',
    });

    // 1c. Missing verifiedMessageEvents -> fails closed with verification-required.
    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      revision: 2,
      status: 'committed',
      objectKey: 'k2',
      coveredSeq: 10,
      cleanupWatermark: 1,
    });
    await expect(
      backend.pruneArchivedMessages({
        scope: 'scope-a',
        sessionId: 's1',
        expectedRevision: 2,
        coveredSeq: 10,
        verifiedMessageEvents: undefined as any,
      }),
    ).resolves.toEqual({
      prunedCount: 0,
      cleanupWatermark: 1,
      skippedReason: 'verification-required',
    });

    // 2. Missing exact (compactionId, seq) SQL utility_compressor checkpoint -> refuses pruning active rows.
    prisma.dshSessionArchive.findUnique.mockResolvedValue({
      revision: 2,
      status: 'committed',
      objectKey: 'k2',
      coveredSeq: 10,
      cleanupWatermark: null,
    });
    prisma.aiMessage.findMany
      .mockResolvedValueOnce([
        // Newer checkpoint (seq 12) and mismatched id (cp-other at seq 6) must NOT satisfy (cp1, 6).
        { id: 'cp-newer', metadata: { id: 'cp-newer', seq: 12 } },
        { id: 'cp-other', metadata: { id: 'cp-other', seq: 6 } },
      ])
      .mockResolvedValueOnce([{ id: 'm1', historyId: null, type: 'user', metadata: { seq: 1 } }]);
    await expect(
      backend.pruneArchivedMessages({
        scope: 'scope-a',
        sessionId: 's1',
        expectedRevision: 2,
        coveredSeq: 10,
        pruneActiveBeforeCheckpoint: { compactionId: 'cp1', seq: 6 },
        verifiedMessageEvents: [{ id: 'm1', seq: 1 }],
      }),
    ).resolves.toEqual({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'checkpoint-missing',
    });
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();

    // 3. Verified exact checkpoint present -> two-pass validate + locked batch delete,
    //    stamping legacy history and preserving utility_compressor, newer writes, and unverified rows.
    const tModel = new Date(1700000005000);
    const scanPage = [
      { id: 'm-archived', historyId: 'hist-legacy', type: 'user', metadata: { seq: 1 } },
      {
        id: 'm-old-active',
        historyId: null,
        type: 'model',
        metadata: { seq: 2 },
        toolCalls: [{ id: 'call-1', name: 'read', result: { ok: true } }],
        updatedAt: tModel,
      },
      { id: 'm-unverified', historyId: null, type: 'user', metadata: {} },
      { id: 'cp1', historyId: null, type: 'utility_compressor', metadata: { id: 'cp1', seq: 6 } },
      {
        id: 'cp-old',
        historyId: 'hist-legacy',
        type: 'utility_compressor',
        metadata: { id: 'cp-old', seq: 0 },
      },
      { id: 'm-effective', historyId: null, type: 'user', metadata: { seq: 7 } },
      { id: 'm-newer', historyId: null, type: 'user', metadata: { seq: 12 } },
    ];
    prisma.aiMessage.findMany
      .mockResolvedValueOnce([{ id: 'cp1', metadata: { id: 'cp1', seq: 6 } }]) // checkpoint lookup
      .mockResolvedValueOnce(scanPage) // pass 1 validation
      .mockResolvedValueOnce(scanPage) // pass 2 streaming delete
      .mockResolvedValueOnce([scanPage[1]]); // in-tx fresh model re-verification
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      id: 'hist-legacy',
      sessionId: 's1',
      metadata: {},
    });
    prisma.aiMessage.deleteMany
      .mockResolvedValueOnce({ count: 1 })
      .mockResolvedValueOnce({ count: 2 });
    prisma.dshSessionArchive.updateMany
      .mockResolvedValueOnce({ count: 1 }) // batch row write lock
      .mockResolvedValueOnce({ count: 1 }); // final cleanupWatermark update

    const pruned = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 10,
      pruneActiveBeforeCheckpoint: { compactionId: 'cp1', seq: 6 },
      verifiedMessageEvents: [
        { id: 'm-archived', seq: 1 },
        { id: 'm-old-active', seq: 2 },
        { id: 'm-effective', seq: 7 },
        { id: 'm-newer', seq: 12 },
      ],
      verifiedToolResults: [{ callId: 'call-1', result: { ok: true } }],
      verifiedCompactionCheckpoints: [
        { compactionId: 'cp-old', seq: 0 },
        { compactionId: 'cp1', seq: 6 },
      ],
    });
    expect(pruned).toEqual({ prunedCount: 3, cleanupWatermark: 10 });
    expect(prisma.aiChatHistory.update).toHaveBeenCalledWith({
      where: { id: 'hist-legacy' },
      data: { metadata: { 'dsh-storage:archived-history': true } },
    });
    expect(prisma.aiMessage.deleteMany).toHaveBeenCalledWith({
      where: {
        historyId: null,
        deletedAt: null,
        OR: [{ id: 'm-old-active', updatedAt: tModel }],
      },
    });
    expect(prisma.aiMessage.deleteMany).toHaveBeenCalledWith({
      where: { id: { in: ['m-archived', 'cp-old'] }, historyId: 'hist-legacy', deletedAt: null },
    });

    // 4. In-progress archiveSession history -> skipped without stamping archived-history or advancing watermark.
    prisma.aiMessage.deleteMany.mockClear();
    prisma.aiChatHistory.update.mockClear();
    prisma.dshSessionArchive.updateMany.mockClear();
    prisma.dshSessionArchive.findUnique.mockResolvedValue({
      revision: 2,
      status: 'committed',
      objectKey: 'k2',
      coveredSeq: 10,
      cleanupWatermark: null,
    });
    const inProgressPage = [
      { id: 'm-in-progress', historyId: 'hist-in-progress', type: 'user', metadata: { seq: 1 } },
    ];
    prisma.aiMessage.findMany
      .mockResolvedValueOnce(inProgressPage) // pass 1
      .mockResolvedValueOnce(inProgressPage); // pass 2
    prisma.dshSessionArchive.updateMany.mockResolvedValueOnce({ count: 1 }); // batch lock
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      id: 'hist-in-progress',
      sessionId: 's1',
      metadata: { 'dsh-storage:archive-in-progress': true },
    });
    const skippedInProgress = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 10,
      verifiedMessageEvents: [{ id: 'm-in-progress', seq: 1 }],
    });
    expect(skippedInProgress).toEqual({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'archive-in-progress',
    });
    expect(prisma.aiChatHistory.update).not.toHaveBeenCalled();
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();
    // Only the batch write lock ran; watermark update did NOT run.
    expect(prisma.dshSessionArchive.updateMany).toHaveBeenCalledTimes(1);

    // Unlinked rows are still needed by an interrupted history, even without an active rollup.
    const activePage = [{ id: 'm1', historyId: null, type: 'user', metadata: { seq: 1 } }];
    prisma.aiMessage.findMany
      .mockResolvedValueOnce([{ id: 'cp1', metadata: { id: 'cp1', seq: 6 } }])
      .mockResolvedValueOnce(activePage)
      .mockResolvedValueOnce(activePage);
    prisma.dshSessionArchive.updateMany.mockResolvedValueOnce({ count: 1 });
    prisma.$queryRawUnsafe.mockResolvedValueOnce([{ id: 'hist-in-progress', session_id: 's1' }]);
    await expect(
      backend.pruneArchivedMessages({
        scope: 'scope-a',
        sessionId: 's1',
        expectedRevision: 2,
        coveredSeq: 10,
        pruneActiveBeforeCheckpoint: { compactionId: 'cp1', seq: 6 },
        verifiedMessageEvents: [{ id: 'm1', seq: 1 }],
      }),
    ).resolves.toEqual(skippedInProgress);
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();

    // 5. Divergent tail after worker loss -> fail closed with 0 deletions and unchanged watermark.
    prisma.dshSessionArchive.updateMany.mockClear();
    prisma.dshSessionArchive.findUnique.mockResolvedValue({
      revision: 2,
      status: 'committed',
      objectKey: 'k2',
      coveredSeq: 15,
      cleanupWatermark: null,
    });
    prisma.aiMessage.findMany
      .mockResolvedValueOnce([{ id: 'cp-15', metadata: { id: 'cp-15', seq: 15 } }])
      .mockResolvedValueOnce([
        { id: 'pk-a', historyId: null, type: 'user', metadata: { id: 'msg-A', seq: 11 } },
        { id: 'pk-b', historyId: null, type: 'user', metadata: { id: 'msg-B', seq: 11 } },
      ]);
    const divergent = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 15,
      pruneActiveBeforeCheckpoint: { compactionId: 'cp-15', seq: 15 },
      verifiedMessageEvents: [{ id: 'msg-B', seq: 11 }],
    });
    expect(divergent).toEqual({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'divergent-rows',
    });
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();
    expect(prisma.dshSessionArchive.updateMany).not.toHaveBeenCalled();

    // 6. Unverified tool result merged into model row -> fail closed with divergent-rows.
    prisma.aiMessage.findMany
      .mockResolvedValueOnce([{ id: 'cp-15', metadata: { id: 'cp-15', seq: 15 } }])
      .mockResolvedValueOnce([
        {
          id: 'pk-model',
          historyId: null,
          type: 'model',
          metadata: { id: 'msg-M', seq: 10 },
          toolCalls: [{ id: 'unarchived-call', name: 'exec', result: { out: 'secret' } }],
        },
      ]);
    const unverifiedTool = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 15,
      pruneActiveBeforeCheckpoint: { compactionId: 'cp-15', seq: 15 },
      verifiedMessageEvents: [{ id: 'msg-M', seq: 10 }],
      verifiedToolResults: [
        // Matching callId with a DIFFERENT result payload must fail closed!
        { callId: 'unarchived-call', result: { out: 'different-archived-output' } },
      ],
    });
    expect(unverifiedTool).toEqual({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'divergent-rows',
    });
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();

    // 6b. Malformed / non-array toolCalls on a model row -> fail closed with divergent-rows (0 deletions).
    prisma.aiMessage.findMany
      .mockResolvedValueOnce([{ id: 'cp-15', metadata: { id: 'cp-15', seq: 15 } }])
      .mockResolvedValueOnce([
        {
          id: 'pk-malformed-tc',
          historyId: null,
          type: 'model',
          metadata: { id: 'msg-M2', seq: 10 },
          toolCalls: { unexpected: 'object-shape' },
        },
      ]);
    const malformedTool = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 15,
      pruneActiveBeforeCheckpoint: { compactionId: 'cp-15', seq: 15 },
      verifiedMessageEvents: [{ id: 'msg-M2', seq: 10 }],
      verifiedToolResults: [],
    });
    expect(malformedTool).toEqual({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'divergent-rows',
    });
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();

    // 7. Unverified linked utility_compressor row -> fail closed with divergent-rows.
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      {
        id: 'pk-cp-unverified',
        historyId: 'hist-1',
        type: 'utility_compressor',
        metadata: { id: 'cp-ghost', seq: 5 },
      },
    ]);
    const unverifiedCp = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 15,
      verifiedMessageEvents: [],
      verifiedCompactionCheckpoints: [],
    });
    expect(unverifiedCp).toEqual({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'divergent-rows',
    });
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();

    // 8. Exclusive manifest write-lock returns count: 0 inside batch transaction -> aborts before deleteMany.
    const lockPage = [
      { id: 'm-lock', historyId: 'hist-1', type: 'user', metadata: { id: 'm-lock', seq: 3 } },
    ];
    prisma.aiMessage.findMany
      .mockResolvedValueOnce(lockPage) // pass 1
      .mockResolvedValueOnce(lockPage); // pass 2
    prisma.dshSessionArchive.updateMany.mockResolvedValueOnce({ count: 0 });
    prisma.dshSessionArchive.findUnique
      .mockResolvedValueOnce({
        revision: 2,
        status: 'committed',
        objectKey: 'k2',
        coveredSeq: 15,
        cleanupWatermark: null,
      })
      .mockResolvedValueOnce({ cleanupWatermark: 15 });
    const lockAborted = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 15,
      verifiedMessageEvents: [{ id: 'm-lock', seq: 3 }],
    });
    expect(lockAborted).toEqual({
      prunedCount: 0,
      cleanupWatermark: 15,
      skippedReason: 'revision-mismatch',
    });
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();

    // 9. Same-second tool/result merge into a model row between scan and batch tx (identical updatedAt) ->
    //    in-tx re-verification detects the unverified tool result and aborts before deleteMany.
    prisma.aiMessage.deleteMany.mockClear();
    prisma.dshSessionArchive.updateMany.mockClear();
    const sameSec = new Date(1700000010000);
    const cleanModelRow = {
      id: 'm-same-sec',
      historyId: 'hist-1',
      type: 'model',
      metadata: { id: 'm-same-sec', seq: 3 },
      toolCalls: [{ id: 'call-late', name: 'exec' }],
      updatedAt: sameSec,
    };
    const mutatedModelRow = {
      ...cleanModelRow,
      toolCalls: [{ id: 'call-late', name: 'exec', result: { out: 'unarchived' } }],
    };
    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      revision: 2,
      status: 'committed',
      objectKey: 'k2',
      coveredSeq: 15,
      cleanupWatermark: null,
    });
    prisma.aiMessage.findMany
      .mockResolvedValueOnce([cleanModelRow]) // pass 1
      .mockResolvedValueOnce([cleanModelRow]) // pass 2
      .mockResolvedValueOnce([mutatedModelRow]); // in-tx fresh re-check
    prisma.dshSessionArchive.updateMany.mockResolvedValueOnce({ count: 1 });
    const sameSecRes = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 15,
      verifiedMessageEvents: [{ id: 'm-same-sec', seq: 3 }],
      verifiedToolResults: [],
    });
    expect(sameSecRes).toEqual({
      prunedCount: 0,
      cleanupWatermark: null,
      skippedReason: 'divergent-rows',
    });
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();

    // 10. After archiveSession moves a compacted session's utility_compressor into historyId != null,
    //     no active pre-compaction rows exist -> prune advances cleanupWatermark instead of looping
    //     on checkpoint-missing.
    prisma.aiMessage.deleteMany.mockClear();
    prisma.dshSessionArchive.updateMany.mockClear();
    const rolledOverPage = [
      {
        id: 'm-rolled',
        historyId: 'hist-rolled',
        type: 'user',
        metadata: { id: 'm-rolled', seq: 1 },
      },
      {
        id: 'cp-rolled',
        historyId: 'hist-rolled',
        type: 'utility_compressor',
        metadata: { id: 'cp-rolled', seq: 4 },
      },
    ];
    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      revision: 2,
      status: 'committed',
      objectKey: 'k2',
      coveredSeq: 6,
      cleanupWatermark: null,
    });
    prisma.aiMessage.findMany
      .mockResolvedValueOnce([]) // no active utility_compressor left after rollover
      .mockResolvedValueOnce(rolledOverPage) // pass 1
      .mockResolvedValueOnce(rolledOverPage); // pass 2
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      id: 'hist-rolled',
      sessionId: 's1',
      metadata: { 'dsh-storage:archived-history': true },
    });
    prisma.aiMessage.deleteMany.mockResolvedValueOnce({ count: 2 });
    prisma.dshSessionArchive.updateMany
      .mockResolvedValueOnce({ count: 1 }) // batch lock
      .mockResolvedValueOnce({ count: 1 }); // watermark advance
    const rolledRes = await backend.pruneArchivedMessages({
      scope: 'scope-a',
      sessionId: 's1',
      expectedRevision: 2,
      coveredSeq: 6,
      pruneActiveBeforeCheckpoint: { compactionId: 'cp-rolled', seq: 4 },
      verifiedMessageEvents: [{ id: 'm-rolled', seq: 1 }],
      verifiedCompactionCheckpoints: [{ compactionId: 'cp-rolled', seq: 4 }],
    });
    expect(rolledRes).toEqual({ prunedCount: 2, cleanupWatermark: 6 });
  });

  it('paginates past >50 archived histories using cursor pagination even when IDs and timestamps sort oppositely', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];

    // 50 archived histories have newer lastMessageAt and lexicographically SMALLER ids ('a-00'..'a-49'),
    // while the older active rollup has a lexicographically LARGER id ('z-active').
    const page1 = Array.from({ length: 50 }, (_, i) => ({
      id: `a-${String(i).padStart(2, '0')}`,
      sessionId: 's-many',
      messageCount: 1,
      totalTokens: 1n,
      firstMessageAt: new Date(1700000000000 + i * 1000),
      lastMessageAt: new Date(1700000100000 - i * 1000),
      metadata: { 'dsh-storage:archived-history': true },
    }));
    const activeRow = {
      id: 'z-active',
      sessionId: 's-many',
      title: 'Still active',
      messageCount: 4,
      totalTokens: 42n,
      firstMessageAt: new Date(1600000000000),
      lastMessageAt: new Date(1600000001000),
      metadata: {},
    };
    prisma.aiChatHistory.findMany.mockResolvedValueOnce(page1).mockResolvedValueOnce([activeRow]);

    const found = await backend.readSession('s-many');
    expect(found).toMatchObject({ sessionId: 's-many', title: 'Still active', messageCount: 4 });
    expect(prisma.aiChatHistory.findMany).toHaveBeenNthCalledWith(2, {
      where: { sessionId: 's-many', deletedAt: null, messages: { none: {} } },
      orderBy: [{ lastMessageAt: 'desc' }, { id: 'desc' }],
      cursor: { id: 'a-49' },
      skip: 1,
      take: 50,
    });
  });

  it('caches the active rollup ID for O(1) subsequent writes and preserves post-baseline message count deltas on interrupted archives after pruning', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];

    // 1. O(1) active rollup ID caching: second upsertSession uses findFirst by stable PK, not findMany.
    prisma.aiChatHistory.findMany.mockResolvedValueOnce([]);
    prisma.aiChatHistory.create.mockResolvedValueOnce({ id: 'active-cached-1' });
    await backend.upsertSession(sessionRow);
    expect(prisma.aiChatHistory.findMany).toHaveBeenCalledTimes(1);

    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      id: 'active-cached-1',
      sessionId: 's1',
      metadata: {},
    });
    await backend.upsertSession({ ...sessionRow, messageCount: 4 });
    expect(prisma.aiChatHistory.findMany).toHaveBeenCalledTimes(1);
    expect(prisma.aiChatHistory.findFirst).toHaveBeenCalledWith({
      where: {
        id: 'active-cached-1',
        sessionId: 's1',
        deletedAt: null,
        messages: { none: {} },
      },
    });
    expect(prisma.aiChatHistory.update).toHaveBeenCalledWith({
      where: { id: 'active-cached-1' },
      data: expect.objectContaining({ messageCount: 4 }),
    });

    // 1b. Bounded activeRollupIds cache: evicts oldest entries once > 1024 sessions are cached.
    for (let i = 0; i < 1030; i++) {
      prisma.aiChatHistory.findMany.mockResolvedValueOnce([]);
      prisma.aiChatHistory.create.mockResolvedValueOnce({ id: `evict-h-${i}` });
      await backend.upsertSession({ ...sessionRow, sessionId: `evict-s-${i}` });
    }
    expect((backend as any).activeRollupIds.size).toBe(1024);
    expect((backend as any).activeRollupIds.has('s1')).toBe(false);
    expect((backend as any).activeRollupIds.has('evict-s-1029')).toBe(true);

    // 2. Interrupted archive after prior pruning: 100 lifetime messages, 10 surviving rows,
    //    interrupted mid-batch, restart projects 2 more messages into a fresh active rollup ->
    //    finalized history preserves 100 + 2 = 102 lifetime messages.
    const t0 = new Date(1600000000000);
    const tLast = new Date(1700000005000);
    const interruptedHistory = {
      id: 'hist-pruned-interrupted',
      messageCount: 100,
      totalTokens: 500n,
      firstMessageAt: t0,
      lastMessageAt: new Date(1700000000000),
      metadata: { 'dsh-storage:archive-in-progress': true },
    };
    const restartActive = {
      id: 'active-after-restart',
      sessionId: 's1',
      messageCount: 2,
      totalTokens: 30n,
      firstMessageAt: new Date(1700000004000),
      lastMessageAt: tLast,
      metadata: {
        'dsh-storage:token-baseline': 0,
        'dsh-storage:message-count-baseline': 0,
      },
    };
    prisma.aiMessage.aggregate
      .mockResolvedValueOnce({
        _count: { _all: 2 },
        _min: { createdAt: tLast },
        _max: { createdAt: tLast },
      })
      .mockResolvedValueOnce({
        _count: { _all: 12 },
        _min: { createdAt: new Date(1700000000000) },
        _max: { createdAt: tLast },
      });
    prisma.$queryRawUnsafe.mockResolvedValueOnce([{ id: interruptedHistory.id, session_id: 's1' }]);
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce(interruptedHistory);
    prisma.aiChatHistory.findMany.mockResolvedValueOnce([restartActive]);
    prisma.aiMessage.findMany.mockResolvedValueOnce([{ id: 'm11' }, { id: 'm12' }]);
    prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 2 });

    await expect(backend.archiveSession('s1')).resolves.toBe('hist-pruned-interrupted');
    expect(prisma.aiChatHistory.update).toHaveBeenCalledWith({
      where: { id: 'hist-pruned-interrupted' },
      data: expect.objectContaining({
        messageCount: 102,
        totalTokens: 530n,
        firstMessageAt: t0,
        lastMessageAt: tLast,
      }),
    });
  });

  it('disconnects on close', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    await backend.close();
    expect(prisma.$disconnect).toHaveBeenCalledTimes(1);
  });

  it('validates createDatabaseBackend options and accepts a host-managed adapter without loading driver peers', async () => {
    expect(() => createDatabaseBackend({ provider: 'oracle' as any, url })).toThrow(/unsupported/i);
    expect(() => createDatabaseBackend({ provider: 'sqlite', url: '   ' })).toThrow(/url/i);
    expect(() =>
      createDatabaseBackend({ provider: 'sqlite', url, adapter: {} as any } as any),
    ).toThrow(/not both/i);
    expect(() => createDatabaseBackend({ provider: 'sqlite', adapter: null as any })).toThrow(
      /adapter/i,
    );

    expect(() => createDatabaseBackend({ provider: 'postgresql', adapter: {} as any })).toThrow(
      /adapter/,
    );
    const hostAdapter = {
      provider: 'postgres',
      adapterName: 'host-pool-adapter',
      connect: async () => ({}),
    };
    expect(() => createDatabaseBackend({ provider: 'mysql', adapter: hostAdapter })).toThrow(
      /adapter/,
    );
    const created = createDatabaseBackend({ provider: 'postgresql', adapter: hostAdapter });
    await created.init?.();
    await created.init?.(); // idempotent

    expect(prismaMock.instances).toHaveLength(1);
    await prismaMock.instances[0].options.adapter.connect();
    expect(prismaMock.instances[0].options.adapter.provider).toBe('postgres');
    expect(prismaMock.instances[0].$connect).toHaveBeenCalledTimes(1);
    expect(adapterMocks.calls.pg).toHaveLength(0);
    await created.close?.();
    expect(prismaMock.instances[0].$disconnect).toHaveBeenCalledTimes(1);
  });

  it('coalesces concurrent init calls, disconnects orphan clients if closed mid-init, and allows re-init during close', async () => {
    let releaseConnect!: () => void;
    const connectGate = new Promise<void>((resolve) => {
      releaseConnect = resolve;
    });
    const origLoad = (DatabaseBackend.prototype as any).loadClient;
    try {
      class SlowClient extends prismaMock.PrismaClient {
        override $connect = vi.fn(async () => {
          await connectGate;
        });
      }
      vi.spyOn(DatabaseBackend.prototype as any, 'loadClient').mockResolvedValue(SlowClient);

      const b1 = createDatabaseBackend(baseConfig);
      const p1 = b1.init!();
      const p2 = b1.init!();
      releaseConnect();
      await Promise.all([p1, p2]);
      expect(prismaMock.instances).toHaveLength(1);
      await b1.close!();

      // Closing while $connect() is in flight must disconnect the client once connect settles,
      // and a new init() started after close() must not attach to the aborted attempt.
      let releaseSecond!: () => void;
      let secondConnectStarted!: () => void;
      const secondStarted = new Promise<void>((resolve) => {
        secondConnectStarted = resolve;
      });
      const secondGate = new Promise<void>((resolve) => {
        releaseSecond = resolve;
      });
      let connectCount = 0;
      class SlowClient2 extends prismaMock.PrismaClient {
        override $connect = vi.fn(async () => {
          connectCount += 1;
          if (connectCount === 1) {
            secondConnectStarted();
            await secondGate;
          }
        });
      }
      vi.spyOn(DatabaseBackend.prototype as any, 'loadClient').mockResolvedValue(SlowClient2);

      const b2 = createDatabaseBackend(baseConfig);
      const initInFlight = b2.init!();
      await secondStarted;
      const closePromise = b2.close!();
      const reinitPromise = b2.init!();
      releaseSecond();
      await expect(initInFlight).rejects.toThrow(/canceled by close/i);
      await Promise.all([closePromise, reinitPromise]);

      const abortedClient = prismaMock.instances[1];
      const freshClient = prismaMock.instances[2];
      expect(abortedClient.$disconnect).toHaveBeenCalledTimes(1);
      expect(freshClient.$connect).toHaveBeenCalledTimes(1);
      await expect(b2.readSession!('s1')).resolves.toBeNull();
      await b2.close!();
    } finally {
      vi.spyOn(DatabaseBackend.prototype as any, 'loadClient').mockImplementation(origLoad);
    }
  });

  it('isolates case-only sibling sessions on MySQL across reads, rollups, and archiveSession', async () => {
    backend = new DatabaseBackend({ provider: 'mysql', url: 'mysql://u:p@localhost/db' });
    await backend.init();
    const prisma = prismaMock.instances[0];

    // readMessages drops a case-only sibling row returned by a CI collation.
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      {
        id: createHash('sha256').update('message SessionA\0m1').digest('hex').slice(0, 36),
        sessionId: 'sessiona',
        historyId: null,
        type: 'user',
        content: 'wrong-case',
        metadata: { id: 'm1' },
        createdAt: new Date(1700000000000),
      },
    ]);
    await expect(backend.readMessages('SessionA', 'm1')).resolves.toEqual([]);

    // readSession skips case-only sibling active rollups.
    prisma.aiChatHistory.findMany.mockResolvedValueOnce([
      {
        id: 'hist-lower',
        sessionId: 'sessiona',
        title: 'lower',
        messageCount: 9,
        totalTokens: 90n,
        firstMessageAt: new Date(1700000000000),
        lastMessageAt: new Date(1700000001000),
        metadata: {},
      },
      {
        id: 'hist-upper',
        sessionId: 'SessionA',
        title: 'upper',
        messageCount: 2,
        totalTokens: 20n,
        firstMessageAt: new Date(1700000002000),
        lastMessageAt: new Date(1700000003000),
        metadata: {},
      },
    ]);
    const session = await backend.readSession('SessionA');
    expect(session).toMatchObject({ sessionId: 'SessionA', title: 'upper', messageCount: 2 });

    // archiveSession on MySQL pushes stats, recovery lookup, and candidate selection into
    // indexed exact-binary SQL queries so sibling rows never cross the driver boundary.
    const tA = new Date(1700000005000);
    prisma.$queryRawUnsafe
      // 1. activeMessageStats
      .mockResolvedValueOnce([{ cnt: 1n, min_at: tA, max_at: tA }])
      // 2. findInProgressHistoryId (no linked rows)
      .mockResolvedValueOnce([])
      // 3. batch attach candidates (only exact SessionA IDs returned by SQL)
      .mockResolvedValueOnce([{ id: 'row-upper-1' }]);
    prisma.aiChatHistory.findFirst
      .mockResolvedValueOnce({
        id: 'hist-upper',
        sessionId: 'SessionA',
        messageCount: 1,
        totalTokens: 20n,
        firstMessageAt: tA,
        lastMessageAt: tA,
        metadata: {},
      })
      .mockResolvedValueOnce({
        metadata: { 'dsh-storage:archive-in-progress': true },
        totalTokens: 20n,
        messageCount: 1,
        firstMessageAt: tA,
        lastMessageAt: tA,
      });
    prisma.aiChatHistory.findMany.mockResolvedValueOnce([]);
    prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 1 });
    prisma.aiMessage.aggregate.mockResolvedValueOnce({
      _count: { _all: 1 },
      _min: { createdAt: tA },
      _max: { createdAt: tA },
    });

    await expect(backend.archiveSession('SessionA')).resolves.toBe('hist-upper');
    expect(prisma.$queryRawUnsafe).toHaveBeenCalledTimes(3);
    const [statsSql, statsP1, statsP2] = prisma.$queryRawUnsafe.mock.calls[0];
    expect(statsSql).toContain('COUNT(*)');
    expect(statsSql).toContain('BINARY session_id = BINARY ?');
    expect([statsP1, statsP2]).toEqual(['SessionA', 'SessionA']);
    expect(prisma.$queryRawUnsafe.mock.calls[1][0]).toContain('LIMIT 1');
    expect(prisma.$queryRawUnsafe.mock.calls[2][0]).toContain('LIMIT 100');
    expect(prisma.$queryRawUnsafe.mock.calls[2][0]).not.toContain('ORDER BY');
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledWith({
      where: { id: { in: ['row-upper-1'] }, historyId: null, deletedAt: null },
      data: { historyId: 'hist-upper' },
    });
  });

  it.each(['mysql', 'sqlserver'] as const)(
    'keeps archiveSession O(1) on %s for an empty target with large sibling history and still runs recovery',
    async (provider) => {
      backend = new DatabaseBackend({
        provider,
        url:
          provider === 'sqlserver'
            ? 'sqlserver://host;database=db;user=u;password=p'
            : 'mysql://u:p@localhost/db',
      });
      await backend.init();
      const prisma = prismaMock.instances[0];

      // Empty target 'alice' with a large 'Alice' sibling: 1 stats SQL + 1 TOP 1/LIMIT 1 recovery SQL, 0 findMany.
      prisma.$queryRawUnsafe
        .mockResolvedValueOnce([{ cnt: 0, min_at: null, max_at: null }])
        .mockResolvedValueOnce([]);
      await expect(backend.archiveSession('alice')).resolves.toBeNull();
      expect(prisma.$queryRawUnsafe).toHaveBeenCalledTimes(2);
      expect(prisma.aiMessage.findMany).not.toHaveBeenCalled();

      const [statsSql] = prisma.$queryRawUnsafe.mock.calls[0];
      const [recoverySql] = prisma.$queryRawUnsafe.mock.calls[1];
      // Recovery must see both directions of a case-insensitive mislink.
      expect(recoverySql).toContain('h.session_id');
      expect(prisma.$queryRawUnsafe.mock.calls[1].slice(1)).toEqual(
        provider === 'mysql' ? ['alice', 'alice', 'alice', 'alice'] : ['alice', 'alice'],
      );
      expect(statsSql).toContain('COUNT(*)');
      expect(recoverySql).toContain(provider === 'sqlserver' ? 'TOP 1' : 'LIMIT 1');
      if (provider === 'sqlserver') {
        const expectedPred =
          'session_id = @P1 AND CAST(CAST(session_id AS NVARCHAR(MAX)) AS VARBINARY(MAX)) = CAST(CAST(@P2 AS NVARCHAR(MAX)) AS VARBINARY(MAX))';
        expect(statsSql).toContain(expectedPred);
        expect(recoverySql).toContain(expectedPred);
      } else {
        expect(statsSql).toContain('session_id = ? AND BINARY session_id = BINARY ?');
        expect(recoverySql).toContain('session_id = ? AND BINARY session_id = BINARY ?');
      }

      // Even when active count is 0, recovery MUST still run and finalize an interrupted history.
      prisma.$queryRawUnsafe.mockClear();
      const t0 = new Date(1700000000000);
      prisma.$queryRawUnsafe
        .mockResolvedValueOnce([{ cnt: 0, min_at: null, max_at: null }])
        .mockResolvedValueOnce([
          {
            id: 'hist-interrupted',
            session_id: 'alice',
            metadata: '{"dsh-storage:archive-in-progress":true}',
          },
        ]);
      prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
        metadata: { 'dsh-storage:archive-in-progress': true },
        totalTokens: 10n,
        messageCount: 1,
        firstMessageAt: t0,
        lastMessageAt: t0,
      });
      prisma.aiChatHistory.findMany.mockResolvedValueOnce([]);
      prisma.aiMessage.aggregate.mockResolvedValueOnce({
        _count: { _all: 1 },
        _min: { createdAt: t0 },
        _max: { createdAt: t0 },
      });
      await expect(backend.archiveSession('alice')).resolves.toBe('hist-interrupted');
      expect(prisma.$queryRawUnsafe).toHaveBeenCalledTimes(3);
      expect(prisma.$queryRawUnsafe.mock.calls[2][0]).toContain('NOT (session_id');
    },
  );

  it.each(['sqlite', 'sqlserver'] as const)(
    'preserves corrupt %s legacy metadata',
    async (provider) => {
      backend = new DatabaseBackend({
        provider,
        url:
          provider === 'sqlite'
            ? 'file::memory:'
            : 'sqlserver://host;database=db;user=u;password=p',
        legacyMessageIds: true,
      });
      await backend.init();
      const prisma = prismaMock.instances[0];
      prisma.$queryRawUnsafe.mockResolvedValueOnce([
        { id: messageRow.id, session_id: messageRow.sessionId, invalid_metadata: 1, meta_id: null },
      ]);
      await expect(backend.upsertMessage(messageRow)).rejects.toThrow(/invalid metadata/i);
      expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
      prisma.$queryRawUnsafe.mockResolvedValueOnce([
        { id: messageRow.id, session_id: 'other', invalid_metadata: 1, meta_id: null },
      ]);
      await backend.upsertMessage(messageRow);
      expect(prisma.aiMessage.create).toHaveBeenCalledTimes(1);
    },
  );

  it.each(['mysql', 'sqlserver'] as const)(
    'filters %s prune pages by exact session before loading payloads',
    async (provider) => {
      backend = new DatabaseBackend({
        provider,
        url:
          provider === 'mysql'
            ? 'mysql://u:p@localhost/db'
            : 'sqlserver://host;database=db;user=u;password=p',
      });
      await backend.init();
      const prisma = prismaMock.instances[0];
      prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
        sessionId: 'Alice',
        status: 'committed',
        objectKey: 'k',
        revision: 1,
        coveredSeq: 2,
      });
      prisma.dshSessionArchive.updateMany.mockResolvedValueOnce({ count: 1 });
      prisma.$queryRawUnsafe
        .mockResolvedValueOnce([{ id: 'a', sessionId: 'Alice', metadata: { seq: 3 } }])
        .mockResolvedValueOnce([]);
      await backend.pruneArchivedMessages({
        scope: 's',
        sessionId: 'Alice',
        expectedRevision: 1,
        coveredSeq: 2,
        verifiedMessageEvents: [],
        batchSize: 1,
      });
      expect(prisma.$queryRawUnsafe).toHaveBeenCalledTimes(2);
      const [sql, ...args] = prisma.$queryRawUnsafe.mock.calls[1];
      expect(sql).toMatch(/BINARY session_id|VARBINARY/);
      expect(sql).toContain('id >');
      expect(args).toEqual(['Alice', 'Alice', 'a']);
      expect(prisma.aiMessage.findMany).not.toHaveBeenCalled();
    },
  );

  it('retains the raw call when a SQL Server canonical copy has malformed tool calls', async () => {
    backend = new DatabaseBackend({
      provider: 'sqlserver',
      url: 'sqlserver://host;database=db;user=u;password=p',
      legacyMessageIds: true,
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const raw = {
      id: 'm',
      sessionId: 's',
      type: 'model',
      metadata: '{"id":"m"}',
      content: 'raw',
      toolCalls: '[{"id":"late"}]',
    };
    const hashed = {
      ...raw,
      id: createHash('sha256').update('message s\0m').digest('hex').slice(0, 36),
      content: 'canonical',
      toolCalls: '[bad',
    };
    const healthy = { ...hashed, toolCalls: '[{"id":"valid"}]' };
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      { ...raw, id: 'M'.padEnd(36), metadata: 'broken' },
      healthy,
    ]);
    await expect(backend.readMessages('s', 'm')).resolves.toMatchObject([{ content: 'canonical' }]);
    prisma.$queryRawUnsafe.mockResolvedValueOnce([{ id: raw.id, tool_calls: raw.toolCalls }]);
    prisma.aiMessage.findMany.mockResolvedValueOnce([raw]).mockResolvedValueOnce([hashed]);
    await expect(backend.readToolCallMessages('s', 'late')).resolves.toMatchObject([
      { content: 'raw', toolCalls: [{ id: 'late' }] },
    ]);
    prisma.aiMessage.findMany.mockResolvedValueOnce([hashed, raw]);
    await expect(backend.readMessages('s', 'm')).rejects.toThrow(SyntaxError);
    prisma.aiMessage.findMany.mockResolvedValueOnce([hashed, raw]);
    await expect(backend.readMessages('s', 'm', { toolCallId: 'late' })).resolves.toMatchObject([
      { content: 'raw', toolCalls: [{ id: 'late' }] },
    ]);
  });

  it('supports opt-in legacyMessageIds for reading and in-place updating without touching other sessions', async () => {
    backend = new DatabaseBackend({
      provider: 'mysql',
      url: 'mysql://u:p@localhost/db',
      legacyMessageIds: true,
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const hashedId = createHash('sha256')
      .update('message SessionA\0legacy-m1')
      .digest('hex')
      .slice(0, 36);

    // readMessages finds the legacy row when no hashed row exists, ignoring case-only sibling.
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      {
        id: 'legacy-m1',
        sessionId: 'sessiona',
        historyId: null,
        type: 'model',
        content: 'wrong-session',
        toolCalls: [{ id: 'call-x' }],
        metadata: { id: 'legacy-m1' },
        createdAt: new Date(1700000000000),
      },
      {
        id: 'legacy-m1',
        sessionId: 'SessionA',
        historyId: null,
        type: 'model',
        content: 'right-session',
        toolCalls: [{ id: 'call-1' }],
        metadata: { id: 'legacy-m1' },
        createdAt: new Date(1700000001000),
      },
    ]);
    const read = await backend.readMessages('SessionA', 'legacy-m1');
    expect(read).toHaveLength(1);
    expect(read[0].content).toBe('right-session');

    // writeMessage updates the legacy row in place with ownership guard using scalar meta_id (no full metadata reread).
    prisma.$queryRawUnsafe.mockResolvedValueOnce([
      { id: 'legacy-m1', session_id: 'SessionA', deleted_at: null, meta_id: 'legacy-m1' },
    ]);
    prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 1 });
    await backend.upsertMessage({
      ...messageRow,
      id: 'legacy-m1',
      sessionId: 'SessionA',
      type: 'model',
      toolCalls: [{ id: 'call-1', result: { ok: true } }],
    });
    expect(prisma.$queryRawUnsafe.mock.calls.at(-1)?.[0]).toMatch(
      /^SELECT id, session_id, deleted_at, CASE\b.*AS meta_id, .*AS invalid_metadata FROM ai_messages\b/i,
    );
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledWith({
      where: { id: 'legacy-m1', sessionId: 'SessionA', deletedAt: null },
      data: expect.objectContaining({
        toolCalls: [{ id: 'call-1', result: { ok: true } }],
      }),
    });
    expect(prisma.aiMessage.create).not.toHaveBeenCalled();

    // When the legacy PK belongs to another session (even case-only different), writeMessage
    // must NOT update it — it creates under the current session's hashed PK instead.
    prisma.aiMessage.updateMany.mockClear();
    prisma.$queryRawUnsafe.mockResolvedValueOnce([
      { id: 'legacy-m1', session_id: 'sessiona', deleted_at: null, meta_id: 'legacy-m1' },
    ]);
    await backend.upsertMessage({
      ...messageRow,
      id: 'legacy-m1',
      sessionId: 'SessionA',
    });
    expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
    expect(prisma.aiMessage.create).toHaveBeenCalledWith({
      select: { id: true },
      data: expect.objectContaining({ id: hashedId, sessionId: 'SessionA' }),
    });

    // Soft-deleted hashed row must NOT shadow an active legacy row for the same logical message.
    prisma.aiMessage.updateMany.mockClear();
    prisma.aiMessage.create.mockClear();
    prisma.$queryRawUnsafe.mockResolvedValueOnce([
      {
        id: hashedId,
        session_id: 'SessionA',
        deleted_at: new Date(1700000000000),
        meta_id: 'legacy-m1',
      },
      { id: 'legacy-m1', session_id: 'SessionA', deleted_at: null, meta_id: null },
    ]);
    prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 1 });
    await backend.upsertMessage({
      ...messageRow,
      id: 'legacy-m1',
      sessionId: 'SessionA',
      content: 'updated-active-legacy',
    });
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledWith({
      where: { id: 'legacy-m1', sessionId: 'SessionA', deletedAt: null },
      data: expect.objectContaining({ content: 'updated-active-legacy' }),
    });

    // Fail closed when the computed hashed PK is already occupied by a different session (direct and concurrent P2002).
    prisma.aiMessage.updateMany.mockClear();
    prisma.aiMessage.create.mockClear();
    const otherHashedId = createHash('sha256')
      .update('message A\0other')
      .digest('hex')
      .slice(0, 36);
    prisma.$queryRawUnsafe.mockResolvedValueOnce([
      { id: otherHashedId, session_id: 'B', deleted_at: null, meta_id: null },
    ]);
    await expect(
      backend.upsertMessage({ ...messageRow, id: 'other', sessionId: 'A', content: 'from-A' }),
    ).rejects.toThrow(/different session/i);
    expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
    expect(prisma.aiMessage.create).not.toHaveBeenCalled();

    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([
        { id: otherHashedId, session_id: 'B', deleted_at: null, meta_id: null },
      ]);
    prisma.aiMessage.create.mockRejectedValueOnce(
      Object.assign(new Error('dup'), { code: 'P2002' }),
    );
    await expect(
      backend.upsertMessage({ ...messageRow, id: 'other', sessionId: 'A', content: 'from-A' }),
    ).rejects.toThrow(/different session/i);
    expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();

    // A hashed row's physical PK used as a second logical message ID must NOT alias the original row.
    prisma.aiMessage.updateMany.mockClear();
    prisma.aiMessage.create.mockClear();
    const origPhysicalId = createHash('sha256')
      .update('message A\0original')
      .digest('hex')
      .slice(0, 36);
    const secondHashedId = createHash('sha256')
      .update(`message A\0${origPhysicalId}`)
      .digest('hex')
      .slice(0, 36);
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      {
        id: origPhysicalId,
        sessionId: 'A',
        historyId: null,
        type: 'user',
        content: 'original-content',
        metadata: { id: 'original' },
        createdAt: new Date(1700000000000),
      },
    ]);
    await expect(backend.readMessages('A', origPhysicalId)).resolves.toEqual([]);

    prisma.$queryRawUnsafe.mockResolvedValueOnce([
      {
        id: origPhysicalId,
        session_id: 'A',
        deleted_at: null,
        meta_id: 'original',
      },
    ]);
    await backend.upsertMessage({
      ...messageRow,
      id: origPhysicalId,
      sessionId: 'A',
      content: 'second-content',
    });
    expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
    expect(prisma.aiMessage.create).toHaveBeenCalledWith({
      select: { id: true },
      data: expect.objectContaining({
        id: secondHashedId,
        sessionId: 'A',
        content: 'second-content',
      }),
    });

    // Reverse-order collision: a raw row whose PK and metadata.id both equal H(C, 'logical')
    // must NOT be returned when reading 'logical' and must fail closed on write (direct and P2002).
    prisma.aiMessage.updateMany.mockClear();
    prisma.aiMessage.create.mockClear();
    const reverseHashedId = createHash('sha256')
      .update('message C\0logical')
      .digest('hex')
      .slice(0, 36);
    for (const rawId of [reverseHashedId, null, '']) {
      prisma.aiMessage.findMany.mockResolvedValueOnce([
        {
          id: reverseHashedId,
          sessionId: 'C',
          historyId: null,
          type: 'user',
          content: 'raw-named-after-hash',
          metadata: rawId === null ? null : { id: rawId },
          createdAt: new Date(1700000000000),
        },
      ]);
      await expect(backend.readMessages('C', 'logical')).resolves.toEqual([]);

      prisma.$queryRawUnsafe.mockResolvedValueOnce([
        {
          id: reverseHashedId,
          session_id: 'C',
          deleted_at: null,
          meta_id: rawId || null,
        },
      ]);
      await expect(
        backend.upsertMessage({
          ...messageRow,
          id: 'logical',
          sessionId: 'C',
          content: 'replacement',
        }),
      ).rejects.toThrow(/different logical message/i);
      expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();

      prisma.$queryRawUnsafe
        .mockResolvedValueOnce([])
        .mockResolvedValueOnce([
          { id: reverseHashedId, session_id: 'C', deleted_at: null, meta_id: rawId || null },
        ]);
      prisma.aiMessage.create.mockRejectedValueOnce(
        Object.assign(new Error('dup'), { code: 'P2002' }),
      );
      await expect(
        backend.upsertMessage({
          ...messageRow,
          id: 'logical',
          sessionId: 'C',
          content: 'replacement',
        }),
      ).rejects.toThrow(/different logical message/i);
      expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
    }
    // Empty metadata.id ('') decodes back to physical PK and round-trips without creating duplicates.
    prisma.aiMessage.updateMany.mockClear();
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      {
        id: 'raw-blank',
        sessionId: 'C',
        historyId: null,
        type: 'user',
        content: 'blank-meta',
        metadata: { id: '' },
        createdAt: new Date(1700000000000),
      },
    ]);
    const [decodedBlank] = await backend.readMessages('C', 'raw-blank');
    expect(decodedBlank.id).toBe('raw-blank');
    prisma.$queryRawUnsafe.mockResolvedValueOnce([
      { id: 'raw-blank', session_id: 'C', deleted_at: null, meta_id: null },
    ]);
    prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 1 });
    await backend.upsertMessage({ ...decodedBlank, content: 'updated-blank' });
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledWith({
      where: { id: 'raw-blank', sessionId: 'C', deletedAt: null },
      data: expect.objectContaining({
        content: 'updated-blank',
        metadata: expect.objectContaining({ id: 'raw-blank' }),
      }),
    });

    // CI-collation read asymmetry guard: readMessages('SessionA', 'LEGACY-M1') must NOT match 'legacy-m1'.
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      {
        id: 'legacy-m1',
        sessionId: 'SessionA',
        historyId: null,
        type: 'model',
        content: 'lowercase-id',
        metadata: { id: 'legacy-m1' },
        createdAt: new Date(1700000001000),
      },
    ]);
    await expect(backend.readMessages('SessionA', 'LEGACY-M1')).resolves.toEqual([]);

    // commitArchiveRevision and recordArchiveBlocked must never overwrite a case-only sibling archive row.
    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      id: 'arch-lower',
      scope: 'default',
      sessionId: 'sessiona',
    });
    await expect(
      backend.commitArchiveRevision({
        scope: 'default',
        sessionId: 'SessionA',
        expectedRevision: 0,
        destinationId: 'dest',
        objectKey: 'k',
        relativePath: 'r',
        sha256: 'a'.repeat(64),
        sizeBytes: 10,
        coveredSeq: 1,
        attachments: [],
        provenance: 'native',
      }),
    ).resolves.toEqual({ committed: false, reason: 'conflict' });
    expect(prisma.dshSessionArchive.updateMany).not.toHaveBeenCalled();

    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      id: 'arch-lower',
      scope: 'default',
      sessionId: 'sessiona',
    });
    await backend.recordArchiveBlocked('default', 'SessionA', 'blocked-reason');
    expect(prisma.dshSessionArchive.updateMany).not.toHaveBeenCalled();
  });

  it('handles CHAR(36) right-padded legacy IDs on PostgreSQL without duplicating rows', async () => {
    backend = new DatabaseBackend({
      provider: 'postgresql',
      url: 'postgresql://u:p@localhost/db',
      legacyMessageIds: true,
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    const paddedId = 'legacy-pg-1'.padEnd(36);

    prisma.$queryRawUnsafe.mockResolvedValueOnce([
      { id: paddedId, session_id: 's1', deleted_at: null, meta_id: 'legacy-pg-1' },
    ]);
    prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 1 });
    await backend.upsertMessage({
      ...messageRow,
      id: 'legacy-pg-1',
      sessionId: 's1',
      type: 'model',
      toolCalls: [{ id: 'c1', result: { ok: true } }],
    });
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledWith({
      where: { id: paddedId, sessionId: 's1', deletedAt: null },
      data: expect.objectContaining({
        toolCalls: [{ id: 'c1', result: { ok: true } }],
      }),
    });
    expect(prisma.aiMessage.create).not.toHaveBeenCalled();

    // A duplicate must leave the interactive transaction usable.
    prisma.$executeRawUnsafe.mockClear();
    prisma.aiMessage.updateMany.mockClear();
    const pgHashedId = createHash('sha256')
      .update('message s1\0pg-race-msg')
      .digest('hex')
      .slice(0, 36);
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([
        { id: pgHashedId, session_id: 's1', deleted_at: null, meta_id: 'pg-race-msg' },
      ]);
    prisma.aiMessage.createMany.mockResolvedValueOnce({ count: 0 });
    prisma.aiMessage.updateMany.mockResolvedValueOnce({ count: 1 });
    prisma.aiChatHistory.findMany.mockResolvedValueOnce([]);
    prisma.aiChatHistory.create.mockResolvedValueOnce({ id: 'hist-pg-1' });
    await backend.upsertEvent({ ...messageRow, id: 'pg-race-msg', sessionId: 's1' }, sessionRow);
    expect(prisma.aiMessage.createMany).toHaveBeenCalledWith({
      data: [expect.objectContaining({ id: pgHashedId })],
      skipDuplicates: true,
    });
    expect(prisma.$executeRawUnsafe).not.toHaveBeenCalled();
    expect(prisma.aiMessage.updateMany).toHaveBeenCalledWith({
      where: { id: pgHashedId, sessionId: 's1', deletedAt: null },
      data: expect.objectContaining({ content: 'hello' }),
    });
    expect(prisma.aiChatHistory.create).toHaveBeenCalledTimes(1);

    prisma.aiMessage.findMany.mockResolvedValueOnce([
      {
        id: paddedId,
        sessionId: 's1',
        historyId: null,
        type: 'model',
        content: 'padded-row',
        toolCalls: [{ id: 'c1', result: { ok: true } }],
        metadata: { id: 'legacy-pg-1' },
        createdAt: new Date(1700000000000),
      },
    ]);
    const read = await backend.readMessages('s1', 'legacy-pg-1');
    expect(read).toHaveLength(1);
    expect(read[0].content).toBe('padded-row');

    // Metadata-free padded legacy row decodes without trailing spaces so writeback remains readable.
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      {
        id: paddedId,
        sessionId: 's1',
        historyId: null,
        type: 'model',
        content: 'metadata-free-padded',
        metadata: null,
        createdAt: new Date(1700000000000),
      },
    ]);
    const [decodedNoMeta] = await backend.readMessages('s1', 'legacy-pg-1');
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      { id: paddedId, sessionId: 's1', metadata: { id: paddedId } },
    ]);
    await expect(backend.readMessages('s1', 'legacy-pg-1')).resolves.toEqual([]);
    prisma.aiMessage.findMany.mockResolvedValueOnce([
      { id: paddedId, sessionId: 's1', metadata: null },
    ]);
    await expect(backend.readMessages('s1', 'legacy-pg-1 ')).resolves.toEqual([]);
    expect(decodedNoMeta.id).toBe('legacy-pg-1');
  });

  it('verifies padded legacy message and checkpoint IDs before pruning', async () => {
    backend = new DatabaseBackend({
      provider: 'postgresql',
      url: 'postgresql://u:p@localhost/db',
      legacyMessageIds: true,
    });
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      sessionId: 's',
      status: 'committed',
      objectKey: 'key',
      revision: 1,
      coveredSeq: 2,
    });
    prisma.dshSessionArchive.updateMany.mockResolvedValue({ count: 1 });
    const page = [
      { id: 'msg'.padEnd(36), historyId: 'hist', type: 'user', metadata: { id: 123, seq: 1 } },
      { id: 'cp'.padEnd(36), historyId: 'hist', type: 'utility_compressor', metadata: { seq: 2 } },
    ];
    prisma.aiMessage.findMany.mockResolvedValue(page);
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      id: 'hist',
      sessionId: 's',
      metadata: {},
    });
    prisma.aiMessage.deleteMany.mockResolvedValueOnce({ count: 2 });
    const result = await backend.pruneArchivedMessages({
      scope: 'a',
      sessionId: 's',
      expectedRevision: 1,
      coveredSeq: 2,
      verifiedMessageEvents: [{ id: 'msg', seq: 1 }],
      verifiedCompactionCheckpoints: [{ compactionId: 'cp', seq: 2 }],
    });
    expect(result).toEqual({ prunedCount: 2, cleanupWatermark: 2 });
  });

  it('rolls back pruning when a message links to another session’s history', async () => {
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.dshSessionArchive.findUnique.mockResolvedValueOnce({
      sessionId: 'alice',
      status: 'committed',
      objectKey: 'key',
      revision: 1,
      coveredSeq: 1,
    });
    prisma.dshSessionArchive.updateMany.mockResolvedValue({ count: 1 });
    const page = [
      { id: 'msg', sessionId: 'alice', historyId: 'hist', type: 'user', metadata: { seq: 1 } },
    ];
    prisma.aiMessage.findMany.mockResolvedValue(page);
    prisma.aiChatHistory.findFirst.mockResolvedValueOnce({
      id: 'hist',
      sessionId: 'Alice',
      metadata: {},
    });
    const result = await backend.pruneArchivedMessages({
      scope: 's',
      sessionId: 'alice',
      expectedRevision: 1,
      coveredSeq: 1,
      verifiedMessageEvents: [{ id: 'msg', seq: 1 }],
    });
    expect(result).toMatchObject({ prunedCount: 0, skippedReason: 'divergent-rows' });
    expect(prisma.aiChatHistory.update).not.toHaveBeenCalled();
    expect(prisma.aiMessage.deleteMany).not.toHaveBeenCalled();
  });

  it('rejects an event with a different rollup owner before any writes', async () => {
    await backend.init();
    await expect(
      backend.upsertEvent(messageRow, {
        ...sessionRow,
        sessionId: messageRow.sessionId.toUpperCase(),
      }),
    ).rejects.toThrow(/different sessions/);
    expect(prismaMock.instances[0].$transaction).not.toHaveBeenCalled();
  });

  it('fails closed in archiveSession when an in-progress history belongs to a different session', async () => {
    backend = new DatabaseBackend({ provider: 'mysql', url: 'mysql://u:p@localhost/db' });
    await backend.init();
    const prisma = prismaMock.instances[0];
    prisma.$queryRawUnsafe
      .mockResolvedValueOnce([{ cnt: 1 }])
      .mockResolvedValueOnce([{ id: 'hist-alice-upper', session_id: 'Alice' }]);

    await expect(backend.archiveSession('alice')).rejects.toThrow(/different session/i);
    expect(prisma.aiMessage.updateMany).not.toHaveBeenCalled();
    expect(prisma.aiChatHistory.update).not.toHaveBeenCalled();
  });
});
