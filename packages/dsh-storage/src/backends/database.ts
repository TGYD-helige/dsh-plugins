/**
 * MySQL/PostgreSQL/SQLite/SQL Server backend via Prisma 7. The clients are
 * pre-generated at package build time (`pnpm generate`, see
 * scripts/prisma-generate.mjs) from the schema variants in prisma/ and
 * shipped compiled in lib/generated — consumers never run `prisma generate`.
 *
 * Prisma 7 requires a driver adapter per database; `@prisma/client` and the
 * adapter for your provider are optional peer dependencies (sqlite uses
 * `@prisma/adapter-libsql` — no native build scripts, unlike
 * `@prisma/adapter-better-sqlite3`). Table creation
 * (`prisma db push` / migrations) uses the shipped schema variant with the
 * connection URL in the user's prisma.config.ts.
 */

/* eslint-disable @typescript-eslint/no-explicit-any */

import { isDeepStrictEqual } from 'node:util';
import { canReplayAssistant, rebaseResults, replayAssistant } from '../message-results.js';
import type {
  CommitArchiveInput,
  MessageRow,
  PruneArchivedMessagesInput,
  SessionRow,
  StorageBackend,
} from '../types.js';
import { staleMessageCode, toolWrite } from '../types.js';
import { ArchivePruner } from './archive-pruner.js';
import { ArchiveRepository } from './archive-repository.js';
import {
  DatabaseRecords,
  matchesSessionId,
  messageKey,
  metadataOf,
  parseToolCalls,
  storedLogicalIdOf,
  toDate,
} from './database-records.js';
import { prepareMessageRollback, quarantineInterruptedArchive } from './maintenance.js';
import { SessionRepository, type SqlAccess } from './session-repository.js';

export type DatabaseProvider = 'mysql' | 'postgresql' | 'sqlite' | 'sqlserver';

const VALID_PROVIDERS = new Set<DatabaseProvider>(['mysql', 'postgresql', 'sqlite', 'sqlserver']);

export interface DatabaseBackendBaseOptions {
  provider: DatabaseProvider;
  /**
   * Opt-in compatibility for databases containing older rows keyed by original
   * message ID instead of the hashed `(sessionId, messageId)` primary key.
   * Defaults to `false`.
   */
  legacyMessageIds?: boolean;
}

export interface DatabaseBackendUrlOptions extends DatabaseBackendBaseOptions {
  /** Full connection URL, e.g. mysql://user:pass@host:3306/dbname, file:/data/dsh.db */
  url: string;
  adapter?: never;
}

export interface DatabaseBackendAdapterOptions extends DatabaseBackendBaseOptions {
  /**
   * Host-configured Prisma 7 driver adapter (e.g. `PrismaMariaDb`, `PrismaPg`,
   * `PrismaLibSql`, `PrismaMssql`). Preserves host connection pool budgets and
   * driver ownership while reusing dsh-storage's pre-generated PrismaClient.
   */
  adapter: {
    readonly provider: string;
    readonly adapterName: string;
    connect(): Promise<unknown>;
  };
  url?: never;
}

export type DatabaseBackendOptions = DatabaseBackendUrlOptions | DatabaseBackendAdapterOptions;

export type DatabaseBackendConfig = DatabaseBackendUrlOptions;

class StaleMessage extends Error {
  readonly code = staleMessageCode;
  conflicts?: Set<string>;
}

// Survives mergeToolResult's object spread without entering serialized message data.
const toolSource = Symbol('toolSource');
interface ToolSource {
  id: string;
  logicalId: string;
  sessionId: string;
  toolCalls: unknown;
  historyId: string | null;
  metadata: Record<string, unknown>;
  storedMetadata: unknown;
}
type ToolSourceRow = MessageRow & { [toolSource]?: ToolSource };

/**
 * Parse the prisma-style sqlserver URL
 * (sqlserver://host:1433;database=d;user=u;password=p;encrypt=true;trustServerCertificate=true)
 * into a node-mssql config object. Values are URL-decoded — credentials with
 * special characters arrive percent-encoded.
 */
export function mssqlConfig(url: string): Record<string, unknown> {
  const decode = (value: string) => {
    try {
      return decodeURIComponent(value);
    } catch {
      return value; // plain value with a raw '%' — pass through unchanged
    }
  };
  const [authority, ...pairs] = url.replace(/^sqlserver:\/\//, '').split(';');
  const [server, port] = authority.split(':');
  const params = Object.fromEntries(
    pairs
      .filter((pair) => pair.includes('='))
      .map((pair) => [pair.slice(0, pair.indexOf('=')), decode(pair.slice(pair.indexOf('=') + 1))]),
  );
  for (const key of ['database', 'user', 'password']) {
    // Redact everything from 'password=' on: this error surfaces in logs via
    // the no-throw seam, and a malformed URL must not leak any fragment.
    if (params[key] == null)
      throw new Error(
        `sqlserver url is missing '${key}': ${url.replace(/(password=).*$/i, '$1***')}`,
      );
  }
  return {
    server,
    ...(port ? { port: Number(port) } : {}),
    database: params.database,
    user: params.user,
    password: params.password,
    options: {
      encrypt: params.encrypt === 'true',
      trustServerCertificate: params.trustServerCertificate === 'true',
    },
  };
}

export async function createAdapter(config: DatabaseBackendConfig): Promise<unknown> {
  switch (config.provider) {
    case 'mysql': {
      // The mariadb driver accepts mariadb:// URIs; mysql:// is the same wire.
      const { PrismaMariaDb } = await import('@prisma/adapter-mariadb');
      return new PrismaMariaDb(config.url.replace(/^mysql:\/\//, 'mariadb://'));
    }
    case 'postgresql': {
      const { PrismaPg } = await import('@prisma/adapter-pg');
      return new PrismaPg({ connectionString: config.url });
    }
    case 'sqlite': {
      // adapter-libsql (not adapter-better-sqlite3): its native binding ships
      // as platform optionalDependencies with no install scripts, so it works
      // under pnpm's default build-script block (dsh profiles install that way).
      const { PrismaLibSql } = await import('@prisma/adapter-libsql');
      return new PrismaLibSql({ url: config.url });
    }
    case 'sqlserver': {
      const { PrismaMssql } = await import('@prisma/adapter-mssql');
      return new PrismaMssql(mssqlConfig(config.url));
    }
  }
}

export function createDatabaseBackend(
  options: DatabaseBackendOptions,
): StorageBackend &
  Pick<DatabaseBackend, 'prepareMessageRollback' | 'quarantineInterruptedArchive'> {
  if (!options || typeof options !== 'object') {
    throw new Error('dsh-storage: createDatabaseBackend requires an options object');
  }
  if (!VALID_PROVIDERS.has(options.provider)) {
    throw new Error(`dsh-storage: unsupported database provider '${String(options.provider)}'`);
  }
  const hasUrl = options.url !== undefined;
  const hasAdapter = options.adapter !== undefined;
  if (hasUrl && hasAdapter) {
    throw new Error('dsh-storage: specify either url or adapter, not both');
  }
  if (hasAdapter) {
    const adapter = options.adapter;
    const expected = options.provider === 'postgresql' ? 'postgres' : options.provider;
    if (
      !adapter ||
      typeof adapter.connect !== 'function' ||
      typeof adapter.adapterName !== 'string' ||
      adapter.provider !== expected
    )
      throw new Error(
        'dsh-storage: expected a Prisma driver adapter matching the database provider',
      );
  } else if (typeof options.url !== 'string' || options.url.trim().length === 0) {
    throw new Error('dsh-storage: database url must be a non-empty string when adapter is omitted');
  }
  return new DatabaseBackend(options);
}

export class DatabaseBackend implements StorageBackend {
  readonly name = 'database';
  readonly authoritativeToolLookup = true;
  private prisma: any = null;
  private schema = '';

  // Prisma qualifies delegate queries but passes raw SQL through unchanged.
  private schemaAwareAdapter(adapter: any, token: number) {
    const { provider } = this.config;
    if (!adapter.connect || (provider !== 'sqlserver' && provider !== 'postgresql')) return adapter;
    return {
      provider: adapter.provider,
      adapterName: adapter.adapterName,
      connect: async () => {
        const connection = await adapter.connect();
        const name = connection.getConnectionInfo?.().schemaName;
        if (token === this.closeToken) {
          this.schema = !name
            ? ''
            : provider === 'sqlserver'
              ? `[${name.replaceAll(']', ']]')}].`
              : `"${name.replaceAll('"', '""')}".`;
        }
        return connection;
      },
    };
  }
  private initPromise: Promise<void> | null = null;
  private closeToken = 0;
  /** Bounded LRU cache (`sessionId -> ai_chat_histories.id`) to keep event writes O(1). */
  private readonly activeRollupIds = new Map<string, string>();

  private readonly records: DatabaseRecords;

  private readonly sessions: SessionRepository;
  private readonly archives: ArchiveRepository;
  private readonly pruner: ArchivePruner;
  constructor(private config: DatabaseBackendOptions) {
    this.records = new DatabaseRecords(config);

    const db: SqlAccess = {
      provider: config.provider,
      records: this.records,
      client: () => this.client(),
      schema: () => this.schema,
      caseInsensitiveSessionCollation: this.caseInsensitiveSessionCollation,
      exactSessionSqlPredicate: () => this.exactSessionSqlPredicate(),
      createOwned: (client, table, args) => this.createOwned(client, table, args),
    };
    this.sessions = new SessionRepository(db, this.activeRollupIds);
    this.archives = new ArchiveRepository(db);
    this.pruner = new ArchivePruner(db, this.sessions, this.archives);
  }

  private get caseInsensitiveSessionCollation(): boolean {
    return this.config.provider === 'mysql' || this.config.provider === 'sqlserver';
  }

  /**
   * Prefer ownership scalars (`id`, `session_id`, `deleted_at`, and scalar `metadata.id`)
   * without transferring full `metadata` payloads (e.g. large replayState blobs).
   */
  private async readMessageOwnership(
    client: any,
    ids: readonly string[],
  ): Promise<
    Array<{
      id: string;
      sessionId: string;
      deletedAt: Date | null;
      metaId: string | null;
      invalidMetadata: boolean;
    }>
  > {
    const provider = this.config.provider;
    // SQL Server's JSON_VALUE coerces scalar IDs and drops long ones.
    // Default mode must work below compatibility level 130 (no OPENJSON).
    if (provider === 'sqlserver' && !this.config.legacyMessageIds) {
      const row = await client.aiMessage.findFirst({
        where: { id: ids[0] },
        select: { id: true, sessionId: true, deletedAt: true, metadata: true },
      });
      if (!row) return [];
      return [
        {
          id: row.id,
          sessionId: row.sessionId,
          deletedAt: row.deletedAt,
          metaId: storedLogicalIdOf(metadataOf(row.metadata)) ?? null,
          invalidMetadata: false,
        },
      ];
    }
    // Encoded JSON strings have no top-level id and cannot establish ownership.
    const [metaIdExpr, invalidMetadata] = {
      postgresql: [
        "CASE WHEN jsonb_typeof(metadata::jsonb->'id') = 'string' THEN metadata->>'id' ELSE NULL END",
        "jsonb_typeof(metadata::jsonb) = 'string'",
      ],
      mysql: [
        "CASE WHEN JSON_TYPE(JSON_EXTRACT(metadata, '$.id')) = 'STRING' THEN JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.id')) ELSE NULL END",
        "JSON_TYPE(metadata) = 'STRING'",
      ],
      sqlserver: [
        "(SELECT [value] FROM OPENJSON(CASE WHEN ISJSON(metadata) = 1 THEN metadata ELSE N'{}' END) WHERE [key] = N'id' AND [type] = 1)",
        'ISJSON(metadata) = 0',
      ],
      sqlite: [
        "CASE WHEN json_valid(metadata) AND json_type(metadata, '$.id') = 'text' THEN json_extract(metadata, '$.id') ELSE NULL END",
        "CASE WHEN metadata IS NULL THEN 0 WHEN json_valid(metadata) THEN json_type(metadata) = 'text' ELSE 1 END = 1",
      ],
    }[provider];
    const validity = `, CASE WHEN ${invalidMetadata} THEN 1 ELSE 0 END AS invalid_metadata`;
    const placeholders = ids
      .map((_, i) =>
        provider === 'postgresql' ? `$${i + 1}` : provider === 'sqlserver' ? `@P${i + 1}` : '?',
      )
      .join(', ');
    const sql = `SELECT id, session_id, deleted_at, ${metaIdExpr} AS meta_id${validity} FROM ${this.schema}ai_messages WHERE id IN (${placeholders})`;
    const rows = (await client.$queryRawUnsafe(sql, ...ids)) ?? [];
    return rows.map((row: any) => ({
      id: row.id as string,
      sessionId: row.session_id as string,
      deletedAt: toDate(row.deleted_at),
      invalidMetadata: Number(row.invalid_metadata) === 1,
      metaId: typeof row.meta_id === 'string' && row.meta_id.length > 0 ? row.meta_id : null,
    }));
  }

  private anyJsonNull: unknown;

  private get needsLockedToolRead(): boolean {
    return this.config.provider === 'sqlserver' || this.config.provider === 'sqlite';
  }

  private async updateOwnedMessage(
    client: any,
    physicalId: string,
    sessionId: string,
    data: Record<string, unknown>,
    tool?: ToolSource,
  ): Promise<void> {
    const stale = 'dsh-storage: tool result source changed or is no longer an active model message';
    const where: Record<string, unknown> = { id: physicalId, sessionId, deletedAt: null };
    if (tool) {
      where.historyId = tool.historyId;
      where.type = 'model';
      if (this.needsLockedToolRead) {
        // SQL Server text equality can ignore case. SQLite compares JSON as
        // text, including whitespace. Compare exact values inside the write
        // transaction, which is already serializable for SQLite.
        const checkMetadata = data.metadata !== undefined;
        const current =
          this.config.provider === 'sqlite'
            ? await client.aiMessage.findUnique({
                where: { id: physicalId },
                select: { id: true, sessionId: true, toolCalls: true, metadata: checkMetadata },
              })
            : (
                await client.$queryRawUnsafe(
                  `SELECT id, session_id AS sessionId, tool_calls AS toolCalls,
            CASE WHEN @P1 = 1 THEN metadata END AS metadata
            FROM ${this.schema}ai_messages WITH (UPDLOCK) WHERE id = CAST(@P2 AS CHAR(36))`,
                  checkMetadata ? 1 : 0,
                  physicalId,
                )
              )[0];
        if (
          !current ||
          !this.records.matchesPhysicalId(current.id, physicalId) ||
          current.sessionId !== sessionId ||
          !isDeepStrictEqual(current.toolCalls, tool.toolCalls) ||
          (checkMetadata && !isDeepStrictEqual(current.metadata, tool.storedMetadata))
        )
          throw new StaleMessage(stale);
      } else {
        where.toolCalls = { equals: tool.toolCalls ?? this.anyJsonNull };
        if (data.metadata !== undefined)
          where.metadata = { equals: tool.storedMetadata ?? this.anyJsonNull };
      }
    }
    const res = await client.aiMessage.updateMany({ where, data });
    // MariaDB foundRows=false reports changed rows. Recheck the full CAS
    // predicate, not just the primary key, on an unchanged replay.
    if (res?.count === 0 && this.config.provider === 'mysql') {
      const matched = await client.aiMessage.findFirst({
        where,
        select: { id: true, sessionId: true },
      });
      if (matched?.id === physicalId && matched.sessionId === sessionId) return;
    }
    if (res?.count !== 1) {
      if (tool) throw new StaleMessage(stale);
      throw new Error('dsh-storage: message primary key is owned by a different session');
    }
  }

  private client(): any {
    if (!this.prisma) throw new Error('dsh-storage database is not initialized');
    return this.prisma;
  }

  /** Load the pre-generated client for the configured provider (seam for tests). */
  protected async loadClient(): Promise<any> {
    const mod = await import(
      new URL(`../generated/${this.config.provider}/client.js`, import.meta.url).href
    );
    this.anyJsonNull = mod.Prisma.AnyNull;
    return mod.PrismaClient;
  }

  async init(): Promise<void> {
    if (this.prisma) return;
    if (this.initPromise) return this.initPromise;
    const token = this.closeToken;
    const ownsAdapter = this.config.adapter === undefined;
    const attempt = (async () => {
      const [PrismaClient, adapter] = await Promise.all([
        this.loadClient(),
        this.config.adapter === undefined
          ? createAdapter(this.config)
          : Promise.resolve(this.config.adapter),
      ]);
      if (this.closeToken !== token) {
        if (ownsAdapter) {
          await new PrismaClient({ adapter }).$disconnect?.().catch(() => {});
        }
        throw new Error('dsh-storage database initialization canceled by close');
      }
      const prisma = new PrismaClient({ adapter: this.schemaAwareAdapter(adapter, token) });
      try {
        await prisma.$connect();
      } catch (error) {
        await prisma.$disconnect?.().catch(() => {});
        throw error;
      }
      if (this.closeToken !== token) {
        await prisma.$disconnect?.().catch(() => {});
        throw new Error('dsh-storage database initialization canceled by close');
      }
      this.prisma = prisma;
    })();
    this.initPromise = attempt;
    try {
      await attempt;
    } finally {
      if (this.initPromise === attempt) {
        this.initPromise = null;
      }
    }
  }

  private toDbData(row: MessageRow): Record<string, unknown> {
    // SQL Server has no Prisma Json type: its variant uses text columns, so
    // JSON fields are serialized on write (derived from the provider — the
    // only valid combination, not a user knob).
    const { id: _ignored, ...restMetadata } = row.metadata ?? {};
    return {
      type: row.type,
      content: row.content,
      thoughts: this.records.jsonField(row.thoughts),
      model: row.model ?? undefined,
      tokens: this.records.jsonField(row.tokens),
      toolCalls: this.records.jsonField(row.toolCalls),
      agentId: row.agentId ?? undefined,
      metadata: this.records.jsonField({ id: row.id, ...restMetadata }),
      createdAt: row.createdAt,
    };
  }

  // A VARCHAR code page can silently substitute '?' for an unrepresentable key.
  private async createOwned(
    client: any,
    table: 'aiMessage' | 'aiChatHistory' | 'dshSessionArchive',
    args: { data: Record<string, unknown>; select?: { id: true } },
  ) {
    const { sessionId, scope } = args.data;
    if (
      this.config.provider !== 'sqlserver' ||
      !/[^\p{ASCII}]/u.test(String(sessionId) + String(scope ?? ''))
    )
      return client[table].create(args);
    const insert = async (tx: any) => {
      const row = await tx[table].create({
        data: args.data,
        select: { id: true, sessionId: true, ...(scope !== undefined ? { scope: true } : {}) },
      });
      if (row.sessionId !== sessionId || row.scope !== scope)
        throw new Error('dsh-storage: SQL Server cannot represent this session or scope exactly');
      return row;
    };
    return client === this.prisma ? client.$transaction(insert) : insert(client);
  }

  private async insertMessage(client: any, data: Record<string, unknown>): Promise<boolean> {
    // PostgreSQL rejects further commands in a transaction after a unique violation.
    if (this.config.provider === 'postgresql') {
      const result = await client.aiMessage.createMany({ data: [data], skipDuplicates: true });
      return result.count === 1;
    }
    // A host MSSQL adapter can enable XACT_ABORT. Reserve the key before
    // inserting so a duplicate cannot invalidate the surrounding transaction.
    if (this.config.provider === 'sqlserver' && this.config.adapter && client !== this.prisma) {
      const rows = await client.$queryRawUnsafe(
        `SELECT id FROM ${this.schema}ai_messages WITH (UPDLOCK, HOLDLOCK)
        WHERE id = CAST(@P1 AS CHAR(36))`,
        data.id,
      );
      if (rows.length) return false;
    }
    try {
      await this.createOwned(client, 'aiMessage', { data, select: { id: true } });
      return true;
    } catch (error: any) {
      if (error?.code !== 'P2002') throw error;
      return false;
    }
  }

  private async writeMessage(
    client: any,
    row: ToolSourceRow,
    previous?: ToolSourceRow | null,
  ): Promise<void> {
    let candidate = row;
    for (let attempt = 0; ; attempt++) {
      try {
        await this.writeSnapshot(client, candidate, previous);
        return;
      } catch (error) {
        const source = row[toolSource];
        if (attempt >= 2 || !(error instanceof StaleMessage) || !source || !row[toolWrite])
          throw error;
        // A replay and a sibling result may both win before this write.
        // Always rebase the original delta onto the same physical owner.
        const current = await client.aiMessage.findFirst({
          where: {
            id: source.id,
            sessionId: row.sessionId,
            historyId: null,
            deletedAt: null,
            type: 'model',
          },
          omit: { thoughts: true, tokens: true },
        });
        if (!current || current.id !== source.id || current.sessionId !== source.sessionId)
          throw error;
        const metadata = metadataOf(current.metadata);
        const logicalId = this.records.decodeLogicalId(storedLogicalIdOf(metadata), current.id);
        if (logicalId !== source.logicalId) throw error;
        const fresh = this.decodeMessage(current, metadata, logicalId, true);
        const retry = rebaseResults(parseToolCalls(source.toolCalls), source.metadata, row, fresh);
        if (!retry) throw error;
        if (retry instanceof Set) {
          error.conflicts = retry;
          throw error;
        }
        candidate = retry;
      }
    }
  }

  private async writeSnapshot(
    client: any,
    row: ToolSourceRow,
    previous?: ToolSourceRow | null,
  ): Promise<void> {
    const hashedId = messageKey(row.sessionId, row.id);
    const source = row[toolWrite] ? row[toolSource] : previous?.[toolSource];
    if (previous != null && !previous[toolSource])
      throw new Error('dsh-storage: original assistant snapshot required for replay');
    if (source && (source.logicalId !== row.id || source.sessionId !== row.sessionId))
      throw new Error('dsh-storage: source does not match message');
    if (row[toolWrite] && (!source || source.historyId != null || row.historyId != null))
      throw new Error('dsh-storage: tool result requires an active model message');
    const sourceId = source?.id;
    // Timestamp precision can be only one second. Compare the calls themselves
    // and leave unrelated fields untouched when applying a result.
    const data =
      source && row[toolWrite]
        ? {
            toolCalls: this.records.jsonField(row.toolCalls),
            ...(row.metadata?.attachments !== undefined &&
            !isDeepStrictEqual(row.metadata.attachments, source.metadata.attachments)
              ? {
                  metadata: this.records.jsonField({
                    ...source.metadata,
                    attachments: row.metadata.attachments,
                  }),
                }
              : {}),
          }
        : this.toDbData(row);
    if (sourceId !== undefined && !this.config.legacyMessageIds) {
      if (
        sourceId !== hashedId &&
        !(row[toolWrite] && this.records.matchesPhysicalId(sourceId, row.id))
      )
        throw new Error('dsh-storage: tool result source does not match message');
      return this.updateOwnedMessage(client, sourceId, row.sessionId, data, source);
    }
    if (row.historyId != null) {
      const history = await client.aiChatHistory.findFirst({
        where: { id: row.historyId },
        select: { id: true, sessionId: true, deletedAt: true },
      });
      if (
        !history ||
        history.deletedAt != null ||
        !this.records.matchesPhysicalId(history.id, row.historyId) ||
        history.sessionId !== row.sessionId
      ) {
        throw new Error('dsh-storage: message history is missing or owned by a different session');
      }
    }
    const create = { id: hashedId, sessionId: row.sessionId, historyId: row.historyId, ...data };
    // An observed miss is insert-only. A concurrent creator may already
    // have committed a result that this projection has never seen.
    const checkLegacy = this.records.canMatchLegacyId(row.id) && row.id !== hashedId;
    const staleReplay = 'dsh-storage: assistant source changed after lookup';
    if (previous === null && !source && !checkLegacy) {
      if (await this.insertMessage(client, create)) return;
      throw new Error(staleReplay);
    }
    // New default messages need no ownership lookup. On a duplicate, even a
    // hash may belong to an unrelated raw key from an older deployment.
    if (!this.config.legacyMessageIds && (await this.insertMessage(client, create))) return;
    const ids = sourceId !== undefined ? [sourceId] : checkLegacy ? [hashedId, row.id] : [hashedId];
    const existing = await this.readMessageOwnership(client, ids);
    const requireValidMetadata = (candidate: (typeof existing)[number]) => {
      if (candidate.invalidMetadata)
        throw new Error('dsh-storage: invalid metadata in stored message');
    };
    const findOwner = (rows: typeof existing) => {
      const owner = rows.find((candidate) =>
        this.records.matchesPhysicalId(candidate.id, hashedId),
      );
      if (owner && owner.sessionId !== row.sessionId) {
        throw new Error('dsh-storage: message primary key is owned by a different session');
      }
      if (owner) requireValidMetadata(owner);
      if (owner && owner.metaId !== row.id) {
        throw new Error('dsh-storage: message primary key belongs to a different logical message');
      }
      return owner;
    };
    let owner = findOwner(existing);
    if (checkLegacy && (!owner || owner.deletedAt != null)) {
      const legacy = existing.find(
        (candidate) =>
          candidate.sessionId === row.sessionId &&
          candidate.deletedAt == null &&
          this.records.matchesRawMessage(candidate.id, candidate.metaId, row.id),
      );
      if (legacy) {
        if (previous === null && !source) throw new Error(staleReplay);
        requireValidMetadata(legacy);
        await this.updateOwnedMessage(client, legacy.id, row.sessionId, data, source);
        return;
      }
    }
    if (sourceId !== undefined) {
      if (!owner || owner.deletedAt !== null)
        throw new Error('dsh-storage: tool result source no longer matches the message');
      await this.updateOwnedMessage(client, owner.id, row.sessionId, data, source);
      return;
    }
    if (!owner && this.config.legacyMessageIds) {
      if (await this.insertMessage(client, create)) return;
      owner = findOwner(await this.readMessageOwnership(client, [hashedId]));
    }
    if (previous === null) throw new Error(staleReplay);
    if (!owner) throw new Error('dsh-storage: cannot verify message primary key after conflict');
    await this.updateOwnedMessage(client, owner.id, row.sessionId, data);
  }

  async upsertMessage(row: MessageRow): Promise<void> {
    const client = this.client();
    if (this.needsLockedToolRead && row[toolWrite])
      return client.$transaction((tx: any) => this.writeMessage(tx, row));
    await this.writeMessage(client, row);
  }

  async readMessages(
    sessionId: string,
    messageId: string,
    lookup?: { toolCallId: string },
  ): Promise<MessageRow[]> {
    return this.readSnapshot(this.client(), sessionId, messageId, lookup);
  }

  private readSnapshot(
    client: any,
    sessionId: string,
    messageId: string,
    lookup?: { toolCallId: string },
  ) {
    const filter = lookup ? { historyId: null, type: 'model' } : {};
    const hashedId = messageKey(sessionId, messageId);
    const checkLegacy =
      this.records.canMatchLegacyId(messageId, Boolean(lookup)) && messageId !== hashedId;
    return this.readRows(
      {
        sessionId,
        deletedAt: null,
        ...filter,
        id: checkLegacy ? { in: [hashedId, messageId] } : hashedId,
      },
      {
        exactSessionId: sessionId,
        hashedId,
        expectedLogicalId: messageId,
        includeLegacyId: checkLegacy,
        toolCallId: lookup?.toolCallId,
        take: checkLegacy ? 2 : 1,
      },
      client,
    );
  }

  async readToolCallMessages(
    sessionId: string,
    callId: string,
    batchIds?: ReadonlySet<string>,
  ): Promise<MessageRow[]> {
    const prisma = this.client();
    const provider = this.config.provider;
    const sqlserver = provider === 'sqlserver';
    // SQL Server formats datetime2 with all seven fractional digits: a raw JS
    // Date would lose the 100ns precision needed by keyset pagination.
    const sortTime =
      provider === 'mysql'
        ? "DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s.%f')"
        : provider === 'postgresql'
          ? "to_char(created_at, 'YYYY-MM-DD HH24:MI:SS.US')"
          : sqlserver
            ? "FORMAT(created_at, 'yyyy-MM-ddTHH:mm:ss.fffffff')"
            : 'CAST(created_at AS TEXT)';
    let cursor: { id: string; time: string | Date | null } | undefined;
    let nullPhase = false;
    // After the first 100 IDs, only track overlaps with this bounded batch.
    const newer = new Set<string>();
    const maxNewer = 100;

    for (;;) {
      const params: Array<string | Date | null> =
        provider === 'postgresql' ? [sessionId] : [sessionId, sessionId];
      let before = '';
      if (provider === 'postgresql') {
        // PostgreSQL defaults to NULLS FIRST, which cannot be paginated with a
        // single mixed-time cursor. Walk non-NULL timestamps first, then IDs
        // of NULL rows, instead of relying on a NULLS LAST index definition.
        if (nullPhase) {
          before =
            cursor?.time === null ? 'AND created_at IS NULL AND id < ?' : 'AND created_at IS NULL';
          if (cursor) params.push(cursor.id);
        } else {
          before = 'AND created_at IS NOT NULL';
          if (cursor?.time) {
            before += ' AND (created_at < ? OR (created_at = ? AND id < ?))';
            params.push(cursor.time, cursor.time, cursor.id);
          }
        }
      } else if (cursor) {
        if (cursor.time === null) {
          before = 'AND created_at IS NULL AND id < ?';
          params.push(cursor.id);
        } else {
          before = 'AND (created_at < ? OR (created_at = ? AND id < ?) OR created_at IS NULL)';
          params.push(cursor.time, cursor.time, cursor.id);
        }
      }
      const orderBy =
        provider === 'postgresql' && nullPhase ? 'id DESC' : 'created_at DESC, id DESC';
      if (sqlserver || provider === 'postgresql') {
        let index = sqlserver ? 2 : 1;
        before = before.replaceAll('?', () => `${sqlserver ? '@P' : '$'}${++index}`);
      }
      const sql = `SELECT ${sqlserver ? 'TOP 100 ' : ''}id, ${sqlserver ? 'session_id, ' : ''}tool_calls, ${sortTime} AS sort_time
        FROM ${this.schema}ai_messages WHERE ${this.caseInsensitiveSessionCollation ? this.exactSessionSqlPredicate() : provider === 'postgresql' ? 'session_id = $1' : 'session_id = ?'}
        ${provider === 'sqlite' ? 'AND session_id COLLATE BINARY = ?' : ''}
        AND deleted_at IS NULL AND history_id IS NULL AND type = 'model' AND tool_calls IS NOT NULL
        ${before} ORDER BY ${orderBy} ${sqlserver ? '' : 'LIMIT 100'}`;
      const page = await prisma.$queryRawUnsafe(sql, ...params);
      for (const row of page) {
        if (sqlserver && row.session_id !== undefined && row.session_id !== sessionId) continue;
        const calls = parseToolCalls(row.tool_calls);
        if (calls?.some((call) => call?.id === callId)) {
          const matched = await this.readRows(
            {
              sessionId,
              deletedAt: null,
              historyId: null,
              type: 'model',
              id: row.id,
            },
            { exactSessionId: sessionId },
          );
          if (
            !Array.isArray(matched[0]?.toolCalls) ||
            !matched[0].toolCalls.some((call) => call?.id === callId)
          )
            continue;
          const scannedRow = matched[0];
          const logicalId = scannedRow.id;
          const hashedId = messageKey(sessionId, logicalId);
          if (row.id !== hashedId) {
            if (!this.records.matchesPhysicalId(row.id, logicalId)) continue;
            const [canonical] = await this.readRows(
              { sessionId, deletedAt: null, historyId: null, type: 'model', id: hashedId },
              { exactSessionId: sessionId, hashedId, expectedLogicalId: logicalId },
            );
            if (canonical) matched[0] = this.chooseToolOwner(canonical, matched[0], callId);
          }
          // A raw hit may redirect to an older canonical row. Calls absent
          // from the scanned row can belong to an intervening message.
          const scanned =
            matched[0] !== scannedRow
              ? new Set(calls.slice(0, maxNewer).map((call) => call?.id))
              : undefined;
          if ((newer.size || scanned) && Array.isArray(matched[0].toolCalls)) {
            const ambiguous = matched[0].toolCalls
              .map((call) => call?.id)
              .filter(
                (id) =>
                  id !== callId &&
                  ((newer.size >= maxNewer && !batchIds?.has(id)) ||
                    newer.has(id) ||
                    (scanned && !scanned.has(id))),
              );
            if (ambiguous.length)
              Object.assign(matched[0], {
                [toolWrite]: { ...matched[0][toolWrite], newer: new Set(ambiguous) },
              });
          }
          return matched;
        }
        for (const call of calls ?? []) {
          if (typeof call?.id === 'string' && (newer.size < maxNewer || batchIds?.has(call.id)))
            newer.add(call.id);
        }
      }
      if (page.length < 100) {
        if (provider === 'postgresql' && !nullPhase) {
          nullPhase = true;
          cursor = undefined;
          continue;
        }
        return [];
      }
      const last = page.at(-1);
      cursor = { id: last.id, time: last.sort_time };
    }
  }

  private chooseToolOwner(canonical: MessageRow, raw: MessageRow, callId: string): MessageRow {
    if (!Array.isArray(canonical.toolCalls)) return raw;
    if (canonical.toolCalls.some((call) => call?.id === callId)) return canonical;
    // Split a raw batch only when a later result belongs on the canonical row.
    return Object.assign(raw, {
      [toolWrite]: { separate: new Set(canonical.toolCalls.map((call) => call?.id)) },
    });
  }

  private async readRows(
    where: Record<string, unknown>,
    options?: {
      exactSessionId?: string;
      hashedId?: string;
      expectedLogicalId?: string;
      includeLegacyId?: boolean;
      toolCallId?: string;
      take?: number;
    },
    client = this.client(),
  ): Promise<MessageRow[]> {
    const toolLookup = where.type === 'model';
    const rows =
      (await client.aiMessage.findMany({
        where,
        ...(toolLookup ? { omit: { thoughts: true, tokens: true } } : {}),
        orderBy: { createdAt: 'asc' },
        take: options?.take ?? 1,
      })) ?? [];
    const { exactSessionId, hashedId, expectedLogicalId, includeLegacyId, toolCallId } =
      options ?? {};
    // A query returns at most two keys. Ordinary replay should never need to
    // parse a shadowed raw row, even if it predates the canonical copy.
    if (hashedId && rows.length === 2 && rows[1].id === hashedId) rows.reverse();
    let canonical: MessageRow | undefined;
    for (const row of rows) {
      if (exactSessionId !== undefined && !matchesSessionId(row.sessionId, exactSessionId))
        continue;
      const hashed = row.id === hashedId;
      if (
        hashedId &&
        !hashed &&
        (!includeLegacyId ||
          expectedLogicalId === undefined ||
          !this.records.matchesPhysicalId(row.id, expectedLogicalId))
      )
        continue;
      let metadata: Record<string, unknown>;
      try {
        metadata = metadataOf(row.metadata);
      } catch (error) {
        if (toolLookup && error instanceof SyntaxError) continue;
        throw error;
      }
      const stored = storedLogicalIdOf(metadata);
      const id = this.records.decodeLogicalId(stored, row.id);
      if (expectedLogicalId !== undefined && (hashed ? stored : id) !== expectedLogicalId) continue;
      const message = this.decodeMessage(row, metadata, id, toolLookup);
      if (
        toolCallId === undefined ||
        (hashed &&
          Array.isArray(message.toolCalls) &&
          message.toolCalls.some((call) => call?.id === toolCallId))
      )
        return [message];
      if (hashed) canonical = message;
      else return [canonical ? this.chooseToolOwner(canonical, message, toolCallId) : message];
    }
    return canonical ? [canonical] : [];
  }

  private decodeMessage(
    row: any,
    metadata: Record<string, unknown>,
    id: string,
    toolLookup: boolean,
  ): MessageRow {
    const json = (value: unknown) => (typeof value === 'string' ? JSON.parse(value) : value);
    const toolCalls = toolLookup ? parseToolCalls(row.toolCalls) : json(row.toolCalls);
    const storedThoughts = json(row.thoughts);
    const thoughts = Array.isArray(storedThoughts)
      ? storedThoughts.map((thought) => {
          if (
            thought &&
            typeof thought === 'object' &&
            !('content' in thought) &&
            'description' in thought
          ) {
            const { description, ...rest } = thought;
            return { ...rest, content: description };
          }
          return thought;
        })
      : typeof storedThoughts === 'string'
        ? [{ content: storedThoughts }]
        : storedThoughts;
    const message: ToolSourceRow = {
      ...(toolLookup ? { [toolWrite]: {} } : {}),
      id,
      sessionId: row.sessionId,
      historyId: row.historyId,
      type: row.type,
      content: row.content,
      thoughts,
      model: row.model,
      tokens: json(row.tokens),
      toolCalls,
      agentId: row.agentId,
      // Keep mutable attachment lists separate from the write guard.
      metadata: toolLookup
        ? {
            ...metadata,
            ...(Array.isArray(metadata.attachments)
              ? { attachments: metadata.attachments.slice() }
              : {}),
          }
        : metadata,
      createdAt: row.createdAt,
    };
    // Pin both warm and cold hits before a concurrent replay can change
    // which physical row wins the logical-ID lookup.
    if (message.type === 'model')
      message[toolSource] = {
        id: row.id,
        logicalId: id,
        historyId: row.historyId ?? null,
        sessionId: row.sessionId,
        // A caller can assign call.result in place. Keep the original call
        // objects separate from the mutable values exposed by the public API.
        toolCalls: Array.isArray(row.toolCalls)
          ? row.toolCalls.map((call: any) =>
              call && typeof call === 'object' ? { ...call } : call,
            )
          : row.toolCalls,
        metadata,
        storedMetadata: row.metadata,
      };
    return message;
  }

  readSession(sessionId: string) {
    return this.sessions.readSession(sessionId);
  }
  archiveSession(sessionId: string) {
    return this.sessions.archiveSession(sessionId);
  }
  readArchive(scope: string, sessionId: string) {
    return this.archives.readArchive(scope, sessionId);
  }
  commitArchiveRevision(input: CommitArchiveInput) {
    return this.archives.commitArchiveRevision(input);
  }
  recordArchiveBlocked(scope: string, sessionId: string, reason: string) {
    return this.archives.recordArchiveBlocked(scope, sessionId, reason);
  }
  pruneArchivedMessages(input: PruneArchivedMessagesInput) {
    return this.pruner.pruneArchivedMessages(input);
  }
  async upsertSession(row: SessionRow): Promise<void> {
    await this.sessions.writeSession(this.client(), row);
  }

  async upsertEvent(
    message: MessageRow | null,
    session: SessionRow,
    previous?: MessageRow | null,
  ): Promise<void> {
    if (message && message.sessionId !== session.sessionId)
      throw new Error('dsh-storage: message and rollup belong to different sessions');
    const replay = message && previous && !message[toolWrite];
    const commit = async (tx: any) => {
      if (replay) await this.writeReplay(tx, message, previous);
      else if (message) await this.writeMessage(tx, message, previous);
      await this.sessions.writeSession(tx, session, message?.[toolWrite] ? 'seed' : 'upsert');
    };
    const client = this.client();
    if (!replay) {
      await client.$transaction(
        commit,
        this.config.provider === 'mysql' ? { isolationLevel: 'ReadCommitted' } : undefined,
      );
      return;
    }
    // A writer may finish after the serializable read but before UPDATE.
    // Only retry an explicitly rolled-back transaction, never an ambiguous commit.
    const options = { isolationLevel: 'Serializable' };
    try {
      await client.$transaction(commit, options);
    } catch (error) {
      if (!error || typeof error !== 'object' || !('code' in error) || error.code !== 'P2034')
        throw error;
      await client.$transaction(commit, options);
    }
  }

  // Only an existing assistant replay needs a full projection comparison.
  // The serializable transaction keeps the verified row stable through the
  // update, including fields whose SQL equality is case insensitive.
  private async writeReplay(client: any, row: MessageRow, previous: ToolSourceRow) {
    const source = previous[toolSource];
    if (!source) throw new Error('dsh-storage: original assistant snapshot required for replay');
    if (source.logicalId !== row.id || source.sessionId !== row.sessionId || row.type !== 'model')
      throw new Error('dsh-storage: source does not match message');
    if (source.historyId != null)
      return this.writeSnapshot(client, replayAssistant(row, previous), previous);
    const [fresh]: ToolSourceRow[] = await this.readSnapshot(client, row.sessionId, row.id);
    if (
      !fresh ||
      fresh[toolSource]?.id !== source.id ||
      fresh.historyId != null ||
      !canReplayAssistant(previous, fresh)
    )
      throw new Error('dsh-storage: assistant source changed after lookup');
    await this.updateOwnedMessage(
      client,
      source.id,
      row.sessionId,
      this.toDbData(replayAssistant(row, fresh)),
    );
  }

  /**
   * Indexed equality plus an exact binary residual predicate for case-insensitive
   * collations (MySQL and SQL Server). Always takes `[sessionId, sessionId]` as its
   * first two bind parameters.
   *
   * On SQL Server, `session_id` is VARCHAR(100) while the MSSQL driver binds JS
   * strings as NVARCHAR, so both operands are normalized to NVARCHAR(MAX) before
   * casting to VARBINARY(MAX) to compare identical UTF-16LE bytes without truncation.
   */
  private exactSessionSqlPredicate(): string {
    return this.config.provider === 'mysql'
      ? 'session_id = ? AND BINARY session_id = BINARY ?'
      : 'session_id = @P1 AND CAST(CAST(session_id AS NVARCHAR(MAX)) AS VARBINARY(MAX)) = CAST(CAST(@P2 AS NVARCHAR(MAX)) AS VARBINARY(MAX))';
  }

  async quarantineInterruptedArchive(
    sessionId: string,
    historyId: string,
    expectedCount: number,
    foreignMessageId: string,
  ) {
    await quarantineInterruptedArchive(
      this.client(),
      this.records,
      sessionId,
      historyId,
      expectedCount,
      foreignMessageId,
    );
    this.activeRollupIds.delete(sessionId);
  }

  prepareMessageRollback(sessionId: string, messageId: string) {
    return prepareMessageRollback(this.client(), this.records, sessionId, messageId);
  }

  async close(): Promise<void> {
    this.closeToken++;
    this.activeRollupIds.clear();
    const inFlight = this.initPromise;
    this.initPromise = null;
    const prisma = this.prisma;
    this.prisma = null;
    if (inFlight) {
      await inFlight.catch(() => {});
    }
    await prisma?.$disconnect?.();
  }
}
