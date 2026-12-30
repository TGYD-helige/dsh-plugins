# @amaster.ai/dsh-storage

![dsh-storage preview](preview.png)

Session storage mirror for [DeepSeek Harness (dsh)](https://github.com/deepseek-ai/deepseek-harness): projects the `session/event` stream into MySQL/PostgreSQL/SQLite/SQL Server (`ai_messages` / `ai_chat_histories`, same tables as the source project) without replacing dsh's local persistence — local files stay authoritative, this is a mirror.

Use it when a dsh profile needs durable, queryable session data in an existing relational database while preserving the runtime's local session store as the source of truth.

## Native session recovery

The default mirror records child discovery entries in the parent’s `ai_chat_histories.metadata` under `dsh-storage:catalog`. Child rows retain `dsh-storage:parentSessionId` and the display fields of `dsh-storage:descriptor`. The descriptor omits agent options and cannot authorize continuation.

Hosts using DSH `0.2.2-rc.5+` (tested `0.4.0-rc.1`) can mount `@amaster.ai/dsh-storage/persistence` in place of `@deepseek-ai/dsh-session-persistence-jsonl` with the same root and compression settings. Install the matching DSH session persistence and JSONL peers. Keep the mirror enabled for SQL writes.

After authorizing a session, supply a reader that returns its validated header and contiguous events from sequence zero, or `undefined` for a missing record.

```ts
import { withSessionSource } from '@amaster.ai/dsh-storage/persistence';

const snapshot = await withSessionSource(id, loadFromDatabase, () =>
  ctx.sessionPersistence.stat(id),
);
```

A scoped `stat` or `open` checks local persistence first. A successful import is flushed to JSONL and survives restart. Listing stays local. The host selects the tenant database and verifies parent ownership before recovering a child. A message projection cannot reconstruct every original event or execution time.

With DSH `0.4.0-rc.1`, session search uses the underlying JSONL store's stable `persistenceId` and `drainFlushed()` notifications. The adapter delegates [deletion reservations](https://github.com/deepseek-ai/deepseek-harness/blob/dsh-v0.4.0-rc.1/docs/upgrade-guide/v0.3.0-rc.4/session-persistence-deletion-members/guide.md) and write locks to that same store. Deletion only removes local JSONL history. SQL rows and remote archives remain available. If a deletion must prevent recovery, the host must also stop supplying the deleted session through `withSessionSource` and its archive restore path.

## Install

```sh
dsh plugin --profile my-agent add @amaster.ai/dsh-storage
```

Runtime peers: `@prisma/client` (**Prisma 7**) plus the driver adapter for your database:

| Provider | Adapter peer |
| --- | --- |
| `mysql` | `@prisma/adapter-mariadb` |
| `postgresql` | `@prisma/adapter-pg` |
| `sqlite` | `@prisma/adapter-libsql` |
| `sqlserver` | `@prisma/adapter-mssql` |

The PrismaClient is pre-generated per provider and shipped in the package — **no `prisma generate` step** for consumers.

## Configuration

Disabled by default. Configure via the profile's `cordis.patch.yml`:

```yaml
- insert:
    - id: storage-mirror
      name: '@amaster.ai/dsh-storage'
      config:
        enabled: true
        database:
          enabled: true
          provider: mysql   # mysql | postgresql | sqlite | sqlserver
          url: mysql://user:pass@host:3306/agent
```

Create or upgrade the tables with the shipped schema variant:

```sh
npx prisma db push --schema node_modules/@amaster.ai/dsh-storage/prisma/schema.mysql.prisma --url "mysql://user:pass@host:3306/agent"
# schema.postgresql.prisma / schema.sqlite.prisma / schema.sqlserver.prisma work the same way
```

Only message, tool-result, assistant-attempt, turn-end, title, and successful compaction events enter the mirror queue; unrelated lifecycle records do not trigger database reads or retries. Failed initialization retries share a one-second delay across sessions. Valid queued events wait through that delay, and session flush/unload still drain their ordered work. Database operation failures continue to be logged and swallowed; local DSH persistence remains authoritative.

Adjacent queued tool results for the same assistant row are merged before writing, with at most 32 events per batch and no debounce timer. Different messages and intervening mirrored events preserve queue order. Session flush, archive, disposal, and plugin unload seal and drain earlier batches. Full result rows are not kept in a new persistent cache. This reduces repeated reads/writes; the queue can still grow when incoming data outpaces the database.

## Data model

- **`ai_messages`** — user and model rows, with `thoughts`, `tokens`, `tool_calls`, `agent_id`, `metadata` JSON columns and soft-delete. A `tool/result` updates the matching model row's `tool_calls` entry by call ID; it does not create a `type=tool` row. `agent_id` is `main` for top-level sessions and the child session id for subagent sessions.
- **`ai_chat_histories`** — per-session rollup (message count, total tokens, first/last message timestamps). Each request contributes its final reported usage once, including discarded attempts during a retry. Only committed replies create model rows. A subagent child session records its creator under the `dsh-storage:parentSessionId` metadata key.

The logical message id rides in `metadata.id`; message rows use a deterministic hash of `(session_id, message id)` as their primary key, so re-projected events upsert in place rather than duplicate — on every connector. Session rows are matched by `session_id` and keep their cuid primary keys. One deviation from the source project: no `user_id` column — tenancy rides on `session_id`.

For `user/message` rows, `content` remains the text projection, while `metadata.message` retains the original user message as received, including `source` and ordered content blocks. Image/file blocks keep whatever attachment reference, path, URL, or inline data the incoming message actually contains; this mirror does not fetch or rewrite attachments. Re-projection writes the same raw message into the existing row.

The `tool_calls` array retains dsh's tool-call blocks (`id`, `name`, `arguments`); the matching entry gains the structured `result` block and, on failure, an `error` identity. Live call IDs are cached, and restored calls can resolve their message ID from the model surface: both paths check the hashed key and any representable original key in one query. This preserves delivery to older active rows after upgrade without copying them. A call present in both rows uses the hashed row. A raw-only call uses the original row without another history scan. A tool result is rejected if its source was archived, deleted, or its calls changed before the write. Older calls are searched in keyset pages of at most 100 ID/tool-call candidates, matched in the plugin and discarded before fetching the next page. Tool-result lookup SQL does not search JSON, join tables, or nest SELECT statements. Duplicate results update the same active row and do not increment message counts. Existing historical `type=tool` rows are left intact.

**Resolver tool lookups.** When a message ID is known, the plugin first calls `readMessages` with `{ toolCallId }`. Older backends can still resolve a miss via `readToolCallMessages` for the same active model message, session and call. A confirmed archived call cannot be redirected. Set `authoritativeToolLookup: true` only when the first lookup is definitive, as in the built-in database backend.

**Direct backend writes.** For tool results, use `readToolCallMessages(sessionId, callId)` or `readMessages(sessionId, messageId, { toolCallId: callId })` when the message ID is known. Confirm the call is present, replace its result and pass the returned row or a shallow spread to `upsertMessage`. These lookups may omit thoughts and tokens. Only calls and changed attachment metadata are written. Keep the row in memory until writeback because serialization discards the source identity. For ordinary assistant replay, pass the original in-memory `readMessages` row (cloned or serialized snapshots are rejected) as the third argument to `upsertEvent` to detect concurrent tool results. Pass `null` if the lookup found no row, so a concurrent insert is preserved.

**Tool-result redelivery after SQL archival.** In both default and legacy ID modes, only an active model row can receive a result. Earlier versions could update an archived row by known message ID. When the cache or restored model identifies a message, only that message may receive the result. A call ID reused on another message cannot redirect it. Without a known message ID, lookup searches active calls. If no eligible match exists, the plugin logs `no matching model tool call for result` and leaves the SQL history unchanged. Native DSH persistence remains authoritative. Finish pending tool calls and flush the mirror before archiving if the SQL history must include their results.

When an assistant message contains dsh `reasoning` blocks, `thoughts` is an array of `{ content }` entries in block order. If the adapter supplies a matching signature in the message's `source.replayState.blocks`, that entry also carries `thoughtSignature`. The full model `source`, including opaque `replayState`, is preserved in row metadata for lossless provider replay. The backend's `readMessages()` also accepts older `{ description }` entries and JSON string thoughts, returning them as `{ content }`. `subject` and a per-thought timestamp are not invented when the upstream message does not supply them.

SQL Server note: Prisma's sqlserver connector has no `Json` type, so its variant maps the JSON columns to text — the backend serializes them on write automatically.

Mirroring is a no-throw seam: backend errors are logged with a `[dsh-storage]` prefix and never escape into the agent loop.

Successful native `compaction/end` events also write a `utility_compressor` message. Its
`content` is the source-compatible `Content[]` JSON array of the complete surviving
conversation: summary plus retained tail, with tool calls/results paired by ID. System
prompts are excluded. The surface is captured at the event, before asynchronous database
writes; failed/canceled compactions leave the previous snapshot intact. Snapshot rows do
not increment the visible message count. Adjacent messages with the same role merge their
ordered parts, since the legacy reader would otherwise skip the retained tail.

Consumers can resume from the latest active compression snapshot plus later message rows.
Snapshots and newly mirrored rows include `metadata.sessionCreatedAt` and `metadata.seq`
to distinguish resumed session generations and messages in the same database second.
Older snapshots without this metadata retain their creation-time boundary. The mirror
does not fetch attachments or invent usable paths/URLs from opaque attachment IDs.
Attachments, developer updates, extension blocks and non-object tool arguments are
preserved as labelled JSON data in text parts when legacy `Content[]` cannot represent
them natively. Such snapshots preserve reference information, not attachment bytes or a
complete native session/tool registry. Attachment bytes still need their existing durable
storage. An unchanged legacy reader remains timestamp-based; it must consume the sequence
metadata to distinguish later messages in the same database second.

## Dynamic database resolution

Multi-tenant hosts can route each authorized session to a different database without duplicating projection logic or maintaining a parallel SQL implementation. Provide the optional `dshStorageResolver` Cordis service before loading `@amaster.ai/dsh-storage`, and enable the plugin without a static `database.url`.

Use `createDatabaseBackend(options)` from `@amaster.ai/dsh-storage` to construct the built-in Prisma backend (reusing the pre-generated `PrismaClient` for `mysql`, `postgresql`, `sqlite`, or `sqlserver`). Pass either a connection `url` (optional driver peers are imported lazily) or a host-configured Prisma 7 driver `adapter` (`PrismaMariaDb`, `PrismaPg`, `PrismaLibSql`, `PrismaMssql`) to enforce connection pool budgets and custom TLS/pool settings across targets:

```ts
import {
  createDatabaseBackend,
  type DshStorageResolverService,
} from '@amaster.ai/dsh-storage';
import { PrismaPg } from '@prisma/adapter-pg';

// Host constructs and initializes the backend with its own pool budget.
const backend = createDatabaseBackend({
  provider: 'postgresql',
  adapter: new PrismaPg(hostPgPool), // or { provider: 'mysql', url }
});
await backend.init?.();

ctx.provide('dshStorageResolver', {
  async leaseBackend(scope) {
    const { backend, targetId, release } = await hostPool.lease(scope);
    return { backend, targetId, release };
  },
} satisfies DshStorageResolverService);
```

Before a live session (including a subagent child session) emits its first event, bind its opaque, stable scope via `ctx.get('dshStorage').bindSession(session, scope)` (or implement `resolveSessionScope(session)` on the resolver). Child sessions are never inferred from `parentSession` IDs alone because IDs may overlap across scopes; unresolved sessions fail closed.

- **Isolation**: pending queues, rollups, tool-call caches, and tool-result batches are keyed by `(scope, sessionId)`. Two scopes with overlapping session or tool IDs never share state. Database reads, rollup lookups, tool writebacks, and archival also enforce exact `session_id` identity even on case-insensitive MySQL or SQL Server collations. For dynamic routing, keep `targetId` stable across credential rotations and change it when switching databases. Both event writes and rollover invalidate cached rollups and tool ownership when the logical target changes.
- **Fail closed**: when `dshStorageResolver` is present, unresolved scopes or failed leases are logged and skipped — writes never fall back to a static default database.
- **Host-owned pools & credential rotation**: concurrent operations for the same scope coalesce onto one lease, and leases are released once pending work settles (`session/flush`, `session/disposed`, `archiveSession`, or unload). Authorization, tenant routing, credential lookup, `init()`, and `close()` belong exclusively to the host — the plugin never calls `init()` or `close()` on host-leased backends. When rotating credentials, initialize a new backend for new leases and keep the retired backend open until all in-flight leases call `release()`, then call `retiredBackend.close()` (and close any host-owned underlying pool).
- **Legacy IDs for ordinary message replay (opt-in)**: databases containing older rows keyed by their original message ID (instead of the hashed `(sessionId, messageId)` primary key) can pass `legacyMessageIds: true` to `createDatabaseBackend(...)` (or `database.legacyMessageIds: true` in fixed config) to replay ordinary messages in place. Tool results always support original IDs. On SQL Server, this opt-in mode uses `OPENJSON` and requires database compatibility level 130 or higher. With the default `false`, new inserts skip the ownership lookup. An injected SQL Server adapter reserves the key inside event transactions to support `abortTransactionOnError`. A duplicate key still requires matching session and logical message IDs before an update.
- **Explicit scope for non-session operations**: in dynamic mode, pass `{ scope, expectedTargetId }` to `archiveSession(sessionId, options)`. Missing scope or a mismatched logical `targetId` rejects without mutating the database.

**SQLite files.** Route writes to each file through a single backend and serialize writes in the host if sharing it across scopes. Drain the old writer before switching to another backend for the same file. Separate connections can contend on file locks and cause `SQLITE_BUSY` or transaction timeouts. The conflict handling below does not guarantee recovery from those failures.

SQL Server and PostgreSQL raw queries use the schema reported by the connected Prisma adapter. MySQL adapters using `foundRows: false` verify a zero-change replay against the full write predicate.

**Concurrent writes.** Keep one plugin instance responsible for the running session totals and title for a given scope and session. Independent workers can deliver tool results. Each database write can retry twice on the same active physical message when a replay and a sibling result both win the race. If assistant replay changes other metadata, the retry preserves the latest projection and adds only new attachment references, deduplicated by kind and attachment ID. A tool result can initialize a missing session rollup. It leaves an existing rollup unchanged because it contributes no usage or message count. Use `upsertSession` for explicit rollup changes. A stale batch gets at most two further group writes against the original snapshot. Each excludes all known conflicting calls. Persistent failures are logged and require recovery from the native log.

For an existing active assistant message, the backend checks the original snapshot against the same row inside a serializable transaction and merges any newly completed calls and attachments before writing the projection and rollup. An aborted replay transaction with Prisma error `P2034` gets one retry from the original snapshot. A changed owner or competing projection still fails. Assistant replay can remove pending calls but cannot drop, duplicate or change a completed call. A flush drains work but does not guarantee delivery.

### Before handing a database back to a hash-only writer

Stop all writers and pruning, drain outstanding leases and back up the database. Inventory original-ID model rows, including archived rows, by exact session and logical ID. A legacy key can look like a hash. Compare it with the computed key for that session and logical ID, using the stored string `metadata.id` or the original key if absent. Never infer ownership from key length alone.

**Check session identity before downgrade.** Older MySQL and SQL Server writers select archive candidates using the database collation. For example, archiving `Alice` can move live messages belonging to `alice`. Rekeying messages and applying the archive manifest scripts do not change these comparisons.

With writers stopped, verify the effective `session_id` collations of both `ai_messages` and `ai_chat_histories`. Check the union of stored IDs from both tables and IDs the host may resume or issue. Under **each** column's comparison rules, every group must contain exactly one byte-distinct ID. Include archived identities that can be restored. Check case, accents, padding and any other equivalences of the deployed collation. Require the host to enforce this invariant for future IDs too. If a collision exists or the host cannot enforce it, **keep the exact-identity writer**. Do not start the old writer even if all message-key checks pass.

On a freshly initialized backend returned by `createDatabaseBackend`, run `await backend.prepareMessageRollback(sessionId, messageId)` for each verified legacy message. This offline operation rekeys a lone original row in place. When both keys exist it fills missing results and attachments on the hashed row, soft-deleting the original for audit so old cold scans cannot select it. It rejects conflicting calls, history links and ownership. Resolve conflicts against the authoritative native log before retrying. Verify each result, attachment and history ID with a second default backend's `readMessages` before starting the older writer. A key change also requires updating any external references to that physical key. Keep the backup until rollback has been verified.

## Verified whole-file archival (optional)

Deployments that want whole-file native session backup and cold restoration can enable `archive` alongside SQL mirroring. Archival is disabled by default: existing SQL-only deployments require neither `@aws-sdk/client-s3` nor the optional `ai_session_archives` table.

- **Unified whole-file transport**: uses `putObject`, `getObject` (never byte ranges), and `headObject`. Either configure the built-in S3-compatible provider (`@aws-sdk/client-s3` is an optional peer imported dynamically only when initialized) or inject a host transport via `ctx.provide('dshArchiveTransport', transport)` / scoped `ctx.provide('dshArchiveResolver', resolver)`.
- **Verified publication**: flushes native persistence, migrates `migration-required` logs via native exclusive write open, verifies file stability and referenced native attachments (`AttachmentStore`, extracted from `user/message`, `assistant/message`, `tool/result`, and queued `agent/inbox/spliced` events), uploads to a unique candidate key, and commits atomically via scalar `revision` CAS in `ai_session_archives`.
- **Cold preparation & attachments**: call `prepareSession(sessionId, options)` before opening a writer (reuses valid local hits with zero downloads; restores committed archives atomically and re-verifies via DSH reopen; allows initial SQL reconstruction only when confirmed never archived and verified complete). Call `ensureLocalAttachment(sessionId, ref, options)` to verify authorization and restore missing native attachments on demand.
- **Retention**: SQL row pruning (`archive.retention.pruneArchivedMessages`) defaults to `false` and is rejected when `archive.enabled` is `false`. When explicitly enabled, only the scalar-revision CAS winner may prune covered rows in bounded batches after verifying object checksums, referenced attachments, and (for pre-compaction active rows) SQL persistence of the `utility_compressor` checkpoint. Latest effective context, newer writes, unverified rows without `metadata.seq`, child sessions, child catalogs, and lifetime rollup counts/timestamps are preserved. Cleanup progress is tracked via `cleanupWatermark` so interrupted pruning resumes safely without re-uploading. In dynamic `dshStorageResolver` mode with pruning enabled, leases must supply a stable `targetId` for cross-lease rollover syncs and retries; when `targetId` is omitted, rollover backup fails closed and surfaces the missing identity on `drainArchive()`.

### Case-sensitive whole-file archive keys

If you already use the previous archive table, stop archive writers and rename the table and its indexes to match the new Prisma schema before upgrading. Preserve the existing rows. Do not use `prisma db push` to perform the rename.

For new and existing MySQL or SQL Server installations, run the matching script after `prisma db push` before enabling whole-file backup. Repeat this step if a migration recreates the manifest columns. Prisma schemas do not specify their collation. With a case-insensitive key, the backend rejects a colliding publish to protect the existing manifest.

- **MySQL** — run [archive-key.mysql.sql](prisma/archive-key.mysql.sql) against the archive database. It keeps the shipped `utf8mb4` character set.
- **SQL Server** — run [archive-key.sqlserver.sql](prisma/archive-key.sqlserver.sql) as one batch in the archive database. For a custom schema, replace `dbo`. For code pages other than 1252, replace all occurrences of `Latin1_General_100_BIN2` with a matching `BIN2` collation. The script rejects code page changes.

MySQL and SQL Server can ignore trailing ASCII spaces when comparing these keys. Before upgrading, check existing scopes and session IDs for that suffix. Resolve any affected identities in the host and migrate their manifests and object references together before resuming. The backend rejects trailing spaces on either component before upload and on direct manifest writes. It never trims opaque IDs.

Schedule the upgrade while archive writers are stopped. The scripts rebuild indexes on `ai_session_archives` and preserve existing rows, revisions, and object keys. Verify that both `scope` and `session_id` use the selected binary collation before resuming. SQLite, PostgreSQL, and SQL-only mirrors need no extra step.

## Archive a session

When handling a session-clear request, call `await ctx.get('dshStorage').archiveSession(sessionId)` (or `archiveSession(sessionId, { scope, expectedTargetId })` in dynamic mode) after stopping the live turn. It waits for queued mirror writes, then transactionally assigns all current, non-deleted `ai_messages` rows (`history_id IS NULL`) to a non-deleted `ai_chat_histories` row. The returned history ID can be used to query those rows directly from the database; a second call with no active messages returns `null`. A database failure rejects this explicit operation instead of reporting a successful clear.

**Recovering mixed links from older versions.** If an interrupted SQL archive reports a different session, stop writers and pruning for both sessions and back up the affected history and message rows. The whole-file key migration does not repair these links.

1. In a transaction, lock the history by primary key and its linked messages. Verify the live history has the boolean `dsh-storage:archive-in-progress` marker. Compare each message's exact session ID to the history owner using bytes, since database equality can ignore case or spaces.
2. Use the pre-interruption backup or audit log to verify each foreign message's previous history. Restore only those links by message primary key and expected current history ID. Set `history_id` to NULL only for verified previously active messages. Roll back if ownership, prior state, or the affected row count is uncertain. Leave the marker and same-owner links intact.
3. Verify no foreign links remain, then commit. Retry `archiveSession` for the exact owner. Check that the owner's pending messages are archived and the other session's links match their prior state before restarting writers.

If prior assignments cannot be verified, keep the backup and isolate the entire interrupted history during the same maintenance window. Use a fresh backend and call `await backend.quarantineInterruptedArchive(sessionId, historyId, expectedLiveLinkCount, foreignMessageId)`. Supply the exact history owner and one verified foreign link. This explicitly soft-deletes the history and **all** its live linked messages in one transaction, including any valid links. The original IDs, content, marker and links remain available for forensic recovery. A mismatched owner, marker, witness or count aborts the operation. Verify the held rows and retry `archiveSession` for each affected session before resuming writers. Restore held data only after verifying ownership from source records. Never clear the deletion flags on a mixed archive.

Archived rollups stay queryable and are explicitly marked archived (`metadata['dsh-storage:archived-history'] = true`), so deleting or pruning the last linked message never turns an archived rollup back into the active one. The next projected event creates a fresh active rollup instead of overwriting an archived history, and lifetime counts and first/last message timestamps are preserved rather than recalculated from remaining rows alone. The caller owns stopping/replacing the dsh session surface and any A2A task state; this operation only archives the database mirror.

## Compatibility

Pinned dsh/cordis versions live in the [root compat matrix](../../README.md#compatibility). Event payloads ride pre-release dsh APIs — check the `TODO(verify)` markers in `src/` before upgrading dsh.

## License

MIT
