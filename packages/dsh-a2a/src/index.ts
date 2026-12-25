/**
 * dsh-a2a — exposes DeepSeek Harness agents over the A2A protocol.
 *
 * Plugin shape mirrors dsh's own ACP bridge (packages/acp/acp in the dsh
 * repo): the plugin owns the agents it creates, serves a protocol endpoint
 * for the process lifetime, and disposes everything on unload.
 *
 * Security note: dsh ships no authn/authz. This plugin binds 127.0.0.1 by
 * default; put a real authentication layer in front before exposing it
 * beyond loopback.
 *
 * @module dsh-a2a
 */

import { type Message, TaskState } from '@a2a-js/sdk';
import { type ExtendedAgentCardProvider, ServerCallContext } from '@a2a-js/sdk/server';
import type { Context } from '@deepseek-ai/cordis';
// Augmentation-only imports: pull ctx.agents and the session Events
// declarations into the compilation (listeners are contextually typed).
import type { Agent } from '@deepseek-ai/dsh-agent';
import type { TurnEndReason } from '@deepseek-ai/dsh-session';
import type {} from '@deepseek-ai/dsh-user-approval/types';
import Schema from '@deepseek-ai/schemastery';
import type { Router } from 'express';
import { A2aBridge } from './bridge.js';
import { DshAgentExecutor } from './executor.js';
import { INBOX_EXTENSION, NativeInbox } from './inbox.js';
import { type CardSkill, startA2aServer } from './server.js';
import { FilesystemTaskStore } from './stores/filesystem.js';
import { GcsTaskStore } from './stores/gcs.js';
import { RedisTaskStore } from './stores/redis.js';
import {
  listShells,
  type ManagedTaskStore,
  MemoryTaskStore,
  SanitizedTaskStore,
  taskScopeKey,
} from './task-store.js';

export type { ExtendedAgentCardProvider } from '@a2a-js/sdk/server';
export type { A2aApproval, A2aApprovalCodec, A2aApprovalReply } from './approval.js';
export { defaultApprovalCodec } from './approval.js';
export type { A2aFileMaterializer } from './content.js';
export type {
  A2aAdmissionCoordinator,
  A2aAdmissionRequest,
  A2aAdmissionReservation,
  A2aInbox,
  A2aInboxEvent,
  InboxPageOptions,
  InboxSnapshot,
} from './inbox.js';
export { INBOX_EXTENSION } from './inbox.js';
export type { InboxChange } from './inbox-changes.js';
export type { SubagentToolSource } from './translator.js';
export { listShells, type ManagedTaskStore, taskScopeKey };

/** Event emitted when one A2A user message enters the dsh inbox. */
export const A2A_MESSAGE_ADMITTED_EVENT = 'a2a/message-admitted' as const;

export interface A2aTurnContext {
  agent: Agent;
  contextId: string;
  taskId: string;
  a2aMessage: Message;
  dshMessageId: string;
  requestHeaders: unknown;
  signal: AbortSignal;
}

export interface A2aWorkingTaskMessageContext {
  agent: Agent;
  contextId: string;
  taskId: string;
  a2aMessage: Message;
  requestHeaders: unknown;
  signal: AbortSignal;
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    a2aTasks: A2aTasks;
  }
  interface Events {
    /** Awaited for a message targeting a running task, before waiting for its prior execution. */
    'a2a/working-task-message'(detail: A2aWorkingTaskMessageContext): void;
    /** Awaited before inbox insertion; failure rejects the A2A request. */
    'a2a/before-followup'(detail: A2aTurnContext): void;
    /** Await host-owned continuation work before closing this task. */
    'a2a/task-settlement'(
      detail: {
        agent: Agent;
        contextId: string;
        taskId: string;
        reason: TurnEndReason;
        signal: AbortSignal;
      },
      next: () => void | Promise<void>,
    ): Promise<void> | void;
    /** Link a protocol message to the dsh inbox message created for its turn. */
    'a2a/message-admitted'(detail: {
      contextId: string;
      taskId: string;
      a2aMessageId: string;
      dshMessageId: string;
      requestHeaders: unknown;
    }): void;
  }
}

export const name = 'dsh-a2a';

/** The bridge creates and owns agents through the registry service. */
export const inject = ['agents'];

const cardSkill: Schema<CardSkill> = Schema.object({
  id: Schema.string().required(),
  name: Schema.string().required(),
  description: Schema.string().default(''),
  tags: Schema.array(Schema.string()).default([]),
  examples: Schema.array(Schema.string()).default([]),
});

export const Config = Schema.object({
  inbox: Schema.object({
    enabled: Schema.boolean().default(false),
    notifications: Schema.boolean()
      .default(false)
      .description(
        'Publish checkpointed inbox invalidations to same-process host observers; SSE subscriptions also activate their own feed.',
      ),
    shutdown: Schema.union([Schema.const('cancel'), Schema.const('retain-pending')]).default(
      'cancel',
    ),
  }).description('Use the official DSH inbox for queued turns and steering.'),
  enabled: Schema.boolean().default(false),
  host: Schema.string().default('127.0.0.1'),
  port: Schema.natural().default(41241),
  basePath: Schema.string().default('/a2a'),
  rest: Schema.boolean().default(false),
  grpc: Schema.object({
    enabled: Schema.boolean().default(false),
    port: Schema.natural().max(65535).default(41242),
    publicUrl: Schema.string().default(''),
  }),
  pushNotifications: Schema.boolean()
    .default(false)
    .description('Enable standard A2A task webhook configuration and delivery through the SDK.'),
  heartbeat: Schema.object({
    enabled: Schema.boolean().default(false),
    intervalMs: Schema.natural().min(1).max(2_147_483_647).default(15_000),
  }),
  streamUpdateIntervalMs: Schema.natural()
    .max(2_147_483_647)
    .default(0)
    .description(
      'Maximum wait in milliseconds to combine consecutive text or reasoning deltas. Other events flush pending text; 0 publishes every delta.',
    ),
  /** Working directory for agents spawned by A2A tasks. Must be absolute. */
  cwd: Schema.string().default(process.cwd()),
  /**
   * Root directory for fallback or opted-in local file parts (date-layered
   * below it). Empty = <OS temp>/dsh-a2a-uploads.
   */
  uploadsDir: Schema.string().default(''),
  urlDownloads: Schema.object({
    allowPrivate: Schema.boolean()
      .default(false)
      .description('allow every private/loopback URL host in a trusted intranet'),
    allowedHosts: Schema.array(Schema.string()).default([]),
  }).description('URL downloads; private hosts require allowPrivate or an allowedHosts entry.'),
  subagentTools: Schema.object({
    enabled: Schema.boolean().default(false),
  }),
  agent: Schema.object({
    provider: Schema.string().default(''),
    model: Schema.string().default(''),
    /**
     * Agent preset to mount per task (empty = the deployment default when the
     * profile composes a preset roster). The web profile keeps tools inside
     * presets — without one the agent sees an empty tool catalog.
     */
    preset: Schema.string().default(''),
  }),
  card: Schema.object({
    name: Schema.string().default('dsh-a2a-agent'),
    description: Schema.string().default('DeepSeek Harness agent over A2A'),
    version: Schema.string().default('0.1.0'),
    publicUrl: Schema.string().default(''),
    /** Advertised A2A skills, so registries and routers can discover what the agent does. */
    skills: Schema.array(cardSkill).default([]),
  }),
  /**
   * A2A task snapshots, including protocol history. dsh-storage separately
   * owns the full conversation log. 'memory' loses tasks on restart.
   */
  taskStore: Schema.union([
    Schema.const('memory'),
    Schema.const('filesystem'),
    Schema.const('redis'),
    Schema.const('gcs'),
  ]).default('memory'),
  filesystem: Schema.object({ root: Schema.string().default('') }),
  redis: Schema.object({
    url: Schema.string().role('secret').default('redis://127.0.0.1:6379'),
    keyPrefix: Schema.string().default('a2a'),
    ttlSeconds: Schema.natural().default(86400),
  }),
  gcs: Schema.object({
    bucket: Schema.string().default(''),
    prefix: Schema.string().default('tasks'),
    keyFilename: Schema.string().default(''),
  }),
});

export interface A2aPluginConfig {
  inbox?: { enabled: boolean; notifications?: boolean; shutdown?: 'cancel' | 'retain-pending' };
  enabled: boolean;
  host: string;
  port: number;
  basePath: string;
  rest?: boolean;
  grpc?: { enabled: boolean; port: number; publicUrl?: string };
  heartbeat?: { enabled: boolean; intervalMs: number };
  streamUpdateIntervalMs?: number;
  pushNotifications?: boolean;
  cwd: string;
  uploadsDir: string;
  urlDownloads?: { allowPrivate?: boolean; allowedHosts: string[] };
  subagentTools: { enabled: boolean };
  agent: { provider: string; model: string; preset: string };
  card: {
    name: string;
    description: string;
    version: string;
    publicUrl: string;
    skills?: CardSkill[];
  };
  taskStore: 'memory' | 'filesystem' | 'redis' | 'gcs';
  filesystem?: { root: string };
  redis: { url: string; keyPrefix: string; ttlSeconds: number };
  gcs: { bucket: string; prefix: string; keyFilename: string };
}

/** Same-process task lookup and context cleanup. */
export interface A2aTasks {
  getContextId(taskId: string, tenant?: string): Promise<string | undefined>;
  clearContext(contextId: string, tenant?: string): Promise<string[]>;
}

export function apply(ctx: Context, config: A2aPluginConfig) {
  return startPlugin(ctx, config);
}

/** Register the plugin's routes on a fresh, host-owned router without listening. */
export function mount(ctx: Context, config: A2aPluginConfig, router: Router) {
  return startPlugin(ctx, config, router);
}

function startPlugin(
  ctx: Context,
  config: A2aPluginConfig,
  router?: Router,
): Promise<{ port: number; grpcPort?: number }> | undefined {
  if (!config.enabled) return;
  if (router && !config.card.publicUrl)
    throw new Error('[dsh-a2a] embedded HTTP requires card.publicUrl');

  // This cordis fork has no ready/dispose events: startup runs inside
  // ctx.effect() (executed at fiber load) and its returned disposer runs on
  // fiber unload. apply() returns the startup promise so fiber readiness
  // covers the bind.
  let ready!: Promise<{ port: number; grpcPort?: number }>;
  let serverPort = 0;
  let grpcPort: number | undefined;
  ctx.effect(() => {
    const startup = start();
    ready = startup.then(() => ({ port: serverPort, grpcPort }));
    return startup;
  });
  return ready;

  async function start(): Promise<() => Promise<void>> {
    const bridge = new A2aBridge(ctx, {
      cwd: config.cwd,
      uploadsDir: config.uploadsDir || undefined,
      downloadAllowPrivate: config.urlDownloads?.allowPrivate,
      downloadAllowedHosts: config.urlDownloads?.allowedHosts,
      agentOptions: {
        provider: config.agent.provider || undefined,
        model: config.agent.model || undefined,
      },
      preset: config.agent.preset || undefined,
      subagentTools: config.subagentTools,
    });

    const injectedStore = ctx.get('a2aTaskStore') as ManagedTaskStore | undefined;
    const store = injectedStore
      ? injectedStore instanceof SanitizedTaskStore
        ? injectedStore
        : new SanitizedTaskStore(injectedStore)
      : createTaskStore(config);
    const inbox = config.inbox?.enabled
      ? new NativeInbox(
          ctx,
          bridge,
          store,
          config.inbox.shutdown === 'retain-pending',
          config.inbox.notifications,
          config.streamUpdateIntervalMs ?? 0,
        )
      : undefined;
    let server: Awaited<ReturnType<typeof startA2aServer>>;
    try {
      await store.init?.();
      if (inbox) ctx.provide('a2aInbox', inbox);

      ctx.provide('a2aTasks', {
        async getContextId(taskId: string, tenant = '') {
          const task = await store.load(taskId, new ServerCallContext({ tenant }));
          return task?.contextId;
        },
        async clearContext(contextId: string, tenant = ''): Promise<string[]> {
          const call = new ServerCallContext({ tenant });
          return bridge.clearContext(contextId, async (liveIds) => {
            const ids = new Set(liveIds);
            let pageToken = '';
            do {
              const page = await store.list(
                {
                  tenant: '',
                  contextId,
                  pageSize: 100,
                  pageToken,
                  status: TaskState.TASK_STATE_UNSPECIFIED,
                  statusTimestampAfter: undefined,
                },
                call,
              );
              for (const task of page.tasks) ids.add(task.id);
              pageToken = page.nextPageToken;
            } while (pageToken);
            for (const id of ids) await store.delete(id, call);
            return [...ids];
          });
        },
      } satisfies A2aTasks);

      const executor = new DshAgentExecutor(
        bridge,
        (taskId) => store.suppress(taskId),
        config.streamUpdateIntervalMs ?? 0,
      );
      server = await startA2aServer({
        router,
        inbox,
        extensions: inbox
          ? [
              {
                uri: INBOX_EXTENSION,
                description: 'Native inbox management, steering and checkpointed invalidation',
                required: false,
                params: undefined,
              },
            ]
          : [],
        host: config.host,
        port: config.port,
        basePath: config.basePath,
        rest: config.rest,
        grpc: config.grpc,
        extendedAgentCard: ctx.get('a2aExtendedCard') as ExtendedAgentCardProvider | undefined,
        heartbeat: config.heartbeat,
        pushNotifications: config.pushNotifications,
        card: {
          name: config.card.name,
          description: config.card.description,
          version: config.card.version,
          publicUrl: config.card.publicUrl || undefined,
          skills: config.card.skills,
        },
        executor,
        taskStore: store,
        beforeMessage: inbox
          ? (message, context) => inbox.beforeMessage(message, context)
          : undefined,
        beforeTask: inbox ? (taskId, context) => inbox.beforeTask(taskId, context) : undefined,
        approvalGuard: (message) => bridge.reserveApprovalMessage(message),
        beforeWorkingTaskMessage: (message, headers) =>
          bridge.beforeWorkingTaskMessage(message, headers),
      });
    } catch (error) {
      await bridge.dispose().catch(() => {});
      await store.close?.().catch(() => {});
      throw error;
    }
    serverPort = server.port;
    grpcPort = server.grpcPort;
    if (inbox) inbox.server = server;

    if (!router)
      console.log(
        `[dsh-a2a] A2A endpoint: http://${config.host}:${server.port}${config.basePath}/ ` +
          `(agent card: /.well-known/agent-card.json)`,
      );

    return async () => {
      const failures: unknown[] = [];
      for (const cleanup of [
        () => inbox?.shutdown(),
        () => server.close(),
        () => bridge.dispose(),
        () => store.close?.(),
      ]) {
        try {
          await cleanup();
        } catch (error) {
          failures.push(error);
        }
      }
      if (failures.length) throw new AggregateError(failures, 'A2A shutdown failed.');
    };
  }
}

function createTaskStore(config: A2aPluginConfig): SanitizedTaskStore {
  switch (config.taskStore) {
    case 'filesystem':
      return new SanitizedTaskStore(
        new FilesystemTaskStore({ root: config.filesystem?.root ?? '' }),
      );
    case 'redis':
      return new SanitizedTaskStore(new RedisTaskStore(config.redis));
    case 'gcs':
      if (!config.gcs.bucket) {
        throw new Error("[dsh-a2a] taskStore 'gcs' requires gcs.bucket");
      }
      return new SanitizedTaskStore(new GcsTaskStore(config.gcs));
    default:
      return new SanitizedTaskStore(new MemoryTaskStore());
  }
}
