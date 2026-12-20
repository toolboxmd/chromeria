import * as Digest from "effect/crypto/Digest";
import * as Semaphore from "effect/Semaphore";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { routineSpan } from "@t3tools/shared/observability";
import * as RemoteSecretPersistence from "../secrets/remoteSecretPersistence.ts";
import { peerCapabilities } from "@t3tools/contracts/environment";
import {
  RemoteSecretOrigin,
  type RemoteSecretControl,
  remoteSecretIntent,
} from "@t3tools/contracts/remoteSecret";
import { rejectMcpClientAudience } from "../auth/EnvironmentAuth.ts";
import type { QualifiedAssetResource } from "@t3tools/contracts/assets";
import type { DeviceViewerOpenInput } from "@t3tools/contracts/device";
import type { PreviewViewerOpenInput } from "@t3tools/contracts/preview";
import * as LinkEvents from "./PeerLinkEvents.ts";
import * as ScheduleReceipts from "../scheduledTasks/mutationReceipts.ts";
import type { RequestIdentity } from "../mcp/McpRequestReceipts.ts";
import type { McpScheduledMutationReceipt } from "@t3tools/contracts/mcpRequest";
import {
  Authority,
  Authority as InteractiveAuthority,
  ExecutionRecord,
  conjunction,
  PeerSession,
  intersect,
} from "./PeerAuthorityRecord.ts";
export { ExecutionRecord as Authority, PeerSession } from "./PeerAuthorityRecord.ts";
import { readStopDescendants } from "../childThreads/stopDescendants.ts";
import { isThreadRetired } from "../childThreads/retirement.ts";
import { initializePeerEffectAuthority, isStopTarget } from "./peerEffectAuthority.ts";
import * as AuthSessions from "../persistence/AuthSessions.ts";
import { exceededDispatchModeLimit } from "../orchestration-v2/DispatchModeLimit.ts";
import {
  AuthSessionId,
  EnvironmentId,
  MessageId,
  ThreadId,
  RunId,
  RuntimeRequestId,
  ScheduledTaskId,
} from "@t3tools/contracts/baseSchemas";
import {
  OrchestrationV2LinkOrigin,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpFailure,
  OrchestratorMcpThreadSendResult,
  OrchestratorMcpThreadSendInput,
} from "@t3tools/contracts/orchestratorMcp";
import {
  PeerAuthorityEnvelope,
  PeerCeiling,
  PeerGrant,
  type PeerGrantUpdate,
  uniformPeerGrant,
  PeerGrantSummary,
} from "@t3tools/contracts/peerAuthority";
import { PeerReturnPair, type PeerTaskLifecycleRequest } from "@t3tools/contracts/peerTask";
import * as Context from "effect/Context";
import * as Result from "effect/Result";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
// Tag only: the delivery layer reaches ThreadManagementService and would close an import cycle.
import * as PeerNoticeDelivery from "./PeerNoticeDeliveryService.ts";
import * as Invocation from "../mcp/McpInvocationContext.ts";
import * as ServerSettings from "../serverSettings.ts";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import { requestNamespace, requestGeneration } from "../mcp/requestIdentity.ts";
import { requestDigest } from "../mcp/McpRequestReceipts.ts";
import * as Environment from "../environment/ServerEnvironment.ts";
import * as Links from "./PeerLinks.ts";
import * as Automation from "../scheduledTasks/DestinationAutomationAuthority.ts";

export type ResourceTarget =
  | { readonly type: "thread"; readonly threadId: ThreadId }
  | { readonly type: "schedule"; readonly taskId: ScheduledTaskId }
  | { readonly type: "environment" };
type ResourceBinding =
  | { readonly type: "thread"; readonly thread: OrchestrationV2ThreadShell }
  | {
      readonly type: "schedule";
      readonly taskId: ScheduledTaskId;
      readonly linkOrigin: Pick<OrchestrationV2LinkOrigin, "sessionId"> | undefined;
    }
  | { readonly type: "environment" };

export const AUTHORITY_HEADER = "t3-peer-authority";
export const LINK_HEADER = "t3-peer-link";
const StopControl = Schema.Struct({
  pair: PeerReturnPair,
  requestId: Schema.String,
  reason: Schema.optional(Schema.String),
});
type StopControl = typeof StopControl.Type;
type StopValidation = StopControl & { readonly upstream?: StopControl };
const RetainedSchedule = Schema.Struct({
  audience: EnvironmentId,
  resourceId: ScheduledTaskId,
  certificateId: Schema.String,
});
type RetainedSchedule = typeof RetainedSchedule.Type;
const AutomationCapture = Schema.Struct({
  type: Schema.Literal("capture-automation"),
  envelope: PeerAuthorityEnvelope,
  certificateId: Schema.String,
  audience: EnvironmentId,
  binding: Automation.AutomationBinding,
  remaining: Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 16 })),
  retainedSchedule: Schema.optional(RetainedSchedule),
});
type AutomationCapture = typeof AutomationCapture.Type;
const LegacyAutomationCapture = Schema.Struct({
  type: Schema.Literal("capture-legacy-automation"),
  certificateId: Schema.String,
  audience: EnvironmentId,
  binding: Automation.AutomationBinding,
  contributor: Automation.LegacyContributor,
});
const LegacyAutomationAttestation = Schema.Struct({
  dependency: Automation.AutomationDependency,
  expiresAt: Schema.Number,
});
const Validation = Schema.Struct({
  type: Schema.Literal("validate"),
  envelope: PeerAuthorityEnvelope,
  stop: Schema.optional(StopControl),
  retainedSchedule: Schema.optional(RetainedSchedule),
  supersededBy: Schema.optional(PeerAuthorityEnvelope),
  activeLaunchThreadId: Schema.optional(ThreadId),
  ownerLocal: Schema.optional(Schema.Literal(true)),
});
const ReturnNotice = Schema.Struct({
  type: Schema.Literal("return"),
  pair: PeerReturnPair,
  senderRunId: RunId,
  requestId: Schema.String,
  text: OrchestratorMcpThreadSendInput.fields.message,
  mode: Schema.Literals(["auto", "queue"]),
});
const PendingActor = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("thread"),
    environmentId: EnvironmentId,
    threadId: ThreadId,
  }),
  Schema.Struct({
    type: Schema.Literal("client"),
    environmentId: EnvironmentId,
    sessionId: AuthSessionId,
  }),
]);
type PendingActor = typeof PendingActor.Type;
/** Private service-owned markers; no MCP parameter supplies either value. */
export const PendingRequestRelay = Context.Reference<ThreadId | undefined>(
  "t3/peer/PendingRequestRelay",
  {
    defaultValue: () => undefined,
  },
);
export const PendingClientSession = Context.Reference<
  { readonly sessionId: string; readonly readOnly: boolean } | undefined
>("t3/peer/PendingClientSession", { defaultValue: () => undefined });
const Frame = Schema.Struct({
  id: Schema.String,
  body: Schema.Union([
    Validation,
    Schema.Struct({ type: Schema.Literal("secret-origin"), envelope: PeerAuthorityEnvelope }),
    AutomationCapture,
    LegacyAutomationCapture,
    ReturnNotice,
    Schema.Struct({ type: Schema.Literal("request-actor"), envelope: PeerAuthorityEnvelope }),
    Schema.Struct({
      type: Schema.Literal("request-ancestry"),
      pair: PeerReturnPair,
      actor: PendingActor,
      remaining: Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 16 })),
    }),
    Schema.Struct({
      type: Schema.Literal("pair"),
      envelope: PeerAuthorityEnvelope,
      pair: PeerReturnPair,
    }),
  ]),
});
type Frame = typeof Frame.Type;
const Answer = Schema.Struct({
  id: Schema.String,
  result: Schema.Union([
    Schema.Struct({ ok: Schema.Literal(true), value: Schema.Unknown }),
    Schema.Struct({ ok: Schema.Literal(false), message: Schema.String }),
  ]),
});
export const Exchange = Schema.Struct({
  ...PeerSession.fields,
  answers: Schema.Array(Answer),
  after: Schema.optionalKey(Schema.Number),
  wait: Schema.optionalKey(Schema.Boolean),
});
export const ExchangeResult = Schema.Struct({ frames: Schema.Array(Frame), cursor: Schema.Number });
export type Exchange = typeof Exchange.Type;
export interface DirectReturn {
  readonly taskId: PeerReturnPair["taskId"];
  readonly directRequestId: string;
  readonly acknowledge: (result: unknown) => Effect.Effect<void, OrchestratorMcpFailure>;
}
const ReturnReceipt = OrchestratorMcpThreadSendResult;
const json = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decodeSecretOrigin = Schema.decodeUnknownEffect(RemoteSecretOrigin);
const decodeAcceptedGraph = Schema.decodeUnknownEffect(Automation.AcceptedGraph);
const decodeLegacyAttestation = Schema.decodeUnknownEffect(LegacyAutomationAttestation);
const decodeAuthority = Schema.decodeUnknownEffect(Schema.fromJsonString(ExecutionRecord));
const decodeFrame = Schema.decodeUnknownEffect(Schema.fromJsonString(Frame));
const decodeAnswer = Schema.decodeUnknownEffect(Schema.fromJsonString(Answer.fields.result));
const decodeCeiling = Schema.decodeUnknownEffect(PeerCeiling);
const decodeReceipt = Schema.decodeUnknownEffect(ReturnReceipt);
const decodeStoredCeiling = Schema.decodeUnknownEffect(Schema.fromJsonString(PeerCeiling));
const decodeGrant = Schema.decodeUnknownEffect(Schema.fromJsonString(PeerGrant));
const decodePair = Schema.decodeUnknownEffect(Schema.fromJsonString(PeerReturnPair));
const decodeLinkOrigin = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2LinkOrigin),
);
const decodeExpiry = Schema.decodeUnknownEffect(Schema.DateTimeUtcFromString);
const encodeGrant = Schema.encodeEffect(Schema.fromJsonString(PeerGrant));
const denied = (message: string) =>
  new OrchestratorMcpFailure({ code: "capability_denied", message });
const vaultGrantOff =
  "grant_off: This environment does not let this link use its credential vault. The user can turn on Browser access and Use credential vault for it in Connections settings.";
/** Link sessions whose grants an authority walk read; only `authorizeVault` collects them. */
class GrantReads extends Context.Reference<Set<string> | undefined>(
  "t3/peer/PeerAuthority/GrantReads",
  { defaultValue: () => undefined },
) {}
/** Set only while revalidating or recapturing contributors of an accepted schedule being edited. */
class RetainedScheduleContext extends Context.Reference<RetainedSchedule | undefined>(
  "t3/peer/PeerAuthority/RetainedSchedule",
  { defaultValue: () => undefined },
) {}
/** Set only while validating a thread's creation record alongside a live same-ancestor run record. */
interface SupersedingRunInfo {
  readonly envelope: PeerAuthorityEnvelope;
  readonly localRecordId?: string;
  readonly launchThreadId?: ThreadId | undefined;
}
class SupersedingRunContext extends Context.Reference<SupersedingRunInfo | undefined>(
  "t3/peer/PeerAuthority/SupersedingRun",
  { defaultValue: () => undefined },
) {}
interface VerificationCacheState {
  readonly sessions: Map<string, OrchestratorMcpFailure | null>;
  readonly enrolled: Set<string>;
  readonly records: Map<string, ExecutionRecord>;
  readonly validations: Map<string, Deferred.Deferred<PeerCeiling, OrchestratorMcpFailure>>;
  readonly targets: Map<string, ThreadId | undefined>;
  readonly launchedTargets: Map<string, boolean>;
}
class VerificationCache extends Context.Reference<VerificationCacheState | undefined>(
  "t3/peer/PeerAuthority/VerificationCache",
  { defaultValue: () => undefined },
) {}
const unavailable = () =>
  new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: "Peer authority is unavailable; no new action was authorized.",
  });

/** Durable authority and a bounded reverse mailbox. The dialer drains it concurrently with tools. */
export class PeerAuthority extends Context.Service<
  PeerAuthority,
  {
    readonly linkGrant: (sessionId: string) => Effect.Effect<PeerGrant, OrchestratorMcpFailure>;
    readonly secretOrigin: (
      recordId: string,
    ) => Effect.Effect<RemoteSecretOrigin, OrchestratorMcpFailure>;
    readonly secretClient: (recordId: string) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly prepareSecretAnswer: (
      sessionId: AuthSessionId,
      peer: EnvironmentId,
      generation: string,
      input: RemoteSecretControl,
    ) => Effect.Effect<PeerAuthorityEnvelope, OrchestratorMcpFailure>;
    readonly notifyAutomationChanges: Effect.Effect<void>;
    readonly nextAutomationDisableDeadline: Effect.Effect<number | null, OrchestratorMcpFailure>;
    readonly pendingAutomationDisables: Effect.Effect<
      ReadonlyArray<{
        readonly dependency: Automation.AutomationDependency;
        readonly environmentId: EnvironmentId;
        readonly generation: string;
      }>,
      OrchestratorMcpFailure
    >;
    readonly acknowledgeAutomationDisable: (
      acknowledgement: Automation.AutomationDisableAck,
      environmentId: EnvironmentId,
      generation: string,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly receiveAutomationDisable: (
      input: Automation.AutomationDisable,
      credentialIdentity: string,
    ) => Effect.Effect<Automation.AutomationDisableAck | undefined, OrchestratorMcpFailure>;
    readonly captureAutomation: (
      scope: Invocation.McpInvocationScope | undefined,
      binding: Automation.AutomationBinding,
      action: RequestIdentity | { readonly nativeCommandId: string },
      limits: PeerCeiling,
    ) => Effect.Effect<Automation.ValidatedAcceptance | undefined, OrchestratorMcpFailure>;
    readonly automationAdmission: (
      value: Automation.ValidatedAcceptance,
      binding: Automation.AutomationBinding,
      actionId: string,
    ) => Effect.Effect<{
      readonly record: ExecutionRecord;
      readonly commit: Effect.Effect<void, OrchestratorMcpFailure>;
    }>;
    readonly automationExecution: (
      certificateId: string,
      actionId: string,
    ) => Effect.Effect<ExecutionRecord, OrchestratorMcpFailure>;
    readonly historicalScheduleReceipt: (
      scope: Invocation.McpInvocationScope,
      request: RequestIdentity,
      expectedProjectId?: string,
    ) => Effect.Effect<Option.Option<McpScheduledMutationReceipt>, OrchestratorMcpFailure>;
    readonly checkRecord: (id: string) => Effect.Effect<void, OrchestratorMcpFailure>;
    /** Only the native authenticated client ingress supplies this session id. */
    readonly prepareAttachmentRead: (
      sessionId: AuthSessionId,
      peer: EnvironmentId,
      generation: string,
      resource: QualifiedAssetResource,
    ) => Effect.Effect<PeerAuthorityEnvelope, OrchestratorMcpFailure>;
    readonly recheckAttachmentRead: (
      scope: Invocation.McpInvocationScope,
      resource: QualifiedAssetResource,
      capability: "device" | "preview",
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly prepareDeviceViewer: (
      sessionId: AuthSessionId,
      peer: EnvironmentId,
      generation: string,
      input: DeviceViewerOpenInput,
    ) => Effect.Effect<PeerAuthorityEnvelope, OrchestratorMcpFailure>;
    readonly recheckDeviceViewer: (
      scope: Invocation.McpInvocationScope,
      input: DeviceViewerOpenInput,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly preparePreviewViewer: (
      sessionId: AuthSessionId,
      peer: EnvironmentId,
      generation: string,
      input: PreviewViewerOpenInput,
    ) => Effect.Effect<PeerAuthorityEnvelope, OrchestratorMcpFailure>;
    readonly recheckPreviewViewer: (
      scope: Invocation.McpInvocationScope,
      input: PreviewViewerOpenInput,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly checkInteractiveRecord: (id: string) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly recheckInvocation: (
      scope: Invocation.McpThreadInvocationScope,
      intent: "device" | "preview" | "thread-resource",
      threadId: ThreadId,
    ) => Effect.Effect<Invocation.McpThreadInvocationScope, OrchestratorMcpFailure>;
    /** Acquired under normal live-run authority; only this resource may continue after the turn. */
    readonly acquirePreviewWatchAuthority: (
      scope: Invocation.McpThreadInvocationScope,
    ) => Effect.Effect<Effect.Effect<void, OrchestratorMcpFailure>, OrchestratorMcpFailure>;
    readonly authorizeStopEffect: (
      effectId: string,
      threadId: ThreadId,
    ) => Effect.Effect<string | undefined, OrchestratorMcpFailure>;
    readonly authorizePairedStop: (
      scope: Invocation.McpInvocationScope,
      input: PeerTaskLifecycleRequest & {
        operation: Extract<PeerTaskLifecycleRequest["operation"], { type: "stop" }>;
      },
    ) => Effect.Effect<InteractiveAuthority | undefined, OrchestratorMcpFailure>;
    /** Authenticates only an already committed receipt, never a new operation. */
    readonly verifyTaskReceipt: (
      scope: Invocation.McpInvocationScope,
      input: PeerTaskLifecycleRequest,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly verifyTask: (
      scope: Invocation.McpInvocationScope,
      input: PeerTaskLifecycleRequest,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    /** After authenticating the pair and its generation, whether its child thread here is gone. */
    readonly taskRetirement: (
      scope: Invocation.McpInvocationScope,
      input: PeerTaskLifecycleRequest,
    ) => Effect.Effect<"deleted" | "archived" | undefined, OrchestratorMcpFailure>;
    readonly pendingWithinTask: (
      ancestor: { readonly environmentId: EnvironmentId; readonly threadId: ThreadId },
      target: ThreadId,
    ) => Effect.Effect<boolean, OrchestratorMcpFailure>;
    readonly pendingActor: (
      scope: Invocation.McpInvocationScope,
      target: ThreadId,
    ) => Effect.Effect<"ancestor" | "client" | undefined, OrchestratorMcpFailure>;
    readonly enroll: (
      scope: Invocation.McpInvocationScope,
      peer: typeof PeerSession.Type,
      credentialIdentity?: string,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly grants: Effect.Effect<ReadonlyArray<PeerGrantSummary>, OrchestratorMcpFailure>;
    readonly setGrant: (grant: PeerGrantUpdate) => Effect.Effect<PeerGrant, OrchestratorMcpFailure>;
    /** Whether the calling link's grant shares browser logins. A hint for routing, never a gate. */
    readonly browserExportGranted: (scope: Invocation.McpInvocationScope) => Effect.Effect<boolean>;
    /** The gate before a vault fill: every link the caller acts for grants Browser access and the vault. Returns their labels. */
    readonly authorizeVault: (
      scope: Invocation.McpThreadInvocationScope,
    ) => Effect.Effect<ReadonlyArray<string>, OrchestratorMcpFailure>;
    /** The gate before any cookie read: an accepted direct peer action under a current export grant. */
    readonly authorizeBrowserExport: (
      scope: Invocation.McpInvocationScope,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly exchange: (
      scope: Invocation.McpInvocationScope,
      input: Exchange,
      transport?: "stream" | "poll",
    ) => Effect.Effect<typeof ExchangeResult.Type, OrchestratorMcpFailure>;
    readonly process: (
      peer: EnvironmentId,
      generation: string,
      frame: Frame,
    ) => Effect.Effect<typeof Answer.Type>;
    readonly prepare: (
      scope: Invocation.McpInvocationScope,
      peer: EnvironmentId,
      generation: string,
      tool: string,
      args: unknown,
      limits: Invocation.ClientModes,
      pair?: InteractiveAuthority["pair"],
      readOnly?: boolean,
      stableRequests?: boolean,
    ) => Effect.Effect<PeerAuthorityEnvelope, OrchestratorMcpFailure>;
    readonly accept: (
      scope: Invocation.McpInvocationScope,
      envelope: PeerAuthorityEnvelope,
    ) => Effect.Effect<InteractiveAuthority, OrchestratorMcpFailure>;
    readonly checkPayload: (
      authority: InteractiveAuthority,
      tool: string,
      args: unknown,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly bind: (
      authority: ExecutionRecord,
      threadId: ThreadId,
      registerReturn?: true,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly checkEffect: (
      effectId: string,
      threadId: ThreadId,
    ) => Effect.Effect<ExecutionRecord | undefined, OrchestratorMcpFailure>;
    readonly checkThread: (
      threadId: ThreadId,
    ) => Effect.Effect<ExecutionRecord | undefined, OrchestratorMcpFailure>;
    readonly legacyCeiling: (
      threadId: ThreadId,
    ) => Effect.Effect<PeerCeiling | undefined, OrchestratorMcpFailure>;
    readonly checkDeviceThread: (
      threadId: ThreadId,
    ) => Effect.Effect<
      { readonly record: ExecutionRecord | undefined; readonly ownerRunId: RunId | undefined },
      OrchestratorMcpFailure
    >;
    readonly checkTarget: (
      scope: Invocation.McpInvocationScope,
      target: ResourceTarget,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly forThread: (
      threadId: ThreadId,
    ) => Effect.Effect<ExecutionRecord | undefined, OrchestratorMcpFailure>;
    readonly returnNotice: (
      scope: Invocation.McpInvocationScope,
      environmentId: EnvironmentId,
      input: {
        threadId: ThreadId;
        text: string;
        mode?: string;
        clientRequestId?: string;
        replayOnly?: boolean;
      },
    ) => Effect.Effect<
      typeof ReturnReceipt.Type | DirectReturn | undefined,
      OrchestratorMcpFailure
    >;
    readonly registerPair: (
      envelope: PeerAuthorityEnvelope,
      pair: PeerReturnPair,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly bindTargetThread: (
      envelope: PeerAuthorityEnvelope,
      threadId: ThreadId,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly withVerificationCache?: <A, E, R>(
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly withoutVerificationCache?: <A, E, R>(
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly onControlStreamOpen?: (sessionId: string) => Effect.Effect<void>;
    readonly onControlStreamClose?: (sessionId: string) => Effect.Effect<void>;
  }
>()("t3/peer/PeerAuthority") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Left to choose, SQLite walks every thread's events by sequence, which can outlive a peer's Stop.
  const threadEvents = sql`orchestration_events INDEXED BY idx_orchestration_events_agent_stream_sequence WHERE application_event_version=2 AND aggregate_kind='thread'`;
  const automation = yield* Automation.DestinationAutomationAuthority;
  const linkEvents = yield* Effect.serviceOption(LinkEvents.PeerLinkEvents);
  const policySettings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const wakeDisables = Option.isSome(linkEvents) ? linkEvents.value.automationChanged : Effect.void;
  const authSessions = yield* AuthSessions.AuthSessionRepository;
  const crypto = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const threads = yield* ProjectionStore.ProjectionStoreV2;
  const links = yield* Links.PeerLinks;
  const here = yield* Environment.ServerEnvironment.pipe(
    Effect.flatMap((environment) => environment.getEnvironmentId),
  );
  yield* sql`CREATE TABLE IF NOT EXISTS peer_authority_sessions (session_id TEXT PRIMARY KEY, environment_id TEXT NOT NULL, generation TEXT NOT NULL, grant_json TEXT NOT NULL)`;
  const sessionColumns = yield* sql<{ name: string }>`PRAGMA table_info(peer_authority_sessions)`;
  if (!sessionColumns.some((column) => column.name === "automation_version"))
    yield* sql`ALTER TABLE peer_authority_sessions ADD COLUMN automation_version INTEGER NOT NULL DEFAULT 0`;
  if (!sessionColumns.some((column) => column.name === "credential_identity"))
    yield* sql`ALTER TABLE peer_authority_sessions ADD COLUMN credential_identity TEXT`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_authority_records (id TEXT PRIMARY KEY, record_json TEXT NOT NULL)`;
  yield* initializePeerEffectAuthority;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_legacy_authority (thread_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, ceiling_json TEXT NOT NULL)`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_thread_authority (thread_id TEXT PRIMARY KEY, record_id TEXT NOT NULL)`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_return_pairs (task_id TEXT PRIMARY KEY, record_id TEXT NOT NULL, pair_json TEXT NOT NULL)`;
  yield* sql`CREATE INDEX IF NOT EXISTS peer_thread_authority_by_record ON peer_thread_authority(record_id)`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_record_targets (record_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL)`;
  yield* sql`CREATE INDEX IF NOT EXISTS peer_record_targets_by_thread ON peer_record_targets(thread_id)`;
  const controlSchema = `CREATE TABLE IF NOT EXISTS peer_control_frames (cursor INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, session_id TEXT NOT NULL, frame_json TEXT NOT NULL, answer_json TEXT)`;
  yield* sql.unsafe(controlSchema);
  const schema = yield* sql<{
    sql: string;
  }>`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'peer_control_frames'`;
  if (!schema[0]?.sql.includes("AUTOINCREMENT")) {
    // Preserve old cursors and receipts. Removing transient frames must never
    // reuse a cursor already observed by an outbound-only stream.
    yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* sql`ALTER TABLE peer_control_frames RENAME TO peer_control_frames_previous`;
        yield* sql.unsafe(controlSchema);
        yield* sql`INSERT INTO peer_control_frames (cursor, id, session_id, frame_json, answer_json) SELECT rowid, id, session_id, frame_json, answer_json FROM peer_control_frames_previous ORDER BY rowid`;
        yield* sql`DROP TABLE peer_control_frames_previous`;
      }),
    );
  }
  yield* sql`CREATE INDEX IF NOT EXISTS peer_control_pending ON peer_control_frames (session_id) WHERE answer_json IS NULL`;
  yield* sql`CREATE INDEX IF NOT EXISTS peer_return_by_record ON peer_return_pairs (record_id)`;
  // Validation requests have a live waiter, unlike durable pair/return receipts.
  // A restarted server cannot resume that prior process's interactive request.
  yield* sql`DELETE FROM peer_control_frames WHERE json_extract(frame_json, '$.body.type') IN ('validate','capture-automation','capture-legacy-automation','request-actor','request-ancestry','secret-origin')`;
  // Signals only avoid idle queries. Frames and answers are durable and replay after restart.
  const signals = new Map<string, Set<Deferred.Deferred<void>>>();
  const wake = Effect.fn("PeerAuthority.wake")(function* (key: string) {
    const waiting = signals.get(key);
    // Remove before completing: completion may immediately register a new waiter.
    signals.delete(key);
    if (waiting) yield* Effect.forEach(waiting, (signal) => Deferred.succeed(signal, undefined));
  });
  const signalFor = Effect.fn("PeerAuthority.signalFor")(function* (key: string) {
    const signal = yield* Deferred.make<void>();
    // Read and update together, after the allocation yield. Each concurrent
    // waiter owns its registration and cannot replace or release another's.
    const waiting = signals.get(key) ?? new Set<Deferred.Deferred<void>>();
    waiting.add(signal);
    signals.set(key, waiting);
    return signal;
  });
  const releaseSignal = (key: string, signal: Deferred.Deferred<void>) =>
    Effect.sync(() => {
      const waiting = signals.get(key);
      waiting?.delete(signal);
      if (waiting?.size === 0) signals.delete(key);
    });
  const wait = (key: string, signal: Deferred.Deferred<void>, millis: number) =>
    Deferred.await(signal).pipe(
      Effect.timeoutOption(millis),
      Effect.ensuring(releaseSignal(key, signal)),
    );

  const hash = (value: unknown) =>
    digest
      .digest(Digest.sha256, new TextEncoder().encode(json(value)))
      .pipe(Effect.map(Hex.encode), Effect.orDie);
  // Tracks content-addressed `context:<hash>` conjunction IDs already written to SQLite
  // so repeated `forThread` reads do not run redundant `INSERT ... ON CONFLICT DO NOTHING` writes.
  const savedConjunctionIds = new Set<string>();
  const rememberSavedConjunction = (id: string) => {
    if (!id.startsWith("context:")) return;
    if (savedConjunctionIds.size >= 2048 && !savedConjunctionIds.has(id)) {
      const oldest = savedConjunctionIds.keys().next().value;
      if (oldest !== undefined) savedConjunctionIds.delete(oldest);
    }
    savedConjunctionIds.add(id);
  };
  const read: (id: string) => Effect.Effect<ExecutionRecord, OrchestratorMcpFailure> = Effect.fn(
    "PeerAuthority.read",
    { attributes: routineSpan },
  )(function* (id: string) {
    const cache = yield* VerificationCache;
    const cached = cache?.records.get(id);
    if (cached !== undefined) return cached;
    const rows = yield* sql<{
      record_json: string;
    }>`SELECT record_json FROM peer_authority_records WHERE id = ${id}`.pipe(
      Effect.mapError(unavailable),
    );
    if (!rows[0]) return yield* denied("Unknown peer authority record.");
    const decoded = yield* decodeAuthority(rows[0].record_json).pipe(Effect.mapError(unavailable));
    rememberSavedConjunction(decoded.id);
    cache?.records.set(id, decoded);
    return decoded;
  });
  const save = (record: ExecutionRecord) =>
    savedConjunctionIds.has(record.id)
      ? Effect.void
      : sql`INSERT INTO peer_authority_records (id, record_json) VALUES (${record.id}, ${json(record)}) ON CONFLICT DO NOTHING`.pipe(
          Effect.tap(() => Effect.sync(() => rememberSavedConjunction(record.id))),
          Effect.asVoid,
          Effect.mapError(unavailable),
        );
  const readInteractive = Effect.fn("PeerAuthority.readInteractive", { attributes: routineSpan })(
    function* (id: string) {
      const record = yield* read(id);
      return "envelope" in record
        ? record
        : yield* denied("This operation requires an original interactive authority record.");
    },
  );
  const permanentForThread: PeerAuthority["Service"]["forThread"] = Effect.fn(
    "PeerAuthority.permanentForThread",
    { attributes: routineSpan },
  )(function* (threadId) {
    const chain = yield* sql<{
      id: ThreadId;
      parent_id: ThreadId | null;
      record_id: string | null;
      session_id: string | null;
      runtime_mode: PeerCeiling["runtimeMode"];
      interaction_mode: PeerCeiling["interactionMode"];
    }>`
      WITH RECURSIVE ancestry(id) AS (
        SELECT ${threadId}
        UNION
        SELECT json_extract(t.payload_json, '$.lineage.parentThreadId')
        FROM ancestry a JOIN orchestration_v2_projection_threads t ON t.thread_id = a.id
        WHERE json_extract(t.payload_json, '$.lineage.parentThreadId') IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM peer_thread_authority WHERE thread_id = a.id)
      )
      SELECT a.id, owner.record_id, t.runtime_mode, t.interaction_mode,
        json_extract(t.payload_json, '$.lineage.parentThreadId') AS parent_id,
        CASE WHEN json_extract(t.payload_json, '$.linkOrigin.access') IS NOT 'full-access' THEN json_extract(t.payload_json, '$.linkOrigin.sessionId') END AS session_id
      FROM ancestry a
      LEFT JOIN peer_thread_authority owner ON owner.thread_id = a.id
      LEFT JOIN orchestration_v2_projection_threads t ON t.thread_id = a.id
    `.pipe(Effect.mapError(unavailable));
    const byId = new Map(chain.map((row) => [row.id, row]));
    let legacyOrigin: (typeof chain)[number] | undefined;
    let current = byId.get(threadId);
    while (current !== undefined) {
      if (current.record_id !== null) return yield* read(current.record_id);
      if (current.session_id !== null) legacyOrigin ??= current;
      byId.delete(current.id);
      current = current.parent_id === null ? undefined : byId.get(current.parent_id);
    }
    if (legacyOrigin !== undefined) {
      // Pre-protocol work has no verifiable remote action. Preserve its local
      // origin and modes without manufacturing a return pair or wider grant.
      const ceiling: PeerCeiling = {
        runtimeMode: legacyOrigin.runtime_mode,
        interactionMode: legacyOrigin.interaction_mode,
        resourceScope: "created-work",
        onward: false,
        capabilities: ["orchestration", "worktree", "pull-requests"],
      };
      yield* sql`INSERT INTO peer_legacy_authority (thread_id, session_id, ceiling_json) VALUES (${threadId}, ${legacyOrigin.session_id}, ${json(ceiling)}) ON CONFLICT DO NOTHING`.pipe(
        Effect.mapError(unavailable),
      );
    }
    return undefined;
  });
  // Creation ancestry is durable. An otherwise local thread adopts only its
  // own active run, never an ancestor's current run. An existing job and a
  // different incoming run constrain each other without replacing either.
  const forThread: PeerAuthority["Service"]["forThread"] = Effect.fn("PeerAuthority.forThread", {
    attributes: routineSpan,
  })(function* (threadId) {
    const created = yield* permanentForThread(threadId);
    const candidates = yield* sql`
      SELECT 1 FROM orchestration_v2_projection_runs run
      JOIN peer_run_authority owner ON owner.run_id = run.run_id
      WHERE run.thread_id = ${threadId} AND run.status IN ('preparing', 'starting', 'running')
      LIMIT 1
    `.pipe(Effect.mapError(unavailable));
    if (candidates.length === 0) return created;
    // The shell excludes silent compactions and keep-warm runs from the active run.
    const shell = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
    if (shell?.activeRunId == null) return created;
    const rows = yield* sql<{
      record_id: string;
    }>`SELECT record_id FROM peer_run_authority WHERE run_id = ${shell.activeRunId}`.pipe(
      Effect.mapError(unavailable),
    );
    if (!rows[0]) return created;
    const run = yield* read(rows[0].record_id);
    if (created === undefined) {
      const imported = yield* legacy(threadId);
      if (imported === undefined) return run;
      if (
        run.context?.type === "legacy-thread" &&
        run.context.threadId === threadId &&
        "resourceSessionId" in run &&
        run.resourceSessionId === imported.sessionId
      )
        return run;
      const context = {
        type: "legacy-thread" as const,
        threadId,
        runRecordId: run.id,
      };
      const id = `context:${yield* hash(context)}`;
      yield* save({
        ...conjunction(id, context, [run], AuthSessionId.make(imported.sessionId)),
        ceiling: intersect(run.ceiling, imported.ceiling),
      });
      return yield* read(id);
    }
    if (
      created.id === run.id ||
      (run.context?.type === "owned-thread" && run.context.creationRecordId === created.id)
    )
      return run;
    const context = {
      type: "owned-thread" as const,
      threadId,
      creationRecordId: created.id,
      runRecordId: run.id,
    };
    const id = `context:${yield* hash(context)}`;
    yield* save(conjunction(id, context, [created, run]));
    return yield* read(id);
  });
  const legacy = Effect.fn("PeerAuthority.legacy", { attributes: routineSpan })(function* (
    threadId: ThreadId,
  ) {
    yield* permanentForThread(threadId);
    const rows = yield* sql<{
      session_id: string;
      ceiling_json: string;
    }>`SELECT session_id, ceiling_json FROM peer_legacy_authority WHERE thread_id = ${threadId}`.pipe(
      Effect.mapError(unavailable),
    );
    if (!rows[0]) return undefined;
    (yield* GrantReads)?.add(rows[0].session_id);
    return {
      sessionId: rows[0].session_id,
      ceiling: yield* decodeStoredCeiling(rows[0].ceiling_json).pipe(Effect.mapError(unavailable)),
    };
  });
  const enrolledSessions = new Map<
    string,
    {
      readonly environmentId: string;
      readonly generation: string;
      readonly automationVersion: number;
      readonly credentialIdentity: string | null;
    }
  >();
  const grantCache = new Map<string, PeerGrant>();
  const makeVerificationCacheState = (): VerificationCacheState => ({
    sessions: new Map(),
    enrolled: new Set(),
    records: new Map(),
    validations: new Map(),
    targets: new Map(),
    launchedTargets: new Map(),
  });
  const withVerificationCache: NonNullable<PeerAuthority["Service"]["withVerificationCache"]> = (
    effect,
  ) =>
    Effect.flatMap(VerificationCache, (existing) =>
      existing !== undefined
        ? effect
        : Effect.provideService(effect, VerificationCache, makeVerificationCacheState()),
    );
  const withFreshVerificationCache = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.suspend(() =>
      Effect.provideService(effect, VerificationCache, makeVerificationCacheState()),
    );
  const withoutVerificationCache: NonNullable<
    PeerAuthority["Service"]["withoutVerificationCache"]
  > = (effect) => Effect.provideService(effect, VerificationCache, undefined);
  const activeSession = Effect.fn("PeerAuthority.activeSession", { attributes: routineSpan })(
    function* (sessionId: string) {
      const cache = yield* VerificationCache;
      if (cache !== undefined && cache.sessions.has(sessionId)) {
        const cached = cache.sessions.get(sessionId);
        if (cached !== null && cached !== undefined) return yield* cached;
        return;
      }
      const rows = yield* sql<{
        readonly revoked_at: string | null;
        readonly expires_at: string;
      }>`SELECT revoked_at, expires_at FROM auth_sessions WHERE session_id = ${sessionId}`.pipe(
        NodeSqliteClient.readOnly,
        Effect.mapError(unavailable),
      );
      const row = rows[0];
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      const expiresMs = row === undefined ? Number.NaN : Date.parse(row.expires_at);
      if (row !== undefined && Number.isNaN(expiresMs)) return yield* unavailable();
      if (row === undefined || row.revoked_at !== null || expiresMs <= nowMs) {
        const error = denied("The peer grant expired or was revoked.");
        cache?.sessions.set(sessionId, error);
        return yield* error;
      }
      cache?.sessions.set(sessionId, null);
    },
  );
  const nativeViewerSession = Effect.fn("PeerAuthority.nativeViewerSession", {
    attributes: routineSpan,
  })(function* (
    sessionId: AuthSessionId,
    readOnly: boolean,
    capability: "device" | "preview" = "device",
  ) {
    yield* activeSession(sessionId);
    const session = yield* authSessions.getById({ sessionId }).pipe(Effect.mapError(unavailable));
    if (Option.isNone(session)) return yield* denied("The original native client is unavailable.");
    yield* rejectMcpClientAudience(session.value).pipe(
      Effect.mapError(() => denied("An MCP agent cannot claim native human viewing authority.")),
    );
    if (
      !session.value.scopes.includes("orchestration:read") ||
      (!readOnly &&
        !session.value.scopes.includes(
          capability === "preview" ? "preview:operate" : "orchestration:operate",
        ))
    )
      return yield* denied("The original native client no longer permits this viewer operation.");
  });
  const grant = Effect.fn("PeerAuthority.grant", { attributes: routineSpan })(function* (
    sessionId: string,
  ) {
    (yield* GrantReads)?.add(sessionId);
    yield* activeSession(sessionId);
    const cached = grantCache.get(sessionId);
    if (cached !== undefined) return cached;
    const rows = yield* sql<{
      grant_json: string;
    }>`SELECT grant_json FROM peer_authority_sessions WHERE session_id = ${sessionId}`.pipe(
      Effect.mapError(unavailable),
    );
    if (!rows[0]) return yield* denied("The link has not negotiated peer authority.");
    const decoded = yield* decodeGrant(rows[0].grant_json).pipe(Effect.mapError(unavailable));
    grantCache.set(sessionId, decoded);
    return decoded;
  });
  const enroll: PeerAuthority["Service"]["enroll"] = Effect.fn("PeerAuthority.enroll", {
    attributes: routineSpan,
  })(function* (scope, peer, credentialIdentity) {
    if (scope.client?.linked !== true)
      return yield* denied("Only an authenticated peer can open a control channel.");
    const sessionId = scope.client.sessionId;
    const cache = yield* VerificationCache;
    const enrollKey =
      peer.automationVersion === 1 && credentialIdentity !== undefined
        ? undefined
        : `${sessionId}\0${peer.environmentId}\0${peer.generation}`;
    if (enrollKey !== undefined && cache?.enrolled.has(enrollKey)) return;
    yield* activeSession(sessionId);
    if (peer.environmentId === here)
      return yield* denied("A peer cannot bind this environment to itself.");
    const cached = enrolledSessions.get(sessionId);
    if (cached !== undefined) {
      if (peer.automationVersion === 1 && credentialIdentity !== undefined) {
        if (cached.credentialIdentity !== null && cached.credentialIdentity !== credentialIdentity)
          return yield* denied("The recovery credential does not match its original session.");
        if (cached.automationVersion !== 1 || cached.credentialIdentity !== credentialIdentity) {
          yield* sql`UPDATE peer_authority_sessions SET automation_version=1,credential_identity=${credentialIdentity} WHERE session_id=${sessionId}`.pipe(
            Effect.mapError(unavailable),
          );
          enrolledSessions.set(sessionId, {
            ...cached,
            automationVersion: 1,
            credentialIdentity,
          });
        }
      }
      if (cached.environmentId !== peer.environmentId || cached.generation !== peer.generation)
        return yield* denied(
          "The authenticated link identity does not match its durable generation.",
        );
      if (enrollKey !== undefined) cache?.enrolled.add(enrollKey);
      return;
    }
    const existing = yield* sql<{
      environment_id: string;
      generation: string;
      automation_version: number;
      credential_identity: string | null;
    }>`SELECT environment_id, generation, automation_version, credential_identity FROM peer_authority_sessions WHERE session_id = ${sessionId}`.pipe(
      Effect.mapError(unavailable),
    );
    let row = existing[0];
    if (row === undefined) {
      // A link its owner created with full access trusts this peer fully from the start.
      const initial: PeerGrant = {
        sessionId: AuthSessionId.make(sessionId),
        ...uniformPeerGrant(scope.client.access === "full-access"),
      };
      yield* sql`INSERT INTO peer_authority_sessions (session_id, environment_id, generation, grant_json) VALUES (${sessionId}, ${peer.environmentId}, ${peer.generation}, ${json(initial)}) ON CONFLICT DO NOTHING`.pipe(
        Effect.mapError(unavailable),
      );
      const reloaded = yield* sql<{
        environment_id: string;
        generation: string;
        automation_version: number;
        credential_identity: string | null;
      }>`SELECT environment_id, generation, automation_version, credential_identity FROM peer_authority_sessions WHERE session_id = ${sessionId}`.pipe(
        Effect.mapError(unavailable),
      );
      row = reloaded[0];
    }
    if (row === undefined) return yield* unavailable();
    let automationVersion = row.automation_version;
    let storedCredentialIdentity = row.credential_identity;
    if (peer.automationVersion === 1 && credentialIdentity !== undefined) {
      if (storedCredentialIdentity !== null && storedCredentialIdentity !== credentialIdentity)
        return yield* denied("The recovery credential does not match its original session.");
      if (automationVersion !== 1 || storedCredentialIdentity !== credentialIdentity) {
        yield* sql`UPDATE peer_authority_sessions SET automation_version=1,credential_identity=${credentialIdentity} WHERE session_id=${sessionId}`.pipe(
          Effect.mapError(unavailable),
        );
        automationVersion = 1;
        storedCredentialIdentity = credentialIdentity;
      }
    }
    enrolledSessions.set(sessionId, {
      environmentId: row.environment_id,
      generation: row.generation,
      automationVersion,
      credentialIdentity: storedCredentialIdentity,
    });
    if (row.environment_id !== peer.environmentId || row.generation !== peer.generation)
      return yield* denied(
        "The authenticated link identity does not match its durable generation.",
      );
    if (enrollKey !== undefined) cache?.enrolled.add(enrollKey);
  });
  interface TransientControlFrame {
    readonly frame: Frame;
    readonly frameJson: string;
    deliveredBy: "stream" | "poll" | null;
    answer: typeof Answer.fields.result.Type | undefined;
  }
  const transientFrames = new Map<string, Map<string, TransientControlFrame>>();
  const transientSemaphores = new Map<string, Semaphore.Semaphore>();
  const transientSemaphoreFor = (sessionId: string) => {
    let sem = transientSemaphores.get(sessionId);
    if (sem === undefined) {
      sem = Semaphore.makeUnsafe(24);
      transientSemaphores.set(sessionId, sem);
    }
    return sem;
  };
  const resetTransientDelivery = Effect.fn("PeerAuthority.resetTransientDelivery")(function* (
    sessionId: string,
    onlyTransport?: "stream",
  ) {
    const mailbox = transientFrames.get(sessionId);
    if (mailbox === undefined || mailbox.size === 0) return;
    let reset = false;
    for (const entry of mailbox.values()) {
      if (
        entry.answer === undefined &&
        entry.deliveredBy !== null &&
        (onlyTransport === undefined || entry.deliveredBy === onlyTransport)
      ) {
        entry.deliveredBy = null;
        reset = true;
      }
    }
    if (reset) yield* wake(`session:${sessionId}`);
  });
  const onControlStreamOpen: NonNullable<PeerAuthority["Service"]["onControlStreamOpen"]> = (
    sessionId,
  ) => resetTransientDelivery(sessionId);
  const onControlStreamClose: NonNullable<PeerAuthority["Service"]["onControlStreamClose"]> = (
    sessionId,
  ) => resetTransientDelivery(sessionId, "stream");
  const ask = Effect.fn("PeerAuthority.ask")(function* (
    sessionId: string,
    frame: Frame,
    pendingReceipt?: unknown,
  ) {
    yield* activeSession(sessionId);
    if (frame.body.type === "validate" && pendingReceipt === undefined) {
      const serialized = json(frame);
      const semaphore = transientSemaphoreFor(sessionId);
      return yield* semaphore.withPermits(1)(
        Effect.gen(function* () {
          const responseSignal = yield* signalFor(`frame:${frame.id}`);
          return yield* Effect.gen(function* () {
            let mailbox = transientFrames.get(sessionId);
            if (mailbox === undefined) {
              mailbox = new Map();
              transientFrames.set(sessionId, mailbox);
            }
            const existing = mailbox.get(frame.id);
            let entry: TransientControlFrame;
            if (existing !== undefined) {
              if (existing.frameJson !== serialized)
                return yield* denied("The control request identity was reused with changed input.");
              entry = existing;
            } else {
              if (mailbox.size >= 32) return yield* unavailable();
              entry = { frame, frameJson: serialized, deliveredBy: null, answer: undefined };
              mailbox.set(frame.id, entry);
            }
            yield* wake(`session:${sessionId}`);
            if (entry.answer === undefined) {
              yield* wait(`frame:${frame.id}`, responseSignal, 25_000);
            }
            if (entry.answer === undefined) return yield* unavailable();
            yield* activeSession(sessionId);
            if (!entry.answer.ok) return yield* denied(entry.answer.message);
            return entry.answer.value;
          }).pipe(
            Effect.ensuring(releaseSignal(`frame:${frame.id}`, responseSignal)),
            Effect.ensuring(
              Effect.sync(() => {
                const mailbox = transientFrames.get(sessionId);
                if (mailbox === undefined) return;
                mailbox.delete(frame.id);
                if (mailbox.size === 0) transientFrames.delete(sessionId);
              }),
            ),
          );
        }),
      );
    }
    const responseSignal = yield* signalFor(`frame:${frame.id}`);
    return yield* Effect.gen(function* () {
      yield* sql`INSERT INTO peer_control_frames (id, session_id, frame_json)
        SELECT ${frame.id}, ${sessionId}, ${json(frame)}
        WHERE (SELECT COUNT(*) FROM peer_control_frames WHERE session_id = ${sessionId} AND answer_json IS NULL) < 32
        ON CONFLICT DO NOTHING`.pipe(Effect.mapError(unavailable));
      const stored = yield* sql<{
        frame_json: string;
      }>`SELECT frame_json FROM peer_control_frames WHERE id = ${frame.id} AND session_id = ${sessionId}`.pipe(
        Effect.mapError(unavailable),
      );
      if (stored[0] === undefined) return yield* unavailable();
      if (stored[0].frame_json !== json(frame))
        return yield* denied("The control request identity was reused with changed input.");
      yield* wake(`session:${sessionId}`);
      const answer = () =>
        sql<{
          answer_json: string | null;
        }>`SELECT answer_json FROM peer_control_frames WHERE id = ${frame.id} AND session_id = ${sessionId}`.pipe(
          Effect.mapError(unavailable),
        );
      let rows = yield* answer();
      if (rows[0]?.answer_json == null) {
        yield* wait(
          `frame:${frame.id}`,
          responseSignal,
          pendingReceipt === undefined ? 25_000 : 1_000,
        );
        rows = yield* answer();
      }
      if (rows[0]?.answer_json == null)
        return pendingReceipt === undefined ? yield* unavailable() : pendingReceipt;
      yield* activeSession(sessionId);
      const result = yield* decodeAnswer(rows[0].answer_json).pipe(Effect.mapError(unavailable));
      if (!result.ok) return yield* denied(result.message);
      return result.value;
    }).pipe(
      Effect.ensuring(releaseSignal(`frame:${frame.id}`, responseSignal)),
      Effect.ensuring(
        frame.body.type === "validate" ||
          frame.body.type === "capture-automation" ||
          frame.body.type === "capture-legacy-automation" ||
          frame.body.type === "request-actor" ||
          frame.body.type === "request-ancestry" ||
          frame.body.type === "secret-origin"
          ? sql`DELETE FROM peer_control_frames WHERE id = ${frame.id} AND session_id = ${sessionId}`.pipe(
              Effect.orDie,
            )
          : Effect.void,
      ),
    );
  });
  const recordAnswer = Effect.fn("PeerAuthority.recordAnswer")(function* (
    sessionId: string,
    answer: typeof Answer.Type,
  ) {
    yield* sql`UPDATE peer_control_frames SET answer_json = ${json(answer.result)} WHERE id = ${answer.id} AND session_id = ${sessionId} AND answer_json IS NULL`.pipe(
      Effect.mapError(unavailable),
    );
    yield* wake(`frame:${answer.id}`);
  });
  const exchange: PeerAuthority["Service"]["exchange"] = Effect.fn("PeerAuthority.exchange")(
    function* (scope, input, transport = "poll") {
      if (input.answers.length > 32) return yield* denied("Too many peer control answers.");
      yield* enroll(scope, input);
      if (scope.client?.linked !== true) return yield* denied("An authenticated peer is required.");
      const sessionId = scope.client.sessionId;
      const mailbox = transientFrames.get(sessionId);
      for (const answer of input.answers) {
        const entry = mailbox?.get(answer.id);
        if (entry !== undefined) {
          if (entry.answer === undefined) entry.answer = answer.result;
          yield* wake(`frame:${answer.id}`);
          continue;
        }
        yield* recordAnswer(sessionId, answer);
      }
      const skipTransientDelivery = input.wait === false && input.answers.length > 0;
      if (!skipTransientDelivery && transport === "poll" && mailbox !== undefined) {
        // A peer falling back from a lost or half-open SSE stream to POST polling
        // must immediately recover any unacknowledged frames previously sent over SSE.
        for (const entry of mailbox.values()) {
          if (entry.answer === undefined && entry.deliveredBy === "stream") {
            entry.deliveredBy = null;
          }
        }
      }
      const takeTransient = (): Array<Frame> => {
        if (skipTransientDelivery) return [];
        const current = transientFrames.get(sessionId);
        if (current === undefined || current.size === 0) return [];
        const frames: Array<Frame> = [];
        for (const entry of current.values()) {
          if (entry.answer === undefined && entry.deliveredBy === null) {
            entry.deliveredBy = transport;
            frames.push(entry.frame);
            if (frames.length >= 32) break;
          }
        }
        return frames;
      };
      const pending = (limit: number) =>
        limit <= 0
          ? Effect.succeed([] as ReadonlyArray<{ frame_json: string; cursor: number }>)
          : sql<{
              frame_json: string;
              cursor: number;
            }>`SELECT rowid AS cursor, frame_json FROM peer_control_frames WHERE session_id = ${sessionId} AND answer_json IS NULL AND rowid > ${input.after ?? 0} ORDER BY rowid LIMIT ${limit}`.pipe(
              Effect.mapError(unavailable),
            );
      const pendingSignal =
        input.wait === false ? undefined : yield* signalFor(`session:${sessionId}`);
      return yield* Effect.gen(function* () {
        let transient = takeTransient();
        let rows = yield* pending(32 - transient.length);
        if (transient.length === 0 && rows.length === 0 && pendingSignal !== undefined) {
          yield* wait(`session:${sessionId}`, pendingSignal, 20_000);
          transient = takeTransient();
          rows = yield* pending(32 - transient.length);
        }
        yield* activeSession(sessionId);
        const durableFrames = yield* Effect.forEach(rows, (row) =>
          decodeFrame(row.frame_json).pipe(Effect.mapError(unavailable)),
        );
        return {
          frames: transient.length === 0 ? durableFrames : [...transient, ...durableFrames],
          cursor: rows.at(-1)?.cursor ?? input.after ?? 0,
        };
      }).pipe(
        Effect.ensuring(
          pendingSignal === undefined
            ? Effect.void
            : releaseSignal(`session:${sessionId}`, pendingSignal),
        ),
      );
    },
  );
  const stopTarget = Effect.fn("PeerAuthority.stopTarget")(function* (threadId: ThreadId) {
    const owner = yield* forThread(threadId);
    return { threadId, recordIds: owner === undefined ? [] : [owner.id] };
  });
  /** Narrows a Stop to one of its threads, so a thread it may not stop holds back no other. */
  const stopRecordFor = Effect.fn("PeerAuthority.stopRecordFor")(function* (
    record: ExecutionRecord,
    threadId: ThreadId,
  ) {
    if ("certificateId" in record || record.context?.type !== "task-stop") return record;
    const context = record.context;
    const reached = yield* isStopTarget(context, threadId).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
      Effect.mapError(unavailable),
    );
    if (!reached) return yield* denied("The effect is outside the stop's task.");
    const target =
      context.targets.find((item) => item.threadId === threadId) ?? (yield* stopTarget(threadId));
    return { ...record, context: { ...context, targets: [target] } };
  });
  const validateStopIntent = Effect.fn("PeerAuthority.validateStopIntent")(function* (
    control: StopControl,
    peer: EnvironmentId,
    generation: string,
  ) {
    const pair = control.pair;
    if (pair.parentEnvironmentId !== here || pair.childEnvironmentId !== peer)
      return yield* denied("The stop obligation belongs to another audience.");
    const rows = yield* sql<{
      record_id: string;
      pair_json: string;
    }>`SELECT record_id,pair_json FROM peer_return_pairs WHERE task_id=${pair.taskId}`.pipe(
      Effect.mapError(unavailable),
    );
    if (rows[0]?.pair_json !== json(pair)) return yield* denied("Unknown stop obligation pair.");
    const launch = yield* readInteractive(rows[0]!.record_id);
    if (launch.peer.environmentId !== peer || launch.peer.generation !== generation)
      return yield* denied("The stop obligation belongs to another generation.");
    yield* validateReturn(launch);
    const parent = yield* threads
      .getThreadRecords(pair.parentThreadId, ["subagents"], { subagentIds: [pair.taskId] })
      .pipe(Effect.mapError(unavailable));
    const task = parent.subagents.find((t) => t.id === pair.taskId);
    if (
      parent.thread.deletedAt !== null ||
      parent.thread.archivedAt !== null ||
      task?.remoteChild?.threadId !== pair.childThreadId ||
      task.remoteChild.environmentId !== peer ||
      task.remoteChild.launch?.linkIdentity !== generation
    )
      return yield* denied("The stop relationship was retired.");
    const intents = yield* sql<{
      reason: string | null;
    }>`SELECT DISTINCT json_extract(payload_json,'$.remoteChild.stop.reason') AS reason FROM ${threadEvents} AND stream_id=${pair.parentThreadId} AND event_type='subagent.updated' AND json_extract(payload_json,'$.id')=${pair.taskId} AND json_extract(payload_json,'$.remoteChild.stop.requestId')= ${control.requestId}`.pipe(
      Effect.mapError(unavailable),
    );
    if (intents.length === 0) return yield* denied("No durable stop obligation was accepted.");
    for (const intent of intents) {
      if (intent.reason !== (control.reason ?? null))
        return yield* denied("The stop request identity has conflicting semantics.");
    }
    return launch;
  });
  const currentCapabilities = Effect.fn("PeerAuthority.currentCapabilities")(function* (
    capabilities: PeerCeiling["capabilities"],
    projectId: OrchestrationV2ThreadShell["projectId"],
  ) {
    if (Option.isNone(policySettings)) return capabilities;
    const current = yield* policySettings.value.getSettings.pipe(Effect.mapError(unavailable));
    const effective = resolveProjectSettings(current, projectId).settings;
    return capabilities.filter((name) =>
      name === "preview"
        ? effective.enableAgentBrowserAccess
        : name === "device"
          ? effective.enableAgentDeviceAccess
          : true,
    );
  });
  type Coverage = ReadonlyMap<string, Automation.AcceptedGraph["records"][number]> & {
    readonly executions: ReadonlySet<string>;
    readonly callerThreadId?: ThreadId | undefined;
    readonly hasActiveLaunch?: boolean;
    readonly effectId?: string | undefined;
    readonly effectRunId?: RunId | undefined;
  };
  const emptyCoverage = (): Coverage =>
    Object.assign(new Map<string, Automation.AcceptedGraph["records"][number]>(), {
      executions: new Set<string>(),
    });
  const coverageFor: (
    record: ExecutionRecord,
    callerThreadId?: ThreadId,
    effectContext?: { readonly effectId: string; readonly effectRunId?: RunId | undefined },
  ) => Effect.Effect<Coverage, OrchestratorMcpFailure> = Effect.fn("PeerAuthority.coverageFor")(
    function* (
      record: ExecutionRecord,
      callerThreadId?: ThreadId,
      effectContext?: { readonly effectId: string; readonly effectRunId?: RunId | undefined },
    ) {
      const covered = new Map<string, Automation.AcceptedGraph["records"][number]>();
      const pending = [record];
      const seen = new Set<string>();
      const certificates: Extract<ExecutionRecord, { readonly certificateId: string }>[] = [];
      const executions = new Set<string>();
      while (pending.length !== 0) {
        const next = pending.pop()!;
        if (seen.has(next.id)) continue;
        seen.add(next.id);
        if (seen.size > 256) return yield* denied("The automation contributor bound was exceeded.");
        if ("certificateId" in next) {
          if (next.kind === "automation-execution") certificates.push(next);
        } else if (next.context !== undefined) {
          const context = next.context;
          const ids =
            context.type === "run-inputs" || context.type === "task-stop"
              ? [
                  ...context.recordIds,
                  ...(context.type === "task-stop"
                    ? context.targets.flatMap((target) => target.recordIds)
                    : []),
                ]
              : context.type === "owned-thread"
                ? [context.creationRecordId, context.runRecordId]
                : [context.runRecordId];
          for (const id of ids) pending.push(yield* read(id));
        }
      }
      const failures: {
        record: Extract<ExecutionRecord, { readonly certificateId: string }>;
        error: OrchestratorMcpFailure;
      }[] = [];
      for (const next of certificates) {
        const claimed = yield* Effect.result(automation.claim(next.certificateId));
        if (claimed._tag === "Failure") {
          failures.push({ record: next, error: claimed.failure });
          continue;
        }
        const certificate = claimed.success;
        executions.add(certificate.id);
        if (certificate.audience !== here || certificate.binding.projectId !== next.projectId)
          return yield* denied("The automation authority belongs to another destination.");
        for (const node of certificate.graph.records) {
          if (node.environmentId !== here) continue;
          const previous = covered.get(node.record.id);
          if (previous !== undefined && json(previous.record) !== json(node.record))
            return yield* denied("Automation contributors have conflicting immutable facts.");
          covered.set(
            node.record.id,
            previous === undefined
              ? node
              : {
                  ...node,
                  ceiling: intersect(previous.ceiling, node.ceiling),
                  expiresAt:
                    previous.expiresAt === null
                      ? node.expiresAt
                      : node.expiresAt === null
                        ? previous.expiresAt
                        : Math.min(previous.expiresAt, node.expiresAt),
                },
          );
        }
      }
      for (const failure of failures) {
        const frozen = covered.get(failure.record.id);
        if (frozen === undefined || json(frozen.record) !== json(failure.record))
          return yield* failure.error;
      }
      return Object.assign(covered, {
        executions,
        callerThreadId,
        ...(effectContext === undefined
          ? {}
          : { effectId: effectContext.effectId, effectRunId: effectContext.effectRunId }),
      });
    },
  );
  const hasLiveRetainedScheduleObligation = Effect.fn(
    "PeerAuthority.hasLiveRetainedScheduleObligation",
  )(function* (record: InteractiveAuthority, retained: RetainedSchedule) {
    const now = yield* Clock.currentTimeMillis;
    const obligation = yield* sql<{
      dependency_id: string;
    }>`SELECT dependency_id FROM fork_automation_obligations
      WHERE originating = 1
        AND pending = 0
        AND ack_json IS NULL
        AND (expires_at IS NULL OR expires_at > ${now})
        AND next_environment_id = ${record.peer.environmentId}
        AND next_generation = ${record.peer.generation}
        AND json_extract(dependency_json, '$.sourceEnvironmentId') = ${here}
        AND json_extract(dependency_json, '$.destinationEnvironmentId') = ${retained.audience}
        AND json_extract(dependency_json, '$.certificateId') = ${retained.certificateId}
        AND json_extract(dependency_json, '$.recordId') = ${record.id}
        AND json_extract(dependency_json, '$.resourceId') = ${retained.resourceId}
        AND json_extract(dependency_json, '$.grantGeneration') = ${record.peer.generation}
      LIMIT 1`.pipe(Effect.mapError(unavailable));
    return obligation.length === 1;
  });
  const hasLiveRetainedScheduleContributor = Effect.fn(
    "PeerAuthority.hasLiveRetainedScheduleContributor",
  )(function* (
    record: InteractiveAuthority,
    thread: OrchestrationV2ThreadShell,
    retained: RetainedSchedule,
  ) {
    if (record.originRunId === null) return false;
    if (!(yield* hasLiveRetainedScheduleObligation(record, retained))) return false;
    const retired = yield* isThreadRetired(thread.id).pipe(
      Effect.provideService(ProjectionStore.ProjectionStoreV2, threads),
      Effect.mapError(unavailable),
    );
    return !retired;
  });
  const supersedingEnvelopeFor = Effect.fn("PeerAuthority.supersedingEnvelopeFor")(function* (
    created: ExecutionRecord,
    run: ExecutionRecord,
  ): Effect.fn.Return<SupersedingRunInfo | undefined, OrchestratorMcpFailure> {
    if (
      !("envelope" in created) ||
      created.sessionId === null ||
      created.context !== undefined ||
      created.envelope.pair !== undefined
    )
      return undefined;
    if ("envelope" in run && run.context === undefined)
      return run.sessionId === created.sessionId && run.envelope.pair === undefined
        ? { envelope: run.envelope, localRecordId: run.id }
        : undefined;
    if (run.context?.type === "run-inputs") {
      let fallback: SupersedingRunInfo | undefined;
      for (const id of run.context.recordIds) {
        const member = yield* read(id);
        if (
          "envelope" in member &&
          member.context === undefined &&
          member.sessionId === created.sessionId &&
          member.envelope.pair === undefined
        ) {
          if (
            created.envelope.requestOwner !== undefined &&
            member.envelope.requestOwner?.namespace === created.envelope.requestOwner.namespace
          )
            return { envelope: member.envelope, localRecordId: member.id };
          fallback ??= { envelope: member.envelope, localRecordId: member.id };
        }
      }
      return fallback;
    }
    return undefined;
  });
  const isDelegatedTaskStopped = (task: OrchestrationV2Subagent) =>
    task.status === "cancelled" ||
    task.status === "interrupted" ||
    task.remoteChild?.stop?.state === "acknowledged" ||
    task.remoteChild?.stop?.state === "confirmed" ||
    task.remoteChild?.stop?.state === "not_started" ||
    (task.result !== null &&
      ((task.remoteChild?.stop !== undefined && task.remoteChild.stop.state !== "refused") ||
        ((task.remoteChild?.stopCount ?? 0) > 0 && task.remoteChild?.stop?.state !== "refused")));
  const targetThreadFor = Effect.fn("PeerAuthority.targetThreadFor")(function* (recordId: string) {
    const cache = yield* VerificationCache;
    if (cache !== undefined && cache.targets.has(recordId)) return cache.targets.get(recordId);
    const rows = yield* sql<{
      thread_id: ThreadId;
    }>`SELECT thread_id FROM peer_record_targets WHERE record_id = ${recordId}`.pipe(
      Effect.mapError(unavailable),
    );
    const found = rows[0]?.thread_id;
    cache?.targets.set(recordId, found);
    return found;
  });
  const isLaunchedTargetOf = Effect.fn("PeerAuthority.isLaunchedTargetOf")(function* (
    record: InteractiveAuthority,
    targetThreadId: ThreadId,
  ) {
    if (record.localThreadId === null || record.pair !== undefined) return false;
    const cache = yield* VerificationCache;
    const key = `${record.localThreadId}\0${record.peer.environmentId}\0${record.peer.generation}\0${targetThreadId}`;
    if (cache !== undefined && cache.launchedTargets.has(key))
      return cache.launchedTargets.get(key) === true;
    const rows = yield* sql<{
      record_id: string;
    }>`SELECT record_id FROM peer_record_targets WHERE thread_id = ${targetThreadId}`.pipe(
      Effect.mapError(unavailable),
    );
    let matched = false;
    for (const row of rows) {
      const candidate = yield* read(row.record_id).pipe(Effect.option);
      if (
        Option.isSome(candidate) &&
        "envelope" in candidate.value &&
        candidate.value.sessionId === null &&
        candidate.value.tool === "t3_thread_launch" &&
        candidate.value.pair === undefined &&
        candidate.value.originRunId !== null &&
        candidate.value.localThreadId === record.localThreadId &&
        candidate.value.peer.environmentId === record.peer.environmentId &&
        candidate.value.peer.generation === record.peer.generation
      ) {
        matched = true;
        break;
      }
    }
    cache?.launchedTargets.set(key, matched);
    return matched;
  });
  const isActiveRunStatus = (status: string | undefined, allowQueued = false) =>
    status === "preparing" ||
    status === "starting" ||
    status === "running" ||
    status === "waiting" ||
    (allowQueued && status === "queued");
  // Matches direct equality or a run-inputs conjunction where every contributor
  // shares both the peer sessionId and originating requestOwner.namespace (preserving
  // foreign-thread steer and joint-peer denials).
  const recordMatchesSamePeer = Effect.fn("PeerAuthority.recordMatchesSamePeer")(function* (
    ownerRecordId: string,
    targetRecordId: string,
  ) {
    if (ownerRecordId === targetRecordId) return true;
    const owner = yield* read(ownerRecordId).pipe(Effect.option);
    if (Option.isNone(owner) || owner.value.context?.type !== "run-inputs") return false;
    if (!owner.value.context.recordIds.includes(targetRecordId)) return false;
    const target = yield* read(targetRecordId).pipe(Effect.option);
    if (Option.isNone(target) || !("envelope" in target.value) || target.value.sessionId === null)
      return false;
    const targetNamespace = target.value.envelope.requestOwner?.namespace;
    if (targetNamespace === undefined) return false;
    for (const id of owner.value.context.recordIds) {
      const member = yield* read(id).pipe(Effect.option);
      if (
        Option.isNone(member) ||
        !("envelope" in member.value) ||
        member.value.context !== undefined ||
        member.value.sessionId !== target.value.sessionId ||
        member.value.envelope.requestOwner?.namespace !== targetNamespace
      )
        return false;
    }
    return true;
  });
  const isRunOwnedByPeerRecord = Effect.fn("PeerAuthority.isRunOwnedByPeerRecord")(function* (
    threadId: ThreadId,
    runId: RunId,
    targetRecordId: string,
    allowQueued = false,
  ) {
    let run = yield* threads.getRun(threadId, runId);
    if (!isActiveRunStatus(run?.status, allowQueued)) return false;
    const visited = new Set<RunId>();
    let owner: string | undefined;
    while (run !== undefined && !visited.has(run.id)) {
      visited.add(run.id);
      const [mapped] = yield* sql<{
        record_id: string;
      }>`SELECT record_id FROM peer_run_authority WHERE run_id = ${run.id}`;
      if (run.id === runId) {
        if (mapped === undefined) return false;
        if (!(yield* recordMatchesSamePeer(mapped.record_id, targetRecordId))) return false;
        owner = mapped.record_id;
      } else if (mapped?.record_id !== owner) {
        return false;
      }
      const source = run.restartContinuationOfRunId ?? run.forkPrismContinuationSourceRunId;
      if (source === undefined) return run.ordinal >= 1;
      run = yield* threads.getRun(threadId, source);
    }
    return false;
  }, Effect.mapError(unavailable));
  // The origin verifies the exact launch target (including same-ancestor sends
  // targeting a thread that ancestor launched). Unattributed runs and foreign
  // threads still fail.
  const activeLaunch = Effect.fn("PeerAuthority.activeLaunch")(function* (
    recordId: string,
    coverage: Coverage,
  ) {
    // The creation binding predates any descendants that inherit the same record.
    const [birth] = yield* sql<{
      thread_id: ThreadId;
    }>`SELECT thread_id FROM peer_thread_authority WHERE record_id=${recordId} ORDER BY rowid LIMIT 1`.pipe(
      Effect.mapError(unavailable),
    );
    if (birth !== undefined) {
      // A local child can keep working while its launcher is idle. Never borrow
      // the activity of a parent or sibling for a known caller.
      const threadId = coverage.callerThreadId ?? birth.thread_id;
      const target = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
      if (target === null || target.deletedAt !== null || target.archivedAt !== null)
        return undefined;
      const visited = new Set<ThreadId>();
      let current = target;
      while (current.id !== birth.thread_id) {
        if (visited.has(current.id) || current.lineage.parentThreadId === null) return undefined;
        visited.add(current.id);
        const binding =
          yield* sql`SELECT 1 FROM peer_thread_authority WHERE thread_id=${current.id} AND record_id=${recordId}`.pipe(
            Effect.mapError(unavailable),
          );
        if (binding.length === 0) return undefined;
        const parent = yield* threads
          .getThreadShell(current.lineage.parentThreadId)
          .pipe(Effect.mapError(unavailable));
        if (!parent || parent.deletedAt !== null || parent.archivedAt !== null) return undefined;
        current = parent;
      }
      // A verified active remote target carries activity across intermediate hops
      // even when the intermediate hop is idle or busy on another run.
      if (coverage.hasActiveLaunch) return { threadId: birth.thread_id, runId: null };
      const runId =
        coverage.effectRunId ??
        target.activeRunId ??
        (target.activityRunStatus === "waiting" ? target.latestRunId : null);
      if (
        runId === null ||
        !(yield* isOwnerRun(threadId, runId, recordId, coverage.effectRunId !== undefined))
      )
        return undefined;
      return { threadId: birth.thread_id, runId };
    }
    // Same-ancestor follow-up send (run/effect bound) or a local child spawned during it.
    const threadId = coverage.callerThreadId;
    if (threadId === undefined) return undefined;
    const target = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
    if (target === null || target.deletedAt !== null || target.archivedAt !== null)
      return undefined;
    const visited = new Set<ThreadId>();
    let current = target;
    let childBindingRecordId: string | undefined;
    while (!visited.has(current.id)) {
      visited.add(current.id);
      const [binding] = yield* sql<{
        record_id: string;
      }>`SELECT record_id FROM peer_thread_authority WHERE thread_id=${current.id}`.pipe(
        Effect.mapError(unavailable),
      );
      if (binding === undefined) break;
      const boundRecord = yield* read(binding.record_id).pipe(Effect.option);
      const isChildOfSend =
        Option.isSome(boundRecord) &&
        boundRecord.value.context?.type === "owned-thread" &&
        boundRecord.value.context.threadId !== current.id &&
        (yield* recordMatchesSamePeer(boundRecord.value.context.runRecordId, recordId));
      if (!isChildOfSend) break;
      childBindingRecordId ??= binding.record_id;
      const nextParentId =
        current.lineage.parentThreadId ??
        (Option.isSome(boundRecord) && boundRecord.value.context?.type === "owned-thread"
          ? boundRecord.value.context.threadId
          : null);
      if (nextParentId === null) return undefined;
      const parent = yield* threads.getThreadShell(nextParentId).pipe(Effect.mapError(unavailable));
      if (!parent || parent.deletedAt !== null || parent.archivedAt !== null) return undefined;
      current = parent;
    }
    const sendTargetThreadId = current.id;
    if (coverage.hasActiveLaunch) return { threadId: sendTargetThreadId, runId: null };
    if (childBindingRecordId !== undefined) {
      const runId =
        coverage.effectRunId ??
        target.activeRunId ??
        (target.activityRunStatus === "waiting" ? target.latestRunId : null);
      if (
        runId === null ||
        !(yield* isOwnerRun(
          threadId,
          runId,
          childBindingRecordId,
          coverage.effectRunId !== undefined,
        ))
      )
        return undefined;
      return { threadId: sendTargetThreadId, runId };
    }
    if (coverage.effectId !== undefined) {
      const [eff] = yield* sql<{
        record_id: string;
      }>`SELECT record_id FROM peer_effect_authority WHERE effect_id = ${coverage.effectId}`.pipe(
        Effect.mapError(unavailable),
      );
      if (eff === undefined) return undefined;
      let ownsEffect = yield* recordMatchesSamePeer(eff.record_id, recordId);
      if (!ownsEffect) {
        const effRec = yield* read(eff.record_id).pipe(Effect.option);
        if (Option.isSome(effRec) && effRec.value.context?.type === "owned-thread") {
          ownsEffect = yield* recordMatchesSamePeer(effRec.value.context.runRecordId, recordId);
        }
      }
      if (!ownsEffect) return undefined;
      if (coverage.effectRunId !== undefined) {
        const run = yield* threads
          .getRun(threadId, coverage.effectRunId)
          .pipe(Effect.mapError(unavailable));
        if (!isActiveRunStatus(run?.status, true)) return undefined;
        const [mapped] = yield* sql<{
          record_id: string;
        }>`SELECT record_id FROM peer_run_authority WHERE run_id = ${coverage.effectRunId}`.pipe(
          Effect.mapError(unavailable),
        );
        if (mapped !== undefined && !(yield* recordMatchesSamePeer(mapped.record_id, recordId)))
          return undefined;
      }
      return { threadId: sendTargetThreadId, runId: coverage.effectRunId ?? null };
    }
    const runId =
      target.activeRunId ?? (target.activityRunStatus === "waiting" ? target.latestRunId : null);
    if (runId === null) return undefined;
    if (!(yield* isRunOwnedByPeerRecord(threadId, runId, recordId, false))) return undefined;
    return { threadId: sendTargetThreadId, runId };
  });
  const assertPinnedOwnerRun = Effect.fn("PeerAuthority.assertPinnedOwnerRun")(function* (
    threadId: ThreadId,
    ownerRunId: RunId,
    expectedRecordId: string,
  ) {
    const created = yield* permanentForThread(threadId);
    const caller = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
    if (
      created === undefined ||
      created.id !== expectedRecordId ||
      caller === null ||
      caller.deletedAt !== null ||
      caller.archivedAt !== null ||
      caller.activeRunId !== ownerRunId ||
      !(yield* isOwnerRun(threadId, ownerRunId))
    )
      return yield* denied("The original owner run is no longer active.");
    return caller;
  });
  const isOwnerMessage = Effect.fn("PeerAuthority.isOwnerMessage")(function* (
    threadId: ThreadId,
    messageId: MessageId,
    includeLifecycle = false,
  ) {
    const message = (yield* threads.getMessagesById(threadId, [messageId])).get(messageId);
    return (
      message?.role === "user" &&
      ((message.createdBy === "user" &&
        (message.creationSource === "web" || message.creationSource === "mobile")) ||
        (includeLifecycle &&
          message.createdBy === "agent" &&
          (message.creationSource === "server" || message.creationSource === "provider")))
    );
  });
  const isOwnerRun = Effect.fn("PeerAuthority.isOwnerRun")(function* (
    threadId: ThreadId,
    runId: RunId,
    launchRecordId?: string,
    allowQueued = false,
  ) {
    let run = yield* threads.getRun(threadId, runId);
    if (launchRecordId !== undefined && !isActiveRunStatus(run?.status, allowQueued)) return false;
    const visited = new Set<RunId>();
    // Recovery inherits the root input. Every hop must retain the same owner.
    let owner: string | undefined;
    while (run !== undefined && !visited.has(run.id)) {
      visited.add(run.id);
      const [mapped] = yield* sql<{
        record_id: string;
      }>`SELECT record_id FROM peer_run_authority WHERE run_id = ${run.id}`;
      if (run.id === runId) owner = mapped?.record_id;
      if (
        mapped?.record_id !== owner ||
        (owner !== undefined &&
          (launchRecordId === undefined || !(yield* recordMatchesSamePeer(owner, launchRecordId))))
      )
        return false;
      const source = run.restartContinuationOfRunId ?? run.forkPrismContinuationSourceRunId;
      if (source === undefined) {
        if (owner !== undefined) return run.ordinal >= 1;
        return (
          run.userMessageId != null &&
          (yield* isOwnerMessage(threadId, run.userMessageId, launchRecordId !== undefined))
        );
      }
      run = yield* threads.getRun(threadId, source);
    }
    return false;
  }, Effect.mapError(unavailable));
  const validate: (
    record: ExecutionRecord,
    stop?: StopValidation,
    coverage?: Coverage,
    purpose?: "local" | "interactive",
    replacements?: ReadonlyMap<string, Automation.AutomationCertificate>,
    capabilityView?: "operation" | "contributor",
    activeLaunchThreadId?: ThreadId,
  ) => Effect.Effect<PeerCeiling, OrchestratorMcpFailure> = Effect.fn("PeerAuthority.validate")(
    function* (
      record: ExecutionRecord,
      stop?: StopValidation,
      coverage?: Coverage,
      purpose: "local" | "interactive" = "local",
      replacements: ReadonlyMap<string, Automation.AutomationCertificate> = new Map(),
      capabilityView: "operation" | "contributor" = "operation",
      activeLaunchThreadId?: ThreadId,
    ) {
      const cache = yield* VerificationCache;
      const retainedForKey = yield* RetainedScheduleContext;
      const supersededForKey = yield* SupersedingRunContext;
      const cacheKey =
        cache !== undefined &&
        replacements.size === 0 &&
        (coverage === undefined || coverage.size === 0)
          ? [
              record.id,
              "certificateId" in record || record.context !== undefined || record.parentId !== null
                ? purpose
                : "",
              capabilityView,
              activeLaunchThreadId ?? "",
              coverage?.callerThreadId ?? "",
              coverage?.hasActiveLaunch ? "1" : "0",
              coverage?.effectId ?? "",
              coverage?.effectRunId ?? "",
              stop === undefined ? "" : json(stop),
              retainedForKey === undefined ? "" : json(retainedForKey),
              supersededForKey === undefined
                ? ""
                : `${supersededForKey.localRecordId ?? ""}:${supersededForKey.launchThreadId ?? ""}:${json(supersededForKey.envelope)}`,
            ].join("\0")
          : undefined;
      if (cache !== undefined && cacheKey !== undefined) {
        const inflight = cache.validations.get(cacheKey);
        if (inflight !== undefined) return yield* Deferred.await(inflight);
        const deferred = yield* Deferred.make<PeerCeiling, OrchestratorMcpFailure>();
        cache.validations.set(cacheKey, deferred);
        return yield* validateUncached(
          record,
          stop,
          coverage,
          purpose,
          replacements,
          capabilityView,
          activeLaunchThreadId,
        ).pipe(
          Effect.onExit((exit) => {
            if (exit._tag === "Success")
              return Deferred.succeed(deferred, exit.value).pipe(Effect.asVoid);
            cache.validations.delete(cacheKey);
            return Deferred.failCause(deferred, exit.cause).pipe(Effect.asVoid);
          }),
        );
      }
      return yield* validateUncached(
        record,
        stop,
        coverage,
        purpose,
        replacements,
        capabilityView,
        activeLaunchThreadId,
      );
    },
  );
  const validateUncached = Effect.fn("PeerAuthority.validateUncached")(function* (
    record: ExecutionRecord,
    stop?: StopValidation,
    coverage?: Coverage,
    purpose: "local" | "interactive" = "local",
    replacements: ReadonlyMap<string, Automation.AutomationCertificate> = new Map(),
    capabilityView: "operation" | "contributor" = "operation",
    activeLaunchThreadId?: ThreadId,
  ): Effect.fn.Return<PeerCeiling, OrchestratorMcpFailure> {
    if (
      "envelope" in record &&
      (record.tool === "device_viewer" ||
        record.tool === "preview_viewer" ||
        record.tool === "attachment_read")
    ) {
      if (
        record.sessionId !== null ||
        record.originClientId === null ||
        record.localThreadId !== null ||
        record.parentId !== null
      )
        return yield* denied("Native viewing requires its original authenticated client session.");
      yield* nativeViewerSession(
        record.originClientId,
        record.readOnly,
        record.tool === "preview_viewer" ? "preview" : "device",
      );
    }
    const accepted: Coverage =
      coverage ??
      (purpose === "local"
        ? yield* coverageFor(record)
        : Object.assign(new Map<string, Automation.AcceptedGraph["records"][number]>(), {
            executions: new Set<string>(),
          }));
    if ("certificateId" in record && record.kind === "automation-birth")
      yield* automation.birth(record.certificateId);
    const frozen = accepted.get(record.id);
    if (frozen !== undefined) {
      if (json(frozen.record) !== json(record))
        return yield* denied("The accepted contributor identity changed.");
      if (frozen.expiresAt !== null && frozen.expiresAt <= (yield* Clock.currentTimeMillis))
        return yield* denied("An accepted automation contributor has expired.");
      if ("envelope" in record && record.sessionId !== null) {
        const current = yield* grant(record.sessionId);
        return intersect(frozen.ceiling, {
          ...frozen.ceiling,
          resourceScope: current.resourceScope,
          onward: current.onward,
          capabilities: frozen.ceiling.capabilities.filter(
            (capability) =>
              (capability !== "preview" && capability !== "device") || current[capability],
          ),
        });
      }
      return frozen.ceiling;
    }
    if ("certificateId" in record) {
      const nextPurpose =
        record.kind === "automation-birth" && !accepted.executions.has(record.certificateId)
          ? "interactive"
          : purpose;
      const certificate =
        replacements.get(record.certificateId) ??
        (yield* record.kind === "automation-birth"
          ? automation.birth(record.certificateId)
          : automation.claim(record.certificateId));
      if (certificate.audience !== here || certificate.binding.projectId !== record.projectId)
        return yield* denied("The automation authority belongs to another destination.");
      let ceiling = certificate.ceiling;
      const historical = new Map(replacements);
      if (nextPurpose === "interactive" && certificate.binding.kind === "spectrum") {
        for (const node of certificate.graph.records) {
          if (node.environmentId !== here || !("certificateId" in node.record)) continue;
          const prior = yield* automation.birth(node.record.certificateId);
          if (
            prior.binding.kind === "spectrum" &&
            prior.binding.resourceId === certificate.binding.resourceId &&
            prior.binding.workflowGeneration < certificate.binding.workflowGeneration
          )
            historical.set(prior.id, prior);
        }
      }
      // B's capability availability belongs to the operation, after local birth composition.
      const memberCeilings = yield* Effect.forEach(
        certificate.recordIds,
        (id) =>
          Effect.flatMap(read(id), (member) =>
            validate(member, stop, accepted, nextPurpose, historical, "contributor"),
          ),
        { concurrency: 8 },
      );
      for (const memberCeiling of memberCeilings) ceiling = intersect(ceiling, memberCeiling);
      if (
        nextPurpose === "interactive" &&
        certificate.graph.legacy.some((owner) => owner.environmentId !== here)
      ) {
        for (const id of certificate.recordIds) {
          const live = yield* captureRecord(
            yield* read(id),
            {
              certificateId: certificate.id,
              audience: certificate.audience,
              binding: certificate.binding,
              remaining: 16,
            },
            new Set(),
            undefined,
            historical,
          );
          for (const contributor of live.legacy) ceiling = intersect(ceiling, contributor.ceiling);
        }
      }
      for (const owner of certificate.graph.legacy) {
        if (owner.environmentId !== here) continue;
        (yield* GrantReads)?.add(owner.sessionId);
        yield* activeSession(owner.sessionId);
        if (nextPurpose === "interactive") {
          const live = yield* captureLegacy(owner, {
            certificateId: certificate.id,
            audience: certificate.audience,
            binding: certificate.binding,
            remaining: 16,
          });
          for (const contributor of live.legacy) ceiling = intersect(ceiling, contributor.ceiling);
        }
      }
      const current = {
        ...ceiling,
        capabilities:
          capabilityView === "operation"
            ? yield* currentCapabilities(ceiling.capabilities, record.projectId)
            : ceiling.capabilities,
      };
      if (
        record.kind === "automation-birth" &&
        nextPurpose === "interactive" &&
        json(intersect(certificate.ceiling, ceiling)) !== json(certificate.ceiling)
      )
        return yield* denied(
          "An original automation birth contributor was narrowed by current policy.",
        );
      return current;
    }
    if (record.context?.type === "task-stop") {
      const control = record.context;
      let ceiling = record.ceiling;
      for (const id of control.recordIds)
        ceiling = intersect(
          ceiling,
          yield* validate(
            yield* read(id),
            control,
            accepted,
            purpose,
            replacements,
            capabilityView,
          ),
        );
      for (const target of control.targets) {
        const binding = yield* loadResource({ type: "thread", threadId: target.threadId });
        // Archiving leaves a thread's work running, so a Stop still reaches it.
        if (binding.type !== "thread") return yield* denied("The stop target is not a thread.");
        for (const id of control.recordIds) {
          const owner = yield* read(id);
          yield* checkResource(
            owner,
            yield* validate(owner, control, accepted, purpose, replacements, capabilityView),
            binding,
            control,
            accepted,
          );
        }
        for (const id of target.recordIds) {
          const owner = yield* read(id);
          const current = yield* validate(
            owner,
            control,
            accepted,
            purpose,
            replacements,
            capabilityView,
          );
          yield* checkResource(owner, current, binding, control, accepted);
          ceiling = intersect(ceiling, current);
        }
        const exceeded = exceededDispatchModeLimit(ceiling, binding.thread);
        // A typed refusal: the thread there keeps running in a mode above the stop's.
        if (exceeded !== undefined)
          return yield* new OrchestratorMcpFailure({
            code:
              exceeded === "runtime"
                ? "runtime_mode_escalation_denied"
                : "interaction_mode_escalation_denied",
            message: "The stop exceeds a current destination mode.",
          });
      }
      return ceiling;
    }
    if (record.context?.type === "run-inputs") {
      let ceiling = record.ceiling;
      const results = yield* Effect.forEach(
        record.context.recordIds,
        (id) =>
          Effect.flatMap(read(id), (member) =>
            validate(member, stop, accepted, purpose, replacements, capabilityView),
          ).pipe(Effect.result),
        { concurrency: 8 },
      );
      for (const result of results) {
        if (result._tag === "Failure") return yield* result.failure;
        ceiling = intersect(ceiling, result.success);
      }
      return ceiling;
    }
    if (record.context !== undefined) {
      const contextThread = yield* threads
        .getThreadShell(record.context.threadId)
        .pipe(Effect.mapError(unavailable));
      if (contextThread === null || contextThread.deletedAt !== null)
        return yield* denied("The authority's destination context is no longer available.");
      let ceiling = record.ceiling;
      if (record.context.type === "legacy-thread") {
        const imported = yield* legacy(record.context.threadId);
        if (imported === undefined || imported.sessionId !== record.resourceSessionId)
          return yield* denied("The legacy context is no longer available.");
        yield* activeSession(imported.sessionId);
        ceiling = intersect(ceiling, imported.ceiling);
      }
      if (record.context.type === "owned-thread") {
        const runOwner = yield* read(record.context.runRecordId);
        const creationOwner = yield* read(record.context.creationRecordId);
        if (
          runOwner.context?.type === "run-inputs" &&
          runOwner.context.recordIds.includes(creationOwner.id)
        ) {
          const runCeiling = yield* validate(
            runOwner,
            stop,
            accepted,
            purpose,
            replacements,
            capabilityView,
          ).pipe(Effect.provideService(SupersedingRunContext, undefined));
          return intersect(ceiling, runCeiling);
        }
        const supersededBy =
          stop === undefined ? yield* supersedingEnvelopeFor(creationOwner, runOwner) : undefined;
        const [runResult, creationResult] = yield* Effect.all(
          [
            validate(runOwner, stop, accepted, purpose, replacements, capabilityView).pipe(
              Effect.provideService(SupersedingRunContext, undefined),
              Effect.result,
            ),
            validate(creationOwner, stop, accepted, purpose, replacements, capabilityView).pipe(
              Effect.provideService(SupersedingRunContext, supersededBy),
              Effect.result,
            ),
          ],
          { concurrency: "unbounded" },
        );
        if (runResult._tag === "Failure") return yield* runResult.failure;
        if (creationResult._tag === "Failure") return yield* creationResult.failure;
        return intersect(intersect(ceiling, runResult.success), creationResult.success);
      }
      // Keep the immutable owners and their live chains. Resource eligibility
      // belongs to the actual operation target, which may be a new joint child.
      const owner = yield* read(record.context.runRecordId);
      const current = yield* validate(owner, stop, accepted, purpose, replacements, capabilityView);
      return intersect(ceiling, current);
    }
    if (!("envelope" in record)) return yield* denied("Invalid local authority context.");
    if (record.sessionId !== null) {
      const current = yield* grant(record.sessionId);
      const retainedSchedule = yield* RetainedScheduleContext;
      const supersededBy = yield* SupersedingRunContext;
      const launchRecordId =
        stop === undefined && retainedSchedule === undefined && record.envelope.pair === undefined
          ? supersededBy === undefined
            ? record.id
            : supersededBy.localRecordId
          : undefined;
      const launch =
        launchRecordId !== undefined ? yield* activeLaunch(launchRecordId, accepted) : undefined;
      const upstream = yield* ask(record.sessionId, {
        id: `validate:${record.id}:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
        body: {
          type: "validate",
          envelope: record.envelope,
          ...(stop === undefined ||
          record.envelope.environmentId !== stop.pair.parentEnvironmentId ||
          here !== stop.pair.childEnvironmentId
            ? {}
            : {
                stop: {
                  pair: stop.pair,
                  requestId: stop.requestId,
                  ...(stop.reason === undefined ? {} : { reason: stop.reason }),
                },
              }),
          ...(launch === undefined ? {} : { activeLaunchThreadId: launch.threadId }),
          ...(retainedSchedule === undefined ? {} : { retainedSchedule }),
          ...(supersededBy === undefined ? {} : { supersededBy: supersededBy.envelope }),
        },
      });
      if (
        launch !== undefined &&
        launchRecordId !== undefined &&
        (yield* activeLaunch(launchRecordId, accepted))?.runId !== launch.runId
      )
        return yield* denied("The launched run is no longer active.");
      return intersect(
        record.ceiling,
        intersect(yield* decodeCeiling(upstream).pipe(Effect.mapError(unavailable)), {
          ...record.ceiling,
          resourceScope: current.resourceScope,
          onward: current.onward,
          capabilities: record.ceiling.capabilities.filter(
            (c) => (c !== "preview" && c !== "device") || current[c],
          ),
        }),
      );
    }
    const link = yield* links.get(record.peer.environmentId).pipe(Effect.mapError(unavailable));
    if (
      Option.isNone(link) ||
      link.value.launchIdentity !== record.peer.generation ||
      DateTime.toEpochMillis(link.value.expiresAt) <= (yield* Clock.currentTimeMillis)
    )
      return yield* denied("The originating link generation is no longer authorized.");
    if (record.localThreadId === null) {
      if (record.originClientId === null)
        return yield* denied("A forwarding action requires its originating actor.");
      yield* activeSession(record.originClientId);
      if (record.requestClientSessionId !== undefined)
        yield* requireClient(record.requestClientSessionId, record.readOnly);
      if (record.parentId === null) return record.ceiling;
      const parent = yield* validate(
        yield* read(record.parentId),
        stop,
        accepted,
        purpose,
        replacements,
        capabilityView,
      ).pipe(Effect.provideService(SupersedingRunContext, undefined));
      if (!parent.onward)
        return yield* denied("The originating grant does not permit onward delegation.");
      return intersect(record.ceiling, parent);
    }
    const thread = yield* threads
      .getThreadShell(record.localThreadId)
      .pipe(Effect.mapError(unavailable));
    if (thread === null || thread.deletedAt !== null)
      return yield* denied("The originating thread is no longer available.");
    const launched =
      activeLaunchThreadId !== undefined &&
      record.originRunId !== null &&
      thread.archivedAt === null &&
      (yield* targetThreadFor(record.id)) === activeLaunchThreadId &&
      (record.tool === "t3_thread_launch" ||
        ((record.tool === "t3_thread_send" || record.tool === "t3_thread_send_attachments") &&
          (yield* isLaunchedTargetOf(record, activeLaunchThreadId))));
    const stoppedOrigin =
      stop !== undefined &&
      record.localThreadId === stop.pair.parentThreadId &&
      record.peer.environmentId === stop.pair.childEnvironmentId &&
      (record.pair === undefined || record.pair.taskId === stop.pair.taskId);
    const superseded = yield* SupersedingRunContext;
    let supersededLive = false;
    if (record.pair !== undefined) {
      const parent = yield* threads
        .getThreadRecords(record.pair.parentThreadId, ["subagents"], {
          subagentIds: [record.pair.taskId],
        })
        .pipe(Effect.mapError(unavailable));
      const task = parent.subagents.find((task) => task.id === record.pair?.taskId);
      if (task === undefined || (!stoppedOrigin && isDelegatedTaskStopped(task)))
        return yield* denied("The originating delegated job was stopped or retired.");
    } else if (record.originRunId === null && record.originClientId !== null) {
      // Idle voice-bound thread forward: tied to both the unarchived thread and the live revocable session.
      if (!stoppedOrigin) {
        if (thread.archivedAt !== null) {
          return yield* denied("The originating thread is archived.");
        }
        yield* requireClient(record.originClientId, record.readOnly);
      }
    } else if (
      !stoppedOrigin &&
      (!record.readOnly || record.tool === "t3_attachment_inspect") &&
      (record.originRunId === null ||
        thread.activeRunId !== record.originRunId ||
        thread.archivedAt !== null)
    ) {
      const retained = yield* RetainedScheduleContext;
      const retainedLive =
        retained !== undefined &&
        (yield* hasLiveRetainedScheduleContributor(record, thread, retained));
      supersededLive = superseded !== undefined && thread.archivedAt === null;
      if (!retainedLive && !supersededLive && !launched)
        return yield* denied("The originating run is no longer active.");
    }
    const current = {
      ...record.ceiling,
      capabilities:
        capabilityView === "operation"
          ? yield* currentCapabilities(record.ceiling.capabilities, thread.projectId)
          : record.ceiling.capabilities,
      runtimeMode: thread.runtimeMode,
      interactionMode: thread.interactionMode,
    };
    const parent = record.parentId === null ? undefined : yield* read(record.parentId);
    const launchPropagated =
      launched || (supersededLive && superseded?.launchThreadId !== undefined);
    // Each forwarding hop validates its own source thread, including callbacks
    // from the destination after the original prepare call has returned.
    const sourceCoverage =
      parent === undefined ||
      (accepted.callerThreadId === thread.id &&
        (accepted.hasActiveLaunch ?? false) === launchPropagated)
        ? accepted
        : Object.assign(new Map(accepted), {
            executions: accepted.executions,
            callerThreadId: thread.id,
            hasActiveLaunch: launchPropagated,
          });
    const ceiling =
      parent === undefined
        ? record.ceiling
        : yield* validate(
            parent,
            stop?.upstream ?? stop,
            sourceCoverage,
            purpose,
            replacements,
            capabilityView,
          ).pipe(Effect.provideService(SupersedingRunContext, undefined));
    if (parent !== undefined) {
      if (!ceiling.onward)
        return yield* denied("The originating grant does not permit onward delegation.");
      // A forwarded action still depends on permission for its actual source
      // thread, even when its owners were inherited from an older context.
      yield* checkResource(
        parent,
        ceiling,
        { type: "thread", thread },
        stop?.upstream ?? stop,
        sourceCoverage,
      );
    }
    return intersect(current, intersect(record.ceiling, ceiling));
  });
  /**
   * Local work keeps its creation ceiling and current grants after the launcher exits.
   */
  const validateOwnerLocal: (
    record: ExecutionRecord,
    coverage?: Coverage,
    capabilityView?: "operation" | "contributor",
  ) => Effect.Effect<PeerCeiling, OrchestratorMcpFailure> = Effect.fn(
    "PeerAuthority.validateOwnerLocal",
  )(function* (
    record: ExecutionRecord,
    coverage?: Coverage,
    capabilityView: "operation" | "contributor" = "operation",
  ) {
    if (
      "envelope" in record &&
      record.sessionId === null &&
      record.tool === "t3_thread_launch" &&
      (yield* targetThreadFor(record.id)) === undefined
    )
      return yield* validate(record, undefined, coverage);
    const accepted = coverage ?? (yield* coverageFor(record));
    if ("certificateId" in record && record.kind === "automation-birth")
      yield* automation.birth(record.certificateId);
    const frozen = accepted.get(record.id);
    if (frozen !== undefined) {
      if (json(frozen.record) !== json(record))
        return yield* denied("The accepted contributor identity changed.");
      if (frozen.expiresAt !== null && frozen.expiresAt <= (yield* Clock.currentTimeMillis))
        return yield* denied("An accepted automation contributor has expired.");
      if ("envelope" in record && record.sessionId !== null) {
        const current = yield* grant(record.sessionId);
        return intersect(frozen.ceiling, {
          ...frozen.ceiling,
          resourceScope: current.resourceScope,
          onward: current.onward,
          capabilities: frozen.ceiling.capabilities.filter(
            (capability) =>
              (capability !== "preview" && capability !== "device") || current[capability],
          ),
        });
      }
      return frozen.ceiling;
    }
    if ("certificateId" in record) {
      const certificate = yield* record.kind === "automation-birth"
        ? automation.birth(record.certificateId)
        : automation.claim(record.certificateId);
      if (certificate.audience !== here || certificate.binding.projectId !== record.projectId)
        return yield* denied("The automation authority belongs to another destination.");
      let ceiling = certificate.ceiling;
      for (const id of certificate.recordIds)
        ceiling = intersect(
          ceiling,
          yield* validateOwnerLocal(yield* read(id), accepted, "contributor"),
        );
      for (const owner of certificate.graph.legacy) {
        if (owner.environmentId !== here) continue;
        (yield* GrantReads)?.add(owner.sessionId);
        yield* activeSession(owner.sessionId);
      }
      return {
        ...ceiling,
        capabilities:
          capabilityView === "operation"
            ? yield* currentCapabilities(ceiling.capabilities, record.projectId)
            : ceiling.capabilities,
      };
    }
    if (record.context?.type === "task-stop")
      return yield* denied("A stop obligation cannot authorize general work.");
    if (record.context?.type === "run-inputs") {
      let ceiling = record.ceiling;
      for (const id of record.context.recordIds)
        ceiling = intersect(
          ceiling,
          yield* validateOwnerLocal(yield* read(id), accepted, capabilityView),
        );
      return ceiling;
    }
    if (record.context !== undefined) {
      const contextThread = yield* threads
        .getThreadShell(record.context.threadId)
        .pipe(Effect.mapError(unavailable));
      if (contextThread === null || contextThread.deletedAt !== null)
        return yield* denied("The authority's destination context is no longer available.");
      let ceiling = record.ceiling;
      if (record.context.type === "legacy-thread") {
        const imported = yield* legacy(record.context.threadId);
        if (imported === undefined || imported.sessionId !== record.resourceSessionId)
          return yield* denied("The legacy context is no longer available.");
        yield* activeSession(imported.sessionId);
        ceiling = intersect(ceiling, imported.ceiling);
      }
      if (record.context.type === "owned-thread") {
        const runCeiling = yield* validateOwnerLocal(
          yield* read(record.context.runRecordId),
          accepted,
          capabilityView,
        );
        const creationCeiling = yield* validateOwnerLocal(
          yield* read(record.context.creationRecordId),
          accepted,
          capabilityView,
        );
        return intersect(ceiling, intersect(runCeiling, creationCeiling));
      }
      const current = yield* validateOwnerLocal(
        yield* read(record.context.runRecordId),
        accepted,
        capabilityView,
      );
      return intersect(ceiling, current);
    }
    if (!("envelope" in record)) return yield* denied("Invalid local authority context.");
    if (record.sessionId !== null) {
      const current = yield* grant(record.sessionId);
      const upstream = yield* ask(record.sessionId, {
        id: `validate:${record.id}:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
        body: {
          type: "validate",
          envelope: record.envelope,
          ownerLocal: true,
        },
      });
      return intersect(
        record.ceiling,
        intersect(yield* decodeCeiling(upstream).pipe(Effect.mapError(unavailable)), {
          ...record.ceiling,
          resourceScope: current.resourceScope,
          onward: current.onward,
          capabilities: record.ceiling.capabilities.filter(
            (capability) =>
              (capability !== "preview" && capability !== "device") || current[capability],
          ),
        }),
      );
    }
    const link = yield* links.get(record.peer.environmentId).pipe(Effect.mapError(unavailable));
    if (
      Option.isNone(link) ||
      link.value.launchIdentity !== record.peer.generation ||
      DateTime.toEpochMillis(link.value.expiresAt) <= (yield* Clock.currentTimeMillis)
    )
      return yield* denied("The originating link generation is no longer authorized.");
    if (record.localThreadId === null) {
      if (record.originClientId === null)
        return yield* denied("A forwarding action requires its originating actor.");
      yield* activeSession(record.originClientId);
      if (record.requestClientSessionId !== undefined)
        yield* requireClient(record.requestClientSessionId, record.readOnly);
      if (record.parentId === null) return record.ceiling;
      const parent = yield* validateOwnerLocal(
        yield* read(record.parentId),
        accepted,
        capabilityView,
      );
      if (!parent.onward)
        return yield* denied("The originating grant does not permit onward delegation.");
      return intersect(record.ceiling, parent);
    }
    const thread = yield* threads
      .getThreadShell(record.localThreadId)
      .pipe(Effect.mapError(unavailable));
    if (thread === null || thread.deletedAt !== null)
      return yield* denied("The originating thread is no longer available.");
    if (record.pair !== undefined) {
      const parent = yield* threads
        .getThreadRecords(record.pair.parentThreadId, ["subagents"], {
          subagentIds: [record.pair.taskId],
        })
        .pipe(Effect.mapError(unavailable));
      const task = parent.subagents.find((task) => task.id === record.pair?.taskId);
      if (task === undefined || isDelegatedTaskStopped(task))
        return yield* denied("The originating delegated job was stopped or retired.");
    } else if (record.originRunId === null && record.originClientId !== null) {
      if (thread.archivedAt !== null) {
        return yield* denied("The originating thread is archived.");
      }
      yield* requireClient(record.originClientId, record.readOnly);
    }
    const current = {
      ...record.ceiling,
      capabilities:
        capabilityView === "operation"
          ? yield* currentCapabilities(record.ceiling.capabilities, thread.projectId)
          : record.ceiling.capabilities,
      runtimeMode: thread.runtimeMode,
      interactionMode: thread.interactionMode,
    };
    const parent = record.parentId === null ? undefined : yield* read(record.parentId);
    const ceiling =
      parent === undefined
        ? record.ceiling
        : yield* validateOwnerLocal(parent, accepted, capabilityView);
    if (parent !== undefined) {
      if (!ceiling.onward)
        return yield* denied("The originating grant does not permit onward delegation.");
      yield* checkResource(parent, ceiling, { type: "thread", thread }, undefined, accepted, true);
    }
    return intersect(current, intersect(record.ceiling, ceiling));
  });
  const resourceSession = (record: ExecutionRecord) =>
    "envelope" in record
      ? (record.resourceSessionId ?? record.sessionId)
      : "resourceSessionId" in record
        ? (record.resourceSessionId ?? null)
        : null;
  // V1 births and executions store the destination's resource owners in the captured graph.
  const automationResourceSessions = (graph: Automation.AcceptedGraph) => {
    const sessions = new Set<string>();
    for (const node of graph.records) {
      if (node.environmentId !== here) continue;
      const sessionId = resourceSession(node.record);
      if (sessionId !== null) sessions.add(sessionId);
    }
    for (const owner of graph.legacy)
      if (owner.environmentId === here) sessions.add(owner.sessionId);
    return sessions;
  };
  // Creation membership is a union; an acting authority is a conjunction.
  // Only permanent birth bindings use membership, never an existing target's run.
  const hasResourceSession: (
    record: ExecutionRecord,
    sessionId: string,
    coverage?: Coverage,
  ) => Effect.Effect<boolean, OrchestratorMcpFailure> = Effect.fn(
    "PeerAuthority.hasResourceSession",
  )(function* (record: ExecutionRecord, sessionId: string, coverage?: Coverage) {
    if ("certificateId" in record) {
      const certificate = coverage?.has(record.id)
        ? yield* automation.facts(record.certificateId)
        : yield* record.kind === "automation-birth"
            ? automation.birth(record.certificateId)
            : automation.claim(record.certificateId);
      return automationResourceSessions(certificate.graph).has(sessionId);
    }
    const context = record.context;
    if (context === undefined) return resourceSession(record) === sessionId;
    if (context.type === "legacy-thread" && record.resourceSessionId === sessionId) return true;
    const ids =
      context.type === "run-inputs" || context.type === "task-stop"
        ? context.recordIds
        : context.type === "owned-thread"
          ? [context.creationRecordId, context.runRecordId]
          : [context.runRecordId];
    for (const id of ids)
      if (yield* hasResourceSession(yield* read(id), sessionId, coverage)) return true;
    return false;
  });
  const checkCreated: (
    sessionId: string,
    target: ResourceBinding,
    coverage?: Coverage,
  ) => Effect.Effect<void, OrchestratorMcpFailure> = Effect.fn("PeerAuthority.checkCreated", {
    attributes: routineSpan,
  })(function* (sessionId: string, target: ResourceBinding, coverage?: Coverage) {
    if (target.type === "schedule" && target.linkOrigin?.sessionId === sessionId) return;
    if (target.type === "thread") {
      if (target.thread.linkOrigin?.sessionId === sessionId) return;
      const created = yield* permanentForThread(target.thread.id);
      if (created !== undefined && (yield* hasResourceSession(created, sessionId, coverage)))
        return;
    }
    return yield* denied("The destination is outside the link's current resource scope.");
  });
  const checkResource: (
    record: ExecutionRecord,
    ceiling: PeerCeiling,
    target: ResourceBinding,
    stop?: StopValidation,
    coverage?: Coverage,
    ownerLocal?: boolean,
  ) => Effect.Effect<void, OrchestratorMcpFailure> = Effect.fn("PeerAuthority.checkResource", {
    attributes: routineSpan,
  })(function* (
    record: ExecutionRecord,
    ceiling: PeerCeiling,
    target: ResourceBinding,
    stop?: StopValidation,
    coverage?: Coverage,
    ownerLocal: boolean = false,
  ) {
    const accepted = coverage ?? (yield* coverageFor(record));
    const resolve = (item: ExecutionRecord) =>
      ownerLocal ? validateOwnerLocal(item, accepted) : validate(item, stop, accepted);
    if ("certificateId" in record) {
      const certificate = accepted.has(record.id)
        ? yield* automation.facts(record.certificateId)
        : yield* record.kind === "automation-birth"
            ? automation.birth(record.certificateId)
            : automation.claim(record.certificateId);
      if (target.type === "thread") {
        if (target.thread.projectId !== certificate.binding.projectId)
          return yield* denied("The automation cannot move to another project.");
        if (
          target.thread.id !== certificate.binding.threadId &&
          !(
            certificate.binding.kind === "spectrum" &&
            (certificate.binding.callerThreadId === target.thread.id ||
              certificate.binding.memberThreadIds.includes(target.thread.id))
          )
        ) {
          const pending: ExecutionRecord[] = [];
          const birth = yield* permanentForThread(target.thread.id);
          if (birth !== undefined) pending.push(birth);
          const seen = new Set<string>();
          let belongs = false;
          while (pending.length !== 0 && seen.size < 256) {
            const owner = pending.pop()!;
            if (seen.has(owner.id)) continue;
            seen.add(owner.id);
            if ("certificateId" in owner && owner.certificateId === certificate.id) {
              belongs = true;
              break;
            }
            if ("certificateId" in owner) {
              const inherited = yield* owner.kind === "automation-birth"
                ? automation.birth(owner.certificateId)
                : automation.claim(owner.certificateId);
              if (
                inherited.audience !== here ||
                inherited.binding.projectId !== target.thread.projectId
              )
                return yield* denied("The descendant automation belongs to another destination.");
              for (const id of inherited.recordIds) pending.push(yield* read(id));
            }
            if (owner.context !== undefined) {
              const context = owner.context;
              const ids =
                context.type === "run-inputs" || context.type === "task-stop"
                  ? context.recordIds
                  : context.type === "owned-thread"
                    ? [context.creationRecordId, context.runRecordId]
                    : [context.runRecordId];
              for (const id of ids) pending.push(yield* read(id));
            }
          }
          if (!belongs) return yield* denied("The thread is outside this accepted automation.");
        }
      } else if (
        target.type === "schedule" &&
        (certificate.binding.kind !== "schedule" ||
          target.taskId !== certificate.binding.resourceId)
      )
        return yield* denied("The schedule is outside this accepted automation.");
      for (const owner of certificate.graph.legacy)
        if (owner.environmentId === here) {
          yield* activeSession(owner.sessionId);
          if (owner.ceiling.resourceScope === "created-work")
            yield* checkCreated(owner.sessionId, target, accepted);
        }
      for (const id of certificate.recordIds) {
        const owner = yield* read(id);
        yield* checkResource(owner, yield* resolve(owner), target, stop, accepted, ownerLocal);
      }
      return;
    }
    const context = record.context;
    if (context?.type === "task-stop") {
      if (target.type !== "thread")
        return yield* denied("A stop obligation only controls its exact threads.");
      const entry = context.targets.find((item) => item.threadId === target.thread.id);
      if (entry === undefined)
        return yield* denied("The effect is outside the recorded stop target set.");
      for (const id of [...context.recordIds, ...entry.recordIds]) {
        const owner = yield* read(id);
        yield* checkResource(
          owner,
          yield* validate(owner, context, accepted),
          target,
          context,
          accepted,
        );
      }
      return;
    }
    if (context !== undefined) {
      // Preserve each owner's predicate on the actual target, including the
      // legacy creation owner. A copied session or scope enum is not this proof.
      if (context.type === "legacy-thread") {
        const imported = yield* legacy(context.threadId);
        if (imported === undefined || imported.sessionId !== record.resourceSessionId)
          return yield* denied("The legacy context is no longer available.");
        yield* activeSession(imported.sessionId);
        yield* checkCreated(imported.sessionId, target, accepted);
      }
      if (context.type === "owned-thread") {
        const runOwner = yield* read(context.runRecordId);
        const runCeiling = ownerLocal
          ? yield* validateOwnerLocal(runOwner, accepted)
          : yield* validate(runOwner, stop, accepted).pipe(
              Effect.provideService(SupersedingRunContext, undefined),
            );
        yield* checkResource(runOwner, runCeiling, target, stop, accepted, ownerLocal);
        const creationOwner = yield* read(context.creationRecordId);
        if (
          runOwner.context?.type === "run-inputs" &&
          runOwner.context.recordIds.includes(creationOwner.id)
        ) {
          return;
        }
        const supersededBy =
          ownerLocal || stop !== undefined
            ? undefined
            : yield* supersedingEnvelopeFor(creationOwner, runOwner);
        const creationCeiling = ownerLocal
          ? yield* validateOwnerLocal(creationOwner, accepted)
          : yield* validate(creationOwner, stop, accepted).pipe(
              Effect.provideService(SupersedingRunContext, supersededBy),
            );
        yield* checkResource(creationOwner, creationCeiling, target, stop, accepted, ownerLocal);
        return;
      }
      const ids = context.type === "run-inputs" ? context.recordIds : [context.runRecordId];
      for (const id of ids) {
        const owner = yield* read(id);
        yield* checkResource(owner, yield* resolve(owner), target, stop, accepted, ownerLocal);
      }
      return;
    }
    const sessionId = resourceSession(record);
    if (sessionId !== null && ceiling.resourceScope === "created-work")
      yield* checkCreated(sessionId, target, accepted);
  });
  const loadResource: (
    target: ResourceTarget,
  ) => Effect.Effect<ResourceBinding, OrchestratorMcpFailure> = Effect.fn(
    "PeerAuthority.loadResource",
  )(function* (target: ResourceTarget) {
    if (target.type === "environment") return target;
    if (target.type === "thread") {
      const thread = yield* threads
        .getThreadShell(target.threadId)
        .pipe(Effect.mapError(unavailable));
      if (thread === null || thread.deletedAt !== null)
        return yield* denied("The destination thread is no longer available.");
      return { type: "thread", thread };
    }
    const rows = yield* sql<{
      link_origin_json: string | null;
    }>`SELECT link_origin_json FROM scheduled_tasks WHERE task_id = ${target.taskId}`.pipe(
      Effect.mapError(unavailable),
    );
    if (rows[0] === undefined)
      return yield* denied("The destination schedule is no longer available.");
    const linkOrigin =
      rows[0].link_origin_json === null
        ? undefined
        : yield* decodeLinkOrigin(rows[0].link_origin_json).pipe(Effect.mapError(unavailable));
    return { type: "schedule", taskId: target.taskId, linkOrigin };
  });
  const checkThread: PeerAuthority["Service"]["checkThread"] = Effect.fn(
    "PeerAuthority.checkThread",
  )(
    function* (threadId) {
      const record = yield* forThread(threadId);
      if (record !== undefined) {
        const coverage = yield* coverageFor(record, threadId);
        const ceiling = yield* validate(record, undefined, coverage);
        const target = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
        if (target === null || target.deletedAt !== null)
          return yield* denied("The destination thread is no longer available.");
        yield* checkResource(
          record,
          ceiling,
          { type: "thread", thread: target },
          undefined,
          coverage,
        );
        return {
          ...record,
          ceiling,
          ...("envelope" in record &&
          record.envelope.pair === undefined &&
          record.context === undefined
            ? { callerRunId: target.activeRunId }
            : {}),
        };
      }
      const migrated = yield* legacy(threadId);
      if (migrated !== undefined) yield* activeSession(migrated.sessionId);
      return undefined;
    },
    (effect) => withVerificationCache(effect),
  );
  const checkDeviceThread: PeerAuthority["Service"]["checkDeviceThread"] = Effect.fn(
    "PeerAuthority.checkDeviceThread",
  )(
    function* (threadId) {
      const created = yield* permanentForThread(threadId);
      if (created !== undefined) {
        const target = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
        if (
          target !== null &&
          target.deletedAt === null &&
          target.archivedAt === null &&
          target.activeRunId !== null &&
          (yield* isOwnerRun(threadId, target.activeRunId))
        ) {
          const ownerRunId = target.activeRunId;
          const coverage = yield* coverageFor(created);
          const ceiling = yield* validateOwnerLocal(created, coverage);
          yield* checkResource(
            created,
            ceiling,
            { type: "thread", thread: target },
            undefined,
            coverage,
            true,
          );
          // Reverify after async upstream validation so a run change or peer steer cannot sneak through.
          yield* assertPinnedOwnerRun(threadId, ownerRunId, created.id);
          return { record: { ...created, ceiling }, ownerRunId };
        }
      }
      return { record: yield* checkThread(threadId), ownerRunId: undefined };
    },
    (effect) => withVerificationCache(effect),
  );
  const prepare: PeerAuthority["Service"]["prepare"] = Effect.fn("PeerAuthority.prepare")(
    function* (
      scope,
      peer,
      generation,
      tool,
      args,
      limits,
      pair,
      readOnly = false,
      stableRequests = false,
    ) {
      if (!scope.thread && !scope.client)
        return yield* denied("Peer forwarding requires an authenticated authority owner.");
      if (pair && (tool === "t3_thread_send" || tool === "t3_thread_send_attachments")) {
        const bound =
          yield* sql`SELECT 1 FROM peer_return_pairs p JOIN peer_record_targets t ON t.record_id = p.record_id WHERE p.task_id = ${pair.taskId} AND t.thread_id = json_extract(p.pair_json, '$.childThreadId')`.pipe(
            Effect.mapError(unavailable),
          );
        if (bound.length === 0) pair = undefined;
      }
      const parent =
        scope.client?.linked === true
          ? scope.authority
          : scope.thread === undefined
            ? undefined
            : yield* checkThread(scope.thread.threadId);
      const ceiling: PeerCeiling = {
        ...limits,
        resourceScope: parent?.ceiling.resourceScope ?? "environment-resources",
        onward: parent?.ceiling.onward ?? true,
        capabilities: peerCapabilities(scope.capabilities),
      };
      if (parent && !parent.ceiling.onward)
        return yield* denied("This child's grant does not permit onward delegation.");
      const route =
        scope.client !== undefined && parent && "envelope" in parent
          ? [...parent.envelope.route, here]
          : [here];
      if (route.includes(peer))
        return yield* denied("Peer transport route repeats an environment.");
      const origin =
        scope.thread === undefined
          ? null
          : yield* threads.getThreadShell(scope.thread.threadId).pipe(Effect.mapError(unavailable));
      const digest = stableRequests ? requestDigest({ tool, args }) : yield* hash({ tool, args });
      const id = yield* hash({
        actor:
          scope.thread === undefined
            ? { client: scope.client?.sessionId }
            : { thread: scope.thread.threadId },
        peer,
        generation,
        tool,
        args,
        pair,
        action:
          pair === undefined || tool !== "t3_thread_launch"
            ? yield* crypto.uuidV4().pipe(Effect.orDie)
            : undefined,
      });
      const envelope: PeerAuthorityEnvelope = {
        version: 1,
        environmentId: here,
        generation,
        recordId: id,
        actionId: id,
        digest,
        route,
        descendant: parent !== undefined || scope.client?.linked === true,
        ...(stableRequests
          ? {
              requestOwner: {
                namespace: requestNamespace(scope),
                generation: `${requestGeneration(scope)}:${generation}`,
              },
            }
          : {}),
        ...(pair ? { pair } : {}),
      };
      const clientSession = yield* PendingClientSession;
      const record: Authority = {
        id,
        requestActorThreadId:
          scope.client?.linked === true
            ? parent === undefined
              ? ((yield* PendingRequestRelay) ?? null)
              : null
            : (scope.thread?.threadId ?? null),
        ...(clientSession === undefined
          ? {}
          : { requestClientSessionId: AuthSessionId.make(clientSession.sessionId) }),
        peer: { environmentId: peer, generation },
        sessionId: null,
        localThreadId: scope.thread?.threadId ?? null,
        originClientId:
          scope.thread === undefined && scope.client !== undefined
            ? AuthSessionId.make(scope.client.sessionId)
            : scope.thread?.voiceCall === true &&
                origin?.activeRunId === null &&
                scope.thread.voiceSessionId !== undefined
              ? AuthSessionId.make(scope.thread.voiceSessionId)
              : null,
        parentId: parent?.id ?? null,
        ceiling: parent ? intersect(ceiling, parent.ceiling) : ceiling,
        envelope,
        tool,
        readOnly,
        originRunId: origin?.activeRunId ?? null,
        ...(pair ? { pair } : {}),
      };
      yield* save(record);
      if (
        (tool === "t3_thread_send" || tool === "t3_thread_send_attachments") &&
        typeof args === "object" &&
        args !== null
      ) {
        const sendArgs = args as {
          readonly threadId?: unknown;
          readonly contextThreadId?: unknown;
        };
        const targetThreadId =
          typeof sendArgs.threadId === "string"
            ? sendArgs.threadId
            : tool === "t3_thread_send_attachments" && typeof sendArgs.contextThreadId === "string"
              ? sendArgs.contextThreadId
              : undefined;
        if (targetThreadId !== undefined) {
          yield* sql`INSERT INTO peer_record_targets (record_id, thread_id) VALUES (${record.id}, ${targetThreadId}) ON CONFLICT DO NOTHING`.pipe(
            Effect.mapError(unavailable),
          );
        }
      } else if (
        tool === "t3_thread_launch" &&
        envelope.requestOwner !== undefined &&
        typeof args === "object" &&
        args !== null &&
        "clientRequestId" in args &&
        typeof (args as { readonly clientRequestId?: unknown }).clientRequestId === "string"
      ) {
        const target = ThreadId.make(
          `mcp:launch:${requestDigest([envelope.requestOwner.namespace, args.clientRequestId])}`,
        );
        yield* sql`INSERT INTO peer_record_targets (record_id, thread_id) VALUES (${record.id}, ${target}) ON CONFLICT DO NOTHING`.pipe(
          Effect.mapError(unavailable),
        );
      }
      yield* validate(record, undefined, undefined, "interactive");
      return envelope;
    },
    (effect) => withVerificationCache(effect),
  );
  const prepareAttachmentRead: PeerAuthority["Service"]["prepareAttachmentRead"] = Effect.fn(
    "PeerAuthority.prepareAttachmentRead",
  )(function* (sessionId, peer, generation, resource) {
    if (
      (resource._tag === "peer-attachment"
        ? resource.reference.environmentId
        : resource.resource.environmentId) !== peer ||
      peer === here
    )
      return yield* denied("The attachment must address its exact linked environment.");
    yield* nativeViewerSession(sessionId, true);
    const id = yield* crypto.uuidV4().pipe(Effect.orDie);
    const envelope: PeerAuthorityEnvelope = {
      version: 1,
      environmentId: here,
      generation,
      recordId: id,
      actionId: id,
      digest: yield* hash({ tool: "attachment_read", args: resource }),
      route: [here],
      descendant: false,
    };
    const record: Authority = {
      id,
      peer: { environmentId: peer, generation },
      sessionId: null,
      localThreadId: null,
      originClientId: sessionId,
      parentId: null,
      requestActorThreadId: null,
      envelope,
      tool: "attachment_read",
      readOnly: true,
      originRunId: null,
      // The publisher's persisted provenance chooses the required capability at
      // the destination. Current grants and ALL resource owners narrow this set.
      ceiling: {
        runtimeMode: "full-access",
        interactionMode: "default",
        resourceScope: "environment-resources",
        onward: false,
        capabilities: ["device", "preview"],
      },
    };
    yield* save(record);
    yield* withFreshVerificationCache(validate(record));
    return envelope;
  });
  const linkedResource = Effect.fn("PeerAuthority.linkedResource")(function* (
    scope: Invocation.McpInvocationScope,
    threadId: ThreadId,
    capability: "device" | "preview" | "thread-resource",
    writing = true,
  ) {
    if (scope.client?.linked !== true || (writing && scope.client.access === "read-only"))
      return yield* denied("An authenticated peer is required.");
    const current = yield* grant(scope.client.sessionId);
    const target = yield* loadResource({ type: "thread", threadId });
    if (target.type !== "thread" || target.thread.archivedAt !== null)
      return yield* denied("The destination context is no longer available.");
    if (
      (scope.client.access !== "full-access" || current.resourceScope === "created-work") &&
      target.thread.linkOrigin?.sessionId !== scope.client.sessionId
    )
      return yield* denied("The destination is outside this link's resource scope.");
    if (
      writing &&
      exceededDispatchModeLimit(Invocation.clientModeCeiling(scope.client), target.thread) !==
        undefined
    )
      return yield* denied("The resource action exceeds the destination mode.");
    if (
      capability !== "thread-resource" &&
      (!current[capability] ||
        !(yield* currentCapabilities([capability], target.thread.projectId)).includes(capability))
    )
      return yield* denied("The link no longer permits this resource.");
  });
  const recheckAttachmentRead: PeerAuthority["Service"]["recheckAttachmentRead"] = Effect.fn(
    "PeerAuthority.recheckAttachmentRead",
  )(function* (scope, resource, capability) {
    const source = resource._tag === "peer-attachment" ? resource : resource.resource;
    if (
      scope.authority === undefined &&
      scope.peer !== undefined &&
      (resource._tag === "peer-attachment"
        ? resource.reference.environmentId
        : resource.resource.environmentId) === here
    )
      return yield* linkedResource(scope, source.threadId, capability);
    if (
      scope.client?.linked !== true ||
      scope.authority === undefined ||
      (resource._tag === "peer-attachment"
        ? resource.reference.environmentId
        : resource.resource.environmentId) !== here
    )
      return yield* denied(
        "Attachment access requires its original authenticated destination authority.",
      );
    const record = yield* read(scope.authority.id);
    if (!("envelope" in record))
      return yield* denied("Native resource access requires its original interactive authority.");
    // The authenticated payload digest distinguishes the original MCP read
    // from a native viewer read. It cannot convert either actor into the other.
    const acquisition =
      record.envelope.requestOwner !== undefined &&
      record.envelope.digest === requestDigest({ tool: "attachment_acquire", args: resource });
    yield* checkPayload(record, acquisition ? "attachment_acquire" : "attachment_read", resource);
    const ceiling = intersect(scope.authority.ceiling, yield* validate(record));
    const target = yield* loadResource({
      type: "thread",
      threadId:
        resource._tag === "peer-attachment" ? resource.threadId : resource.resource.threadId,
    });
    if (target.type !== "thread" || target.thread.archivedAt !== null)
      return yield* denied("The attachment context is no longer available.");
    yield* checkResource(record, ceiling, target);
    const capabilities = yield* currentCapabilities(ceiling.capabilities, target.thread.projectId);
    if (
      !scope.capabilities.has(capability) ||
      !capabilities.includes(capability) ||
      exceededDispatchModeLimit(ceiling, target.thread) !== undefined
    )
      return yield* denied("The original attachment reader no longer permits this resource.");
  });
  const prepareViewer = Effect.fn("PeerAuthority.prepareViewer")(function* (
    sessionId: AuthSessionId,
    peer: EnvironmentId,
    generation: string,
    input: DeviceViewerOpenInput | PreviewViewerOpenInput,
  ) {
    const capability = input.resource.type;
    const tool = capability === "device" ? "device_viewer" : "preview_viewer";
    if (input.resource.environmentId !== peer || peer === here)
      return yield* denied("The device viewer must address its exact linked environment.");
    yield* nativeViewerSession(sessionId, input.operation === "view", capability);
    const id = yield* crypto.uuidV4().pipe(Effect.orDie);
    const envelope: PeerAuthorityEnvelope = {
      version: 1,
      environmentId: here,
      generation,
      recordId: id,
      actionId: id,
      digest: yield* hash({ tool, args: input }),
      route: [here],
      descendant: false,
    };
    const record: Authority = {
      id,
      peer: { environmentId: peer, generation },
      sessionId: null,
      localThreadId: null,
      originClientId: sessionId,
      parentId: null,
      requestActorThreadId: null,
      ceiling: {
        runtimeMode: "full-access",
        interactionMode: "default",
        resourceScope: "environment-resources",
        onward: false,
        capabilities: [capability],
      },
      envelope,
      tool,
      readOnly: input.operation === "view",
      originRunId: null,
    };
    yield* save(record);
    yield* withFreshVerificationCache(validate(record));
    return envelope;
  });
  const recheckViewer = Effect.fn("PeerAuthority.recheckViewer")(function* (
    scope: Invocation.McpInvocationScope,
    input: DeviceViewerOpenInput | PreviewViewerOpenInput,
  ) {
    const capability = input.resource.type;
    if (
      scope.authority === undefined &&
      scope.peer !== undefined &&
      input.resource.environmentId === here
    )
      return yield* linkedResource(
        scope,
        input.resource.threadId,
        capability,
        input.operation === "control",
      );
    if (
      scope.client?.linked !== true ||
      scope.authority === undefined ||
      input.resource.environmentId !== here
    )
      return yield* denied("Device viewing needs its authenticated original peer authority.");
    const record = yield* read(scope.authority.id);
    if (!("envelope" in record))
      return yield* denied("Native resource access requires its original interactive authority.");
    yield* checkPayload(
      record,
      capability === "device" ? "device_viewer" : "preview_viewer",
      input,
    );
    const ceiling = intersect(scope.authority.ceiling, yield* validate(record));
    if (!scope.capabilities.has(capability) || !ceiling.capabilities.includes(capability))
      return yield* denied("The original device viewing capability was retired.");
    const target = yield* loadResource({ type: "thread", threadId: input.resource.threadId });
    if (target.type !== "thread" || target.thread.archivedAt !== null)
      return yield* denied("The device viewing context is no longer available.");
    yield* checkResource(record, ceiling, target);
    if (
      input.operation === "control" &&
      exceededDispatchModeLimit(ceiling, target.thread) !== undefined
    )
      return yield* denied("Device control exceeds the current originating or destination modes.");
  });
  const accept: PeerAuthority["Service"]["accept"] = Effect.fn("PeerAuthority.accept")(
    function* (scope, envelope) {
      yield* enroll(scope, envelope);
      if (
        envelope.route.length === 0 ||
        envelope.route.length > 16 ||
        new Set(envelope.route).size !== envelope.route.length ||
        envelope.route.includes(here) ||
        envelope.route.at(-1) !== envelope.environmentId
      )
        return yield* denied("Invalid peer transport route.");
      if (scope.client?.linked !== true) return yield* denied("An authenticated peer is required.");
      const sessionId = scope.client.sessionId;
      const remote = yield* ask(sessionId, {
        id: `validate:${envelope.actionId}:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
        body: { type: "validate", envelope },
      });
      const ceiling = yield* decodeCeiling(remote).pipe(Effect.mapError(unavailable));
      const current = yield* grant(sessionId);
      const modes = Invocation.clientModeCeiling(scope.client);
      const record: Authority = {
        id: `in:${sessionId}:${envelope.recordId}`,
        peer: { environmentId: envelope.environmentId, generation: envelope.generation },
        sessionId: AuthSessionId.make(sessionId),
        localThreadId: null,
        originClientId: null,
        parentId: null,
        ceiling: intersect(ceiling, {
          ...modes,
          resourceScope: current.resourceScope,
          onward: current.onward,
          capabilities: ceiling.capabilities.filter(
            (c) => (c !== "preview" && c !== "device") || current[c],
          ),
        }),
        envelope,
        tool: "",
        readOnly: false,
        originRunId: null,
      };
      yield* save(record);
      const frozen = yield* readInteractive(record.id);
      return { ...frozen, ceiling: intersect(frozen.ceiling, record.ceiling) };
    },
    (effect) => withFreshVerificationCache(effect),
  );
  const browserExportGranted: PeerAuthority["Service"]["browserExportGranted"] = (scope) =>
    scope.client?.linked === true
      ? grant(scope.client.sessionId).pipe(
          Effect.map((current) => current.browserExport),
          Effect.orElseSucceed(() => false),
        )
      : Effect.succeed(false);
  // The walk that decides Browser access also names every link the caller acts for,
  // including links whose authority a locally created thread or schedule picked up later.
  const authorizeVault: PeerAuthority["Service"]["authorizeVault"] = Effect.fn(
    "PeerAuthority.authorizeVault",
  )(function* (scope) {
    const links = new Set<string>();
    const walked = yield* withFreshVerificationCache(
      checkInvocation(scope, "preview", scope.thread.threadId, {
        type: "run",
      }).pipe(Effect.provideService(GrantReads, links)),
    ).pipe(Effect.result);
    const linked =
      links.size > 0 ||
      scope.client?.linked === true ||
      (yield* threads.getThreadShell(scope.thread.threadId).pipe(Effect.mapError(unavailable)))
        ?.linkOrigin !== undefined;
    if (Result.isFailure(walked)) {
      // Local work without Browser access keeps the caller's own capability refusal.
      if (!linked && !scope.capabilities.has("preview")) return [];
      return yield* walked.failure;
    }
    if (links.size === 0) {
      if (linked) return yield* denied(vaultGrantOff);
      return [];
    }
    const labels: Array<string> = [];
    for (const sessionId of links) {
      const current = yield* grant(sessionId);
      if (!current.preview || !current.vault) return yield* denied(vaultGrantOff);
      const session = yield* authSessions
        .getById({ sessionId: AuthSessionId.make(sessionId) })
        .pipe(Effect.mapError(unavailable));
      labels.push(
        Option.match(session, {
          onNone: () => sessionId,
          onSome: (s) => s.client.label ?? sessionId,
        }),
      );
    }
    return labels;
  });
  const authorizeBrowserExport: PeerAuthority["Service"]["authorizeBrowserExport"] = Effect.fn(
    "PeerAuthority.authorizeBrowserExport",
  )(function* (scope) {
    if (
      scope.client?.linked === true &&
      scope.peer !== undefined &&
      scope.authority === undefined
    ) {
      if (
        scope.client.access !== "full-access" ||
        !(yield* grant(scope.client.sessionId)).browserExport
      )
        return yield* denied(
          "grant_off: This environment does not share browser logins with this link.",
        );
      return;
    }
    if (scope.client?.linked !== true || scope.authority === undefined)
      return yield* denied("Exporting browser logins needs an accepted peer action.");
    const record = yield* readInteractive(scope.authority.id);
    if (record.sessionId === null || record.sessionId !== scope.client.sessionId)
      return yield* denied("Exporting browser logins needs an accepted peer action.");
    // Browser access is drive consent; work a link started here, or that a peer
    // forwards for another environment, never carries export consent.
    if (record.envelope.descendant)
      return yield* denied("Linked work cannot export this environment's browser logins.");
    yield* withFreshVerificationCache(validate(record));
    if (!(yield* grant(record.sessionId)).browserExport)
      return yield* denied(
        "grant_off: This environment does not share browser logins with this link. The user can turn on Share browser logins for it in Connections settings.",
      );
  });
  const checkPayload: PeerAuthority["Service"]["checkPayload"] = Effect.fn(
    "PeerAuthority.checkPayload",
  )(function* (authority, tool, args) {
    const digest =
      authority.envelope.requestOwner === undefined
        ? yield* hash({ tool, args })
        : requestDigest({ tool, args });
    if (digest !== authority.envelope.digest)
      return yield* denied("The peer action does not match its authenticated authority.");
  });
  const bind: PeerAuthority["Service"]["bind"] = Effect.fn("PeerAuthority.bind")(
    function* (authority, threadId, registerReturn) {
      if (!("envelope" in authority)) return;
      yield* sql`INSERT INTO peer_thread_authority (thread_id, record_id) VALUES (${threadId}, ${authority.id}) ON CONFLICT DO NOTHING`.pipe(
        Effect.mapError(unavailable),
      );
      if (!("envelope" in authority)) return;
      const parent = authority.envelope.pair;
      if (registerReturn === true && parent && authority.sessionId !== null) {
        const pair: PeerReturnPair = {
          parentEnvironmentId: authority.peer.environmentId,
          parentThreadId: parent.parentThreadId,
          taskId: parent.taskId,
          childEnvironmentId: here,
          childThreadId: threadId,
          childRunId: null,
        };
        yield* sql`INSERT INTO peer_return_pairs (task_id, record_id, pair_json) VALUES (${parent.taskId}, ${authority.id}, ${json(pair)}) ON CONFLICT DO NOTHING`.pipe(
          Effect.mapError(unavailable),
        );
        yield* ask(authority.sessionId, {
          id: `pair:${authority.id}:${threadId}`,
          body: { type: "pair", envelope: authority.envelope, pair },
        });
      }
    },
  );
  const registerPair: PeerAuthority["Service"]["registerPair"] = Effect.fn(
    "PeerAuthority.registerPair",
  )(function* (envelope, pair) {
    const record = yield* readInteractive(envelope.recordId);
    if (
      record.sessionId !== null ||
      record.pair?.taskId !== pair.taskId ||
      record.pair.parentThreadId !== pair.parentThreadId ||
      pair.parentEnvironmentId !== here ||
      pair.childEnvironmentId !== record.peer.environmentId
    )
      return yield* denied("The return pair does not match its parent-local task.");
    yield* sql`INSERT INTO peer_return_pairs (task_id, record_id, pair_json) VALUES (${pair.taskId}, ${record.id}, ${json({ ...pair, childRunId: null })}) ON CONFLICT DO NOTHING`.pipe(
      Effect.mapError(unavailable),
    );
    const stored = yield* sql<{
      record_id: string;
      pair_json: string;
    }>`SELECT record_id, pair_json FROM peer_return_pairs WHERE task_id = ${pair.taskId}`.pipe(
      Effect.mapError(unavailable),
    );
    if (
      stored[0]?.record_id !== record.id ||
      stored[0]?.pair_json !== json({ ...pair, childRunId: null })
    )
      return yield* denied("The parent task already belongs to another return pair.");
  });
  const bindTargetThread: PeerAuthority["Service"]["bindTargetThread"] = Effect.fn(
    "PeerAuthority.bindTargetThread",
  )(function* (envelope, threadId) {
    const record = yield* readInteractive(envelope.recordId);
    if (
      record.sessionId !== null ||
      record.tool !== "t3_thread_launch" ||
      json(record.envelope) !== json(envelope)
    )
      return yield* denied("The launched child target does not match its originating launch.");
    yield* sql`INSERT INTO peer_record_targets (record_id, thread_id) VALUES (${record.id}, ${threadId}) ON CONFLICT DO NOTHING`.pipe(
      Effect.mapError(unavailable),
    );
    if ((yield* targetThreadFor(record.id)) !== threadId)
      return yield* denied("The originating launch is already bound to another child thread.");
  });
  const validateReturn: (record: ExecutionRecord) => Effect.Effect<void, OrchestratorMcpFailure> =
    Effect.fn("PeerAuthority.validateReturn", { attributes: routineSpan })(function* (
      record: ExecutionRecord,
    ) {
      if ("certificateId" in record) {
        const certificate = yield* record.kind === "automation-birth"
          ? automation.birth(record.certificateId)
          : automation.claim(record.certificateId);
        for (const id of certificate.recordIds) yield* validateReturn(yield* read(id));
        return;
      }
      if (!("envelope" in record)) {
        const context = record.context;
        const ids =
          context.type === "run-inputs" || context.type === "task-stop"
            ? context.recordIds
            : context.type === "owned-thread"
              ? [context.creationRecordId, context.runRecordId]
              : [context.runRecordId];
        for (const id of ids) yield* validateReturn(yield* read(id));
        return;
      }
      if (record.sessionId !== null) {
        yield* grant(record.sessionId);
        return;
      }
      const link = yield* links.get(record.peer.environmentId).pipe(Effect.mapError(unavailable));
      if (
        Option.isNone(link) ||
        link.value.launchIdentity !== record.peer.generation ||
        DateTime.toEpochMillis(link.value.expiresAt) <= (yield* Clock.currentTimeMillis)
      )
        return yield* denied("The return link generation was revoked or expired.");
      if (record.parentId !== null) yield* validateReturn(yield* read(record.parentId));
    });
  const decodePendingActor = Schema.decodeUnknownEffect(PendingActor);
  const requireClient = Effect.fn("PeerAuthority.requireClient")(function* (
    sessionId: string,
    readOnly = false,
  ) {
    yield* activeSession(sessionId);
    const session = yield* authSessions
      .getById({ sessionId: AuthSessionId.make(sessionId) })
      .pipe(Effect.mapError(unavailable));
    if (
      Option.isNone(session) ||
      !session.value.scopes.includes(readOnly ? "orchestration:read" : "orchestration:operate")
    )
      return yield* denied("The source client cannot answer requests.");
  });
  const actorForRecord: (record: Authority) => Effect.Effect<PendingActor, OrchestratorMcpFailure> =
    Effect.fn("PeerAuthority.actorForRecord")(function* (record: Authority) {
      yield* withFreshVerificationCache(validate(record));
      if (record.sessionId !== null) {
        return yield* decodePendingActor(
          yield* ask(record.sessionId, {
            id: `request-actor:${record.id}:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
            body: { type: "request-actor", envelope: record.envelope },
          }),
        ).pipe(Effect.mapError(unavailable));
      }
      if (record.requestClientSessionId !== undefined) {
        yield* requireClient(record.requestClientSessionId, record.readOnly);
        return { type: "client", environmentId: here, sessionId: record.requestClientSessionId };
      }
      if (record.requestActorThreadId != null)
        return { type: "thread", environmentId: here, threadId: record.requestActorThreadId };
      if (record.requestActorThreadId === null && record.parentId !== null)
        return yield* actorForRecord(yield* readInteractive(record.parentId));
      return yield* denied("The request has no verified originating thread or client.");
    });
  // Walk real local edges, then ask the owner of the exact authenticated pair.
  // Environments may repeat in ancestry; the finite hop budget is not a transport route.
  const ancestor: (
    actor: PendingActor,
    target: ThreadId,
    remaining?: number,
  ) => Effect.Effect<boolean, OrchestratorMcpFailure> = Effect.fn("PeerAuthority.ancestor")(
    function* (actor: PendingActor, target: ThreadId, remaining: number = 16) {
      const seen = new Set<ThreadId>();
      let id = target;
      while (!seen.has(id) && seen.size < 256) {
        seen.add(id);
        const shell = yield* threads.getThreadShell(id).pipe(Effect.mapError(unavailable));
        if (shell === null || shell.deletedAt !== null || shell.archivedAt !== null) return false;
        if (actor.type === "thread" && actor.environmentId === here && actor.threadId === id)
          return true;
        if (
          shell.lineage.relationshipToParent === "subagent" &&
          shell.lineage.parentThreadId !== null
        ) {
          id = shell.lineage.parentThreadId;
          continue;
        }
        if (remaining <= 1) return false;
        const rows = yield* sql<{
          record_id: string;
          pair_json: string;
        }>`SELECT record_id,pair_json FROM peer_return_pairs WHERE json_extract(pair_json,'$.childEnvironmentId')=${here} AND json_extract(pair_json,'$.childThreadId')=${id}`.pipe(
          Effect.mapError(unavailable),
        );
        if (rows.length !== 1) return false;
        const pair = yield* decodePair(rows[0]!.pair_json).pipe(Effect.mapError(unavailable));
        const owner = yield* readInteractive(rows[0]!.record_id);
        if (owner.sessionId === null || owner.peer.environmentId !== pair.parentEnvironmentId)
          return false;
        yield* validateReturn(owner);
        const result = yield* ask(owner.sessionId, {
          id: `request-ancestry:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
          body: { type: "request-ancestry", pair, actor, remaining: remaining - 1 },
        });
        return result === true;
      }
      return false;
    },
  );
  const pendingActor: PeerAuthority["Service"]["pendingActor"] = Effect.fn(
    "PeerAuthority.pendingActor",
  )(function* (scope, target) {
    const clientSession = yield* PendingClientSession;
    if (clientSession !== undefined) {
      yield* requireClient(clientSession.sessionId, clientSession.readOnly);
      return "client";
    }
    const actor: PendingActor | undefined =
      scope.client?.linked === true && scope.authority !== undefined
        ? yield* actorForRecord(yield* readInteractive(scope.authority.id))
        : scope.thread !== undefined
          ? { type: "thread", environmentId: here, threadId: scope.thread.threadId }
          : undefined;
    if (actor === undefined) return undefined;
    if (actor.type === "client") return "client";
    if (actor.environmentId === here && actor.threadId === target) return undefined;
    return (yield* ancestor(actor, target)) ? "ancestor" : undefined;
  });
  const mergeGraphs = Effect.fn("PeerAuthority.mergeGraphs")(function* (
    graphs: ReadonlyArray<Automation.AcceptedGraph>,
  ) {
    const records = new Map<string, Automation.AcceptedGraph["records"][number]>();
    const legacyOwners = new Map<string, Automation.AcceptedGraph["legacy"][number]>();
    const dependencies = new Map<string, Automation.AutomationDependency>();
    for (const graph of graphs) {
      for (const node of graph.records) {
        const key = `${node.environmentId}:${node.record.id}`;
        const prior = records.get(key);
        if (prior !== undefined && json(prior.record) !== json(node.record))
          return yield* denied("An automation contributor changed during capture.");
        records.set(
          key,
          prior === undefined
            ? node
            : {
                ...node,
                ceiling: intersect(prior.ceiling, node.ceiling),
                expiresAt:
                  prior.expiresAt === null
                    ? node.expiresAt
                    : node.expiresAt === null
                      ? prior.expiresAt
                      : Math.min(prior.expiresAt, node.expiresAt),
              },
        );
      }
      for (const node of graph.legacy) {
        const key = `${node.environmentId}:${node.threadId === null ? `schedule:${node.taskId}` : `thread:${node.threadId}`}:${node.sessionId}`;
        const prior = legacyOwners.get(key);
        legacyOwners.set(
          key,
          prior === undefined
            ? node
            : {
                ...node,
                ceiling: intersect(prior.ceiling, node.ceiling),
                expiresAt: Math.min(prior.expiresAt, node.expiresAt),
              },
        );
      }
      for (const dependency of graph.dependencies)
        dependencies.set(requestDigest(dependency), dependency);
    }
    if (records.size > 256 || legacyOwners.size > 256 || dependencies.size > 256)
      return yield* denied("The automation contributor bound was exceeded.");
    return {
      records: [...records.values()],
      legacy: [...legacyOwners.values()],
      dependencies: [...dependencies.values()],
    };
  });
  // Session identity alone cannot cover a later, unrelated input from the same owner.
  type BirthFacts = { readonly records: ReadonlySet<string>; readonly legacy: ReadonlySet<string> };
  const noBirthFacts = (): BirthFacts => ({ records: new Set(), legacy: new Set() });
  const addBirthFacts = (
    facts: BirthFacts,
    certificate: Automation.AutomationCertificate,
  ): BirthFacts => ({
    records: new Set([
      ...facts.records,
      ...certificate.graph.records
        .filter((node) => node.environmentId === here)
        .map((node) => json(node.record)),
    ]),
    legacy: new Set([
      ...facts.legacy,
      ...certificate.graph.legacy
        .filter((node) => node.environmentId === here)
        .map((node) => json(node)),
    ]),
  });
  const dependencyGrant = (sessionId: string, covered: boolean): Automation.DependencyGrant =>
    covered ? { kind: "automation-birth", sessionId } : sessionId;
  const captureLegacy: (
    owner: Automation.LegacyContributor,
    input: Omit<AutomationCapture, "type" | "envelope" | "retainedSchedule">,
    relay?: { readonly environmentId: EnvironmentId; readonly generation: string },
    birthFacts?: BirthFacts,
  ) => Effect.Effect<Automation.AcceptedGraph, OrchestratorMcpFailure> = Effect.fn(
    "PeerAuthority.captureLegacy",
  )(function* (
    owner: Automation.LegacyContributor,
    input: Omit<AutomationCapture, "type" | "envelope" | "retainedSchedule">,
    relay?: { readonly environmentId: EnvironmentId; readonly generation: string },
    birthFacts: BirthFacts = noBirthFacts(),
  ) {
    if (owner.environmentId !== here)
      return yield* denied("Legacy capture requires its actual resource owner.");
    yield* activeSession(owner.sessionId);
    const channel = (yield* sql<{
      environment_id: EnvironmentId;
      generation: string;
      automation_version: number;
      credential_identity: string | null;
    }>`SELECT environment_id,generation,automation_version,credential_identity FROM peer_authority_sessions WHERE session_id=${owner.sessionId}`.pipe(
      Effect.mapError(unavailable),
    ))[0];
    if (
      channel === undefined ||
      channel.automation_version !== 1 ||
      channel.credential_identity === null
    )
      return yield* denied(
        "The legacy source does not support destination automation authority v1.",
      );
    const dependency: Automation.AutomationDependency = {
      sourceEnvironmentId: channel.environment_id,
      destinationEnvironmentId: input.audience,
      certificateId: input.certificateId,
      recordId: owner.sessionId,
      grantGeneration: channel.generation,
      resourceId: input.binding.resourceId,
      definitionGeneration: input.binding.definitionGeneration,
      definitionDigest: input.binding.definitionDigest,
    };
    yield* sql
      .withTransaction(
        Effect.gen(function* () {
          yield* automation.registerRecovery(
            dependency,
            owner.sessionId,
            channel.credential_identity!,
          );
          if (relay !== undefined)
            yield* automation.registerDependency(
              dependency,
              relay,
              [dependencyGrant(owner.sessionId, birthFacts.legacy.has(json(owner)))],
              false,
            );
        }),
      )
      .pipe(
        Effect.mapError(unavailable),
        Effect.tap(() => (relay === undefined ? Effect.void : wakeDisables)),
      );
    const attestation = yield* decodeLegacyAttestation(
      yield* ask(owner.sessionId, {
        id: `capture-legacy:${input.certificateId}:${owner.sessionId}:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
        body: {
          type: "capture-legacy-automation",
          certificateId: input.certificateId,
          audience: input.audience,
          binding: input.binding,
          contributor: owner,
        },
      }),
    ).pipe(Effect.mapError(unavailable));
    if (json(attestation.dependency) !== json(dependency))
      return yield* denied("The legacy attestation changed its exact dependency.");
    return {
      records: [],
      legacy: [{ ...owner, expiresAt: Math.min(owner.expiresAt, attestation.expiresAt) }],
      dependencies: [dependency],
    };
  });
  const captureRecord: (
    record: ExecutionRecord,
    input: Omit<AutomationCapture, "type" | "envelope" | "retainedSchedule">,
    ancestors?: ReadonlySet<string>,
    relay?: { readonly environmentId: EnvironmentId; readonly generation: string },
    replacements?: ReadonlyMap<string, Automation.AutomationCertificate>,
    inheritedBirthFacts?: BirthFacts,
  ) => Effect.Effect<Automation.AcceptedGraph, OrchestratorMcpFailure> = Effect.fn(
    "PeerAuthority.captureRecord",
  )(function* (
    record: ExecutionRecord,
    input: Omit<AutomationCapture, "type" | "envelope" | "retainedSchedule">,
    ancestors: ReadonlySet<string> = new Set(),
    relay?: { readonly environmentId: EnvironmentId; readonly generation: string },
    replacements: ReadonlyMap<string, Automation.AutomationCertificate> = new Map(),
    inheritedBirthFacts: BirthFacts = noBirthFacts(),
  ) {
    if (input.remaining < 1 || ancestors.has(record.id) || ancestors.size >= 256)
      return yield* denied("The automation contributor graph is cyclic or too deep.");
    const ceiling = yield* validate(record, undefined, undefined, "interactive", replacements);
    const children: Automation.AcceptedGraph[] = [];
    const legacyOwners: Automation.AcceptedGraph["legacy"][number][] = [];
    const sessionIds = new Set<string>();
    let expiresAt: number | null = null;
    const nextAncestors = new Set([...ancestors, record.id]);
    const childIds: string[] = [];
    let birthFacts = inheritedBirthFacts;
    if (record.context !== undefined) {
      const context = record.context;
      childIds.push(
        ...(context.type === "run-inputs" || context.type === "task-stop"
          ? [
              ...context.recordIds,
              ...(context.type === "task-stop"
                ? context.targets.flatMap((target) => target.recordIds)
                : []),
            ]
          : context.type === "owned-thread"
            ? [context.creationRecordId, context.runRecordId]
            : [context.runRecordId]),
      );
    }
    if ("certificateId" in record) {
      const previous =
        replacements.get(record.certificateId) ??
        (yield* record.kind === "automation-birth"
          ? automation.birth(record.certificateId)
          : automation.claim(record.certificateId));
      if (record.kind === "automation-birth") birthFacts = addBirthFacts(birthFacts, previous);
      expiresAt = previous.expiresAt;
      if (expiresAt !== null && expiresAt <= (yield* Clock.currentTimeMillis))
        return yield* denied("The original automation contributor expired.");
      childIds.push(...previous.recordIds);
      legacyOwners.push(...previous.graph.legacy.filter((owner) => owner.environmentId === here));
    }
    if ("envelope" in record && record.context === undefined) {
      if (record.parentId !== null) childIds.push(record.parentId);
      for (const sessionId of [
        record.sessionId,
        record.originClientId,
        record.requestClientSessionId,
        record.resourceSessionId,
      ]) {
        if (sessionId === null || sessionId === undefined) continue;
        yield* activeSession(sessionId);
        const session = yield* authSessions
          .getById({ sessionId: AuthSessionId.make(sessionId) })
          .pipe(Effect.mapError(unavailable));
        if (Option.isNone(session)) return yield* unavailable();
        sessionIds.add(sessionId);
        const expiry = DateTime.toEpochMillis(session.value.expiresAt);
        expiresAt = expiresAt === null ? expiry : Math.min(expiresAt, expiry);
      }
      if (record.sessionId !== null) {
        const channel = (yield* sql<{
          automation_version: number;
          credential_identity: string | null;
        }>`SELECT automation_version,credential_identity FROM peer_authority_sessions WHERE session_id=${record.sessionId}`.pipe(
          Effect.mapError(unavailable),
        ))[0];
        if (channel?.automation_version !== 1 || channel.credential_identity === null)
          return yield* denied("The source does not support destination automation authority v1.");
        if (input.remaining <= 1)
          return yield* denied("The automation capture hop bound was exceeded.");
        const expected: Automation.AutomationDependency = {
          sourceEnvironmentId: record.envelope.environmentId,
          destinationEnvironmentId: input.audience,
          certificateId: input.certificateId,
          recordId: record.envelope.recordId,
          grantGeneration: record.peer.generation,
          resourceId: input.binding.resourceId,
          definitionGeneration: input.binding.definitionGeneration,
          definitionDigest: input.binding.definitionDigest,
        };
        yield* sql
          .withTransaction(
            Effect.gen(function* () {
              yield* automation.registerRecovery(
                expected,
                record.sessionId!,
                channel.credential_identity!,
              );
              if (relay !== undefined)
                yield* automation.registerDependency(
                  expected,
                  relay,
                  [
                    dependencyGrant(
                      record.sessionId!,
                      inheritedBirthFacts.records.has(json(record)),
                    ),
                  ],
                  false,
                );
            }),
          )
          .pipe(
            Effect.mapError(unavailable),
            Effect.tap(() => (relay === undefined ? Effect.void : wakeDisables)),
          );
        const retainedSchedule = yield* RetainedScheduleContext;
        const upstream = yield* decodeAcceptedGraph(
          yield* ask(record.sessionId, {
            id: `capture:${input.certificateId}:${record.id}:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
            body: {
              type: "capture-automation",
              envelope: record.envelope,
              ...input,
              remaining: input.remaining - 1,
              ...(retainedSchedule === undefined ? {} : { retainedSchedule }),
            },
          }),
        ).pipe(Effect.mapError(unavailable));
        if (upstream.records.some((node) => node.environmentId === here))
          return yield* denied(
            "A peer cannot supply this destination's local automation authority.",
          );
        for (const dependency of upstream.dependencies)
          if (
            dependency.certificateId !== input.certificateId ||
            dependency.destinationEnvironmentId !== input.audience ||
            dependency.resourceId !== input.binding.resourceId ||
            dependency.definitionGeneration !== input.binding.definitionGeneration ||
            dependency.definitionDigest !== input.binding.definitionDigest
          )
            return yield* denied(
              "The upstream disable dependency does not match this exact automation capture.",
            );
        for (const dependency of upstream.dependencies)
          yield* automation.registerRecovery(
            dependency,
            record.sessionId,
            channel.credential_identity,
          );
        children.push(upstream);
      } else {
        const link = yield* links.get(record.peer.environmentId).pipe(Effect.mapError(unavailable));
        if (Option.isNone(link) || link.value.launchIdentity !== record.peer.generation)
          return yield* denied("The source link changed during automation capture.");
        const expiry = DateTime.toEpochMillis(link.value.expiresAt);
        expiresAt = expiresAt === null ? expiry : Math.min(expiresAt, expiry);
      }
    }
    for (const id of new Set(childIds))
      children.push(
        yield* captureRecord(
          yield* read(id),
          input,
          nextAncestors,
          relay,
          replacements,
          birthFacts,
        ),
      );
    const threadId =
      record.context !== undefined && record.context.type !== "task-stop"
        ? record.context.threadId
        : "localThreadId" in record
          ? record.localThreadId
          : null;
    if (threadId !== null) {
      const imported = yield* legacy(threadId);
      if (imported !== undefined) {
        yield* activeSession(imported.sessionId);
        const session = yield* authSessions
          .getById({ sessionId: AuthSessionId.make(imported.sessionId) })
          .pipe(Effect.mapError(unavailable));
        if (Option.isNone(session)) return yield* unavailable();
        sessionIds.add(imported.sessionId);
        legacyOwners.push({
          environmentId: here,
          threadId,
          sessionId: AuthSessionId.make(imported.sessionId),
          ceiling: imported.ceiling,
          expiresAt: DateTime.toEpochMillis(session.value.expiresAt),
        });
      }
    }
    for (const owner of legacyOwners)
      children.push(yield* captureLegacy(owner, input, relay, birthFacts));
    const graph = yield* mergeGraphs([
      ...children,
      {
        records: [{ environmentId: here, record, ceiling, expiresAt }],
        legacy: [],
        dependencies: [],
      },
    ]);
    return graph;
  });
  const captureAutomation: PeerAuthority["Service"]["captureAutomation"] = Effect.fn(
    "PeerAuthority.captureAutomation",
  )(function* (scope, binding, action, limits) {
    const grantFence = yield* sql<{
      session_id: string;
      generation: string;
      grant_json: string;
    }>`SELECT session_id,generation,grant_json FROM peer_authority_sessions`.pipe(
      Effect.mapError(unavailable),
    );
    const targetThreadId = binding.kind === "spectrum" ? binding.callerThreadId : binding.threadId;
    const roots: Array<{
      readonly record: ExecutionRecord;
      readonly retained?: RetainedSchedule;
    }> = [];
    if (scope?.authority !== undefined) roots.push({ record: yield* read(scope.authority.id) });
    const targetOwner = targetThreadId === null ? undefined : yield* forThread(targetThreadId);
    const currentSchedule =
      binding.kind === "schedule"
        ? yield* automation.current("schedule", binding.resourceId)
        : Option.none<Automation.AutomationCertificate>();
    const retainedLegacy: Automation.AcceptedGraph["legacy"][number][] = [];
    let existingSchedule: ResourceBinding | undefined;
    let retainedSchedule: RetainedSchedule | undefined;
    if (binding.kind === "schedule") {
      const found =
        yield* sql`SELECT task_id FROM scheduled_tasks WHERE task_id=${binding.resourceId}`.pipe(
          Effect.mapError(unavailable),
        );
      if (found.length !== 0)
        existingSchedule = yield* loadResource({
          type: "schedule",
          taskId: ScheduledTaskId.make(binding.resourceId),
        });
      const previous = currentSchedule;
      if (Option.isSome(previous)) {
        yield* automation.birth(previous.value.id);
        if (
          previous.value.audience === here &&
          previous.value.binding.kind === "schedule" &&
          previous.value.binding.resourceId === binding.resourceId
        ) {
          retainedSchedule = {
            audience: here,
            resourceId: ScheduledTaskId.make(binding.resourceId),
            certificateId: previous.value.id,
          };
        }
        for (const id of previous.value.recordIds)
          roots.push({
            record: yield* read(id),
            ...(retainedSchedule === undefined ? {} : { retained: retainedSchedule }),
          });
        retainedLegacy.push(
          ...previous.value.graph.legacy.filter((owner) => owner.environmentId === here),
        );
      } else if (
        existingSchedule?.type === "schedule" &&
        existingSchedule.linkOrigin !== undefined
      ) {
        const sessionId = AuthSessionId.make(existingSchedule.linkOrigin.sessionId);
        yield* activeSession(sessionId);
        const original = (yield* sql<{
          runtime_mode: PeerCeiling["runtimeMode"];
          interaction_mode: PeerCeiling["interactionMode"];
        }>`SELECT runtime_mode,interaction_mode FROM scheduled_tasks WHERE task_id=${binding.resourceId}`.pipe(
          Effect.mapError(unavailable),
        ))[0];
        const session = yield* authSessions
          .getById({ sessionId })
          .pipe(Effect.mapError(unavailable));
        if (original === undefined || Option.isNone(session)) return yield* unavailable();
        retainedLegacy.push({
          environmentId: here,
          threadId: null,
          taskId: ScheduledTaskId.make(binding.resourceId),
          sessionId,
          ceiling: {
            runtimeMode: original.runtime_mode,
            interactionMode: original.interaction_mode,
            resourceScope: "created-work",
            onward: false,
            capabilities: ["orchestration", "worktree", "pull-requests"],
          },
          expiresAt: DateTime.toEpochMillis(session.value.expiresAt),
        });
      }
    }
    if (targetOwner !== undefined) {
      const previous = Option.getOrUndefined(currentSchedule);
      if (
        previous !== undefined &&
        previous.audience === here &&
        previous.binding.kind === "schedule" &&
        binding.kind === "schedule" &&
        previous.binding.resourceId === binding.resourceId &&
        previous.binding.projectId === binding.projectId &&
        previous.binding.threadId === targetThreadId
      ) {
        // Editing the bound resource retains its birth facts; the acting caller stays strict.
        const retainTarget: (
          record: ExecutionRecord,
          ancestors: ReadonlySet<string>,
        ) => Effect.Effect<ExecutionRecord, OrchestratorMcpFailure> = Effect.fn(
          "PeerAuthority.retainScheduleTarget",
        )(function* (record, ancestors) {
          if (ancestors.has(record.id) || ancestors.size >= 256)
            return yield* denied("The schedule target contributor graph is cyclic or too deep.");
          if (
            "kind" in record &&
            record.kind === "automation-execution" &&
            record.certificateId === previous.id
          ) {
            yield* validate(record, undefined, undefined, "interactive").pipe(
              Effect.provideService(RetainedScheduleContext, retainedSchedule),
            );
            const birth = {
              ...record,
              kind: "automation-birth" as const,
              id: `birth:${record.id}`,
            };
            yield* save(birth);
            return birth;
          }
          const context = record.context;
          if (context === undefined || context.type === "task-stop") return record;
          const ids =
            context.type === "run-inputs"
              ? context.recordIds
              : context.type === "owned-thread"
                ? [context.creationRecordId, context.runRecordId]
                : [context.runRecordId];
          const next = new Set([...ancestors, record.id]);
          const retained = yield* Effect.forEach(ids, (id) =>
            read(id).pipe(Effect.flatMap((owner) => retainTarget(owner, next))),
          );
          if (retained.every((owner, index) => owner.id === ids[index])) return record;
          const [first, ...rest] = retained;
          if (first === undefined)
            return yield* denied("The schedule target has no native contributors.");
          const recordIds: [string, ...string[]] = [first.id, ...rest.map((owner) => owner.id)];
          const retainedContext =
            context.type === "run-inputs"
              ? { ...context, recordIds }
              : context.type === "owned-thread"
                ? { ...context, creationRecordId: recordIds[0], runRecordId: recordIds[1]! }
                : { ...context, runRecordId: recordIds[0] };
          const owner = conjunction(
            `context:${yield* hash({ sourceRecordId: record.id, context: retainedContext })}`,
            retainedContext,
            [first, ...rest],
            "resourceSessionId" in record ? record.resourceSessionId : undefined,
          );
          const narrowed = { ...owner, ceiling: intersect(owner.ceiling, record.ceiling) };
          yield* save(narrowed);
          return narrowed;
        });
        roots.push({
          record: yield* retainTarget(targetOwner, new Set()),
          ...(retainedSchedule === undefined ? {} : { retained: retainedSchedule }),
        });
      } else roots.push({ record: targetOwner });
    }
    const replacements = new Map<string, Automation.AutomationCertificate>();
    if (binding.kind === "spectrum" && binding.workflowGeneration > 0) {
      const current = yield* automation.current("spectrum", binding.resourceId);
      if (Option.isSome(current)) {
        if (current.value.binding.kind !== "spectrum")
          return yield* denied("The accepted automation is not a Spectrum.");
        const native = (yield* sql<{
          generation: number;
          status: string;
          certificate_id: string | null;
        }>`SELECT generation,json_extract(payload_json,'$.status') AS status,json_extract(payload_json,'$.state.automationCertificateId') AS certificate_id FROM fork_spectra WHERE thread_id=${binding.resourceId}`.pipe(
          Effect.mapError(unavailable),
        ))[0];
        if (
          native === undefined ||
          native.status === "active" ||
          native.generation + 1 !== binding.workflowGeneration ||
          native.certificate_id !== current.value.id
        )
          return yield* denied("The Spectrum changed before fresh reopen capture.");
        const previous = current.value;
        const priorBinding = previous.binding;
        if (
          priorBinding.kind !== "spectrum" ||
          previous.audience !== here ||
          priorBinding.workflowGeneration >= binding.workflowGeneration ||
          priorBinding.threadId !== binding.threadId ||
          priorBinding.projectId !== binding.projectId ||
          priorBinding.callerThreadId !== binding.callerThreadId ||
          requestDigest(priorBinding.memberThreadIds) !== requestDigest(binding.memberThreadIds)
        )
          return yield* denied("The Spectrum reopen changed its accepted ownership.");
        const pending = [previous];
        while (pending.length !== 0) {
          const prior = pending.pop()!;
          if (replacements.has(prior.id)) continue;
          if (replacements.size >= 256)
            return yield* denied("The Spectrum generation bound was exceeded.");
          if (
            prior.audience !== here ||
            prior.binding.kind !== "spectrum" ||
            prior.binding.resourceId !== binding.resourceId ||
            prior.binding.projectId !== binding.projectId ||
            prior.binding.workflowGeneration >= binding.workflowGeneration
          )
            return yield* denied("The Spectrum birth contributor belongs to another automation.");
          replacements.set(prior.id, prior);
          for (const node of prior.graph.records)
            if (
              node.environmentId === here &&
              "certificateId" in node.record &&
              !replacements.has(node.record.certificateId)
            ) {
              const ancestor = yield* automation.facts(node.record.certificateId);
              if (
                ancestor.binding.kind === "spectrum" &&
                ancestor.binding.resourceId === binding.resourceId
              )
                pending.push(ancestor);
            }
        }
        for (const threadId of [binding.threadId, ...binding.memberThreadIds]) {
          const birth = yield* permanentForThread(threadId);
          if (birth !== undefined) roots.push({ record: birth });
        }
      }
    }
    const id = `automation:${"id" in action ? action.id : action.nativeCommandId}`;
    const input = { certificateId: id, audience: here, binding, remaining: 16 };
    let ceiling = limits;
    const graphs: Automation.AcceptedGraph[] = [];
    for (const { record: root, retained } of roots) {
      const scoped = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
        retained === undefined
          ? effect
          : Effect.provideService(effect, RetainedScheduleContext, retained);
      const live = yield* scoped(validate(root, undefined, undefined, "interactive", replacements));
      ceiling = intersect(ceiling, live);
      if (existingSchedule !== undefined)
        yield* scoped(checkResource(root, live, existingSchedule, undefined, emptyCoverage()));
      if (
        targetThreadId !== null &&
        !("certificateId" in root && replacements.has(root.certificateId))
      )
        yield* scoped(
          checkResource(
            root,
            live,
            yield* loadResource({ type: "thread", threadId: targetThreadId }),
            undefined,
            emptyCoverage(),
          ),
        );
      graphs.push(yield* scoped(captureRecord(root, input, new Set(), undefined, replacements)));
    }
    if (
      scope?.client?.linked === true &&
      roots.length === 0 &&
      !(binding.kind === "schedule" && scope.authority === undefined)
    )
      return yield* denied(
        "Imported authority cannot create autonomous execution without live provenance.",
      );
    const legacyOwners: Automation.AcceptedGraph["legacy"][number][] = [];
    if (
      binding.kind === "schedule" &&
      scope?.client?.linked === true &&
      scope.authority === undefined
    ) {
      yield* checkBinding(
        scope,
        existingSchedule === undefined
          ? Effect.succeed({ type: "environment" })
          : Effect.succeed(existingSchedule),
      );
      const sessionId = AuthSessionId.make(scope.client.sessionId);
      const session = yield* authSessions.getById({ sessionId }).pipe(Effect.mapError(unavailable));
      if (Option.isNone(session)) return yield* unavailable();
      const direct =
        scope.thread === undefined &&
        scope.client.access === "full-access" &&
        Invocation.clientModeCeiling(scope.client).runtimeMode === "full-access" &&
        Invocation.clientModeCeiling(scope.client).interactionMode === "default" &&
        (existingSchedule === undefined ||
          (existingSchedule.type === "schedule" && existingSchedule.linkOrigin === undefined));
      legacyOwners.push({
        environmentId: here,
        threadId: null,
        taskId: ScheduledTaskId.make(binding.resourceId),
        sessionId,
        ceiling: {
          ...limits,
          resourceScope: direct ? "environment-resources" : "created-work",
          onward: (yield* grant(sessionId)).onward,
          capabilities: limits.capabilities.filter(
            (capability) => capability !== "preview" && capability !== "device",
          ),
        },
        expiresAt: DateTime.toEpochMillis(session.value.expiresAt),
      });
    }
    for (const owner of retainedLegacy) {
      yield* activeSession(owner.sessionId);
      ceiling = intersect(ceiling, owner.ceiling);
      if (owner.expiresAt <= (yield* Clock.currentTimeMillis))
        return yield* denied("An original schedule contributor expired.");
      if (existingSchedule !== undefined && owner.ceiling.resourceScope === "created-work")
        yield* checkCreated(owner.sessionId, existingSchedule);
      legacyOwners.push(owner);
    }
    for (const threadId of new Set([
      ...(targetThreadId === null ? [] : [targetThreadId]),
      ...(scope?.thread === undefined ? [] : [scope.thread.threadId]),
    ])) {
      const imported = yield* legacy(threadId);
      if (imported === undefined) continue;
      yield* activeSession(imported.sessionId);
      const session = yield* authSessions
        .getById({ sessionId: AuthSessionId.make(imported.sessionId) })
        .pipe(Effect.mapError(unavailable));
      if (Option.isNone(session)) return yield* unavailable();
      if (targetThreadId !== null)
        yield* checkCreated(
          imported.sessionId,
          yield* loadResource({ type: "thread", threadId: targetThreadId }),
        );
      ceiling = intersect(ceiling, imported.ceiling);
      legacyOwners.push({
        environmentId: here,
        threadId,
        sessionId: AuthSessionId.make(imported.sessionId),
        ceiling: imported.ceiling,
        expiresAt: DateTime.toEpochMillis(session.value.expiresAt),
      });
    }
    for (const owner of legacyOwners) graphs.push(yield* captureLegacy(owner, input));
    const graph = yield* mergeGraphs(graphs);
    if (graph.records.length === 0 && graph.legacy.length === 0 && graph.dependencies.length === 0)
      return undefined;
    for (const node of graph.records) ceiling = intersect(ceiling, node.ceiling);
    for (const owner of graph.legacy) ceiling = intersect(ceiling, owner.ceiling);
    if (
      ceiling.runtimeMode !== limits.runtimeMode ||
      ceiling.interactionMode !== limits.interactionMode
    )
      return yield* denied(
        "The automation definition exceeds an original contributor's current mode ceiling.",
      );
    const expiries = [
      ...graph.records.flatMap((node) => (node.expiresAt === null ? [] : [node.expiresAt])),
      ...graph.legacy.map((node) => node.expiresAt),
    ];
    const localSessions = new Set<string>();
    for (const node of graph.records) {
      if (node.environmentId !== here) continue;
      if ("envelope" in node.record) {
        for (const session of [
          node.record.sessionId,
          node.record.originClientId,
          node.record.requestClientSessionId,
          node.record.resourceSessionId,
        ])
          if (session !== null && session !== undefined) localSessions.add(session);
      } else if ("resourceSessionId" in node.record && node.record.resourceSessionId !== undefined)
        localSessions.add(node.record.resourceSessionId);
    }
    for (const owner of graph.legacy)
      if (owner.environmentId === here) localSessions.add(owner.sessionId);
    return Automation.ValidatedAcceptance.afterLiveCapture(
      {
        version: 1,
        id,
        audience: here,
        binding,
        recordIds: [...new Set(roots.map(({ record }) => record.id))],
        graph,
        ceiling,
        ...(scope === undefined ? {} : { namespace: requestNamespace(scope) }),
        generation: "generation" in action ? action.generation : "local",
        acceptedAt: yield* Clock.currentTimeMillis,
        expiresAt: expiries.length === 0 ? null : Math.min(...expiries),
      },
      grantFence.filter((row) => localSessions.has(row.session_id)),
    );
  });
  const process: PeerAuthority["Service"]["process"] = Effect.fn("PeerAuthority.process")(
    function* (peer, generation, frame) {
      if (frame.body.type === "capture-legacy-automation") {
        const input = frame.body;
        if (input.contributor.environmentId !== peer)
          return yield* denied("The legacy contributor belongs to another destination.");
        const link = yield* links.get(peer).pipe(Effect.mapError(unavailable));
        const now = yield* Clock.currentTimeMillis;
        if (
          Option.isNone(link) ||
          link.value.launchIdentity !== generation ||
          DateTime.toEpochMillis(link.value.expiresAt) <= now ||
          input.contributor.expiresAt <= now
        )
          return yield* denied("The original legacy source generation retired before capture.");
        if (
          link.value.access === "read-only" ||
          Invocation.intersectModes(
            { runtimeMode: link.value.access, interactionMode: "default" },
            input.contributor.ceiling,
          ).runtimeMode !== input.contributor.ceiling.runtimeMode
        )
          return yield* denied(
            "The legacy contributor exceeds the original source link's current access.",
          );
        const expiresAt = Math.min(
          input.contributor.expiresAt,
          DateTime.toEpochMillis(link.value.expiresAt),
        );
        const dependency: Automation.AutomationDependency = {
          sourceEnvironmentId: here,
          destinationEnvironmentId: input.audience,
          certificateId: input.certificateId,
          recordId: input.contributor.sessionId,
          grantGeneration: generation,
          resourceId: input.binding.resourceId,
          definitionGeneration: input.binding.definitionGeneration,
          definitionDigest: input.binding.definitionDigest,
        };
        yield* sql
          .withTransaction(
            Effect.gen(function* () {
              const current = yield* links.get(peer).pipe(Effect.mapError(unavailable));
              if (
                Option.isNone(current) ||
                current.value.launchIdentity !== generation ||
                DateTime.toEpochMillis(current.value.expiresAt) <= (yield* Clock.currentTimeMillis)
              )
                return yield* denied(
                  "The legacy source link retired before dependency registration.",
                );
              yield* automation.registerDependency(
                dependency,
                { environmentId: peer, generation },
                [],
                true,
                expiresAt,
              );
            }),
          )
          .pipe(
            Effect.catchTags({ SqlError: () => Effect.fail(unavailable()) }),
            Effect.tap(() => wakeDisables),
          );
        return { dependency, expiresAt };
      }
      if (frame.body.type === "capture-automation") {
        const { certificateId, audience, binding, remaining, envelope, retainedSchedule } =
          frame.body;
        if (
          retainedSchedule !== undefined &&
          (binding.kind !== "schedule" ||
            retainedSchedule.audience !== audience ||
            retainedSchedule.resourceId !== binding.resourceId)
        )
          return yield* denied("The retained schedule authority belongs to another automation.");
        const input = { certificateId, audience, binding, remaining };
        const record = yield* readInteractive(envelope.recordId);
        if (
          record.sessionId !== null ||
          record.peer.environmentId !== peer ||
          record.peer.generation !== generation ||
          json(record.envelope) !== json(envelope)
        )
          return yield* denied("The automation capture belongs to another action or link.");
        const next = { environmentId: peer, generation };
        const verifiedRetained =
          retainedSchedule !== undefined &&
          (yield* hasLiveRetainedScheduleObligation(record, retainedSchedule))
            ? retainedSchedule
            : undefined;
        const graph = yield* captureRecord(record, input, new Set(), next).pipe(
          Effect.provideService(RetainedScheduleContext, verifiedRetained),
        );
        const dependency: Automation.AutomationDependency = {
          sourceEnvironmentId: here,
          destinationEnvironmentId: input.audience,
          certificateId: input.certificateId,
          recordId: record.id,
          grantGeneration: generation,
          resourceId: input.binding.resourceId,
          definitionGeneration: input.binding.definitionGeneration,
          definitionDigest: input.binding.definitionDigest,
        };
        yield* sql
          .withTransaction(
            Effect.gen(function* () {
              let birthFacts = noBirthFacts();
              for (const node of graph.records)
                if (
                  node.environmentId === here &&
                  "certificateId" in node.record &&
                  node.record.kind === "automation-birth"
                )
                  birthFacts = addBirthFacts(
                    birthFacts,
                    yield* automation.birth(node.record.certificateId),
                  );
              const sessionIds = new Map<string, boolean>();
              const includeSession = (sessionId: string, covered: boolean) =>
                sessionIds.set(sessionId, (sessionIds.get(sessionId) ?? true) && covered);
              for (const node of graph.records) {
                if (node.environmentId !== here || !("envelope" in node.record)) continue;
                for (const sessionId of [
                  node.record.sessionId,
                  node.record.originClientId,
                  node.record.requestClientSessionId,
                  node.record.resourceSessionId,
                ]) {
                  if (sessionId === null || sessionId === undefined) continue;
                  yield* activeSession(sessionId);
                  includeSession(sessionId, birthFacts.records.has(json(node.record)));
                }
                if (node.record.sessionId === null) {
                  const link = yield* links
                    .get(node.record.peer.environmentId)
                    .pipe(Effect.mapError(unavailable));
                  if (
                    Option.isNone(link) ||
                    link.value.launchIdentity !== node.record.peer.generation ||
                    DateTime.toEpochMillis(link.value.expiresAt) <= (yield* Clock.currentTimeMillis)
                  )
                    return yield* denied("The source link retired before capture registration.");
                }
              }
              for (const node of graph.legacy)
                if (node.environmentId === here) {
                  yield* activeSession(node.sessionId);
                  includeSession(node.sessionId, birthFacts.legacy.has(json(node)));
                }
              const expiries = [
                ...graph.records.flatMap((node) =>
                  node.expiresAt === null ? [] : [node.expiresAt],
                ),
                ...graph.legacy.map((node) => node.expiresAt),
              ];
              const certificates = graph.records.flatMap((node) =>
                node.environmentId === here && "certificateId" in node.record ? [node.record] : [],
              );
              const grants = [...sessionIds].map(([sessionId, covered]) =>
                dependencyGrant(sessionId, covered),
              );
              yield* automation.registerDependency(
                dependency,
                next,
                grants,
                true,
                expiries.length === 0 ? null : Math.min(...expiries),
                certificates,
              );
              for (const upstream of graph.dependencies)
                yield* automation.registerDependency(
                  upstream,
                  next,
                  grants,
                  false,
                  undefined,
                  certificates,
                );
            }),
          )
          .pipe(
            Effect.catchTags({ SqlError: () => Effect.fail(unavailable()) }),
            Effect.tap(() => wakeDisables),
          );
        return yield* mergeGraphs([graph, { records: [], legacy: [], dependencies: [dependency] }]);
      }
      if (frame.body.type === "secret-origin") {
        const record = yield* readInteractive(frame.body.envelope.recordId);
        if (
          record.sessionId !== null ||
          record.peer.environmentId !== peer ||
          record.peer.generation !== generation ||
          json(record.envelope) !== json(frame.body.envelope)
        )
          return yield* denied("The secret request belongs to another action or link.");
        yield* validate(record, undefined, undefined, "interactive");
        if (
          record.localThreadId === null ||
          record.originRunId === null ||
          record.envelope.requestOwner === undefined
        )
          return yield* denied("The secret request needs its original live run.");
        return {
          threadId: record.localThreadId,
          runId: record.originRunId,
          ...record.envelope.requestOwner,
        };
      }
      if (frame.body.type === "request-actor") {
        const record = yield* readInteractive(frame.body.envelope.recordId);
        if (
          record.sessionId !== null ||
          record.peer.environmentId !== peer ||
          record.peer.generation !== generation ||
          json(record.envelope) !== json(frame.body.envelope)
        )
          return yield* denied("The request actor belongs to another action or link.");
        return yield* actorForRecord(record);
      }
      if (frame.body.type === "request-ancestry") {
        const { pair, actor, remaining } = frame.body;
        const rows = yield* sql<{
          record_id: string;
          pair_json: string;
        }>`SELECT record_id,pair_json FROM peer_return_pairs WHERE task_id=${pair.taskId}`.pipe(
          Effect.mapError(unavailable),
        );
        if (!rows[0] || rows[0].pair_json !== json(pair))
          return yield* denied("Unknown request ancestry pair.");
        const record = yield* readInteractive(rows[0].record_id);
        if (
          record.sessionId !== null ||
          record.peer.environmentId !== peer ||
          record.peer.generation !== generation ||
          pair.parentEnvironmentId !== here ||
          pair.childEnvironmentId !== peer
        )
          return yield* denied("The request ancestry belongs to another generation.");
        yield* validateReturn(record);
        const parent = yield* threads
          .getThreadRecords(pair.parentThreadId, ["subagents"], { subagentIds: [pair.taskId] })
          .pipe(Effect.mapError(unavailable));
        const task = parent.subagents.find((task) => task.id === pair.taskId);
        if (
          !task ||
          task.completionDelivery?.state === "disposed" ||
          task.remoteChild?.threadId !== pair.childThreadId ||
          ["cancelled", "interrupted"].includes(task.status)
        )
          return false;
        return yield* ancestor(actor, pair.parentThreadId, remaining);
      }
      if (frame.body.type === "pair") {
        const record = yield* readInteractive(frame.body.envelope.recordId);
        if (record.peer.environmentId !== peer || record.peer.generation !== generation)
          return yield* denied("Pair registration belongs to another link.");
        if (json(record.envelope) !== json(frame.body.envelope))
          return yield* denied("Pair registration belongs to another action.");
        yield* validate(record, undefined, undefined, "interactive");
        yield* registerPair(frame.body.envelope, frame.body.pair);
        return { registered: true };
      }
      if (frame.body.type === "validate") {
        const envelope = frame.body.envelope;
        const record = yield* readInteractive(envelope.recordId);
        if (
          record.sessionId !== null ||
          record.peer.environmentId !== peer ||
          record.peer.generation !== generation ||
          record.envelope.digest !== envelope.digest ||
          record.envelope.actionId !== envelope.actionId ||
          json(record.envelope) !== json(envelope)
        )
          return yield* denied("The validation frame belongs to another action or link.");
        if (frame.body.stop !== undefined) {
          const control = frame.body.stop;
          yield* validateStopIntent(control, peer, generation);
          if (record.localThreadId !== control.pair.parentThreadId)
            return yield* denied("The stop cannot borrow another source actor.");
          const inherited = yield* sql<{
            record_id: string;
          }>`SELECT record_id FROM peer_task_stop_authority WHERE task_id=${control.pair.taskId} AND request_id=${control.requestId}`.pipe(
            Effect.mapError(unavailable),
          );
          const inheritedRecord =
            inherited[0] === undefined
              ? undefined
              : yield* stopRecordFor(
                  yield* read(inherited[0].record_id),
                  control.pair.parentThreadId,
                );
          const upstream =
            inheritedRecord?.context?.type === "task-stop" ? inheritedRecord.context : undefined;
          const requesterCeiling =
            inheritedRecord === undefined
              ? undefined
              : yield* validate(inheritedRecord, undefined, undefined, "interactive");
          let ceiling = yield* validate(
            record,
            {
              ...control,
              ...(upstream === undefined ? {} : { upstream }),
            },
            undefined,
            "interactive",
          );
          const parent = yield* threads
            .getThreadShell(control.pair.parentThreadId)
            .pipe(Effect.mapError(unavailable));
          if (parent === null) return yield* denied("The stop source disappeared.");
          if (inheritedRecord !== undefined && requesterCeiling !== undefined) {
            yield* checkResource(inheritedRecord, requesterCeiling, {
              type: "thread",
              thread: parent,
            });
            ceiling = intersect(ceiling, requesterCeiling);
          }

          // Stop has ended the active run. Keep its actual accepted input owners,
          // plus creation ownership, rather than falling back to raw thread modes.
          const latest = yield* sql<{
            record_id: string;
          }>`SELECT owner.record_id FROM orchestration_v2_projection_runs AS run JOIN peer_run_authority AS owner ON owner.run_id=run.run_id WHERE run.run_id=(SELECT latest.run_id FROM orchestration_v2_projection_runs AS latest WHERE latest.thread_id=${control.pair.parentThreadId} ORDER BY json_extract(latest.payload_json,'$.ordinal') DESC LIMIT 1)`.pipe(
            Effect.mapError(unavailable),
          );
          const current = yield* forThread(control.pair.parentThreadId);
          for (const id of new Set([
            ...(current === undefined ? [] : [current.id]),
            ...latest.map((row) => row.record_id),
          ])) {
            const owner = yield* read(id);
            const live = yield* validate(owner, upstream, undefined, "interactive");
            yield* checkResource(owner, live, { type: "thread", thread: parent }, upstream);
            ceiling = intersect(ceiling, live);
          }
          return ceiling;
        }
        if (
          frame.body.ownerLocal === true &&
          frame.body.stop === undefined &&
          frame.body.retainedSchedule === undefined &&
          frame.body.supersededBy === undefined
        )
          return yield* validateOwnerLocal(record);
        const verifiedRetained =
          frame.body.retainedSchedule !== undefined &&
          (yield* hasLiveRetainedScheduleObligation(record, frame.body.retainedSchedule))
            ? frame.body.retainedSchedule
            : undefined;
        let verifiedSuperseding: SupersedingRunInfo | undefined;
        if (
          frame.body.supersededBy !== undefined &&
          record.localThreadId !== null &&
          record.pair === undefined
        ) {
          const replacement = yield* readInteractive(frame.body.supersededBy.recordId).pipe(
            Effect.option,
          );
          if (
            Option.isSome(replacement) &&
            replacement.value.sessionId === null &&
            !replacement.value.readOnly &&
            (replacement.value.tool === "t3_thread_send" ||
              replacement.value.tool === "t3_thread_send_attachments") &&
            replacement.value.pair === undefined &&
            replacement.value.originRunId !== null &&
            replacement.value.peer.environmentId === peer &&
            replacement.value.peer.generation === generation &&
            json(replacement.value.envelope) === json(frame.body.supersededBy) &&
            replacement.value.localThreadId === record.localThreadId
          ) {
            const replacementTarget = yield* targetThreadFor(replacement.value.id);
            if (
              replacementTarget !== undefined &&
              record.tool === "t3_thread_launch" &&
              (yield* targetThreadFor(record.id)) === replacementTarget
            ) {
              const live = yield* validate(
                replacement.value,
                undefined,
                undefined,
                "interactive",
                undefined,
                "operation",
                frame.body.activeLaunchThreadId === replacementTarget
                  ? replacementTarget
                  : undefined,
              ).pipe(
                Effect.provideService(SupersedingRunContext, undefined),
                Effect.provideService(RetainedScheduleContext, undefined),
                Effect.isSuccess,
              );
              if (live)
                verifiedSuperseding = {
                  envelope: frame.body.supersededBy,
                  launchThreadId:
                    frame.body.activeLaunchThreadId === replacementTarget
                      ? replacementTarget
                      : undefined,
                };
            }
          }
        }
        return yield* validate(
          record,
          undefined,
          undefined,
          "interactive",
          undefined,
          "operation",
          frame.body.supersededBy !== undefined ? undefined : frame.body.activeLaunchThreadId,
        ).pipe(
          Effect.provideService(RetainedScheduleContext, verifiedRetained),
          Effect.provideService(SupersedingRunContext, verifiedSuperseding),
        );
      }
      const input = frame.body;
      const rows = yield* sql<{
        record_id: string;
        pair_json: string;
      }>`SELECT record_id, pair_json FROM peer_return_pairs WHERE task_id = ${input.pair.taskId}`.pipe(
        Effect.mapError(unavailable),
      );
      if (!rows[0] || rows[0].pair_json !== json(input.pair))
        return yield* denied("Unknown parent return pair.");
      const record = yield* readInteractive(rows[0].record_id);
      if (record.peer.environmentId !== peer || record.peer.generation !== generation)
        return yield* denied("Return notice belongs to another link generation.");
      yield* validateReturn(record);
      const parent = yield* threads
        .getThreadRecords(input.pair.parentThreadId, ["subagents"], {
          subagentIds: [input.pair.taskId],
        })
        .pipe(Effect.mapError(unavailable));
      const task = parent.subagents.find((task) => task.id === input.pair.taskId);
      if (
        !task ||
        task.status === "cancelled" ||
        task.status === "interrupted" ||
        task.remoteChild?.environmentId !== peer ||
        (task.remoteChild.threadId !== undefined &&
          task.remoteChild.threadId !== input.pair.childThreadId) ||
        task.remoteChild.launchStarted !== true
      )
        return yield* denied("The delegated return relationship was retired.");
      const id = yield* hash({ pair: input.pair, requestId: input.requestId });
      const delivery = yield* Effect.serviceOption(PeerNoticeDelivery.PeerNoticeDelivery);
      if (Option.isNone(delivery)) return yield* unavailable();
      const delivered = yield* delivery.value.deliver(
        input.pair,
        input.senderRunId,
        input.text,
        input.mode,
        id,
      );
      return delivered;
    },
    (effect, peer, generation, frame) =>
      withFreshVerificationCache(effect).pipe(
        Effect.map((value) => ({ id: frame.id, result: { ok: true as const, value } })),
        Effect.catch((error) =>
          Effect.succeed({ id: frame.id, result: { ok: false as const, message: error.message } }),
        ),
      ),
  );
  const returnNotice: PeerAuthority["Service"]["returnNotice"] = Effect.fn(
    "PeerAuthority.returnNotice",
  )(function* (scope, environmentId, input) {
    if (!scope.thread) return undefined;
    const rows = yield* sql<{
      record_id: string;
      pair_json: string;
    }>`SELECT record_id,pair_json FROM peer_return_pairs WHERE json_extract(pair_json,'$.childEnvironmentId')=${here} AND json_extract(pair_json,'$.childThreadId')=${scope.thread.threadId} AND json_extract(pair_json,'$.parentEnvironmentId')=${environmentId} AND json_extract(pair_json,'$.parentThreadId')=${input.threadId}`.pipe(
      Effect.mapError(unavailable),
    );
    if (rows.length !== 1) return undefined;
    const record = yield* readInteractive(rows[0]!.record_id);
    if (record.sessionId === null || record.peer.environmentId !== environmentId) return undefined;
    if (input.mode !== undefined && input.mode !== "auto" && input.mode !== "queue")
      return yield* denied("A child may only queue a notice to its parent.");
    const pair = yield* decodePair(rows[0]!.pair_json).pipe(Effect.mapError(unavailable));
    const sender = yield* threads
      .getThreadShell(scope.thread.threadId)
      .pipe(Effect.mapError(unavailable));
    if (sender?.activeRunId == null) return yield* denied("The returning child has no active run.");
    const senderRunId = sender.activeRunId;
    const requestId = input.clientRequestId ?? (yield* crypto.uuidV4().pipe(Effect.orDie));
    const noticeIdentity = yield* hash({ pair, requestId });
    const id = `return:${noticeIdentity}`;
    const frame: Frame = {
      id,
      body: {
        type: "return",
        pair,
        senderRunId,
        requestId,
        text: input.text,
        mode: input.mode ?? "auto",
      },
    };
    if (input.replayOnly) {
      const [stored] = yield* sql<{
        frame_json: string;
        answer_json: string | null;
      }>`SELECT frame_json,answer_json FROM peer_control_frames WHERE id=${id} AND session_id=${record.sessionId}`.pipe(
        Effect.mapError(unavailable),
      );
      if (stored === undefined) return undefined;
      if (stored.frame_json !== json(frame))
        return yield* denied("The control request identity was reused with changed input.");
      // A missing acknowledgment can also mean the parent committed before disconnecting.
      if (stored.answer_json === null) {
        const sessionId = record.sessionId;
        const directRequestId = `peer-return:${noticeIdentity}`;
        return {
          taskId: pair.taskId,
          directRequestId,
          acknowledge: Effect.fn("PeerAuthority.acknowledgeDirectReturn")(function* (
            result: unknown,
          ) {
            const receipt = yield* decodeReceipt(result).pipe(Effect.mapError(unavailable));
            if (receipt.messageId !== directRequestId) return yield* unavailable();
            yield* recordAnswer(sessionId, { id, result: { ok: true, value: receipt } });
          }),
        };
      }
    }
    const pending = {
      threadId: pair.parentThreadId,
      messageId: MessageId.make(`peer-return:${noticeIdentity}`),
      taskId: pair.taskId,
      runId: null,
      status: "queued",
      delivery: "pending",
    };
    const value = yield* ask(record.sessionId, frame, pending);
    return yield* decodeReceipt(value).pipe(Effect.mapError(unavailable));
  });
  const verifyTask: (
    scope: Invocation.McpInvocationScope,
    input: PeerTaskLifecycleRequest,
    check?: "operation" | "receipt" | "retirement",
  ) => Effect.Effect<"deleted" | "archived" | undefined, OrchestratorMcpFailure> = Effect.fn(
    "PeerAuthority.verifyTask",
    { attributes: routineSpan },
  )(
    function* (
      scope: Invocation.McpInvocationScope,
      input: PeerTaskLifecycleRequest,
      check: "operation" | "receipt" | "retirement" = "operation",
    ) {
      yield* enroll(scope, input);
      if (scope.client?.linked !== true) return yield* denied("An authenticated peer is required.");
      const rows = yield* sql<{
        record_id: string;
        pair_json: string;
      }>`SELECT record_id, pair_json FROM peer_return_pairs WHERE task_id = ${input.pair.taskId}`.pipe(
        Effect.mapError(unavailable),
      );
      if (!rows[0] || rows[0].pair_json !== json(input.pair))
        return yield* denied("Unknown delegated lifecycle pair.");
      const record = yield* readInteractive(rows[0].record_id);
      if (
        record.sessionId !== scope.client.sessionId ||
        record.peer.environmentId !== input.environmentId ||
        record.peer.generation !== input.generation ||
        input.pair.parentEnvironmentId !== input.environmentId ||
        input.pair.childEnvironmentId !== here
      )
        return yield* denied("The lifecycle pair belongs to another grant generation.");
      yield* validateReturn(record);
      if (check === "receipt") {
        if (input.operation.type !== "stop")
          return yield* denied("Only an existing stop receipt can be reconciled here.");
        return undefined;
      }
      const child = yield* threads
        .getThreadShell(input.pair.childThreadId)
        .pipe(Effect.mapError(unavailable));
      const retired =
        child === null || child.deletedAt !== null
          ? ("deleted" as const)
          : child.archivedAt !== null
            ? ("archived" as const)
            : undefined;
      if (check === "retirement") return retired;
      if (child === null || retired !== undefined)
        return yield* denied("The delegated lifecycle pair was retired.");
      const current = yield* grant(record.sessionId);
      if (!record.ceiling.capabilities.includes("orchestration"))
        return yield* denied("This pair does not permit lifecycle observation.");
      yield* checkResource(
        record,
        {
          ...record.ceiling,
          resourceScope:
            record.ceiling.resourceScope === "created-work"
              ? "created-work"
              : current.resourceScope,
        },
        { type: "thread", thread: child },
      );
      if (input.operation.type === "view" && input.operation.resource !== undefined) {
        if (input.operation.resource.environmentId !== here)
          return yield* denied("The lifecycle resource belongs to another destination.");
        yield* checkResource(
          record,
          {
            ...record.ceiling,
            resourceScope:
              record.ceiling.resourceScope === "created-work"
                ? "created-work"
                : current.resourceScope,
          },
          yield* loadResource({ type: "thread", threadId: input.operation.resource.threadId }),
        );
      }
      return undefined;
    },
    (effect) => withVerificationCache(effect),
  );
  // A person reaches a run as a `user` message from web or mobile;
  // agents and the server stamp their own provenance.
  const isOwnerInput = Effect.fn("PeerAuthority.isOwnerInput")(function* (
    effectId: string,
    threadId: ThreadId,
  ) {
    const effects = yield* sql<{
      effect_type: string;
      run_id: string | null;
      message_id: string | null;
      request_id: string | null;
    }>`SELECT effect_type,
        COALESCE(json_extract(payload_json, '$.runId'), json_extract(payload_json, '$.sourceRunId')) AS run_id,
        json_extract(payload_json, '$.messageId') AS message_id,
        json_extract(payload_json, '$.requestId') AS request_id
      FROM orchestration_v2_effect_outbox WHERE effect_id=${effectId}`;
    const effect = effects[0];
    if (effect === undefined) return false;
    let runId = effect.run_id;
    if (effect.effect_type === "runtime-request.respond" && effect.request_id !== null) {
      const request = yield* threads.getRuntimeRequest(
        threadId,
        RuntimeRequestId.make(effect.request_id),
      );
      const { nodes } = yield* threads.getThreadRecords(threadId, ["nodes"], {
        nodeIds: request == null ? [] : [request.nodeId],
      });
      runId = nodes.find((node) => node.id === request?.nodeId)?.runId ?? null;
    }
    let run =
      effect.effect_type === "provider-turn.steer" || runId === null
        ? undefined
        : yield* threads.getRun(threadId, RunId.make(runId));
    // A continuation carries its source run's input, as its peer owner does.
    const visited = new Set<RunId>();
    while (run !== undefined && !visited.has(run.id)) {
      visited.add(run.id);
      const source = run.restartContinuationOfRunId ?? run.forkPrismContinuationSourceRunId;
      if (source === undefined) break;
      run = yield* threads.getRun(threadId, source);
    }
    const messageId =
      effect.effect_type === "provider-turn.steer" ? effect.message_id : run?.userMessageId;
    return messageId == null ? false : yield* isOwnerMessage(threadId, MessageId.make(messageId));
  }, Effect.mapError(unavailable));
  const checkEffect: PeerAuthority["Service"]["checkEffect"] = Effect.fn(
    "PeerAuthority.checkEffect",
    { attributes: routineSpan },
  )(
    function* (effectId, threadId) {
      const rows = yield* sql<{
        record_id: string;
      }>`SELECT record_id FROM peer_effect_authority WHERE effect_id = ${effectId}`.pipe(
        Effect.mapError(unavailable),
      );
      const created = yield* permanentForThread(threadId);
      const migrated = created === undefined ? yield* legacy(threadId) : undefined;
      // Bounded agent and peer input always maps an effect row, so unmapped input
      // a person sent is the owner's own work: it keeps the creation ceiling but
      // not the creator's live origin checks.
      if (
        rows[0] === undefined &&
        (created !== undefined || migrated !== undefined) &&
        (yield* isOwnerInput(effectId, threadId))
      ) {
        const target = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
        if (target === null || target.deletedAt !== null)
          return yield* denied("The destination thread is no longer available.");
        const bound = created?.ceiling ?? migrated?.ceiling;
        if (bound !== undefined && exceededDispatchModeLimit(bound, target) !== undefined)
          return yield* denied(
            "The destination effect exceeds the current originating authority ceiling.",
          );
        return undefined;
      }
      const record =
        rows[0] === undefined
          ? created
          : yield* stopRecordFor(yield* read(rows[0].record_id), threadId);
      const effectRows =
        record === undefined
          ? []
          : yield* sql<{
              run_id: string | null;
            }>`SELECT json_extract(payload_json, '$.runId') AS run_id FROM orchestration_v2_effect_outbox WHERE effect_id = ${effectId}`.pipe(
              Effect.mapError(unavailable),
            );
      const effectRunId =
        effectRows[0]?.run_id != null ? RunId.make(effectRows[0].run_id) : undefined;
      const coverage =
        record === undefined
          ? undefined
          : yield* coverageFor(record, threadId, { effectId, effectRunId });
      if (record?.context?.type === "task-stop") {
        const effects = yield* sql<{
          effect_type: string;
        }>`SELECT effect_type FROM orchestration_v2_effect_outbox WHERE effect_id=${effectId}`.pipe(
          Effect.mapError(unavailable),
        );
        if (
          !effects[0] ||
          !["provider-turn.interrupt", "provider-session.detach", "delegated-tasks.stop"].includes(
            effects[0].effect_type,
          )
        )
          return yield* denied("A stop obligation cannot authorize general work.");
      }
      if (record === undefined && migrated === undefined) return;
      if (migrated !== undefined) yield* activeSession(migrated.sessionId);
      const ceiling =
        record !== undefined
          ? yield* validate(record, undefined, coverage)
          : migrated !== undefined
            ? migrated.ceiling
            : yield* unavailable();
      const target = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
      if (target === null || target.deletedAt !== null)
        return yield* denied("The destination thread is no longer available.");
      if (record !== undefined)
        yield* checkResource(
          record,
          ceiling,
          { type: "thread", thread: target },
          undefined,
          coverage,
        );
      let effective = migrated === undefined ? ceiling : intersect(ceiling, migrated.ceiling);
      if (created !== undefined && created.id !== record?.id) {
        const supersededBy =
          record === undefined || record.context?.type === "task-stop"
            ? undefined
            : yield* supersedingEnvelopeFor(created, record);
        const creationCeiling = yield* validate(
          created,
          record?.context?.type === "task-stop" ? record.context : undefined,
          coverage,
        ).pipe(Effect.provideService(SupersedingRunContext, supersededBy));
        yield* checkResource(
          created,
          creationCeiling,
          { type: "thread", thread: target },
          record?.context?.type === "task-stop" ? record.context : undefined,
          coverage,
        );
        effective = intersect(effective, creationCeiling);
      }
      if (exceededDispatchModeLimit(effective, target) !== undefined)
        return yield* denied(
          "The destination effect exceeds the current originating authority ceiling.",
        );
      if (record === undefined) return undefined;
      let owner = record;
      if (created !== undefined && created.id !== record.id) {
        const context = {
          type: "owned-thread" as const,
          threadId,
          creationRecordId: created.id,
          runRecordId: record.id,
        };
        owner = conjunction(`context:${yield* hash(context)}`, context, [created, record]);
        yield* save(owner);
      } else if (migrated !== undefined && record.context?.type !== "legacy-thread") {
        const context = { type: "legacy-thread" as const, threadId, runRecordId: record.id };
        owner = conjunction(
          `context:${yield* hash(context)}`,
          context,
          [record],
          AuthSessionId.make(migrated.sessionId),
        );
        yield* save(owner);
      }
      return { ...owner, ceiling: effective };
    },
    (effect) => withFreshVerificationCache(effect),
  );
  // Local tools keep their accepted mode and resource limits without contacting the sender.
  const checkLocalResource = Effect.fn("PeerAuthority.checkLocalResource")(function* (
    record: ExecutionRecord,
    target: ResourceBinding,
  ) {
    const pending = [record];
    const seen = new Set<string>();
    let ceiling = record.ceiling;
    while (pending.length > 0) {
      const current = pending.pop()!;
      if (seen.has(current.id)) continue;
      seen.add(current.id);
      const context = current.context;
      if (context !== undefined) {
        if (context.type === "task-stop") return yield* denied("Stop cannot authorize tools.");
        if (context.type === "legacy-thread" && current.resourceSessionId !== undefined) {
          yield* activeSession(current.resourceSessionId);
          yield* checkCreated(current.resourceSessionId, target);
        }
        const ids =
          context.type === "run-inputs"
            ? context.recordIds
            : context.type === "owned-thread"
              ? [context.creationRecordId, context.runRecordId]
              : [context.runRecordId];
        for (const id of ids) pending.push(yield* read(id));
        continue;
      }
      const sessions =
        "certificateId" in current
          ? [...automationResourceSessions((yield* automation.facts(current.certificateId)).graph)]
          : current.sessionId === null
            ? []
            : [current.sessionId];
      if (
        "certificateId" in current &&
        current.ceiling.resourceScope === "created-work" &&
        sessions.length === 0
      )
        return yield* denied("The restricted automation has no local resource owner.");
      for (const sessionId of sessions) {
        const local = yield* grant(sessionId);
        ceiling = intersect(ceiling, {
          ...current.ceiling,
          resourceScope: local.resourceScope,
          onward: local.onward,
          capabilities: current.ceiling.capabilities.filter(
            (c) => (c !== "preview" && c !== "device") || local[c],
          ),
        });
        if (
          local.resourceScope === "created-work" ||
          current.ceiling.resourceScope === "created-work"
        )
          yield* checkCreated(sessionId, target);
      }
    }
    return ceiling;
  });
  const checkBinding = Effect.fn("PeerAuthority.checkBinding")(
    function* (
      scope: Invocation.McpInvocationScope,
      bindingEffect: Effect.Effect<ResourceBinding, OrchestratorMcpFailure>,
    ) {
      const record =
        scope.client === undefined && scope.thread !== undefined
          ? yield* forThread(scope.thread.threadId)
          : scope.authority === undefined
            ? undefined
            : yield* read(scope.authority.id);
      const migrated =
        record === undefined && scope.thread !== undefined
          ? yield* legacy(scope.thread.threadId)
          : undefined;
      const sessionId =
        migrated?.sessionId ?? (scope.client?.linked === true ? scope.client.sessionId : undefined);
      if (record === undefined && sessionId === undefined)
        return scope.client === undefined
          ? scope.legacyPeerCeiling
          : Invocation.clientModeCeiling(scope.client);
      const binding = yield* bindingEffect;
      if (scope.peer !== undefined && scope.client?.linked === true && record === undefined) {
        const current = yield* grant(scope.client.sessionId);
        if (scope.client.access !== "full-access" || current.resourceScope === "created-work")
          yield* checkCreated(scope.client.sessionId, binding);
        return Invocation.clientModeCeiling(scope.client);
      }
      if (scope.client === undefined && scope.thread !== undefined) {
        if (migrated !== undefined) yield* checkCreated(migrated.sessionId, binding);
        return record === undefined
          ? scope.legacyPeerCeiling
          : yield* checkLocalResource(record, binding);
      }
      const coverage =
        record === undefined
          ? undefined
          : yield* coverageFor(
              record,
              scope.client === undefined ? scope.thread?.threadId : undefined,
            );
      const ceiling =
        record === undefined ? undefined : yield* validate(record, undefined, coverage);
      if (record === undefined) {
        if (sessionId === undefined) return yield* unavailable();
        yield* activeSession(sessionId);
      }
      const modes =
        scope.client === undefined && ceiling !== undefined
          ? ceiling
          : Invocation.intersectModes(Invocation.clientModeCeiling(scope.client), ceiling);
      const directFull =
        scope.thread === undefined &&
        scope.client?.linked === true &&
        (record === undefined || ("envelope" in record && record.envelope.descendant !== true)) &&
        modes.runtimeMode === "full-access" &&
        modes.interactionMode === "default";
      // Preserve the legacy direct exception for environment operations and
      // unstamped schedules. It never covers descendants or other-link threads.
      if (
        directFull &&
        (binding.type === "environment" ||
          (binding.type === "schedule" && binding.linkOrigin === undefined))
      )
        return modes;
      if (record !== undefined && ceiling !== undefined)
        yield* checkResource(record, ceiling, binding, undefined, coverage);
      else if (sessionId !== undefined) yield* checkCreated(sessionId, binding);
      return modes;
    },
    (effect) => withVerificationCache(effect),
  );
  const checkInvocation = Effect.fn("PeerAuthority.checkInvocation")(function* (
    scope: Invocation.McpThreadInvocationScope,
    intent: "device" | "preview" | "thread-resource",
    threadId: ThreadId,
    lifetime: { type: "run" } | { type: "watch"; ceiling: Invocation.ClientModes },
  ) {
    if (
      scope.client?.linked === true &&
      scope.peer !== undefined &&
      scope.authority === undefined
    ) {
      if (intent !== "thread-resource" && !scope.capabilities.has(intent))
        return yield* denied("The caller lacks the requested capability.");
      yield* linkedResource(scope, threadId, intent);
      return scope;
    }
    // The incoming action remains the owner even when its selected destination
    // thread has a different creation/run authority.
    const record =
      scope.authority !== undefined
        ? yield* read(scope.authority.id)
        : scope.client?.linked === true
          ? yield* denied("The peer has no verified invocation authority.")
          : yield* forThread(scope.thread.threadId);
    let ownerLocal = false;
    if (scope.ownerDeviceRunId !== undefined) {
      if (
        intent !== "device" ||
        lifetime.type !== "run" ||
        scope.client !== undefined ||
        record === undefined
      )
        return yield* denied("The original owner run is no longer active.");
      yield* assertPinnedOwnerRun(scope.thread.threadId, scope.ownerDeviceRunId, record.id);
      ownerLocal = true;
    }
    let target = yield* loadResource({ type: "thread", threadId });
    if (target.type !== "thread" || target.thread.archivedAt !== null)
      return yield* denied("The destination context is no longer available.");
    const coverage =
      record === undefined || scope.client === undefined ? undefined : yield* coverageFor(record);
    let ceiling =
      record === undefined
        ? undefined
        : scope.client === undefined
          ? yield* checkLocalResource(record, target)
          : yield* validate(record, undefined, coverage);
    if (record !== undefined && ceiling !== undefined) {
      if (scope.authority !== undefined) ceiling = intersect(ceiling, scope.authority.ceiling);
      if (scope.client !== undefined)
        yield* checkResource(record, ceiling, target, undefined, coverage);
    }
    let modes: Invocation.ClientModes | undefined = ceiling ?? scope.legacyPeerCeiling;
    if (scope.client === undefined) {
      const caller =
        ownerLocal && scope.ownerDeviceRunId !== undefined && record !== undefined
          ? yield* assertPinnedOwnerRun(scope.thread.threadId, scope.ownerDeviceRunId, record.id)
          : yield* threads.getThreadShell(scope.thread.threadId).pipe(Effect.mapError(unavailable));
      if (
        caller === null ||
        caller.deletedAt !== null ||
        (lifetime.type === "run" &&
          !Invocation.isLiveCallerShell(caller, scope.thread.providerInstanceId))
      )
        return yield* denied("The original caller no longer owns a live run.");
      if (
        lifetime.type === "run" &&
        scope.authority?.callerRunId != null &&
        scope.authority.callerRunId !== caller.activeRunId
      )
        return yield* denied("The original caller run is no longer active.");
      const grants = yield* GrantReads;
      if (grants !== undefined) {
        if (record === undefined && caller.linkOrigin !== undefined)
          grants.add(caller.linkOrigin.sessionId);
        // A schedule can start or steer work in a thread with no link stamp of its own.
        if (caller.activeRunId !== null) {
          const { runs, messages } = yield* threads
            .getThreadRecords(caller.id, ["runs", "messages"], {
              runIds: [caller.activeRunId],
              messageRunIds: [caller.activeRunId],
              messageRoles: ["user"],
            })
            .pipe(Effect.mapError(unavailable));
          const ids = new Set<ScheduledTaskId>();
          const provenance = runs[0]?.purpose?.provenance;
          if (provenance?.type === "schedule") ids.add(provenance.scheduledTaskId);
          for (const message of messages)
            if (message.scheduledTaskId !== undefined) ids.add(message.scheduledTaskId);
          for (const taskId of ids) {
            const task = yield* loadResource({ type: "schedule", taskId });
            if (task.type === "schedule" && task.linkOrigin !== undefined)
              grants.add(task.linkOrigin.sessionId);
          }
        }
      }
      modes = Invocation.intersectModes(caller, modes);
    } else modes = Invocation.intersectModes(Invocation.clientModeCeiling(scope.client), modes);
    if (ownerLocal) {
      target = yield* loadResource({ type: "thread", threadId });
      if (target.type !== "thread" || target.thread.archivedAt !== null)
        return yield* denied("The destination context is no longer available.");
    }
    if (lifetime.type === "watch")
      modes = Invocation.intersectModes(modes ?? lifetime.ceiling, lifetime.ceiling);
    if (exceededDispatchModeLimit(modes, target.thread) !== undefined)
      return yield* denied(
        intent === "thread-resource"
          ? "The resource action exceeds current originating or destination modes."
          : "The device or browser action exceeds current originating or destination modes.",
      );
    const capabilities = new Set(
      (yield* currentCapabilities(
        peerCapabilities(scope.capabilities),
        target.thread.projectId,
      )).filter((name) => ceiling === undefined || ceiling.capabilities.includes(name)),
    );
    if (intent !== "thread-resource" && !capabilities.has(intent))
      return yield* denied(
        intent === "preview"
          ? "The original invocation no longer has browser access. The user can turn on Agent browser access in Settings, or Browser access for this link in Connections settings."
          : "The original invocation no longer has the required capability.",
      );
    return {
      ...scope,
      capabilities,
      ...(record === undefined || ceiling === undefined
        ? {}
        : {
            authority: {
              ...record,
              ceiling,
              ...(scope.authority?.callerRunId == null
                ? {}
                : { callerRunId: scope.authority.callerRunId }),
            },
          }),
    };
  });
  const recheckInvocation: PeerAuthority["Service"]["recheckInvocation"] = (
    scope,
    intent,
    threadId,
  ) => withFreshVerificationCache(checkInvocation(scope, intent, threadId, { type: "run" }));
  const acquirePreviewWatchAuthority: PeerAuthority["Service"]["acquirePreviewWatchAuthority"] =
    Effect.fn("PeerAuthority.acquirePreviewWatchAuthority")(function* (scope) {
      const checked = yield* recheckInvocation(scope, "preview", scope.thread.threadId);
      const caller = yield* threads
        .getThreadShell(scope.thread.threadId)
        .pipe(Effect.mapError(unavailable));
      if (caller === null || caller.deletedAt !== null)
        return yield* denied("The watch host thread is unavailable.");
      return checkInvocation(checked, "preview", scope.thread.threadId, {
        type: "watch",
        ceiling: Invocation.intersectModes(
          caller,
          checked.authority?.ceiling ?? checked.legacyPeerCeiling,
        ),
      }).pipe(Effect.asVoid);
    });
  const executionRecord = (
    certificate: Automation.AutomationCertificate,
    actionId: string,
  ): ExecutionRecord => ({
    kind: "automation-execution",
    id: `automation-execution:${certificate.id}:${actionId}`,
    certificateId: certificate.id,
    actionId,
    ceiling: certificate.ceiling,
    generation: certificate.generation,
    projectId: certificate.binding.projectId,
  });
  return PeerAuthority.of({
    prepareAttachmentRead,
    recheckAttachmentRead,
    prepareDeviceViewer: prepareViewer,
    recheckDeviceViewer: recheckViewer,
    preparePreviewViewer: prepareViewer,
    recheckPreviewViewer: recheckViewer,
    notifyAutomationChanges: wakeDisables,
    nextAutomationDisableDeadline: Effect.gen(function* () {
      const automationDeadline = yield* automation.nextDisableDeadline;
      yield* RemoteSecretPersistence.schema.pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.mapError(unavailable),
      );
      const [secret] = yield* sql<{
        deadline: number | null;
      }>`SELECT min(min(r.expires_at,coalesce(round(unixepoch(p.expires_at,'subsec')*1000),r.expires_at))) AS deadline FROM remote_secret_obligations r LEFT JOIN peer_environment_links p ON p.environment_id=r.environment_id WHERE r.pending=0 AND r.ack_json IS NULL`.pipe(
        Effect.mapError(unavailable),
      );
      const deadlines = [automationDeadline, secret?.deadline ?? null].filter(
        (value): value is number => value !== null,
      );
      return deadlines.length === 0 ? null : Math.min(...deadlines);
    }),
    pendingAutomationDisables: automation.pending,
    acknowledgeAutomationDisable: Effect.fn("PeerAuthority.acknowledgeAutomationDisable")(
      (acknowledgement, peer, generation) =>
        automation
          .acknowledge(acknowledgement, peer, generation)
          .pipe(Effect.tap(() => wakeDisables)),
    ),
    receiveAutomationDisable: Effect.fn("PeerAuthority.receiveAutomationDisable")(
      (input, identity) =>
        automation.receiveDisable(input, identity).pipe(Effect.tap(() => wakeDisables)),
    ),
    captureAutomation,
    automationAdmission: Effect.fn("PeerAuthority.automationAdmission")(
      (value, binding, actionId) =>
        Effect.sync(() => {
          const record = executionRecord(value.certificate, actionId);
          return {
            record,
            commit: automation.accept(value, binding).pipe(Effect.andThen(save(record))),
          };
        }),
    ),
    automationExecution: Effect.fn("PeerAuthority.automationExecution")(
      function* (certificateId, actionId) {
        const certificate = yield* automation.claim(certificateId);
        const record = executionRecord(certificate, actionId);
        yield* save(record);
        yield* withFreshVerificationCache(validate(record));
        return record;
      },
    ),
    recheckInvocation,
    acquirePreviewWatchAuthority,
    pendingWithinTask: Effect.fn("PeerAuthority.pendingWithinTask")((resource, target) =>
      ancestor({ type: "thread", ...resource }, target),
    ),
    checkRecord: Effect.fn("PeerAuthority.checkRecord")((id) =>
      Effect.flatMap(read(id), validate).pipe(Effect.asVoid),
    ),
    checkInteractiveRecord: Effect.fn("PeerAuthority.checkInteractiveRecord")((id) =>
      Effect.flatMap(read(id), (record) =>
        validate(record, undefined, undefined, "interactive"),
      ).pipe(Effect.asVoid),
    ),
    authorizePairedStop: Effect.fn("PeerAuthority.authorizePairedStop")(function* (scope, input) {
      const rows = yield* sql<{
        record_id: string;
      }>`SELECT record_id FROM peer_return_pairs WHERE task_id=${input.pair.taskId}`.pipe(
        Effect.mapError(unavailable),
      );
      if (rows[0] === undefined) return undefined;
      yield* verifyTask(scope, input);
      const original = yield* readInteractive(rows[0].record_id);
      const control = {
        pair: input.pair,
        requestId: input.operation.requestId,
        ...(input.operation.reason === undefined ? {} : { reason: input.operation.reason }),
      };
      const snapshot = yield* threads.getShellSnapshot().pipe(Effect.mapError(unavailable));
      const shells = [...snapshot.threads, ...snapshot.archivedThreads];
      const targets: Array<{ threadId: ThreadId; recordIds: Array<string> }> = [];
      const queue = [input.pair.childThreadId];
      const seen = new Set<ThreadId>();
      while (queue.length) {
        const id = queue.shift()!;
        if (seen.has(id)) continue;
        seen.add(id);
        if (seen.size > 256) return yield* denied("The stop descendant bound was exceeded.");
        const records = yield* threads
          .getThreadRecords(id, ["subagents"])
          .pipe(Effect.mapError(unavailable));
        targets.push(yield* stopTarget(id));
        queue.push(
          ...records.subagents.flatMap((task) =>
            task.origin === "app_owned" && task.childThreadId !== null ? [task.childThreadId] : [],
          ),
        );
        const descendants = yield* readStopDescendants(id, shells, (threadId) =>
          threads
            .getThreadShell(threadId)
            .pipe(Effect.map(Option.fromNullishOr), Effect.mapError(unavailable)),
        );
        queue.push(...descendants);
      }
      const context = {
        type: "task-stop" as const,
        ...control,
        recordIds: [original.id],
        targets,
      };
      const id = `task-stop:${yield* hash(context)}`;
      const record: Authority = { ...original, id, context };
      yield* save(record);
      // All of them, since stopping the task also cancels and holds pending turns below it.
      const ceiling = yield* validate(record);
      if (!ceiling.capabilities.includes("orchestration"))
        return yield* new OrchestratorMcpFailure({
          code: "task_not_cancellable",
          message: "The stop has no orchestration grant.",
        });
      return { ...record, ceiling };
    }),
    pendingActor,
    verifyTask: Effect.fn("PeerAuthority.verifyTaskOperation")((scope, input) =>
      verifyTask(scope, input).pipe(Effect.asVoid),
    ),
    taskRetirement: Effect.fn("PeerAuthority.taskRetirement")((scope, input) =>
      verifyTask(scope, input, "retirement"),
    ),
    verifyTaskReceipt: Effect.fn("PeerAuthority.verifyTaskReceipt")((scope, input) =>
      verifyTask(scope, input, "receipt").pipe(Effect.asVoid),
    ),
    checkEffect,
    authorizeStopEffect: Effect.fn("PeerAuthority.authorizeStopEffect")(
      function* (effectId, threadId) {
        const rows = yield* sql<{
          record_id: string;
        }>`SELECT record_id FROM peer_effect_authority WHERE effect_id=${effectId}`.pipe(
          Effect.mapError(unavailable),
        );
        if (!rows[0]) return undefined;
        const record = yield* read(rows[0].record_id);
        if (record.context?.type !== "task-stop") return undefined;
        yield* checkEffect(effectId, threadId);
        return record.id;
      },
    ),
    legacyCeiling: Effect.fn("PeerAuthority.legacyCeiling")((threadId) =>
      legacy(threadId).pipe(Effect.map((record) => record?.ceiling)),
    ),
    checkDeviceThread,
    checkThread,
    enroll,
    exchange,
    process,
    prepare,
    accept,
    checkPayload,
    linkGrant: grant,
    secretOrigin: Effect.fn("PeerAuthority.secretOrigin")(function* (recordId) {
      const record = yield* readInteractive(recordId);
      if (record.sessionId !== null)
        return yield* decodeSecretOrigin(
          yield* ask(record.sessionId, {
            id: `secret-origin:${record.id}:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
            body: { type: "secret-origin", envelope: record.envelope },
          }),
        ).pipe(Effect.mapError(unavailable));
      yield* validate(record, undefined, undefined, "interactive");
      if (
        record.localThreadId === null ||
        record.originRunId === null ||
        record.envelope.requestOwner === undefined
      )
        return yield* denied("The secret request needs its original live run.");
      return {
        threadId: record.localThreadId,
        runId: record.originRunId,
        ...record.envelope.requestOwner,
      };
    }),
    secretClient: Effect.fn("PeerAuthority.secretClient")(function* (recordId) {
      const actor = yield* actorForRecord(yield* readInteractive(recordId));
      if (actor.type !== "client")
        return yield* denied("Only an authenticated human client can answer a secret request.");
    }),
    prepareSecretAnswer: Effect.fn("PeerAuthority.prepareSecretAnswer")(
      function* (sessionId, peer, generation, input) {
        yield* requireClient(sessionId, false);
        const client = yield* authSessions
          .getById({ sessionId })
          .pipe(Effect.mapError(unavailable));
        if (Option.isNone(client))
          return yield* denied("The original human client is unavailable.");
        yield* rejectMcpClientAudience(client.value).pipe(
          Effect.mapError(() => denied("An MCP agent cannot claim a human secret answer.")),
        );
        return yield* prepare(
          {
            environmentId: here,
            thread: undefined,
            issuedAt: yield* Clock.currentTimeMillis,
            requestNamespace: `client:${here}:${sessionId}`,
            client: { sessionId, label: "Secret request client", access: "full-access" },
            capabilities: new Set(["orchestration"]),
          },
          peer,
          generation,
          "remote_secret",
          remoteSecretIntent(input),
          { runtimeMode: "full-access", interactionMode: "default" },
          undefined,
          false,
          true,
        ).pipe(Effect.provideService(PendingClientSession, { sessionId, readOnly: false }));
      },
    ),
    bind,
    forThread,
    checkTarget: Effect.fn("PeerAuthority.checkTarget")((scope, target) =>
      checkBinding(scope, loadResource(target)).pipe(Effect.asVoid),
    ),
    historicalScheduleReceipt: Effect.fn("PeerAuthority.historicalScheduleReceipt")(
      function* (scope, request, expectedProjectId) {
        const accepted = yield* ScheduleReceipts.acceptance(request).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
        );
        if (Option.isNone(accepted)) return Option.none<McpScheduledMutationReceipt>();
        const { receipt, resource } = accepted.value;
        if (
          resource.owner !== requestNamespace(scope) ||
          request.generation !== requestGeneration(scope) ||
          !scope.capabilities.has("orchestration") ||
          (expectedProjectId !== undefined && expectedProjectId !== resource.projectId)
        )
          return yield* denied(
            "Historical scheduler acceptance belongs to its original authenticated owner and project.",
          );
        const binding: ResourceBinding = {
          type: "schedule",
          taskId: receipt.scheduledTaskId,
          linkOrigin:
            resource.linkSessionId === undefined
              ? undefined
              : { sessionId: resource.linkSessionId },
        };
        let modes = yield* checkBinding(scope, Effect.succeed(binding));
        if (scope.thread !== undefined) {
          const caller = yield* threads
            .getThreadShell(scope.thread.threadId)
            .pipe(Effect.mapError(unavailable));
          if (
            caller === null ||
            caller.deletedAt !== null ||
            caller.archivedAt !== null ||
            caller.activeRunId === null
          )
            return yield* denied("The historical receipt's caller is no longer eligible.");
          modes = modes === undefined ? caller : Invocation.intersectModes(modes, caller);
        }
        if (modes === undefined)
          return yield* denied("An authenticated historical receipt caller is required.");
        if (scope.client !== undefined && resource.authorityRecordId !== undefined) {
          const original = yield* read(resource.authorityRecordId);
          const current = yield* validate(original);
          if (!current.capabilities.includes("orchestration"))
            return yield* denied(
              "The original scheduler authority no longer permits receipt access.",
            );
          yield* checkResource(original, current, binding);
          modes = Invocation.intersectModes(modes, current);
        }
        for (const acceptedMode of resource.runModes)
          if (exceededDispatchModeLimit(modes, acceptedMode) !== undefined)
            return yield* denied(
              "Historical scheduler acceptance exceeds the caller's current modes.",
            );
        return Option.some(receipt);
      },
    ),
    returnNotice,
    registerPair,
    bindTargetThread,
    withVerificationCache,
    withoutVerificationCache,
    onControlStreamOpen,
    onControlStreamClose,
    browserExportGranted,
    authorizeVault,
    authorizeBrowserExport,
    grants: Effect.gen(function* () {
      const now = yield* DateTime.now;
      const rows = yield* sql<{
        grant_json: string;
        environment_id: string;
        client_label: string | null;
        expires_at: string;
      }>`SELECT p.grant_json, p.environment_id, a.client_label, a.expires_at FROM peer_authority_sessions p JOIN auth_sessions a ON a.session_id = p.session_id WHERE a.revoked_at IS NULL`.pipe(
        Effect.mapError(unavailable),
      );
      const live = yield* Effect.filter(rows, (row) =>
        decodeExpiry(row.expires_at).pipe(
          Effect.map((expiresAt) => DateTime.isGreaterThan(expiresAt, now)),
          Effect.mapError(unavailable),
        ),
      );
      return yield* Effect.forEach(live, (row) =>
        decodeGrant(row.grant_json).pipe(
          Effect.map((access) => ({
            ...access,
            environmentId: EnvironmentId.make(row.environment_id),
            label: row.client_label ?? row.environment_id,
          })),
          Effect.mapError(unavailable),
        ),
      );
    }),
    setGrant: Effect.fn("PeerAuthority.setGrant")((input) =>
      sql
        .withTransaction(
          Effect.gen(function* () {
            yield* activeSession(input.sessionId);
            const previous = yield* grant(input.sessionId);
            // Without `vault` (an older client), it follows a Browser access change, as in Settings.
            // It is stored on only with Browser access, the only way it is used.
            const next: PeerGrant = {
              ...input,
              vault:
                input.preview &&
                (input.vault ??
                  (input.preview === previous.preview ? previous.vault : input.preview)),
            };
            const encoded = yield* encodeGrant(next).pipe(Effect.mapError(unavailable));
            // Each fill checks the vault grant, so changing only it leaves accepted schedules running.
            const priorEncoded = yield* encodeGrant({ ...previous, vault: next.vault }).pipe(
              Effect.mapError(unavailable),
            );
            if (priorEncoded !== encoded)
              yield* Automation.invalidateAutomationSessions([input.sessionId], "retired").pipe(
                Effect.provideService(SqlClient.SqlClient, sql),
                Effect.mapError(unavailable),
              );
            const rows =
              yield* sql`UPDATE peer_authority_sessions SET grant_json=${encoded} WHERE session_id=${input.sessionId} RETURNING session_id`.pipe(
                Effect.mapError(unavailable),
              );
            if (rows.length !== 1)
              return yield* denied("This session has no authenticated peer link.");
            return next;
          }),
        )
        .pipe(
          Effect.catchTags({ SqlError: () => Effect.fail(unavailable()) }),
          Effect.tap((next) =>
            Effect.sync(() => {
              grantCache.set(input.sessionId, next);
            }),
          ),
          Effect.tap(() => wakeDisables),
        ),
    ),
  });
});
export const layer = Layer.effect(PeerAuthority, make).pipe(
  Layer.provide(AuthSessions.layer),
  Layer.provide(Automation.layer),
);
