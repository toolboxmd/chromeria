import * as PeerLinkEvents from "../peer/PeerLinkEvents.ts";
import { forkParked } from "../serverActivation.ts";
import * as PubSub from "effect/PubSub";

import * as MutationReceipts from "../scheduledTasks/mutationReceipts.ts";
import type { McpScheduledMutationReceipt } from "@t3tools/contracts/mcpRequest";
import { RemoteSecretOrigin, type RemoteSecretReceiptQuery } from "@t3tools/contracts/remoteSecret";
import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  RemoteSecretReceiptIdentity,
  RemoteSecretRetirementAck,
  type RemoteSecretControl,
  type RemoteSecretHandle,
  type RemoteSecretResult,
  type RemoteSecretRetirement,
  remoteSecretIntent,
} from "@t3tools/contracts/remoteSecret";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { clientModeCeiling, type McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import {
  canonicalRequest,
  requestDigest,
  type RequestIdentity,
} from "../mcp/McpRequestReceipts.ts";
import { requestNamespace } from "../mcp/requestIdentity.ts";
import * as PeerAuthority from "../peer/PeerAuthority.ts";
import { interactiveAuthority } from "../peer/PeerAuthorityRecord.ts";
import * as Persistence from "./remoteSecretPersistence.ts";

const denied = () =>
  new OrchestratorMcpFailure({
    code: "capability_denied",
    message: "The secret request does not permit this actor, intent or state.",
  });
const missingResourceGrant = () =>
  new OrchestratorMcpFailure({
    code: "capability_denied",
    message:
      "This link lacks the destination grant “Access existing environment resources”. Allow it for this link in the destination's Settings → Connections, then retry.",
  });
const unavailable = () =>
  new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: "The protected secret request could not be confirmed.",
  });
const decodeConsumer = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Struct({ request: RemoteSecretReceiptIdentity })),
);
const decodeOrigin = Schema.decodeUnknownEffect(Schema.fromJsonString(RemoteSecretOrigin));
const nameFor = (row: { request_id: string; attempt_id: string | null }) =>
  `secret-remote-${row.request_id}-${row.attempt_id}`;
interface Row {
  request_id: string;
  environment_id: string;
  generation: string;
  namespace: string;
  origin_json: string;
  source_record_id: string;
  session_id: string;
  credential_identity: string;
  key_digest: string;
  input_digest: string;
  project_id: string;
  family: string;
  status: RemoteSecretResult["status"];
  attempt_id: string | null;
  consumer_json: string | null;
  expires_at: number;
}
export class RemoteSecretRequests extends Context.Service<
  RemoteSecretRequests,
  {
    readonly receipt: (
      scope: McpInvocationScope,
      query: RemoteSecretReceiptQuery,
    ) => Effect.Effect<Option.Option<McpScheduledMutationReceipt>, OrchestratorMcpFailure>;
    readonly control: (
      scope: McpInvocationScope,
      input: RemoteSecretControl,
    ) => Effect.Effect<RemoteSecretResult, OrchestratorMcpFailure>;
    readonly reserve: (
      scope: McpInvocationScope,
      handle: RemoteSecretHandle,
      projectId: ProjectId,
      request: RequestIdentity,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    /** Runs under the scheduler's OUTERMOST acceptance transaction. */
    readonly take: (
      handle: RemoteSecretHandle,
      request: RequestIdentity,
    ) => Effect.Effect<string, OrchestratorMcpFailure>;
    readonly finalize: (handle: RemoteSecretHandle) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly retire: (
      input: RemoteSecretRetirement,
      credentialIdentity: string,
    ) => Effect.Effect<typeof RemoteSecretRetirementAck.Type, OrchestratorMcpFailure>;
    readonly reconcile: Effect.Effect<void, OrchestratorMcpFailure>;
  }
>()("t3/secrets/RemoteSecretRequests") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const store = yield* ServerSecretStore.ServerSecretStore;
  const authority = yield* PeerAuthority.PeerAuthority;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const crypto = yield* SecureRandom.SecureRandom;
  const linkEvents = yield* Effect.serviceOption(PeerLinkEvents.PeerLinkEvents);
  const here = yield* environment.getEnvironmentId;
  yield* Persistence.schema;
  const lock = yield* Semaphore.make(1);
  const read = (id: string) =>
    sql<Row>`SELECT * FROM remote_secret_requests WHERE request_id=${id}`.pipe(
      Effect.map((rows) => rows[0]),
      Effect.mapError(unavailable),
    );
  const remove = (row: Row) =>
    row.attempt_id === null
      ? Effect.void
      : store.remove(nameFor(row)).pipe(
          Effect.mapError(unavailable),
          Effect.tapError(() =>
            Option.isSome(linkEvents) ? linkEvents.value.automationChanged : Effect.void,
          ),
        );
  const owned = (scope: McpInvocationScope, row: Row) =>
    scope.client?.linked === true &&
    scope.client.sessionId === row.session_id &&
    scope.peer?.environmentId === row.environment_id &&
    scope.peer.generation === row.generation;
  const requireLink = Effect.fn("RemoteSecretRequests.requireLink")(function* (row: Row) {
    const grant = yield* authority.linkGrant(row.session_id);
    if (grant.resourceScope !== "environment-resources") return yield* missingResourceGrant();
  });
  const eligible = Effect.fn("RemoteSecretRequests.eligible")(function* (
    scope: McpInvocationScope,
    row: Row,
  ) {
    if (row.expires_at <= (yield* Clock.currentTimeMillis)) {
      yield* sql`UPDATE remote_secret_requests SET status='retired' WHERE request_id=${row.request_id} AND status NOT IN ('consumed','declined','retired')`.pipe(
        Effect.mapError(unavailable),
      );
      yield* remove(row);
      return yield* denied();
    }
    // A v1 answer still carries the original source's live-user check during rollout.
    const check =
      scope.authority !== undefined && row.source_record_id !== ""
        ? authority.checkInteractiveRecord(row.source_record_id)
        : requireLink(row);
    yield* check.pipe(
      Effect.tapError((error) =>
        error.code === "capability_denied"
          ? sql`UPDATE remote_secret_requests SET status='retired' WHERE request_id=${row.request_id} AND status NOT IN ('consumed','declined','retired')`.pipe(
              Effect.mapError(unavailable),
              Effect.andThen(remove(row)),
            )
          : Effect.void,
      ),
    );
  });
  const result = (row: Row): RemoteSecretResult => ({
    handle: { environmentId: here, requestId: row.request_id },
    status: row.status,
  });
  const control: RemoteSecretRequests["Service"]["control"] = Effect.fn(
    "RemoteSecretRequests.control",
  )(function* (scope, input) {
    const record = interactiveAuthority(scope.authority);
    const peer = scope.peer;
    if (scope.client?.linked !== true || peer === undefined) return yield* denied();
    if (record !== undefined)
      yield* authority.checkPayload(record, "remote_secret", remoteSecretIntent(input));
    const sessionId = scope.client.sessionId;
    const limits = record?.ceiling ?? clientModeCeiling(scope.client);
    if (
      limits.runtimeMode !== "full-access" ||
      limits.interactionMode !== "default" ||
      !scope.capabilities.has("orchestration")
    )
      return yield* denied();
    if (input.type === "create") {
      if (
        (record?.ceiling.resourceScope ?? (yield* authority.linkGrant(sessionId)).resourceScope) !==
        "environment-resources"
      )
        return yield* missingResourceGrant();
      const projects =
        yield* sql`SELECT 1 FROM projection_projects WHERE project_id=${input.projectId} AND deleted_at IS NULL`.pipe(
          Effect.mapError(unavailable),
        );
      if (projects.length !== 1) return yield* denied();
      const origin =
        record === undefined ? scope.secretOrigin : yield* authority.secretOrigin(record.id);
      if (
        origin === undefined ||
        origin.namespace !== requestNamespace(scope) ||
        (record === undefined && origin.generation !== scope.requestOwner?.generation)
      )
        return yield* denied();
      const inputDigest = requestDigest(input);
      const keyDigest = requestDigest(input.key);
      const existing =
        (yield* sql<Row>`SELECT * FROM remote_secret_requests WHERE environment_id=${peer.environmentId} AND generation=${peer.generation} AND namespace=${origin.namespace} AND key_digest=${keyDigest}`.pipe(
          Effect.mapError(unavailable),
        ))[0];
      if (existing !== undefined) {
        if (
          existing.input_digest !== inputDigest ||
          existing.origin_json !== canonicalRequest(origin)
        )
          return yield* denied();
        return result(existing);
      }
      const id = `rsr_${Hex.encode(yield* crypto.randomBytes(16).pipe(Effect.mapError(unavailable)))}`;
      const expiry = (yield* Clock.currentTimeMillis) + 24 * 60 * 60 * 1000;
      yield* sql`INSERT INTO remote_secret_requests (request_id,environment_id,generation,namespace,origin_json,source_record_id,session_id,credential_identity,key_digest,input_digest,project_id,family,status,expires_at) VALUES (${id},${peer.environmentId},${peer.generation},${origin.namespace},${canonicalRequest(origin)},${record?.id ?? ""},${sessionId},${peer.credentialIdentity},${keyDigest},${inputDigest},${input.projectId},${input.family},'pending',${expiry})`.pipe(
        Effect.mapError(unavailable),
      );
      const created = yield* read(id);
      if (created === undefined) return yield* unavailable();
      if (Option.isSome(linkEvents)) yield* linkEvents.value.automationChanged;
      return result(created);
    }
    const row = yield* read(input.requestId);
    if (row === undefined || !owned(scope, row)) return yield* denied();
    if (input.type === "status") {
      if (requestNamespace(scope) !== row.namespace) return yield* denied();
      yield* eligible(scope, row);
      return result(row);
    }
    if (record !== undefined) yield* authority.secretClient(record.id);
    else if (
      scope.secretOrigin !== undefined ||
      scope.requestOwner !== undefined ||
      scope.client.senderThread !== undefined
    )
      return yield* denied();
    yield* eligible(scope, row);
    if (input.answer === "decline") {
      const changed =
        yield* sql`UPDATE remote_secret_requests SET status='declined' WHERE request_id=${row.request_id} AND status='pending' RETURNING request_id`.pipe(
          Effect.mapError(unavailable),
        );
      if (changed.length === 0 && row.status !== "declined") return yield* denied();
      return { ...result(row), status: "declined" as const };
    }
    if (input.value === undefined || input.value.trim().length === 0) return yield* denied();
    // Durable attempt before filesystem publication. No attempt ever replaces another's bytes.
    if (row.status === "pending") {
      const won =
        yield* sql`UPDATE remote_secret_requests SET status='saving',attempt_id=${input.attemptId} WHERE request_id=${row.request_id} AND status='pending' RETURNING request_id`.pipe(
          Effect.mapError(unavailable),
        );
      if (won.length !== 1) return yield* denied();
    } else if (
      row.attempt_id !== input.attemptId ||
      !["saving", "saved", "reserved", "consumed"].includes(row.status)
    )
      return yield* denied();
    const attempt = { ...row, attempt_id: input.attemptId };
    const bytes = new TextEncoder().encode(input.value);
    const prior = yield* store.get(nameFor(attempt)).pipe(Effect.mapError(unavailable));
    if (Option.isSome(prior)) {
      if (new TextDecoder().decode(prior.value) !== input.value) return yield* denied();
    } else {
      if (row.status !== "pending" && row.status !== "saving") return yield* denied();
      yield* store.create(nameFor(attempt), bytes).pipe(Effect.mapError(unavailable));
    }
    yield* eligible(scope, attempt);
    yield* sql`UPDATE remote_secret_requests SET status='saved' WHERE request_id=${row.request_id} AND status='saving' AND attempt_id=${input.attemptId}`.pipe(
      Effect.mapError(unavailable),
    );
    const current = yield* read(row.request_id);
    if (current === undefined || !["saved", "reserved", "consumed"].includes(current.status)) {
      yield* remove(attempt);
      return yield* denied();
    }
    return result(current);
  }, lock.withPermits(1));
  const reserve: RemoteSecretRequests["Service"]["reserve"] = Effect.fn(
    "RemoteSecretRequests.reserve",
  )(function* (scope, handle, projectId, request) {
    if (handle.environmentId !== here) return yield* denied();
    const row = yield* read(handle.requestId);
    const record = interactiveAuthority(scope.authority);
    if (
      row === undefined ||
      !owned(scope, row) ||
      row.namespace !== requestNamespace(scope) ||
      row.project_id !== projectId ||
      row.family !== "schedule.webhook-signature"
    )
      return yield* denied();
    const currentOrigin =
      record === undefined ? scope.secretOrigin : yield* authority.secretOrigin(record.id);
    if (currentOrigin === undefined) return yield* denied();
    if (canonicalRequest(currentOrigin) !== row.origin_json) return yield* denied();
    yield* eligible(scope, row);
    const identity = canonicalRequest({
      request,
      namespace: row.namespace,
      origin: currentOrigin,
      projectId,
      family: row.family,
    });
    if (row.status === "reserved" && row.consumer_json === identity) return;
    const changed =
      yield* sql`UPDATE remote_secret_requests SET status='reserved',consumer_json=${identity} WHERE request_id=${row.request_id} AND status='saved' AND expires_at>${yield* Clock.currentTimeMillis} RETURNING request_id`.pipe(
        Effect.mapError(unavailable),
      );
    if (changed.length !== 1) return yield* denied();
  }, lock.withPermits(1));
  const take: RemoteSecretRequests["Service"]["take"] = Effect.fn("RemoteSecretRequests.take")(
    function* (handle, request) {
      if (handle.environmentId !== here) return yield* denied();
      const row = yield* read(handle.requestId);
      if (
        row === undefined ||
        row.status !== "reserved" ||
        row.consumer_json === null ||
        row.expires_at <= (yield* Clock.currentTimeMillis)
      )
        return yield* denied();
      // Compare the complete verified operation, not a caller-chosen reservation token.
      const consumer = yield* decodeConsumer(row.consumer_json).pipe(Effect.mapError(unavailable));
      if (canonicalRequest(consumer.request) !== canonicalRequest(request)) return yield* denied();
      yield* requireLink(row);
      const value = yield* store.get(nameFor(row)).pipe(Effect.mapError(unavailable));
      if (Option.isNone(value)) return yield* unavailable();
      const changed =
        yield* sql`UPDATE remote_secret_requests SET status='consumed' WHERE request_id=${row.request_id} AND status='reserved' AND consumer_json=${row.consumer_json} AND expires_at>${yield* Clock.currentTimeMillis} RETURNING request_id`.pipe(
          Effect.mapError(unavailable),
        );
      if (changed.length !== 1) return yield* denied();
      return new TextDecoder().decode(value.value);
    },
  );
  const finalize: RemoteSecretRequests["Service"]["finalize"] = Effect.fn(
    "RemoteSecretRequests.finalize",
  )(function* (handle) {
    if (handle.environmentId !== here) return yield* denied();
    const row = yield* read(handle.requestId);
    if (row !== undefined && ["consumed", "declined", "retired"].includes(row.status))
      yield* remove(row);
  });
  const reconcileConsumer = Effect.fn("RemoteSecretRequests.reconcileConsumer")(function* (
    row: Row,
  ) {
    if (row.consumer_json === null) return false;
    const consumer = yield* decodeConsumer(row.consumer_json).pipe(Effect.mapError(unavailable));
    const confirmed = yield* MutationReceipts.acceptance(consumer.request).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
    );
    if (Option.isNone(confirmed)) return false;
    if (
      confirmed.value.resource.owner !== row.namespace ||
      confirmed.value.resource.projectId !== row.project_id
    )
      return yield* denied();
    yield* sql`UPDATE remote_secret_requests SET status='consumed' WHERE request_id=${row.request_id} AND consumer_json=${row.consumer_json}`.pipe(
      Effect.mapError(unavailable),
    );
    return true;
  });
  const retire: RemoteSecretRequests["Service"]["retire"] = Effect.fn(
    "RemoteSecretRequests.retire",
  )(function* (input, credentialIdentity) {
    const row = yield* read(input.requestId);
    if (
      row === undefined ||
      input.environmentId !== row.environment_id ||
      input.generation !== row.generation ||
      canonicalRequest(input.origin) !== row.origin_json ||
      credentialIdentity !== row.credential_identity
    )
      return yield* denied();
    yield* reconcileConsumer(row);
    // Receipt reconciliation precedes retirement; recovery cannot authorize a missing operation.
    yield* sql`UPDATE remote_secret_requests SET status='retired' WHERE request_id=${row.request_id} AND status NOT IN ('consumed','declined','retired')`.pipe(
      Effect.mapError(unavailable),
    );
    yield* remove(row);
    return { ...input, retired: true as const };
  }, lock.withPermits(1));
  const reconcileBatch = Effect.gen(function* () {
    let cleanupPending = false;
    yield* sql`UPDATE remote_secret_requests SET status='retired' WHERE status NOT IN ('consumed','declined','retired') AND session_id IN (SELECT session_id FROM auth_sessions WHERE revoked_at IS NOT NULL OR round(unixepoch(expires_at,'subsec')*1000)<=${yield* Clock.currentTimeMillis})`.pipe(
      Effect.mapError(unavailable),
    );
    const rows = yield* sql<Row>`SELECT * FROM remote_secret_requests`.pipe(
      Effect.mapError(unavailable),
    );
    for (const row of rows) {
      if (row.consumer_json !== null) yield* reconcileConsumer(row);
      if (row.status === "saving") {
        const value = yield* store.get(nameFor(row)).pipe(Effect.mapError(unavailable));
        if (Option.isSome(value))
          yield* sql`UPDATE remote_secret_requests SET status='saved' WHERE request_id=${row.request_id} AND status='saving' AND attempt_id=${row.attempt_id}`.pipe(
            Effect.mapError(unavailable),
          );
      }
      if (row.expires_at <= (yield* Clock.currentTimeMillis))
        yield* sql`UPDATE remote_secret_requests SET status='retired' WHERE request_id=${row.request_id} AND status NOT IN ('consumed','declined','retired')`.pipe(
          Effect.mapError(unavailable),
        );
      const current = yield* read(row.request_id);
      if (current !== undefined && ["consumed", "declined", "retired"].includes(current.status))
        yield* remove(current).pipe(
          Effect.catch(() => {
            cleanupPending = true;
            return Effect.logWarning("Remote secret protected copy cleanup remains pending.", {
              requestId: current.request_id,
            });
          }),
        );
    }
    if (store.directory !== undefined) {
      const entries = yield* fs.readDirectory(store.directory).pipe(
        Effect.catch(() => {
          cleanupPending = true;
          return Effect.logWarning("Remote secret temporary copy scan remains pending.").pipe(
            Effect.as([] as Array<string>),
          );
        }),
      );
      for (const name of entries) {
        if (!/^secret-remote-rsr_[0-9a-f]{32}-[0-9a-f]{32}\.bin\.[0-9a-f-]+\.tmp$/.test(name))
          continue;
        yield* fs.remove(path.join(store.directory, name), { force: true }).pipe(
          Effect.catch(() => {
            cleanupPending = true;
            return Effect.logWarning("Remote secret temporary copy cleanup remains pending.");
          }),
        );
      }
    }
    return cleanupPending;
  }).pipe(lock.withPermits(1));
  const reconcile = reconcileBatch.pipe(
    Effect.flatMap((pending) => (pending ? unavailable() : Effect.void)),
  );
  // Only cleanup leaves may defer startup; schema and state/authority failures still fail construction.
  let retryCleanup = yield* reconcileBatch;
  if (Option.isSome(linkEvents)) {
    const changes = yield* linkEvents.value.subscribeAutomationChanges;
    yield* forkParked(
      Effect.forever(
        Effect.gen(function* () {
          if (retryCleanup) yield* Effect.sleep("2 seconds");
          else {
            const [next] = yield* sql<{
              deadline: number | null;
            }>`SELECT min(min(r.expires_at,round(unixepoch(a.expires_at,'subsec')*1000))) AS deadline FROM remote_secret_requests r JOIN auth_sessions a ON a.session_id=r.session_id WHERE r.status IN ('pending','saving','saved','reserved')`.pipe(
              Effect.mapError(unavailable),
            );
            if (next?.deadline == null) yield* PubSub.take(changes);
            else
              yield* PubSub.take(changes).pipe(
                Effect.timeoutOrElse({
                  duration: Math.max(0, next.deadline - (yield* Clock.currentTimeMillis)),
                  orElse: () => Effect.void,
                }),
              );
          }
          retryCleanup = yield* reconcileBatch;
        }).pipe(
          Effect.catch(() => {
            retryCleanup = true;
            return Effect.logWarning("Remote secret reconciliation remains pending.");
          }),
        ),
      ),
    );
  }
  return RemoteSecretRequests.of({
    control,
    reserve,
    take,
    finalize,
    retire,
    reconcile,
    receipt: Effect.fn("RemoteSecretRequests.receipt")(function* (scope, query) {
      if (scope.client?.linked !== true || query.handle.environmentId !== here)
        return yield* denied();
      const row = yield* read(query.handle.requestId);
      if (
        row === undefined ||
        row.session_id !== scope.client.sessionId ||
        row.project_id !== query.projectId ||
        !owned(scope, row) ||
        row.consumer_json === null ||
        (query.envelope !== undefined &&
          (query.envelope.environmentId !== row.environment_id ||
            query.envelope.generation !== row.generation ||
            query.envelope.requestOwner?.namespace !== row.namespace ||
            query.envelope.requestOwner.generation !== query.request.generation))
      )
        return yield* denied();
      // No fresh action, source validation, capture or reservation is possible on this route.
      const acceptance = yield* MutationReceipts.acceptance(query.request).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
      );
      if (Option.isNone(acceptance)) return Option.none();
      const { resource, receipt } = acceptance.value;
      const consumer = yield* decodeConsumer(row.consumer_json).pipe(Effect.mapError(unavailable));
      const origin = yield* decodeOrigin(row.origin_json).pipe(Effect.mapError(unavailable));
      if (
        resource.owner !== row.namespace ||
        resource.projectId !== query.projectId ||
        row.status !== "consumed" ||
        origin.generation !== query.request.generation ||
        canonicalRequest(consumer.request) !== canonicalRequest(query.request) ||
        (resource.authorityRecordId !== undefined
          ? resource.authorityRecordId !== `in:${row.session_id}:${query.envelope?.recordId}`
          : resource.linkSessionId !== row.session_id)
      )
        return yield* denied();
      yield* requireLink(row);
      return Option.some(receipt);
    }),
  });
});
export const layer = Layer.effect(RemoteSecretRequests, make);
