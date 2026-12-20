import type { RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isPromachosThread,
  type OrchestrationV2RequestAnsweredBy,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import { PeerAuthority } from "../peer/PeerAuthority.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";

import { clientModeCeiling, intersectModes } from "../mcp/McpInvocationContext.ts";
import { readThread, unavailable, type Caller } from "../mcp/threadAccess.ts";

// Only native subagent edges connect a local descendant to the returned remote job.
export const pendingRoot = Effect.fn("childThreads.pendingRoot")(function* (
  threads: Caller["threads"],
  targetId: ThreadId,
  callerId?: ThreadId,
) {
  const seen = new Set<ThreadId>();
  let id = targetId;
  while (!seen.has(id) && seen.size < 256) {
    seen.add(id);
    const shell = yield* threads.getThreadShell(id);
    if (shell === null || shell.deletedAt !== null || shell.archivedAt !== null) return;
    if (
      shell.id === callerId ||
      shell.lineage.relationshipToParent !== "subagent" ||
      shell.lineage.parentThreadId === null
    )
      return shell;
    id = shell.lineage.parentThreadId;
  }
}, Effect.mapError(unavailable));

export const isCallerAncestor = Effect.fn("childThreads.isCallerAncestor")(function* (
  context: Caller,
  targetId: ThreadId,
) {
  const client = context.scope.client;
  const sender = client?.linked ? client.senderThread : undefined;
  const local = sender === undefined ? context.caller?.id : undefined;
  if (local === targetId) return false;
  const root = yield* pendingRoot(context.threads, targetId, local);
  if (root === undefined) return false;
  if (root.id === local) return true;
  const parent = root.delegatedFrom;
  if (client?.linked) {
    if (
      sender !== undefined &&
      root.linkOrigin?.sessionId === client.sessionId &&
      parent?.environmentId === sender.environmentId &&
      parent.threadId === sender.threadId
    )
      return true;
    // v1 clients omitted the sender, or named an ancestor above the delegating thread.
    if (context.scope.authority === undefined) return false;
    const authority = yield* Effect.serviceOption(PeerAuthority);
    return (
      Option.isSome(authority) &&
      (yield* authority.value.pendingActor(context.scope, targetId)) !== undefined
    );
  }
  if (local === undefined || parent === undefined) return false;
  const { subagents } = yield* context.threads
    .getThreadRecords(local, ["subagents"], { delegationEdgesOnly: true })
    .pipe(Effect.mapError(unavailable));
  return subagents.some(
    (t) =>
      t.remoteChild?.environmentId === parent.environmentId &&
      t.remoteChild.threadId === parent.threadId,
  );
});

/**
 * An ancestor with running work, or with any activity this recently, keeps
 * first say over its descendants' requests; after that the Promachos may
 * answer them for the user (toolboxmd/chromeria#532).
 */
const ANCESTOR_STALE_AFTER = Duration.minutes(30);

type Target = Pick<OrchestrationV2ThreadShell, "lineage" | "delegatedFrom">;

const ancestorHasFirstSay = Effect.fn("childThreads.ancestorHasFirstSay")(function* (
  context: Caller,
  target: Target,
) {
  // A parent in another environment answers through its own link (toolboxmd/chromeria#369).
  if (target.delegatedFrom !== undefined) return true;
  const staleBefore =
    DateTime.toEpochMillis(yield* DateTime.now) - Duration.toMillis(ANCESTOR_STALE_AFTER);
  const seen = new Set<ThreadId>();
  let lineage = target.lineage;
  while (lineage.relationshipToParent === "subagent" && lineage.parentThreadId !== null) {
    if (seen.has(lineage.parentThreadId)) return false;
    seen.add(lineage.parentThreadId);
    const parent = yield* context.threads
      .getThreadShell(lineage.parentThreadId)
      .pipe(Effect.mapError(unavailable));
    if (parent === null) return false;
    // A deleted parent has no say, but an active ancestor above it still does.
    if (
      parent.deletedAt === null &&
      (parent.delegatedFrom !== undefined ||
        parent.activeRunId !== null ||
        DateTime.toEpochMillis(parent.updatedAt) > staleBefore)
    )
      return true;
    lineage = parent.lineage;
  }
  return false;
});

/** A linked environment's Promachos, when the link may act as the user here. */
const linkedPromachos = (context: Caller): OrchestrationV2RequestAnsweredBy | undefined => {
  const client = context.scope.client;
  if (context.caller !== undefined || client?.linked !== true) return undefined;
  if (client.promachosThreadId === undefined) return undefined;
  // This environment cannot see the peer's threads, so it trusts the link's claim. Only a
  // full-access link may make it: that link may already change this environment's settings
  // and scheduled tasks (`assertNotLinked`), which is more than answering a question.
  const ceiling = intersectModes(
    clientModeCeiling(client),
    context.scope.authority?.ceiling ?? context.scope.legacyPeerCeiling,
  );
  if (ceiling.runtimeMode !== "full-access" || ceiling.interactionMode !== "default")
    return undefined;
  return { kind: "promachos", threadId: client.promachosThreadId, via: client.label };
};

/**
 * Who answers when the caller responds to `target`'s request: the thread
 * itself or a client outside any thread (questions only), an ancestor, or
 * the Promachos for the user once no ancestor has first say. Undefined
 * means the caller may not answer.
 */
export type RequestAnswerer =
  | { readonly kind: "own" }
  | { readonly kind: "ancestor" }
  | { readonly kind: "promachos"; readonly answeredBy: OrchestrationV2RequestAnsweredBy };

export const requestAnswerer = Effect.fn("childThreads.requestAnswerer")(function* (
  context: Caller,
  target: Target & { readonly id: ThreadId },
) {
  const caller = context.caller;
  if (caller !== undefined && caller.id === target.id) return { kind: "own" } as const;
  if (yield* isCallerAncestor(context, target.id)) return { kind: "ancestor" } as const;
  const promachos: OrchestrationV2RequestAnsweredBy | undefined =
    caller !== undefined && isPromachosThread(caller)
      ? { kind: "promachos", threadId: caller.id }
      : linkedPromachos(context);
  if (promachos !== undefined && !(yield* ancestorHasFirstSay(context, target)))
    return { kind: "promachos", answeredBy: promachos } as const;
  return caller === undefined ? ({ kind: "own" } as const) : undefined;
});

export const readPendingRequest = Effect.fn("childThreads.readPendingRequest")(function* (
  input: {
    threadId?: ThreadId | undefined;
    requestId: RuntimeRequestId;
  },
  includeResolved = false,
) {
  // Caller/target resolution and legacy transcript preparation may do work outside
  // the native store. Never use that earlier content with a later event revision.
  const initial = yield* readThread(input.threadId, ["runtimeRequests", "turnItems"]);
  const sql = yield* Effect.serviceOption(SqlClient.SqlClient);
  const store = yield* Effect.serviceOption(ProjectionStoreV2);
  if (Option.isSome(sql) && Option.isNone(store)) return yield* unavailable();
  const snapshot =
    Option.isNone(sql) || Option.isNone(store)
      ? { projection: initial.projection }
      : yield* sql.value
          .withTransaction(
            Effect.gen(function* () {
              const projection = yield* store.value.getThreadRecords(
                initial.projection.thread.id,
                ["runtimeRequests", "turnItems"],
                { turnItemTypes: ["user_input_request", "approval_request"] },
              );
              const rows = yield* sql.value<{
                revision: number;
              }>`SELECT COALESCE(MAX(sequence),0) AS revision FROM orchestration_events WHERE stream_id=${projection.thread.id} AND ((event_type='runtime-request.updated' AND json_extract(payload_json,'$.id')=${input.requestId}) OR (event_type='turn-item.updated' AND json_extract(payload_json,'$.requestId')=${input.requestId}))`;
              const row = rows[0];
              if (row === undefined) return yield* unavailable();
              return { projection, revision: row.revision };
            }),
          )
          .pipe(Effect.mapError(unavailable));
  const context = { ...initial, projection: snapshot.projection };
  const request = context.projection.runtimeRequests.find(
    (request) =>
      request.id === input.requestId && (includeResolved || request.status === "pending"),
  );
  const item = context.projection.turnItems.find(
    (item) =>
      (item.type === "user_input_request" || item.type === "approval_request") &&
      item.requestId === input.requestId,
  );
  if (
    request === undefined ||
    item === undefined ||
    (item.type !== "user_input_request" && item.type !== "approval_request")
  ) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "The pending approval or user-input request was not found.",
    });
  }
  const answerer = yield* requestAnswerer(context, context.projection.thread);
  if (item.type === "approval_request" && (answerer === undefined || answerer.kind === "own")) {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message:
        "Only an ancestor thread, or the Promachos once no ancestor is active, may answer a descendant approval.",
    });
  }
  return {
    ...context,
    request,
    item,
    answerer,
    ...("revision" in snapshot ? { revision: snapshot.revision } : {}),
  };
});

// Resolve only real native subagent edges below this root. No foreign local shell.
export const pendingSubtree = Effect.fn("PendingRequestService.subtree")(function* (
  threads: Caller["threads"],
  root: ThreadId,
) {
  const queue = [root];
  const seen = new Set<ThreadId>();
  const tasks: Array<import("@t3tools/contracts/orchestrationV2").OrchestrationV2Subagent> = [];
  for (const id of queue) {
    if (seen.has(id)) continue;
    if (seen.size >= 256) return yield* unavailable();
    seen.add(id);
    const records = yield* threads
      .getThreadRecords(id, ["subagents"], { delegationEdgesOnly: true })
      .pipe(Effect.mapError(unavailable));
    if (records.thread.deletedAt !== null || records.thread.archivedAt !== null) continue;
    for (const task of records.subagents) {
      if (
        task.origin !== "app_owned" ||
        task.completionDelivery?.state === "disposed" ||
        ["cancelled", "interrupted"].includes(task.status)
      )
        continue;
      if (task.childThreadId !== null) {
        const child = yield* threads
          .getThreadShell(task.childThreadId)
          .pipe(Effect.mapError(unavailable));
        if (
          child?.lineage.relationshipToParent === "subagent" &&
          child.lineage.parentThreadId === id
        )
          queue.push(task.childThreadId);
      } else if (task.remoteChild?.threadId !== undefined) tasks.push(task);
    }
  }
  return { seen, tasks };
});
