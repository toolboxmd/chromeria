import { interactiveAuthority } from "../peer/PeerAuthorityRecord.ts";
import * as PeerAuthority from "../peer/PeerAuthority.ts";
import * as Option from "effect/Option";
import { ThreadId, ScheduledTaskId } from "@t3tools/contracts/baseSchemas";
import {
  linkOriginIsFenced,
  type OrchestrationV2LinkOrigin,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

import { clientModeCeiling, intersectModes } from "./McpInvocationContext.ts";
import { assertFullAccess, type Caller } from "./threadAccess.ts";

/**
 * Legacy work carries one linkOrigin. Modern work additionally persists every
 * contributing authority, whose resource predicates PeerAuthority checks together.
 * Creation labels cannot stand in for that proof. Ordinary reads stay unfenced.
 */

/** Descriptive creation provenance. Never use this single origin as modern authorization. */
export const callerLinkOrigin = (
  caller: Pick<Caller, "scope"> & {
    readonly caller: Pick<OrchestrationV2ThreadShell, "linkOrigin"> | undefined;
  },
): OrchestrationV2LinkOrigin | undefined => {
  const record = caller.scope.authority;
  const client = caller.scope.client;
  const inherited = caller.caller?.linkOrigin;
  const accessFor = (id: string) => {
    // An unstamped legacy access is itself a fence, even in a full-access runtime.
    if (inherited?.sessionId === id && linkOriginIsFenced(inherited)) return inherited.access;
    const access =
      client?.linked === true && client.sessionId === id
        ? client.access
        : inherited?.sessionId === id
          ? inherited.access
          : record?.ceiling.runtimeMode;
    return (record?.ceiling.resourceScope === "created-work" ||
      record?.ceiling.onward === false ||
      caller.scope.peer?.restricted) &&
      access === "full-access"
      ? undefined
      : access;
  };
  const resourceSessionId =
    record !== undefined && "resourceSessionId" in record ? record.resourceSessionId : undefined;
  if (resourceSessionId !== undefined)
    return {
      sessionId: resourceSessionId,
      access: accessFor(resourceSessionId),
      label: caller.caller?.linkOrigin?.label ?? "linked environment",
    };
  const wire = interactiveAuthority(record);
  if (wire?.sessionId != null)
    return {
      sessionId: wire.sessionId,
      label: wire.peer.environmentId,
      access: accessFor(wire.sessionId),
      requestGeneration: wire.envelope.requestOwner?.generation ?? wire.peer.generation,
    };
  // A thread its user here adopted acts as this environment's own.
  const threadOrigin =
    caller.caller?.linkOrigin?.adopted === true ? undefined : caller.caller?.linkOrigin;
  return (
    (threadOrigin && { ...threadOrigin, access: accessFor(threadOrigin.sessionId) }) ??
    (caller.scope.client?.linked === true
      ? {
          sessionId: caller.scope.client.sessionId,
          label: caller.scope.client.label,
          access: accessFor(caller.scope.client.sessionId),
          ...(caller.scope.peer === undefined
            ? {}
            : {
                requestGeneration:
                  caller.scope.requestOwner?.generation ?? caller.scope.peer.generation,
              }),
        }
      : undefined)
  );
};

/** The link that fences a caller, if any: one paired below full access. Descriptive only. */
export const fencingLinkOrigin = (
  caller: Pick<Caller, "scope"> & {
    readonly caller: Pick<OrchestrationV2ThreadShell, "linkOrigin"> | undefined;
  },
) => {
  const origin = callerLinkOrigin(caller);
  return origin !== undefined && linkOriginIsFenced(origin) ? origin : undefined;
};

/** Apply the link's resource scope to destination thread mutations. */
export const assertSameLink = Effect.fn("linkOrigin.assertSameLink")(function* <
  T extends Pick<OrchestrationV2ThreadShell, "linkOrigin">,
>(
  caller: Pick<Caller, "scope"> & {
    readonly caller: Pick<OrchestrationV2ThreadShell, "linkOrigin"> | undefined;
  },
  target: T,
) {
  const owner = yield* Effect.serviceOption(PeerAuthority.PeerAuthority);
  if (Option.isSome(owner)) {
    if (!("id" in target) || typeof target.id !== "string")
      return yield* new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "A canonical destination identity is required.",
      });
    yield* owner.value.checkTarget(
      caller.scope,
      "schedule" in target
        ? { type: "schedule", taskId: ScheduledTaskId.make(target.id) }
        : { type: "thread", threadId: ThreadId.make(target.id) },
    );
    return;
  }
  const origin = callerLinkOrigin(caller);
  if (
    origin === undefined ||
    !linkOriginIsFenced(origin) ||
    target.linkOrigin?.sessionId === origin.sessionId
  )
    return;
  return yield* new OrchestratorMcpFailure({
    code: "capability_denied",
    message: "The destination is outside the caller's verified resource scope.",
  });
});

/** Direct peer calls may use the full access granted by the user.
 * Descendants retain their origin fence; narrowed/plan calls never qualify.
 */
const directFullAccessPeer = (caller: Pick<Caller, "scope"> & { readonly caller: unknown }) => {
  const ceiling = intersectModes(
    clientModeCeiling(caller.scope.client),
    caller.scope.authority?.ceiling,
  );
  return (
    caller.caller === undefined &&
    caller.scope.client?.linked === true &&
    (caller.scope.authority === undefined ||
      interactiveAuthority(caller.scope.authority)?.envelope.descendant === false) &&
    ceiling.runtimeMode === "full-access" &&
    ceiling.interactionMode === "default"
  );
};

/** A plain delivery starts or queues a turn. Steer, restart, and a cleared session do not. */
const plainInboundDelivery = (params: unknown) => {
  if (typeof params !== "object" || params === null) return false;
  const delivery = params as { readonly mode?: unknown; readonly freshContext?: unknown };
  const mode = delivery.mode;
  if (mode !== undefined && mode !== "auto" && mode !== "queue") return false;
  return delivery.freshContext !== true;
};

/**
 * A bare full-access link may deliver text into a local thread.
 * No local thread and no authority envelope. Steer, restart, and freshContext stay fenced.
 * A foreign link origin still fails.
 */
export const allowsDirectInboundSend = (
  toolName: string | undefined,
  params: unknown,
  caller: Pick<Caller, "scope"> & { readonly caller: unknown },
  target: Pick<OrchestrationV2ThreadShell, "linkOrigin">,
) => {
  if (toolName !== "t3_thread_send" || !plainInboundDelivery(params)) return false;
  if (caller.scope.thread !== undefined || caller.scope.authority !== undefined) return false;
  if (!directFullAccessPeer(caller)) return false;
  const origin = target.linkOrigin;
  return origin === undefined || origin.sessionId === caller.scope.client?.sessionId;
};

/** Preserve legacy direct access and explicitly granted descendant environment operations. */
export const assertNotLinked = (
  caller: Pick<Caller, "scope" | "caller" | "limits">,
  what: string,
) => {
  const modes = intersectModes(
    caller.limits,
    caller.scope.authority?.ceiling ?? caller.scope.legacyPeerCeiling,
  );
  const origin = callerLinkOrigin(caller);
  return Effect.gen(function* () {
    const owner = yield* Effect.serviceOption(PeerAuthority.PeerAuthority);
    if (Option.isSome(owner)) {
      yield* owner.value.checkTarget(caller.scope, { type: "environment" });
      if (
        origin === undefined ||
        directFullAccessPeer(caller) ||
        (modes.runtimeMode === "full-access" && modes.interactionMode === "default")
      )
        return;
    } else if (
      caller.scope.authority === undefined &&
      (origin === undefined || !linkOriginIsFenced(origin))
    )
      return;
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: `The caller's current authority${origin === undefined ? "" : ` (${origin.label})`} cannot ${what}.`,
    });
  });
};

const outsideLinkMessage = (origin: OrchestrationV2LinkOrigin, message: string) =>
  `This work was started from ${origin.label} through a linked environment, so ${message} A link paired with full access is not limited this way.`;

/** A fenced caller is held below full access by its link, not its thread, so the refusal names the link. */
export const assertFullAccessNamingLink = (caller: Caller, message: string, what: string) => {
  const origin = fencingLinkOrigin(caller);
  return assertFullAccess(
    caller,
    origin === undefined
      ? message
      : outsideLinkMessage(
          origin,
          `it has that link's ${origin.access === undefined ? "" : `${origin.access} `}access, which is below the full access needed to ${what}.`,
        ),
  );
};
