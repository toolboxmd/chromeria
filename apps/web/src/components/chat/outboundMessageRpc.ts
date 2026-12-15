import {
  outboundMailFailure,
  type OutboundMailResult,
  type OutboundMailTransport,
} from "@t3tools/client-runtime/promachos/items";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcSubscriptionAtomFamily,
  runAtomCommand,
  squashAtomCommandFailure,
  type AtomCommandResult,
} from "@t3tools/client-runtime/state/runtime";
import {
  OUTBOUND_MESSAGE_WS_METHODS,
  type EnvironmentId,
  type OutboundMessage,
  type OutboundMessageRef,
} from "@t3tools/contracts";

import { connectionAtomRuntime } from "../../connection/runtime";
import { appAtomRegistry } from "../../rpc/atomRegistry";

/** The live card while it can still change; the timeline snapshot can predate autosaves. */
export const outboundMessageWatch = createEnvironmentRpcSubscriptionAtomFamily(
  connectionAtomRuntime,
  {
    label: "environment-data:outbound-message:watch",
    tag: OUTBOUND_MESSAGE_WS_METHODS.watch,
    idleTtlMs: 0,
  },
);

const commands = {
  edit: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:outbound-message:edit",
    tag: OUTBOUND_MESSAGE_WS_METHODS.edit,
  }),
  send: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:outbound-message:send",
    tag: OUTBOUND_MESSAGE_WS_METHODS.send,
  }),
  chip: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:outbound-message:chip",
    tag: OUTBOUND_MESSAGE_WS_METHODS.chip,
  }),
} as const;

const options = (label: string) => ({ label, reportFailure: false, reportDefect: false });

function settle(result: AtomCommandResult<OutboundMessage, unknown>): OutboundMailResult {
  if (result._tag === "Success") return { ok: true, message: result.value };
  const failure = squashAtomCommandFailure(result);
  return {
    ok: false,
    failure: outboundMailFailure(
      typeof failure === "object" && failure !== null ? failure : { message: String(failure) },
    ),
  };
}

/** The card's RPCs against one environment. */
export function outboundMailTransport(
  environmentId: EnvironmentId,
  ref: OutboundMessageRef,
): OutboundMailTransport {
  return {
    edit: async (revision, fields) =>
      settle(
        await runAtomCommand(
          appAtomRegistry,
          commands.edit,
          { environmentId, input: { ...ref, revision, fields } },
          options(commands.edit.label),
        ),
      ),
    send: async (revision, fields) =>
      settle(
        await runAtomCommand(
          appAtomRegistry,
          commands.send,
          { environmentId, input: { ...ref, revision, fields } },
          options(commands.send.label),
        ),
      ),
    chip: async (revision, chip) =>
      settle(
        await runAtomCommand(
          appAtomRegistry,
          commands.chip,
          { environmentId, input: { ...ref, revision, chip } },
          options(commands.chip.label),
        ),
      ),
  };
}
