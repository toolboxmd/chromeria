import { useAtomValue } from "@effect/atom-react";
import {
  createOutboundMailDraft,
  outboundMailFailure,
  type OutboundMailDraftState,
  type OutboundMailResult,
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
  type ThreadId,
  type TurnItemId,
} from "@t3tools/contracts";
import { AsyncResult } from "effect/reactivity";
import { useEffect, useState } from "react";

import { connectionAtomRuntime } from "../connection/runtime.ts";
import { appAtomRegistry } from "./registry.ts";

const watchMail = createEnvironmentRpcSubscriptionAtomFamily(connectionAtomRuntime, {
  label: "nitro:outbound-mail:watch",
  tag: OUTBOUND_MESSAGE_WS_METHODS.watch,
});
const editMail = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "nitro:outbound-mail:edit",
  tag: OUTBOUND_MESSAGE_WS_METHODS.edit,
});
const sendMail = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "nitro:outbound-mail:send",
  tag: OUTBOUND_MESSAGE_WS_METHODS.send,
});
const chipMail = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "nitro:outbound-mail:chip",
  tag: OUTBOUND_MESSAGE_WS_METHODS.chip,
});
const quiet = { reportFailure: false, reportDefect: false } as const;

function mailResult(result: AtomCommandResult<OutboundMessage, unknown>): OutboundMailResult {
  if (result._tag === "Success") return { ok: true, message: result.value };
  const error = squashAtomCommandFailure(result);
  return {
    ok: false,
    failure: outboundMailFailure(
      typeof error === "object" && error !== null ? (error as { message?: string }) : {},
    ),
  };
}

/**
 * apps/mobile's useOutboundMail: the card's live row and autosaving draft. The draft is never
 * disposed, so an edit typed just before the row scrolls away still saves.
 */
export function useOutboundMail(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly itemId: TurnItemId;
  readonly initial: OutboundMessage;
}) {
  const { environmentId, threadId, itemId } = props;
  const live = useAtomValue(watchMail({ environmentId, input: { threadId, itemId } }));
  const [state, setState] = useState<OutboundMailDraftState | null>(null);
  const [draft] = useState(() =>
    createOutboundMailDraft({
      initial: props.initial,
      onChange: setState,
      transport: {
        edit: async (revision, fields) =>
          mailResult(
            await runAtomCommand(
              appAtomRegistry,
              editMail,
              { environmentId, input: { threadId, itemId, revision, fields } },
              quiet,
            ),
          ),
        send: async (revision, fields) =>
          mailResult(
            await runAtomCommand(
              appAtomRegistry,
              sendMail,
              { environmentId, input: { threadId, itemId, revision, fields } },
              quiet,
            ),
          ),
        chip: async (revision, chip) =>
          mailResult(
            await runAtomCommand(
              appAtomRegistry,
              chipMail,
              { environmentId, input: { threadId, itemId, revision, chip } },
              quiet,
            ),
          ),
      },
    }),
  );
  const latest = AsyncResult.isSuccess(live) ? live.value : null;
  useEffect(() => {
    draft.receive(props.initial);
    if (latest !== null) draft.receive(latest);
  }, [draft, latest, props.initial]);
  return { draft, state: state ?? draft.state() };
}
