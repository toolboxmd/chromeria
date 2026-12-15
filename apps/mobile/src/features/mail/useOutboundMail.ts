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

import { connectionAtomRuntime } from "../../connection/runtime";
import { useAtomCommand } from "../../state/use-atom-command";

const watchMail = createEnvironmentRpcSubscriptionAtomFamily(connectionAtomRuntime, {
  label: "outbound-mail:watch",
  tag: OUTBOUND_MESSAGE_WS_METHODS.watch,
});
const editMail = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "outbound-mail:edit",
  tag: OUTBOUND_MESSAGE_WS_METHODS.edit,
});
const sendMail = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "outbound-mail:send",
  tag: OUTBOUND_MESSAGE_WS_METHODS.send,
});
const chipMail = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "outbound-mail:chip",
  tag: OUTBOUND_MESSAGE_WS_METHODS.chip,
});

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
 * The card's live row and autosaving draft; the timeline item is only the first copy. The draft
 * is never disposed here, so an edit typed just before the row scrolls away still saves.
 */
export function useOutboundMail(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly itemId: TurnItemId;
  readonly initial: OutboundMessage;
}) {
  const { environmentId, threadId, itemId } = props;
  const options = { reportFailure: false, reportDefect: false } as const;
  const edit = useAtomCommand(editMail, options);
  const send = useAtomCommand(sendMail, options);
  const chip = useAtomCommand(chipMail, options);
  const live = useAtomValue(watchMail({ environmentId, input: { threadId, itemId } }));
  const [state, setState] = useState<OutboundMailDraftState | null>(null);
  const [draft] = useState(() =>
    createOutboundMailDraft({
      initial: props.initial,
      onChange: setState,
      transport: {
        edit: async (revision, fields) =>
          mailResult(await edit({ environmentId, input: { threadId, itemId, revision, fields } })),
        send: async (revision, fields) =>
          mailResult(await send({ environmentId, input: { threadId, itemId, revision, fields } })),
        chip: async (revision, value) =>
          mailResult(
            await chip({ environmentId, input: { threadId, itemId, revision, chip: value } }),
          ),
      },
    }),
  );
  const latest = AsyncResult.isSuccess(live) ? live.value : null;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- feeds the watch stream and newer timeline copies into the draft session, which keeps the newest revision
  useEffect(() => {
    draft.receive(props.initial);
    if (latest !== null) draft.receive(latest);
  }, [draft, latest, props.initial]);
  return { draft, state: state ?? draft.state() };
}
