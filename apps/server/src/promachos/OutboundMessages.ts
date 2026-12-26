import { CommandId, MessageId, TurnItemId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OutboundMessageAttribution } from "@t3tools/contracts/composerContext";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  OutboundMessage,
  OutboundMessageError,
  type OutboundMailEnvelope,
  type OutboundMessageRef,
  type OutboundMessageAction,
  type OutboundMessageChip,
  type OutboundMessageEdit,
} from "@t3tools/contracts/outboundMessage";
import type { IdAllocatorV2Allocate } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { ForkCommitGuardRejected, type ForkCommitPlan } from "../childThreads/ForkCommitPlan.ts";
import { ForkDispatchPlans } from "../fork/ForkDispatchPlans.ts";
import type { EventSinkV2Shape } from "../orchestration-v2/EventSink.ts";
import type { ProjectionStoreV2Shape } from "../orchestration-v2/ProjectionStore.ts";
import type { ThreadManagementServiceShape } from "../orchestration-v2/ThreadManagementService.ts";

export const ensureOutboundMessages = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE IF NOT EXISTS outbound_messages (
    thread_id TEXT NOT NULL, item_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, message TEXT NOT NULL
  )`;
  yield* sql`CREATE INDEX IF NOT EXISTS outbound_messages_sending ON outbound_messages(item_id)
    WHERE json_extract(message,'$.status') = 'sending'`;
});

type Item = Extract<OrchestrationV2TurnItem, { type: "outbound_message" }>;
type Send = ThreadManagementServiceShape["sendToThread"];
const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(OutboundMessage));
const encode = Schema.encodeEffect(Schema.fromJsonString(OutboundMessage));
const conflict = () =>
  new OutboundMessageError({
    code: "conflict",
    message: "This draft has changed. Review the current version.",
  });
const invalid = (message: string) => new OutboundMessageError({ code: "invalid", message });
const isMailError = Schema.is(OutboundMessageError);
const isRejected = Schema.is(ForkCommitGuardRejected);
const unavailable = (cause: unknown) =>
  isMailError(cause)
    ? cause
    : isRejected(cause) && cause.kind === "state_conflict"
      ? conflict()
      : new OutboundMessageError({
          code: "unavailable",
          message: "Could not update the mail card.",
        });
const editable = (message: OutboundMessage) =>
  message.status === "draft" || message.status === "failed";
const refOf = (item: Item) => ({ threadId: item.threadId, itemId: item.id });
const draft = (message: OutboundMessage) => ({
  channel: message.channel,
  revision: message.revision + 1,
  envelope: message.envelope,
  chips: message.chips,
  status: "draft" as const,
});

export const makeOutboundMessages = Effect.fn("OutboundMessages.make")(function* (
  sql: SqlClient.SqlClient,
  store: ProjectionStoreV2Shape,
  sink: EventSinkV2Shape,
  ids: IdAllocatorV2Allocate,
) {
  const updates = yield* PubSub.unbounded<OutboundMessageRef>();
  const load = Effect.fn("OutboundMessages.load")(function* (ref: OutboundMessageRef) {
    const [row] = yield* sql<{
      message: string;
    }>`SELECT message FROM outbound_messages WHERE thread_id=${ref.threadId} AND item_id=${ref.itemId}`;
    if (!row)
      return yield* new OutboundMessageError({
        code: "not_found",
        message: "Mail card not found.",
      });
    return yield* decode(row.message);
  }, Effect.mapError(unavailable));
  const read = Effect.fn("OutboundMessages.read")(function* (input: OutboundMessageAction) {
    const item = yield* store.getTurnItem(input);
    if (item?.type !== "outbound_message") return yield* invalid("Unknown mail card.");
    const message = yield* load(input);
    if (message.revision !== input.revision) return yield* conflict();
    return { ...item, outboundMessage: message };
  }, Effect.mapError(unavailable));
  const watch = (ref: OutboundMessageRef) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const subscription = yield* PubSub.subscribe(updates);
        return Stream.make(ref).pipe(
          Stream.concat(Stream.fromSubscription(subscription)),
          Stream.filter((next) => next.itemId === ref.itemId && next.threadId === ref.threadId),
          Stream.mapEffect(load),
          Stream.changesWith((a, b) => a.revision === b.revision),
        );
      }),
    );
  const write = Effect.fn("OutboundMessages.write")(function* (item: Item) {
    const { threadId, id, outboundMessage: message } = item;
    const json = yield* encode(message);
    const rows =
      message.revision === 0
        ? yield* sql`INSERT INTO outbound_messages(thread_id,item_id,revision,message) VALUES(${threadId},${id},0,${json}) ON CONFLICT DO NOTHING RETURNING item_id`
        : yield* sql`UPDATE outbound_messages SET revision=${message.revision},message=${json}
      WHERE item_id=${id} AND thread_id=${threadId} AND revision=${message.revision - 1} RETURNING item_id`;
    if (rows.length !== 1) return yield* conflict();
  });
  const notify = (item: Item) => PubSub.publish(updates, refOf(item));
  const commit = Effect.fn("OutboundMessages.commit")(function* (
    commandId: CommandId,
    item: Item,
    previous?: Item,
    wake?: { send: Send; text: string; notice: OutboundMessageAttribution },
  ) {
    const { threadId } = item;
    const now = yield* DateTime.now;
    const items = previous ? [previous, item] : [item];
    const events = yield* Effect.forEach(items, (entry) =>
      Effect.gen(function* () {
        return {
          id: yield* ids.event({ threadId, commandId }),
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: { ...entry, updatedAt: now },
        } satisfies OrchestrationV2DomainEvent;
      }),
    );
    const plan: ForkCommitPlan = {
      guards: [],
      mutations: items.map((entry) =>
        write(entry).pipe(
          Effect.mapError(
            (cause) =>
              new ForkCommitGuardRejected({
                threadId,
                kind: isMailError(cause) ? "state_conflict" : "storage_failure",
                cause,
              }),
          ),
        ),
      ),
    };
    if (wake) {
      const shell = yield* store.getThreadShell(threadId);
      if (!shell || shell.archivedAt !== null)
        return yield* invalid("Open the thread before sending.");
      yield* wake
        .send({
          commandId,
          threadId,
          messageId: MessageId.make(commandId),
          projectId: shell.projectId,
          mode: "auto",
          text: wake.text,
          attachments: [],
          createdBy: "system",
          outboundMessage: wake.notice,
          creationSource: "server",
        })
        .pipe(
          Effect.provideService(ForkDispatchPlans, [{ ...plan, events, commandId }]),
          Effect.catch((cause) =>
            load(refOf(item)).pipe(
              Effect.flatMap((current) =>
                Effect.fail(
                  current.revision >= item.outboundMessage.revision
                    ? conflict()
                    : unavailable(cause),
                ),
              ),
            ),
          ),
        );
    } else {
      const result = yield* sink.commitCommand({
        threadId,
        commandId,
        commandType: "outbound_message",
        acceptedAt: now,
        events,
        effects: [],
        forkPlans: [plan],
      });
      if (!result.committed) return yield* conflict();
    }
    yield* Effect.forEach(items, notify, { discard: true });
    return yield* load(refOf(item));
  }, Effect.mapError(unavailable));

  const record = Effect.fn("OutboundMessages.record")(function* (input: {
    threadId: ThreadId;
    commandId: CommandId;
    envelope: OutboundMailEnvelope;
    chips: readonly string[];
    replaces?: OutboundMessageAction | undefined;
  }) {
    const { threadId, commandId } = input;
    const id = TurnItemId.make(`mail:${commandId}`);
    const old = input.replaces ? yield* read(input.replaces) : undefined;
    if (old && (old.threadId !== threadId || !editable(old.outboundMessage)))
      return yield* conflict();
    const now = yield* DateTime.now;
    const shell = yield* store.getThreadShell(threadId);
    if (!shell) return yield* invalid("Unknown thread.");
    const item: Item = {
      id,
      threadId,
      runId: shell.activeRunId ?? shell.latestRunId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "completed",
      title: "Mail",
      startedAt: now,
      completedAt: now,
      updatedAt: now,
      type: "outbound_message",
      outboundMessage: {
        channel: "mail",
        revision: 0,
        status: "draft",
        envelope: input.envelope,
        chips: input.chips,
      },
    };
    yield* commit(
      commandId,
      item,
      old
        ? {
            ...old,
            outboundMessage: { ...draft(old.outboundMessage), status: "replaced", replacedBy: id },
          }
        : undefined,
    );
    return { itemId: id, revision: 0 };
  }, Effect.mapError(unavailable));
  const edited = Effect.fn("OutboundMessages.edited")(function* (input: OutboundMessageEdit) {
    const item = yield* read(input);
    if (!editable(item.outboundMessage)) return yield* conflict();
    const { attachmentIds, ...fields } = input.fields;
    const attachments = item.outboundMessage.envelope.attachments.filter((file) =>
      attachmentIds.includes(file.id),
    );
    if (
      attachments.length !== attachmentIds.length ||
      attachments.some((file, i) => file.id !== attachmentIds[i])
    )
      return yield* invalid("Only existing attachments can be retained.");
    return {
      ...item,
      outboundMessage: {
        ...draft(item.outboundMessage),
        envelope: { ...item.outboundMessage.envelope, ...fields, attachments },
      },
    };
  });
  const edit = Effect.fn("OutboundMessages.edit")(function* (input: OutboundMessageEdit) {
    const item = yield* edited(input);
    yield* write(item);
    yield* notify(item);
    return item.outboundMessage;
  }, Effect.mapError(unavailable));
  const actionId = (input: OutboundMessageAction, kind: string) =>
    CommandId.make(`${input.itemId}:${input.revision}:${kind}`);
  const send = Effect.fn("OutboundMessages.send")(function* (
    input: OutboundMessageEdit,
    dispatch: Send,
  ) {
    const item = yield* edited(input);
    if (!item.outboundMessage.envelope.to.trim()) return yield* invalid("Enter a recipient.");
    return yield* commit(
      actionId(input, "send"),
      { ...item, outboundMessage: { ...item.outboundMessage, status: "sending", claimed: false } },
      undefined,
      {
        send: dispatch,
        notice: { itemId: item.id, action: "send" },
        text: `The user pressed Send on mail ${item.id} revision ${item.outboundMessage.revision}. Claim it once with t3_outbound_message_claim. Send the returned headers, bodyFile and attachmentPaths with your mail tool without changing them. Then report the outcome once with t3_outbound_message_result, using the revision the claim returned. If the outcome is unknown, report failed and never resend.`,
      },
    );
  });
  const chip = Effect.fn("OutboundMessages.chip")(function* (
    input: OutboundMessageChip,
    dispatch: Send,
  ) {
    const item = yield* read(input);
    if (!editable(item.outboundMessage) || !item.outboundMessage.chips.includes(input.chip))
      return yield* conflict();
    const message = draft(item.outboundMessage);
    return yield* commit(
      actionId(input, "chip"),
      { ...item, outboundMessage: message },
      undefined,
      {
        send: dispatch,
        notice: { itemId: item.id, action: "chip", chip: input.chip },
        text: `The user chose the suggestion "${input.chip}" for mail ${item.id} revision ${message.revision}. Read the latest fields with t3_outbound_message_read, then record a new draft with t3_outbound_message and replaces. Do not send.`,
      },
    );
  });
  const discard = Effect.fn("OutboundMessages.discard")(function* (input: OutboundMessageAction) {
    const item = yield* read(input);
    if (!editable(item.outboundMessage)) return yield* conflict();
    return yield* commit(actionId(input, "discard"), {
      ...item,
      outboundMessage: { ...draft(item.outboundMessage), status: "discarded" },
    });
  });
  const claim = Effect.fn("OutboundMessages.claim")(function* (input: OutboundMessageAction) {
    const item = yield* read(input);
    if (item.outboundMessage.status !== "sending" || item.outboundMessage.claimed)
      return yield* conflict();
    return yield* commit(actionId(input, "claim"), {
      ...item,
      outboundMessage: { ...draft(item.outboundMessage), status: "sending", claimed: true },
    });
  });
  const report = Effect.fn("OutboundMessages.report")(function* (
    input: OutboundMessageAction,
    result: { status: "sent"; messageId: string } | { status: "failed"; error: string },
  ) {
    const item = yield* read(input);
    if (item.outboundMessage.status !== "sending" || !item.outboundMessage.claimed)
      return yield* conflict();
    return yield* commit(actionId(input, "result"), {
      ...item,
      outboundMessage: { ...draft(item.outboundMessage), ...result },
    });
  });
  const recover = Effect.fn("OutboundMessages.recover")(function* <R>(
    cleanup: (ref: OutboundMessageAction) => Effect.Effect<void, never, R>,
  ) {
    const rows = yield* sql<{
      thread_id: string;
      item_id: string;
      revision: number;
    }>`SELECT thread_id,item_id,revision FROM outbound_messages WHERE json_extract(message,'$.status') = 'sending'`;
    for (const row of rows) {
      const ref = {
        threadId: ThreadId.make(row.thread_id),
        itemId: TurnItemId.make(row.item_id),
        revision: row.revision,
      };
      yield* Effect.gen(function* () {
        const item = yield* read(ref);
        const message = item.outboundMessage;
        if (message.status !== "sending") return;
        yield* commit(actionId(ref, "result"), {
          ...item,
          outboundMessage: {
            ...draft(message),
            status: "failed",
            error: message.claimed
              ? "Delivery unknown after restart. Check sent mail before sending again."
              : "The server restarted before the agent claimed this mail. Review it and send again.",
          },
        });
        if (message.claimed) yield* cleanup(ref);
      }).pipe(
        Effect.catch(() =>
          Effect.logWarning("Could not recover a pending mail delivery.", { itemId: ref.itemId }),
        ),
      );
    }
  }, Effect.mapError(unavailable));
  return { watch, record, edit, send, discard, chip, claim, report, load, recover };
});
export type OutboundMessages = Effect.Success<ReturnType<typeof makeOutboundMessages>>;
