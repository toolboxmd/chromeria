import { CommandId, TurnItemId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { InboundMailEnvelope } from "@t3tools/contracts/inboundMessage";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { IdAllocatorV2Allocate } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type { EventSinkV2Shape } from "../orchestration-v2/EventSink.ts";
import type { ProjectionStoreV2Shape } from "../orchestration-v2/ProjectionStore.ts";

const MONTHS: Record<string, number> = {
  Jan: 1,
  Feb: 2,
  Mar: 3,
  Apr: 4,
  May: 5,
  Jun: 6,
  Jul: 7,
  Aug: 8,
  Sep: 9,
  Oct: 10,
  Nov: 11,
  Dec: 12,
};
const ISO_RECEIVED_AT =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2}|[+-]\d{4})$/;
const RFC_RECEIVED_AT =
  /^(?:(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun),\s+)?(\d{1,2})\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(\d{4})\s+(\d{2}):(\d{2})(?::(\d{2}))?\s+(GMT|UT|UTC|Z|[+-]\d{4})(?:\s+\([A-Za-z]{1,5}\))?$/;

const invalidReceivedAt = () =>
  Effect.fail(
    new OrchestratorMcpFailure({
      code: "invalid_request",
      message:
        "receivedAt must be an ISO-8601 timestamp with a timezone or an RFC-2822 date with a timezone.",
    }),
  );

function calendarValid(
  year: number,
  month: number,
  day: number,
  hour: number,
  minute: number,
  second: number,
) {
  if (month < 1 || month > 12 || day < 1 || hour > 23 || minute > 59 || second > 59) return false;
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const days = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  return day <= days[month - 1]!;
}

function timezoneOffsetValid(tz: string): boolean {
  if (["Z", "GMT", "UT", "UTC"].includes(tz)) return true;
  const offset = /^[+-](\d{2}):?(\d{2})$/.exec(tz);
  return offset !== null && Number(offset[1]) <= 23 && Number(offset[2]) <= 59;
}

/** Blank input is absent. Any other value must be a real zoned timestamp, normalized to UTC. */
export const parseInboundReceivedAt = Effect.fn("parseInboundReceivedAt")(function* (
  raw: string | undefined,
) {
  if (raw === undefined || raw.trim() === "") return null;
  const value = raw.trim();
  const iso = ISO_RECEIVED_AT.exec(value);
  if (iso) {
    if (
      !timezoneOffsetValid(iso[8]!) ||
      !calendarValid(
        Number(iso[1]),
        Number(iso[2]),
        Number(iso[3]),
        Number(iso[4]),
        Number(iso[5]),
        Number(iso[6]),
      )
    )
      return yield* invalidReceivedAt();
  } else {
    const rfc = RFC_RECEIVED_AT.exec(value);
    const month = rfc === null ? undefined : MONTHS[rfc[2]!];
    if (
      rfc === null ||
      month === undefined ||
      !timezoneOffsetValid(rfc[7]!) ||
      !calendarValid(
        Number(rfc[3]),
        month,
        Number(rfc[1]),
        Number(rfc[4]),
        Number(rfc[5]),
        rfc[6] === undefined ? 0 : Number(rfc[6]),
      )
    )
      return yield* invalidReceivedAt();
  }
  const parsed = DateTime.make(value);
  if (Option.isNone(parsed)) return yield* invalidReceivedAt();
  return DateTime.formatIso(parsed.value);
});

type Item = Extract<OrchestrationV2TurnItem, { type: "inbound_message" }>;
const unavailable = (message: string) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message });

export const makeInboundMessages = Effect.fn("InboundMessages.make")(function* (
  store: ProjectionStoreV2Shape,
  sink: EventSinkV2Shape,
  ids: IdAllocatorV2Allocate,
) {
  yield* Effect.void;
  const find = Effect.fn("InboundMessages.find")(function* (input: {
    threadId: ThreadId;
    itemId: TurnItemId;
  }) {
    const item = yield* store.getTurnItem(input);
    return item?.type === "inbound_message" ? item : null;
  });
  const record = Effect.fn("InboundMessages.record")(function* (input: {
    threadId: ThreadId;
    commandId: CommandId;
    envelope: InboundMailEnvelope;
  }) {
    const { threadId, commandId } = input;
    const itemId = TurnItemId.make(`inbound-mail:${commandId}`);
    const shell = yield* store
      .getThreadShell(threadId)
      .pipe(Effect.mapError(() => unavailable("Could not read the thread.")));
    if (!shell) {
      return yield* new OrchestratorMcpFailure({
        code: "thread_not_found",
        message: "Unknown thread.",
      });
    }
    const now = yield* DateTime.now;
    const item: Item = {
      id: itemId,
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
      type: "inbound_message",
      inboundMessage: { channel: "mail", envelope: input.envelope },
    };
    const event: OrchestrationV2DomainEvent = {
      id: yield* ids.event({ threadId, commandId }),
      type: "turn-item.updated",
      threadId,
      occurredAt: now,
      payload: item,
    };
    const result = yield* sink
      .commitCommand({
        threadId,
        commandId,
        commandType: "inbound_message",
        acceptedAt: now,
        events: [event],
        effects: [],
      })
      .pipe(Effect.mapError(() => unavailable("Could not record the mail card.")));
    if (result.committed === false) {
      const { receipt } = result;
      if (
        receipt.status === "accepted" &&
        receipt.commandType === "inbound_message" &&
        receipt.threadId === threadId
      )
        return { itemId, committed: false as const };
      return yield* unavailable("The mail card command conflicts with an existing command.");
    }
    return { itemId, committed: true as const };
  });
  return { find, record };
});

export type InboundMessages = Effect.Success<ReturnType<typeof makeInboundMessages>>;
