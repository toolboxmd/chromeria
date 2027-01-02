import { routineSpan } from "@t3tools/shared/observability";
import type { ProviderAdapterEvent } from "@t3tools/provider-core/server/ProviderAdapter";
import { stripCompletedNoReplyMarker } from "@t3tools/shared/noReply";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ProviderEventIngestor from "../orchestration-v2/ProviderEventIngestor.ts";
import * as StreamClock from "./streamClock.ts";

/** Completed assistant replies are stored without the `[[no-reply]]` protocol marker. */
function stripProviderNoReplyMarker(event: ProviderAdapterEvent): ProviderAdapterEvent {
  if (event.type === "message.updated" && event.message.role === "assistant") {
    const message = stripCompletedNoReplyMarker(event.message);
    return message === event.message ? event : { ...event, message };
  }
  if (event.type === "turn_item.updated" && event.turnItem.type === "assistant_message") {
    const turnItem = stripCompletedNoReplyMarker(event.turnItem);
    return turnItem === event.turnItem ? event : { ...event, turnItem };
  }
  return event;
}

/** Accepted writes refresh liveness. Routed terminals may intentionally produce no writes. */
export const layer = Layer.effect(
  ProviderEventIngestor.ProviderEventIngestorV2,
  Effect.gen(function* () {
    const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
    const clock = yield* StreamClock.StreamClock;
    return ProviderEventIngestor.ProviderEventIngestorV2.of({
      normalize: ingestor.normalize,
      ingestNormalized: Effect.fn(
        "ProviderEventIngestor.ProviderEventIngestorV2.ingestNormalized",
        { attributes: routineSpan },
      )((input) =>
        ingestor
          .ingestNormalized({ ...input, event: stripProviderNoReplyMarker(input.event) })
          .pipe(
            Effect.tap((stored) =>
              stored.length > 0 || input.event.type === "turn.terminal"
                ? Effect.flatMap(StreamClock.StreamClockAttempt, (attemptId) =>
                    attemptId === undefined ? Effect.void : clock.observe(input, attemptId),
                  )
                : Effect.void,
            ),
          ),
      ),
    });
  }),
);
