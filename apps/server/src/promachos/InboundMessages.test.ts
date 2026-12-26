import { expect, it } from "@effect/vitest";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

import { parseInboundReceivedAt } from "./InboundMessages.ts";

const rejected = (raw: string) =>
  parseInboundReceivedAt(raw).pipe(
    Effect.flip,
    Effect.map((error) => {
      expect(error).toBeInstanceOf(OrchestratorMcpFailure);
      expect(error).toMatchObject({ code: "invalid_request" });
    }),
  );

it.effect("normalizes zoned mail dates and rejects strings that are not dates", () =>
  Effect.gen(function* () {
    expect(yield* parseInboundReceivedAt(undefined)).toBeNull();
    expect(yield* parseInboundReceivedAt("")).toBeNull();
    expect(yield* parseInboundReceivedAt("   ")).toBeNull();
    expect(yield* parseInboundReceivedAt("2026-12-18T10:00:00Z")).toBe("2026-12-18T10:00:00.000Z");
    expect(yield* parseInboundReceivedAt("2026-12-18T10:00:00+01:00")).toBe(
      "2026-12-18T09:00:00.000Z",
    );
    expect(yield* parseInboundReceivedAt("Fri, 18 Dec 2026 10:00:00 +0100")).toBe(
      "2026-12-18T09:00:00.000Z",
    );
    expect(yield* parseInboundReceivedAt("Fri, 18 Dec 2026 10:00:00 +0100 (CET)")).toBe(
      "2026-12-18T09:00:00.000Z",
    );
    expect(yield* parseInboundReceivedAt("2026-12-18T10:00:00+05:30")).toBe(
      "2026-12-18T04:30:00.000Z",
    );
    expect(yield* parseInboundReceivedAt("Fri, 18 Dec 2026 10:00:00 -1200")).toBe(
      "2026-12-18T22:00:00.000Z",
    );
    expect(yield* parseInboundReceivedAt("Fri, 18 Dec 2026 10:00:00 +1400")).toBe(
      "2026-12-17T20:00:00.000Z",
    );
    yield* rejected("2026-02-30T10:00:00Z");
    yield* rejected("2026-12-18T10:00:00");
    yield* rejected("foo 1");
    yield* rejected("12345");
  }),
);

it.effect.each([
  "Fri, 18 Dec 2026 10:00:00 +2460",
  "Fri, 18 Dec 2026 10:00:00 +9999",
  "Fri, 18 Dec 2026 10:00:00 -2400",
  "2026-12-18T10:00:00+24:00",
  "2026-12-18T10:00:00-12:60",
])("rejects an invalid timezone offset: %s", (value) => rejected(value));
