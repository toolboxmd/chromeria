import { expect, it } from "@effect/vitest";

import { makePreviewFrameWindow } from "./PreviewFrameWindow.ts";

const FRAME_INTERVAL_MS = 33;

interface Link {
  readonly latencyMs: number;
  readonly transferMs: number;
  /** Every nth ack arrives this much later. */
  readonly lateAck?: { readonly every: number; readonly ms: number };
}

// Offers a frame every 33 ms to a link that takes `transferMs` to carry each one and
// `latencyMs` to return its ack, the way the stream route does: send when the window allows,
// with an empty probe ahead on an idle link, otherwise keep only the newest frame.
const makeLink = (link: Link) => {
  const window = makePreviewFrameWindow();
  const acks: Array<{ readonly at: number; readonly image: boolean }> = [];
  let linkFreeAt = 0;
  let waiting = false;
  let now = 0;
  let sent = 0;
  let acked = 0;
  const write = (probe: boolean) => {
    window.sent(now, probe);
    linkFreeAt = Math.max(linkFreeAt, now) + (probe ? 0 : link.transferMs);
    acked += 1;
    const late = link.lateAck && acked % link.lateAck.every === 0 ? link.lateAck.ms : 0;
    acks.push({
      at: Math.max(acks.at(-1)?.at ?? 0, linkFreeAt + link.latencyMs + late),
      image: !probe,
    });
  };
  const send = () => {
    sent += 1;
    if (window.idle()) write(true);
    write(false);
  };
  const deliverAcks = () => {
    while (acks.length > 0 && acks[0]!.at <= now) {
      acks.shift();
      window.acked(now);
    }
  };
  return {
    // `replyBacklog` is the most images a reply written at any moment would have waited
    // behind; one frame at a time, as before pipelining, makes it 1.
    stream: (ms: number) => {
      const until = now + ms;
      const sentBefore = sent;
      let mostInFlight = 0;
      let replyBacklog = 0;
      for (; now < until; now += 1) {
        deliverAcks();
        if (now % FRAME_INTERVAL_MS === 0) waiting = true;
        if (waiting && window.canSend(now)) {
          waiting = false;
          send();
        }
        mostInFlight = Math.max(mostInFlight, acks.filter((ack) => ack.image).length);
        const serializedAt = linkFreeAt;
        replyBacklog = Math.max(
          replyBacklog,
          serializedAt > now ? Math.ceil((serializedAt - now) / link.transferMs) : 0,
        );
      }
      return { sent: sent - sentBefore, mostInFlight, replyBacklog };
    },
    idle: (ms: number) => {
      waiting = false;
      const until = now + ms;
      for (; now < until || now % FRAME_INTERVAL_MS !== 0; now += 1) deliverAcks();
    },
    change: (next: Link) => {
      link = next;
    },
  };
};

it("a fast link with a long round trip carries every frame instead of one per round trip", () => {
  const link = makeLink({ latencyMs: 200, transferMs: 2 });
  link.stream(1_000);
  // One frame per 202 ms round trip would be 50 frames; the page offers 303.
  expect(link.stream(10_000).sent).toBeGreaterThan(290);
});

it("a slow link carries one frame per round trip, as it did before", () => {
  const link = makeLink({ latencyMs: 10, transferMs: 320 });
  const streamed = link.stream(180_000);
  expect(streamed.mostInFlight).toBe(1);
  expect(streamed.replyBacklog).toBe(1);
  // One every 330 ms round trip from the first millisecond.
  expect(streamed.sent).toBe(546);
  link.idle(10_000);
  expect(link.stream(60_000).mostInFlight).toBe(1);
});

it("a link that gets slower goes back to one frame at a time once its acks say so", () => {
  const link = makeLink({ latencyMs: 80, transferMs: 2 });
  expect(link.stream(3_000).mostInFlight).toBeGreaterThan(2);
  link.change({ latencyMs: 80, transferMs: 320 });
  // Frames already sent queue; their late acks end it.
  link.stream(3_000);
  expect(link.stream(120_000).mostInFlight).toBe(1);
});

it("emits delivery samples only for frames with a fresh preceding probe", () => {
  const window = makePreviewFrameWindow();

  // First frame on an idle link is preceded by a probe -> emits delivery sample.
  expect(window.idle()).toBe(true);
  window.sent(0, true);
  window.sent(0, false, 120_000);
  expect(window.acked(10)).toEqual({ kind: "probe" });
  expect(window.acked(22)).toEqual({
    kind: "frame",
    delivery: { bytes: 120_000, transferMs: 12 },
  });

  // Second fast frame switches the window to pipelining (fast = true).
  expect(window.idle()).toBe(true);
  window.sent(33, true);
  window.sent(33, false, 100_000);
  expect(window.acked(43)).toEqual({ kind: "probe" });
  expect(window.acked(53)).toEqual({
    kind: "frame",
    delivery: { bytes: 100_000, transferMs: 10 },
  });
  expect(window.fast()).toBe(true);

  // In pipelined mode, the first frame after idle has a probe; a pipelined follow-up does not.
  window.sent(66, true);
  window.sent(66, false, 110_000);
  window.sent(99, false, 115_000);
  expect(window.acked(110)).toEqual({ kind: "probe" });
  expect(window.acked(120)).toEqual({
    kind: "frame",
    delivery: { bytes: 110_000, transferMs: 10 },
  });
  expect(window.acked(150)).toEqual({ kind: "frame" });
});

it("holds additional pipelined writes when socket buffer approaches 8 MiB", () => {
  const maxBufferBytes = 8 * 1024 * 1024;
  const window = makePreviewFrameWindow({ maxBufferBytes });

  // Warm up into fast pipelining mode.
  for (let i = 0; i < 2; i += 1) {
    const t = i * 50;
    window.sent(t, true);
    window.sent(t, false, 100_000);
    window.acked(t + 5);
    window.acked(t + 10);
  }
  expect(window.fast()).toBe(true);

  // First frame on an idle link can always send.
  expect(window.canSend(100, 0, 200_000)).toBe(true);
  window.sent(100, true);
  window.sent(100, false, 200_000);

  // Pipelined follow-up fits when under 8 MiB, but is held when approaching 8 MiB.
  expect(window.canSend(133, 2 * 1024 * 1024, 500_000)).toBe(true);
  expect(window.canSend(133, maxBufferBytes - 100_000, 200_000)).toBe(false);

  // Once the socket buffer drains below the threshold, pipelining resumes.
  expect(window.canSend(140, maxBufferBytes - 300_000, 200_000)).toBe(true);

  // When pipelining is paused (e.g. while downscaled and awaiting recovery probes),
  // canSend holds to 1-in-flight even on a fast link so every frame gets a fresh probe.
  expect(window.canSend(140, 0, 200_000, false)).toBe(false);
  window.acked(110);
  window.acked(115);
  expect(window.idle()).toBe(true);
  expect(window.canSend(150, 0, 200_000, false)).toBe(true);
});
