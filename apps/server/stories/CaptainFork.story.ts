import { assert, describe, it } from "@effect/vitest";

import { Provider, Story, Thread } from "../testkit/story/Story.ts";

describe("Spec: captains beside the fork's Stop walk", () => {
  const story = Story.make({
    name: "captain-fork",
    settings: { captainsEnabled: true },
    captainReactor: true,
  });
  const captain = Thread.ref("captain");
  const worker = Thread.ref("worker");
  const kept = Thread.ref("kept");
  const returned = Thread.ref("returned");

  // Every stopped descendant is found by lineage, and the captain's records still name `returned`.
  it.effect("stopping a captain stops its threads and leaves the one the user took back", () =>
    story(
      ...Story.runningTurn(kept, "fix the login"),
      ...Story.runningTurn(returned, "write the docs"),
      Story.when(Thread.create(captain, { captain: true })),
      Story.when(Thread.send(captain, "ship the release")),
      Story.turnStarts(captain),
      Story.when(Thread.delegate(captain, "fix it", { as: worker })),
      Story.turnStarts(worker),
      Story.when(Thread.moveToCaptain(kept, captain)),
      Story.when(Thread.moveToCaptain(returned, captain)),
      Story.when(Thread.removeFromCaptain(returned)),
      Story.when(Thread.stop(captain)),
      Story.turnInterrupts(captain),
      Story.turnInterrupts(worker),
      Story.turnInterrupts(kept),
      Story.runs(returned, ["running"]),
      Story.emit(Provider.assistantMessage(returned, "Docs are written.")),
      Story.emit(Provider.turnCompleted(returned)),
      Story.projection(returned, ({ thread }) => {
        assert.isNull(thread.lineage.parentThreadId);
        assert.isUndefined(thread.forkRetirement);
      }),
    ),
  );

  // A Stop holds what was under the captain then, not a thread it gets later or that one's own.
  it.effect(
    "a captain's old Stop holds no thread it is given later, and its next Stop does",
    () => {
      const nested = Thread.ref("nested");
      return story(
        Story.when(Thread.create(captain, { captain: true })),
        Story.when(Thread.send(captain, "ship the release")),
        Story.turnStarts(captain),
        Story.when(Thread.stop(captain)),
        Story.turnInterrupts(captain),
        Story.advance("1 minute"),

        ...Story.runningTurn(kept, "fix the login"),
        Story.when(Thread.delegate(kept, "write the test", { as: nested })),
        Story.turnStarts(nested),
        Story.when(Thread.queue(kept, "then fix the logout")),
        Story.when(Thread.queue(nested, "then write the docs")),
        Story.when(Thread.moveToCaptain(kept, captain)),
        Story.emit(Provider.turnCompleted(nested)),
        Story.turnStarts(nested, /then write the docs/),
        Story.emit(Provider.turnCompleted(kept)),
        Story.turnStarts(kept, /then fix the logout/),

        Story.when(Thread.queue(kept, "then fix the signup")),
        Story.when(Thread.queue(nested, "then write the changelog")),
        Story.advance("1 minute"),
        Story.when(Thread.stop(captain)),
        Story.call(Provider.interruptTurn, { threadId: captain }),
        Story.succeed(Provider.interruptTurn),
        Story.turnInterrupts(kept),
        Story.turnInterrupts(nested),
        Story.runs(kept, ["completed", "interrupted", "queued:held"]),
        Story.runs(nested, ["completed", "interrupted", "queued:held"]),

        // Given back, it stays stopped like any stopped thread.
        Story.when(Thread.removeFromCaptain(kept)),
        Story.runs(kept, ["completed", "interrupted", "queued:held"]),
        Story.call(Provider.unloadThread, { threadId: captain }),
        Story.succeed(Provider.unloadThread),
      );
    },
  );
});
