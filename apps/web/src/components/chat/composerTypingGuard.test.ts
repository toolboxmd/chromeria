import { describe, expect, it } from "vite-plus/test";
import { createComposerTypingGuardState, updateComposerTypingGuard } from "./composerTypingGuard";

function typing() {
  return updateComposerTypingGuard(
    updateComposerTypingGuard(createComposerTypingGuardState(), { type: "focus" }),
    { type: "type", now: 1000 },
  );
}

describe("composer typing guard", () => {
  it.each(["idle"] as const)("releases on %s and never re-holds the request", (type) => {
    let state = updateComposerTypingGuard(typing(), {
      type: "requests",
      requestIds: ["question"],
      now: 1200,
    });
    state = updateComposerTypingGuard(state, { type });
    expect([...state.held]).toEqual([]);
    const released = state.held;
    state = updateComposerTypingGuard(state, { type });
    expect(state.held).toBe(released);
    state = updateComposerTypingGuard(state, { type: "focus" });
    state = updateComposerTypingGuard(state, { type: "type", now: 2000 });
    state = updateComposerTypingGuard(state, { type: "requests", requestIds: [], now: 2100 });
    state = updateComposerTypingGuard(state, {
      type: "requests",
      requestIds: ["question", "new-question"],
      now: 2200,
    });
    expect([...state.held]).toEqual(["new-question"]);
  });

  it("holds incoming requests through blur and idle while dictating, then releases on cancel or after commit idle", () => {
    let state = updateComposerTypingGuard(createComposerTypingGuardState(), {
      type: "dictation",
      active: true,
      now: 1000,
    });
    // Freezing the editor while dictating blurs it; held requests must not drop.
    state = updateComposerTypingGuard(state, { type: "blur" });
    state = updateComposerTypingGuard(state, {
      type: "requests",
      requestIds: ["approval-1", "question-1"],
      now: 5000,
    });
    expect([...state.held]).toEqual(["approval-1", "question-1"]);
    // Idle does not release while dictation is still active.
    state = updateComposerTypingGuard(state, { type: "idle" });
    expect([...state.held]).toEqual(["approval-1", "question-1"]);
    // Finishing with a transcript commit ("type") keeps requests held until idle/send.
    state = updateComposerTypingGuard(state, { type: "type", now: 10_000 });
    state = updateComposerTypingGuard(state, { type: "dictation", active: false, now: 10_050 });
    expect([...state.held]).toEqual(["approval-1", "question-1"]);
    state = updateComposerTypingGuard(state, { type: "idle" });
    expect([...state.held]).toEqual([]);

    // Cancelling dictation without committing releases held requests immediately,
    // even if typing occurred right before dictation started with no blur.
    state = updateComposerTypingGuard(state, { type: "type", now: 19_900 });
    state = updateComposerTypingGuard(state, { type: "dictation", active: true, now: 20_000 });
    state = updateComposerTypingGuard(state, {
      type: "requests",
      requestIds: ["approval-1", "question-1", "approval-2"],
      now: 20_100,
    });
    expect([...state.held]).toEqual(["approval-2"]);
    state = updateComposerTypingGuard(state, { type: "dictation", active: false, now: 20_200 });
    expect([...state.held]).toEqual([]);
  });
});
