import { rebaseMobileScheduledTaskDraft } from "@t3tools/client-runtime/scheduled-task-draft-rebase";
import { describe, expect, it } from "vite-plus/test";

import {
  createDraft,
  hasScheduledTaskDraftChanges,
  scheduleDraftForTask,
  scheduleFromDraft,
} from "./scheduledTaskDraft";

/** Fork: the mobile editor never edits or converts a fork schedule. */
describe("fork scheduled triggers", () => {
  it.each([
    { type: "once", at: "2026-10-09T08:00:00.000Z" },
    {
      type: "fixed_time",
      timeOfDay: "09:00",
      weekdays: [1, 4],
      timeZone: "Europe/Warsaw",
      windowMinutes: 20,
      chosen: [{ requested: "09:00", offsetMinutes: -3 }],
    },
  ] as const)("saves a fork $type schedule back exactly as loaded, never converted", (schedule) => {
    const draft = scheduleDraftForTask({ schedule });
    expect(draft.mode).toBe("preserved");
    expect(scheduleFromDraft(draft)).toEqual(schedule);
    // Fields the editor shows for upstream triggers do not touch it.
    expect(scheduleFromDraft({ ...draft, timeOfDay: "07:30", intervalMinutes: "5" })).toEqual(
      schedule,
    );
  });
});

it("follows a fork schedule changed elsewhere while another type is selected here", () => {
  const weekly = (timeOfDay: string) =>
    scheduleDraftForTask({
      schedule: { type: "fixed_time", timeOfDay, weekdays: [1], timeZone: "Europe/Warsaw" },
    });
  const draft = createDraft(null, null);
  const base = { ...draft, schedule: weekly("09:00") };
  const switched = { ...base, schedule: { ...base.schedule, mode: "webhook" as const } };
  const rebased = rebaseMobileScheduledTaskDraft(
    { base, draft: switched },
    { ...base, schedule: weekly("10:00") },
  ).draft.schedule;
  expect(rebased.mode).toBe("webhook");
  expect(scheduleFromDraft({ ...rebased, mode: "preserved" })).toMatchObject({
    timeOfDay: "10:00",
  });
});

describe("Prism role drafts", () => {
  it("starts new tasks on Worker (Medium) and counts a role or lane change as an edit", () => {
    const draft = createDraft(null, null);
    expect(draft.prismRole).toEqual({ role: "worker", lane: "medium" });
    const changed = (prismRole: typeof draft.prismRole) =>
      hasScheduledTaskDraftChanges(draft, { ...draft, prismRole });
    expect(changed({ role: "worker", lane: "medium" })).toBe(false);
    expect(changed({ role: "worker", lane: "hard" })).toBe(true);
    expect(changed({ role: "planner" })).toBe(true);
    expect(changed(null)).toBe(true);
  });

  it("follows a role changed elsewhere unless the user picked one here", () => {
    const opened = createDraft(null, null);
    const remote = { ...opened, prismRole: { role: "planner" } as const };
    const role = (draft: typeof opened) =>
      rebaseMobileScheduledTaskDraft({ base: opened, draft }, remote).draft.prismRole;
    expect(role({ ...opened, title: "Renamed" })).toEqual({ role: "planner" });
    expect(role({ ...opened, prismRole: null })).toBeNull();
  });
});
