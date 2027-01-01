import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import type { EnvironmentThreadShell } from "./models.ts";
import { activeSortKeys, pinOrderKeyBetween } from "./threadSort.ts";
import { partitionThreadList } from "./threadList.ts";

function shell(
  id: string,
  snoozedUntil: string | null,
  snoozedAt: string | null = null,
): EnvironmentThreadShell {
  const thread: Partial<EnvironmentThreadShell> = {
    id: ThreadId.make(id),
    environmentId: EnvironmentId.make("env-a"),
    projectId: ProjectId.make("project-a"),
    title: id,
    updatedAt: "2026-04-10T00:00:00.000Z",
    archivedAt: null,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: ThreadId.make(id) },
    snoozedUntil,
    snoozedAt,
  };
  return thread as EnvironmentThreadShell;
}

describe("partitionThreadList", () => {
  it("preserves Promachos group moves when the first member settles", () => {
    const member = (id: string, day: number) => ({
      ...shell(id, null),
      group: { id: "g", name: "Group" },
      createdAt: `2026-04-0${day}T00:00:00.000Z`,
    });
    const first = member("a", 1);
    const second = member("b", 2);
    const third = member("c", 3);
    const fourth = member("d", 4);
    const firstKey = activeSortKeys([first, second, third, fourth]).get(first)!;
    const before = pinOrderKeyBetween(null, firstKey)!;
    const activeOrderAt = "2026-04-08T00:00:00.000Z";
    const partition = partitionThreadList({
      threads: [
        { ...first, settledOverride: "settled" },
        { ...second, activeOrderKey: before, activeOrderAt },
        third,
        { ...fourth, activeOrderKey: pinOrderKeyBetween(before, firstKey), activeOrderAt },
      ],
      now: "2026-04-10T12:00:00.000Z",
      promachosProjectKeys: new Set(["env-a:project-a"]),
    });
    expect(partition.promachosThreads.map((thread) => thread.id)).toEqual(["b", "d", "c"]);
  });

  it("keeps a renamed Promachos row in its section when the thread settles", () => {
    const renamed = { ...shell("a", null), settledOverride: "settled" as const };
    const partition = partitionThreadList({
      threads: [renamed],
      now: "2026-04-10T12:00:00.000Z",
      promachosProjectKeys: new Set(["env-a:project-a"]),
      heldRow: { key: "env-a:a", section: "promachos" },
    });
    expect(partition.promachosThreads.map((thread) => thread.id)).toEqual(["a"]);
    expect(partition.settledThreads).toEqual([]);
  });

  it("orders snoozed threads by wake time, missing or invalid wakes first, undated ties in input order", () => {
    const partition = partitionThreadList({
      threads: [
        shell("late", "2026-04-12T09:00:00.000Z"),
        shell("tie-a", "2026-04-11T09:00:00.000Z"),
        shell("invalid", "not a date"),
        shell("early", "2026-04-10T13:00:00.000Z"),
        shell("tie-b", "2026-04-11T09:00:00.000Z"),
        shell("missing", null),
      ],
      now: "2026-04-10T12:00:00.000Z",
      overrideThread: (thread) => ({ section: "snoozed", thread }),
    });

    expect(partition.snoozedThreads.map((thread) => thread.id)).toEqual([
      "invalid",
      "missing",
      "early",
      "tie-a",
      "tie-b",
      "late",
    ]);
  });

  it("orders equal wake times by most recently snoozed first", () => {
    const indefinitely = "9999-12-31T23:59:59.000Z";
    const partition = partitionThreadList({
      threads: [
        shell("forever-old", indefinitely, "2026-04-08T09:00:00.000Z"),
        shell("tie-old", "2026-04-11T09:00:00.000Z", "2026-04-09T09:00:00.000Z"),
        shell("forever-new", indefinitely, "2026-04-10T09:00:00.000Z"),
        shell("tie-unknown", "2026-04-11T09:00:00.000Z"),
        shell("tie-new", "2026-04-11T09:00:00.000Z", "2026-04-10T10:00:00.000Z"),
        shell("forever-mid", indefinitely, "2026-04-09T09:00:00.000Z"),
      ],
      now: "2026-04-10T12:00:00.000Z",
      overrideThread: (thread) => ({ section: "snoozed", thread }),
    });

    expect(partition.snoozedThreads.map((thread) => thread.id)).toEqual([
      "tie-new",
      "tie-old",
      "tie-unknown",
      "forever-new",
      "forever-mid",
      "forever-old",
    ]);
  });
});
