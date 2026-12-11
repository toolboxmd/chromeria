import {
  MessageId,
  NodeId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { promachosFailureLines } from "@t3tools/shared/promachosFailures";
import { describe, expect, it } from "vite-plus/test";

import {
  promachosFailureNotices,
  promachosJobItems,
  promachosJobLabel,
  promachosJobs,
  promachosJobStopTasks,
  promachosJobsTitle,
} from "./jobs.ts";

const at = (minute: number) =>
  DateTime.makeUnsafe(`2026-12-10T10:${String(minute).padStart(2, "0")}:00.000Z`);
const parentThreadId = ThreadId.make("promachos");

function task(
  id: string,
  status: OrchestrationV2Subagent["status"],
  fields: Partial<OrchestrationV2Subagent> = {},
): OrchestrationV2Subagent {
  return {
    id: NodeId.make(id),
    threadId: parentThreadId,
    runId: RunId.make("run-1"),
    parentNodeId: NodeId.make("root"),
    origin: "app_owned",
    createdBy: "agent",
    driver: ProviderDriverKind.make("codex"),
    providerInstanceId: ProviderInstanceId.make("codex"),
    providerThreadId: null,
    childThreadId: ThreadId.make(`child-${id}`),
    nativeTaskRef: null,
    prompt: `Prompt ${id}`,
    title: `Task ${id}`,
    model: null,
    status,
    result: null,
    startedAt: at(0),
    completedAt: status === "failed" || status === "completed" ? at(5) : null,
    updatedAt: at(5),
    ...fields,
  } as OrchestrationV2Subagent;
}

const itemBase = {
  threadId: parentThreadId,
  runId: RunId.make("run-1"),
  nodeId: null,
  providerThreadId: null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  ordinal: 1,
  title: null,
  startedAt: at(0),
};

function statusLine(
  id: string,
  minute: number,
  line: { kind: string; text: string; job?: { kind: string; id: string } },
): OrchestrationV2TurnItem {
  return {
    ...itemBase,
    id: TurnItemId.make(id),
    status: "completed",
    completedAt: at(minute),
    updatedAt: at(minute),
    type: "dynamic_tool",
    toolName: "mcp__t3-code__send_to_user",
    input: {},
    output: { statusLine: line },
  } as OrchestrationV2TurnItem;
}

function reply(id: string, minute: number): OrchestrationV2TurnItem {
  return {
    ...itemBase,
    id: TurnItemId.make(id),
    status: "completed",
    completedAt: at(minute),
    updatedAt: at(minute),
    type: "assistant_message",
    messageId: MessageId.make(id),
    text: "Run tests failed, retrying it now.",
    streaming: false,
  } as OrchestrationV2TurnItem;
}

function source(input: {
  subagents?: ReadonlyArray<OrchestrationV2Subagent>;
  turnItems?: ReadonlyArray<OrchestrationV2TurnItem>;
  runs?: ReadonlyArray<{ id: RunId; ordinal: number; status: string }>;
  providerThreads?: ReadonlyArray<unknown>;
  pullRequests?: ReadonlyArray<unknown>;
}) {
  return {
    subagents: input.subagents ?? [],
    turnItems: input.turnItems ?? [],
    runs: input.runs ?? [],
    providerThreads: input.providerThreads ?? [],
    thread: { pullRequests: input.pullRequests ?? [], activeProviderThreadId: null },
  } as unknown as Parameters<typeof promachosJobs>[0];
}

const pullRequest = (state: "open" | "merged") => ({
  host: "github.com",
  repository: "example/app",
  number: 42,
  url: "https://github.com/example/app/pull/42",
  source: "agent",
  linkedAt: "2026-12-10T10:00:00.000Z",
  snapshot: { state },
  stack: null,
  watch: { checksPending: true },
});

describe("promachosJobs", () => {
  it("is empty when nothing runs", () => {
    expect(promachosJobs(source({ subagents: [task("done", "completed")] }))).toEqual([]);
  });

  it("shows a Run group as one job with its running members as Stop targets and its newest status line", () => {
    const group = { runGroupId: NodeId.make("group-1") };
    const jobs = promachosJobs(
      source({
        subagents: [
          task("m1", "running", group),
          task("m2", "completed", group),
          task("m3", "running", group),
        ],
        turnItems: [
          statusLine("s1", 1, {
            kind: "started",
            text: "Three reviewers on PR 42",
            job: { kind: "run_group", id: "group-1" },
          }),
          statusLine("s2", 3, {
            kind: "changed",
            text: "One reviewer done",
            job: { kind: "delegated_task", id: "m2" },
          }),
        ],
      }),
    );
    expect(jobs).toEqual([
      expect.objectContaining({
        id: "group-1",
        kind: "run_group",
        members: { running: 2, total: 3 },
        statusLine: expect.objectContaining({ text: "One reviewer done" }),
        stopTaskIds: ["m1", "m3"],
        tasks: ["m1", "m2", "m3"].map((id) => ({
          id,
          child: { threadId: ThreadId.make(`child-${id}`), environmentId: null },
        })),
      }),
    ]);
    expect(promachosJobLabel(jobs[0]!)).toBe("Task m1: One reviewer done");
    expect(promachosJobsTitle(jobs.length)).toBe("Working on 1 thing");
  });

  it("counts a running delegated task while the parent run is live", () => {
    const jobs = promachosJobs(
      source({
        subagents: [task("solo", "running")],
        runs: [{ id: RunId.make("run-1"), ordinal: 1, status: "running" }],
      }),
    );
    expect(jobs).toEqual([
      expect.objectContaining({
        id: "solo",
        kind: "task",
        stopTaskIds: ["solo"],
        tasks: [
          { id: "solo", child: { threadId: ThreadId.make("child-solo"), environmentId: null } },
        ],
      }),
    ]);
  });

  it("lists a provider sign-in that needs the user and a watched pull request with their Stop targets", () => {
    const jobs = promachosJobs(
      source({
        providerThreads: [
          {
            id: ProviderThreadId.make("pt-1"),
            pendingBackgroundTasks: [
              {
                taskId: "sign-in",
                kind: "background_task",
                description: "Sign in to Linear",
                needsUserAction: true,
              },
            ],
          },
        ],
        pullRequests: [pullRequest("open")],
        turnItems: [
          statusLine("pr-1", 2, {
            kind: "changed",
            text: "Changes requested",
            job: { kind: "pull_request", id: "https://github.com/example/app/pull/42" },
          }),
        ],
      }),
    );
    expect(jobs).toEqual([
      expect.objectContaining({ id: "sign-in", kind: "background", needsUser: true }),
      expect.objectContaining({
        id: "https://github.com/example/app/pull/42",
        kind: "pull_request",
        statusLine: expect.objectContaining({ text: "Changes requested" }),
      }),
    ]);
    expect(promachosJobLabel(jobs[0]!)).toBe("Sign in to Linear: needs you");
    expect(promachosJobLabel(jobs[1]!)).toBe("Pull request #42: Changes requested");
    expect(promachosJobStopTasks(jobs)).toEqual([
      { taskId: "sign-in" },
      { taskId: "pull-request-watch:github.com/example/app#42" },
    ]);
  });

  it("counts commands of live and settled runs, and leaves a live run's tool calls out", () => {
    const running = (id: string, runId: string, fields: object): OrchestrationV2TurnItem =>
      ({
        ...itemBase,
        id: TurnItemId.make(id),
        runId: RunId.make(runId),
        status: "running",
        completedAt: null,
        updatedAt: at(1),
        ...fields,
      }) as OrchestrationV2TurnItem;
    const jobs = promachosJobs(
      source({
        turnItems: [
          running("cmd-old", "run-old", { type: "command_execution", input: "pnpm dev" }),
          // A backgrounded command of the live run, as ACP reports it: nothing marks it.
          running("cmd-live", "run-live", { type: "command_execution", input: "pnpm watch" }),
          running("tool-live", "run-live", {
            type: "dynamic_tool",
            toolName: "read_file",
            input: {},
          }),
          running("tool-old", "run-old", {
            type: "dynamic_tool",
            toolName: "long_poll",
            input: {},
          }),
        ],
        runs: [
          { id: RunId.make("run-old"), ordinal: 1, status: "completed" },
          { id: RunId.make("run-live"), ordinal: 2, status: "running" },
        ],
      }),
    );
    expect(jobs.map((job) => job.title)).toEqual(["pnpm dev", "pnpm watch", "long_poll"]);
  });

  it("keeps a provider's own running subagent openable in its child thread", () => {
    // Claude reports its own subagent with a task id and child thread, and no record here.
    const native = {
      ...itemBase,
      id: TurnItemId.make("native-item"),
      status: "running",
      completedAt: null,
      updatedAt: at(1),
      type: "subagent",
      subagentId: NodeId.make("native-task"),
      origin: "provider_native",
      providerInstanceId: ProviderInstanceId.make("claude"),
      childThreadId: ThreadId.make("child-native"),
      title: "Explore the repo",
      prompt: "Explore",
      result: null,
    } as OrchestrationV2TurnItem;
    const jobs = promachosJobs(source({ turnItems: [native] }));
    expect(jobs).toEqual([
      expect.objectContaining({
        id: "native-task",
        kind: "task",
        tasks: [{ id: "native-task", child: { threadId: "child-native", environmentId: null } }],
      }),
    ]);
    expect(promachosJobItems(jobs, []).map((item) => [item.kind, item.childThreadId])).toEqual([
      ["subagent", "child-native"],
    ]);
  });

  it("trims a provider task's whitespace-only description", () => {
    const jobs = promachosJobs(
      source({
        providerThreads: [
          {
            id: ProviderThreadId.make("pt-1"),
            pendingBackgroundTasks: [
              { taskId: "bg", kind: "command", description: "  ", command: " pnpm dev " },
            ],
          },
        ],
      }),
    );
    expect(jobs.map((job) => job.title)).toEqual(["pnpm dev"]);
  });
});

describe("promachosJobItems", () => {
  it("lists a row per delegated task, remote ones in their environment, and a row per other job, the user's first", () => {
    const remoteChild = {
      environmentId: "cavallo",
      threadId: ThreadId.make("remote-child"),
      label: "cavallo",
    };
    const subagents = [
      task("solo", "running", { childThreadId: null, remoteChild } as never),
      task("m1", "running", { runGroupId: NodeId.make("g"), model: "gpt" }),
      task("m2", "running", { runGroupId: NodeId.make("g"), model: "grok" }),
    ];
    const jobs = promachosJobs(
      source({
        subagents,
        providerThreads: [
          {
            id: ProviderThreadId.make("pt-1"),
            pendingBackgroundTasks: [
              {
                taskId: "sign-in",
                kind: "background_task",
                description: "Sign in",
                needsUserAction: true,
              },
            ],
          },
        ],
        pullRequests: [pullRequest("open")],
      }),
    );
    expect(
      promachosJobItems(jobs, subagents).map((item) => [
        item.taskId,
        item.kind,
        item.label,
        item.childThreadId ?? null,
        item.childEnvironmentId ?? null,
      ]),
    ).toEqual([
      ["sign-in", "background_task", "Sign in: needs you", null, null],
      ["solo", "subagent", "Task solo", "remote-child", "cavallo"],
      ["m1", "subagent", "Task m1: 2 of 2 running · gpt", "child-m1", null],
      ["m2", "subagent", "Task m1: 2 of 2 running · grok", "child-m2", null],
      ["https://github.com/example/app/pull/42", "monitor", "Pull request #42", null, null],
    ]);
  });
});

describe("red failure lines", () => {
  const iso = (minute: number) => `2026-12-10T10:${String(minute).padStart(2, "0")}:00.000Z`;
  /** A failure the server recorded, written at store sequence `sequence`. */
  const failure = (runId: string, sequence: number, runGroupId?: string) => ({
    runId: RunId.make(runId),
    completedAt: iso(sequence % 60),
    sequence,
    ...(runGroupId === undefined ? {} : { runGroupId: NodeId.make(runGroupId) }),
  });
  /**
   * An item as the store last wrote it, at `sequence`, in `threadId`; `ordinal` is where it was
   * created in that thread, which a later rewrite does not move.
   */
  const written = (
    item: OrchestrationV2TurnItem,
    sequence: number,
    threadId: ThreadId = parentThreadId,
    ordinal = sequence,
  ) => ({ ...item, writeSequence: sequence, threadId, ordinal }) as OrchestrationV2TurnItem;
  const report = (
    id: string,
    sequence: number,
    kind: string,
    jobId: string,
    lineKind = "failed",
    threadId?: ThreadId,
  ) =>
    written(
      statusLine(id, sequence % 60, { kind: lineKind, text: "Reported", job: { kind, id: jobId } }),
      sequence,
      threadId,
    );
  /** A status line that names no job. */
  const plainReport = (id: string, sequence: number, lineKind = "failed") =>
    written(statusLine(id, sequence % 60, { kind: lineKind, text: "Reported" }), sequence);
  const prWake = (
    id: string,
    sequence: number,
    stamps: ReadonlyArray<object>,
    outcome: string,
    threadId?: ThreadId,
  ) =>
    written(
      {
        ...itemBase,
        id: TurnItemId.make(id),
        status: "completed",
        completedAt: at(sequence % 60),
        updatedAt: at(sequence % 60),
        type: "notification",
        source: {
          kind: "monitor",
          pullRequest: stamps[0],
          ...(stamps.length > 1 ? { otherPullRequests: stamps.slice(1) } : {}),
        },
        outcome,
        summary: "#1: checks failed",
      } as OrchestrationV2TurnItem,
      // The wake's run updates it later; its own sequence stays the one it was sent at.
      sequence + 100,
      threadId,
      sequence,
    );
  const stamp = (number: number, headSha: string, outcome?: string) => ({
    host: "github.com",
    repository: "example/app",
    number,
    watchStartedAt: iso(0),
    headSha,
    ...(outcome === undefined
      ? {}
      : { section: { text: `PR ${number}`, outcome, summary: `#${number}: checks failed` } }),
  });
  const prUrl = (number: number) => `https://github.com/example/app/pull/${number}`;
  /** A pull request failure the server recorded on the thread, at store sequence `sequence`. */
  const prFailure = (wakeId: string, sequence: number, number: number) => ({
    wakeId,
    host: "github.com",
    repository: "example/app",
    number,
    summary: `#${number}: checks failed`,
    failedAt: iso(sequence % 60),
    sequence,
  });
  const delegatedWake = (id: string, sequence: number, taskIds: ReadonlyArray<string>) =>
    written(
      {
        ...itemBase,
        id: TurnItemId.make(id),
        status: "completed",
        completedAt: at(sequence % 60),
        updatedAt: at(sequence % 60),
        type: "notification",
        source: { kind: "delegated_task", taskIds: taskIds.map((taskId) => NodeId.make(taskId)) },
        outcome: "failed",
        summary: "Run group finished",
      } as OrchestrationV2TurnItem,
      sequence,
    );
  const taskRow = (id: string, sequence: number, fields: object, threadId?: ThreadId) =>
    written(
      {
        ...itemBase,
        id: TurnItemId.make(`row-${id}`),
        status: "failed",
        completedAt: at(5),
        updatedAt: at(5),
        type: "subagent",
        subagentId: NodeId.make(id),
        origin: "app_owned",
        providerInstanceId: ProviderInstanceId.make("codex"),
        childThreadId: ThreadId.make(`child-${id}`),
        title: `Task ${id}`,
        prompt: "Task",
        result: null,
        ...fields,
      } as OrchestrationV2TurnItem,
      sequence,
      threadId,
    );
  const command = (
    id: string,
    sequence: number,
    runId: string,
    threadId?: ThreadId,
    createdAt = sequence,
  ) =>
    written(
      {
        ...itemBase,
        id: TurnItemId.make(id),
        runId: RunId.make(runId),
        status: "failed",
        startedAt: at(1),
        completedAt: at(9),
        updatedAt: at(9),
        type: "command_execution",
        input: "pnpm dev",
      } as OrchestrationV2TurnItem,
      sequence,
      threadId,
      createdAt,
    );
  const message = (id: string, sequence: number, runId: string) =>
    written(
      { ...reply(id, sequence % 60), runId: RunId.make(runId) } as OrchestrationV2TurnItem,
      sequence,
    );
  const remoteChild = (latest: string) => ({
    environmentId: "cavallo",
    threadId: ThreadId.make("remote-child"),
    label: "cavallo",
    originalResult: { runId: "remote-1", eventId: "e1", sequence: 1, status: "completed" },
    latestResult: {
      environmentId: "cavallo",
      threadId: ThreadId.make("remote-child"),
      runId: "remote-2",
      eventId: "e2",
      sequence: 2,
      status: latest,
      text: "Result",
      truncated: false,
    },
  });
  const many = Array.from({ length: 21 }, (_, n) => failure(`r${n}`, n + 1));
  const run = (id: string, status: string) => ({ id: RunId.make(id), ordinal: 1, status });
  const grandparent = ThreadId.make("grandparent");
  const child = ThreadId.make("child");

  it.each([
    {
      name: "a recorded failure with no wake and no report",
      subagents: [task("t1", "failed", { failures: [failure("r1", 5)] })],
      red: ["task:t1:r1"],
    },
    {
      name: "a failed Run group member while a sibling still runs",
      subagents: [
        task("m1", "failed", {
          runGroupId: NodeId.make("g1"),
          failures: [failure("rm1", 5, "g1")],
        }),
        task("m2", "running", { runGroupId: NodeId.make("g1") }),
      ],
      red: ["task:m1:rm1"],
    },
    {
      name: "a combined wake for A and B, with only A reported",
      subagents: [
        task("A", "failed", { failures: [failure("rA", 5)] }),
        task("B", "failed", { failures: [failure("rB", 5)] }),
      ],
      turnItems: [delegatedWake("w1", 6, ["A", "B"]), report("rep", 7, "delegated_task", "A")],
      red: ["task:B:rB"],
    },
    {
      name: "two pull requests failing in one wake, with only the first reported",
      prFailures: [prFailure("w1", 5, 1), prFailure("w1", 5, 2)],
      turnItems: [report("rep", 6, "pull_request", prUrl(1))],
      red: ["pull_request:w1:github.com/example/app#2"],
    },
    {
      name: "Lint fails and is reported, passes, then fails again on the same head",
      // A passing wake adds nothing to the record.
      prFailures: [prFailure("w1", 5, 1), prFailure("w3", 8, 1)],
      turnItems: [report("rep", 6, "pull_request", prUrl(1))],
      red: ["pull_request:w3:github.com/example/app#1"],
    },
    {
      name: "a new head waiting for approval keeps the older head's unreported failure",
      prFailures: [prFailure("w1", 5, 1)],
      turnItems: [prWake("w2", 7, [stamp(1, "sha2")], "updated")],
      red: ["pull_request:w1:github.com/example/app#1"],
    },
    {
      name: "a combined wake pruned and restamped after one of its pull requests was reported",
      // The record kept both failures at the sequence the wake was first written at; the wake
      // itself now names only PR 8, at a new sequence.
      prFailures: [prFailure("w1", 13, 7), prFailure("w1", 13, 8)],
      turnItems: [
        report("rep", 20, "pull_request", prUrl(8)),
        prWake("w1", 29, [stamp(8, "sha8")], "failed"),
      ],
      red: ["pull_request:w1:github.com/example/app#7"],
    },
    {
      name: "a fork of that thread shows the same red line",
      // The fork carries its source's record; the inherited wake row adds nothing.
      prFailures: [prFailure("w1", 13, 7), prFailure("w1", 13, 8)],
      runs: [],
      visible: [
        report("rep", 20, "pull_request", prUrl(8), "failed", grandparent),
        prWake("w1", 29, [stamp(8, "sha8")], "failed", grandparent),
      ],
      red: ["pull_request:w1:github.com/example/app#7"],
    },
    {
      name: "and so does a fork of that fork",
      prFailures: [prFailure("w1", 13, 7), prFailure("w1", 13, 8)],
      runs: [],
      visible: [
        report("rep", 20, "pull_request", prUrl(8), "failed", grandparent),
        prWake("w1", 29, [stamp(8, "sha8")], "failed", grandparent),
        report("child-note", 31, "delegated_task", "x", "failed", child),
      ],
      red: ["pull_request:w1:github.com/example/app#7"],
    },
    {
      name: "a reply that crash recovery cancelled without new text does not answer a failure",
      runs: [run("run-1", "cancelled")],
      turnItems: [
        // Partial text written at 3; recovery's cancel left its content, so its sequence stays 3.
        written(
          {
            ...reply("partial", 3),
            runId: RunId.make("run-1"),
            status: "cancelled",
          } as OrchestrationV2TurnItem,
          3,
        ),
        command("bg", 20, "run-1", undefined, 2),
      ],
      red: ["command:bg"],
    },
    {
      name: "an interrupted reply begun after a failure does not answer it",
      runs: [run("run-1", "interrupted")],
      turnItems: [
        command("bg", 20, "run-1", undefined, 2),
        written(
          {
            ...reply("cut", 22),
            runId: RunId.make("run-1"),
            status: "interrupted",
          } as OrchestrationV2TurnItem,
          22,
        ),
      ],
      red: ["command:bg"],
    },
    {
      name: "a grandchild fork inherits its grandparent's PR failure and its parent's report",
      prFailures: [prFailure("w1", 5, 1)],
      runs: [],
      visible: [
        prWake("w1", 5, [stamp(1, "sha1")], "failed", grandparent),
        report("rep", 9, "pull_request", prUrl(1), "failed", child),
      ],
      red: [],
    },
    {
      name: "a fork after its source reported the Run group",
      visible: [
        taskRow("m1", 5, { failures: [failure("rm1", 5, "g1")] }, grandparent),
        report("rep", 6, "run_group", "g1", "failed", grandparent),
      ],
      red: [],
    },
    {
      name: "a success after a reported failure",
      subagents: [task("t1", "failed", { failures: [failure("r1", 5)], followUpResult: "Fixed" })],
      turnItems: [report("rep", 6, "delegated_task", "t1")],
      red: [],
    },
    {
      name: "a pre-upgrade remote failure known only from latestResult",
      subagents: [
        task("t1", "completed", {
          childThreadId: null,
          remoteChild: remoteChild("failed"),
          updatedAt: at(8),
        } as never),
      ],
      red: ["task:t1:remote-2"],
    },
    {
      name: "the same failure after the server recorded it and a later success overwrote latestResult",
      subagents: [
        task("t1", "completed", {
          childThreadId: null,
          remoteChild: remoteChild("completed"),
          failures: [failure("remote-2", 8)],
        } as never),
      ],
      red: ["task:t1:remote-2"],
    },
    {
      name: "21 unreported failures of one task",
      subagents: [task("t1", "failed", { completedAt: at(0), failures: many })],
      red: many.map((entry) => `task:t1:${entry.runId}`),
    },
    {
      name: "a failure written after a report whose wall clock is later",
      subagents: [
        task("t1", "failed", { failures: [{ ...failure("r2", 9), completedAt: iso(1) }] }),
      ],
      turnItems: [
        written(
          statusLine("rep", 50, {
            kind: "failed",
            text: "Reported",
            job: { kind: "delegated_task", id: "t1" },
          }),
          8,
        ),
      ],
      red: ["task:t1:r2"],
    },
    {
      name: "R1's shell failure rewritten after R2's status line",
      runs: [run("run-1", "completed"), run("run-2", "completed")],
      turnItems: [
        message("reply-1", 3, "run-1"),
        report("r2-status", 15, "delegated_task", "other"),
        // Started in R1 before its reply; its failure is written after R2's status line.
        command("shell", 20, "run-1", undefined, 2),
      ],
      red: ["command:shell"],
    },
    {
      name: "a fork made at R1 shows R1's failed shell, whose run it does not list",
      runs: [],
      visible: [command("shell", 20, "run-1", grandparent, 2)],
      red: ["command:shell"],
    },
    {
      name: "an Antigravity command failing after end_turn while the run is held for the reply",
      runs: [run("run-1", "completed")],
      // The reply was written before the failure, so it did not answer it.
      turnItems: [message("end-turn", 10, "run-1"), command("bg", 12, "run-1", undefined, 9)],
      red: ["command:bg"],
    },
    {
      name: "a failed command stays hidden while its run is active",
      runs: [run("run-1", "running")],
      turnItems: [command("bg", 12, "run-1")],
      red: [],
    },
    {
      name: "a foreground failure the agent replied to stays quiet",
      runs: [run("run-1", "completed")],
      turnItems: [command("fg", 12, "run-1", undefined, 11), message("answer", 14, "run-1")],
      red: [],
    },
    {
      name: "a failed command clears at a later failed status line, not an earlier one",
      runs: [run("run-1", "completed")],
      turnItems: [
        plainReport("early", 10),
        command("a", 12, "run-1", undefined, 11),
        command("b", 16, "run-1", undefined, 13),
        plainReport("later", 14, "needs_you"),
      ],
      red: ["command:b"],
    },
    {
      name: "a status line about another job leaves a failed command red",
      runs: [run("run-1", "completed")],
      turnItems: [
        command("shell", 12, "run-1", undefined, 11),
        report("pr-8", 14, "pull_request", prUrl(8)),
        report("task", 15, "delegated_task", "t1"),
      ],
      red: ["command:shell"],
    },
    {
      name: "a reply, a done line, an earlier report and another job's report",
      subagents: [task("t1", "failed", { failures: [failure("r1", 5)] })],
      turnItems: [
        written(reply("reply", 6), 6),
        report("done", 6, "delegated_task", "t1", "done"),
        report("early", 4, "delegated_task", "t1"),
        report("other", 6, "delegated_task", "x"),
      ],
      red: ["task:t1:r1"],
    },
  ])(
    "$name",
    ({
      subagents = [],
      turnItems = [],
      visible = [],
      runs: caseRuns = [],
      prFailures = [],
      red,
    }) => {
      const base = source({
        subagents: subagents as ReadonlyArray<OrchestrationV2Subagent>,
        turnItems,
      });
      const lines = promachosFailureLines({
        ...base,
        thread: { ...base.thread, pullRequestFailures: prFailures },
        runs: caseRuns,
        visibleTurnItems: [...turnItems, ...visible].map((item) => ({ item })),
      } as unknown as Parameters<typeof promachosFailureLines>[0]);
      expect(lines.map((line) => line.id).sort()).toEqual([...red].sort());
    },
  );

  it("folds a job's oldest red lines past twenty into +N more", () => {
    const lines = promachosFailureLines({
      ...source({ subagents: [task("t1", "failed", { completedAt: at(0), failures: many })] }),
      visibleTurnItems: [],
    } as unknown as Parameters<typeof promachosFailureLines>[0]);
    const notices = promachosFailureNotices({ thread: { promachosFailureLines: lines } });
    expect(notices).toHaveLength(20);
    expect(notices[0]?.notice.label).toBe("Task t1 failed, +1 more");
    expect(notices[1]?.notice.label).toBe("Task t1 failed");
  });
});
