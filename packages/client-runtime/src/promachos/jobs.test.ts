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
import { describe, expect, it } from "vite-plus/test";

import {
  promachosFailureLines,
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
        taskIds: ["m1", "m2", "m3"],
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
        taskIds: ["solo"],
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

describe("promachosFailureLines", () => {
  it("shows a failed task with no wake and no report", () => {
    expect(promachosFailureLines(source({ subagents: [task("t1", "failed")] }))).toEqual([
      expect.objectContaining({
        key: "t1:2026-12-10T10:05:00.000Z",
        taskId: "t1",
        title: "Task t1",
        open: { threadId: ThreadId.make("child-t1"), environmentId: null },
      }),
    ]);
  });

  it("shows a provider's own failed subagent and a failed row a fork inherited without a record", () => {
    const failedRow = (id: string): OrchestrationV2TurnItem =>
      ({
        ...itemBase,
        id: TurnItemId.make(`row-${id}`),
        status: "failed",
        completedAt: at(7),
        updatedAt: at(7),
        type: "subagent",
        subagentId: NodeId.make(id),
        origin: "app_owned",
        providerInstanceId: ProviderInstanceId.make("codex"),
        childThreadId: ThreadId.make(`child-${id}`),
        title: `Task ${id}`,
        prompt: "Inherited",
        result: null,
      }) as OrchestrationV2TurnItem;
    const lines = promachosFailureLines({
      ...source({
        subagents: [task("native", "failed", { origin: "provider_native" })],
        // Its record exists, so the record speaks for it.
        turnItems: [failedRow("native")],
      }),
      visibleTurnItems: [{ item: failedRow("inherited") }],
    } as unknown as Parameters<typeof promachosFailureLines>[0]);
    expect(lines.map((line) => [line.key, line.open?.threadId])).toEqual([
      ["native:2026-12-10T10:05:00.000Z", "child-native"],
      ["inherited:2026-12-10T10:07:00.000Z", "child-inherited"],
    ]);
  });

  it("shows a failed Run group member while a sibling still runs, and a failed blocking delegation", () => {
    const group = { runGroupId: NodeId.make("group-1") };
    const lines = promachosFailureLines(
      source({
        subagents: [
          task("m1", "failed", group),
          task("m2", "running", group),
          task("blocking", "failed", { completedAt: at(6) }),
        ],
        runs: [{ id: RunId.make("run-1"), ordinal: 1, status: "running" }],
      }),
    );
    expect(lines.map((line) => line.key)).toEqual([
      "m1:2026-12-10T10:05:00.000Z",
      "blocking:2026-12-10T10:06:00.000Z",
    ]);
  });

  it("clears only on a later failed or needs_you status line naming the task or its Run group", () => {
    const group = { runGroupId: NodeId.make("group-1") };
    const subagents = [task("t1", "failed"), task("m1", "failed", group)];
    const keys = (turnItems: ReadonlyArray<OrchestrationV2TurnItem>) =>
      promachosFailureLines(source({ subagents, turnItems })).map((line) => line.taskId);

    expect(
      keys([
        statusLine("r1", 6, {
          kind: "failed",
          text: "t1 failed",
          job: { kind: "delegated_task", id: "t1" },
        }),
        statusLine("r2", 7, {
          kind: "needs_you",
          text: "Pick a fix",
          job: { kind: "run_group", id: "group-1" },
        }),
      ]),
    ).toEqual([]);
    // A reply, a status line of another kind, one posted before the failure, or one naming
    // another job leaves the line.
    expect(
      keys([
        reply("reply", 6),
        statusLine("done", 6, {
          kind: "done",
          text: "t1 done",
          job: { kind: "delegated_task", id: "t1" },
        }),
        statusLine("early", 4, {
          kind: "failed",
          text: "t1 failed",
          job: { kind: "delegated_task", id: "t1" },
        }),
        statusLine("other", 6, {
          kind: "failed",
          text: "x failed",
          job: { kind: "delegated_task", id: "x" },
        }),
      ]),
    ).toEqual(["t1", "m1"]);
  });

  it("shows a follow-up's failure after a success, and after a reported failure, as the producer records it", () => {
    const followUp = (minute: number) => ({
      runId: RunId.make(`follow-up-${minute}`),
      status: "failed" as const,
      completedAt: `2026-12-10T10:${String(minute).padStart(2, "0")}:00.000Z`,
    });
    const report = statusLine("r1", 6, {
      kind: "failed",
      text: "t1 failed",
      job: { kind: "delegated_task", id: "t1" },
    });
    const keys = (subagent: OrchestrationV2Subagent) =>
      promachosFailureLines(source({ subagents: [subagent], turnItems: [report] })).map(
        (line) => line.key,
      );
    // The task completed at :05; its follow-up failed at :09.
    expect(keys(task("t1", "completed", { latestOutcome: followUp(9) }))).toEqual([
      "t1:2026-12-10T10:09:00.000Z",
    ]);
    // The task failed at :05 and was reported at :06; its follow-up failed again at :09.
    expect(keys(task("t1", "failed", { latestOutcome: followUp(9) }))).toEqual([
      "t1:2026-12-10T10:09:00.000Z",
    ]);
    // A first failure the producer also recorded as latestOutcome is one line.
    expect(
      promachosFailureLines(
        source({ subagents: [task("t1", "failed", { latestOutcome: followUp(5) })] }),
      ).map((line) => line.key),
    ).toEqual(["t1:2026-12-10T10:05:00.000Z"]);
  });
});
