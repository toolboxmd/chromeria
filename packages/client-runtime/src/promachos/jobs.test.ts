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
  promachosFailureNotices,
  promachosUnreportedFailures,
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
  const failure = (runId: string, ordinal: number, runGroupId?: string) => ({
    runId: RunId.make(runId),
    completedAt: iso(ordinal % 60),
    ordinal,
    ...(runGroupId === undefined ? {} : { runGroupId: NodeId.make(runGroupId) }),
  });
  /** An item at its place in the thread's order; `minute` is its wall-clock stamp. */
  const placed = (item: OrchestrationV2TurnItem, ordinal: number, threadId = parentThreadId) =>
    ({ ...item, ordinal, threadId }) as OrchestrationV2TurnItem;
  const report = (id: string, ordinal: number, kind: string, jobId: string, lineKind = "failed") =>
    placed(
      statusLine(id, ordinal % 60, { kind: lineKind, text: "Reported", job: { kind, id: jobId } }),
      ordinal,
    );
  const anyLine = (id: string, ordinal: number) =>
    placed(statusLine(id, ordinal % 60, { kind: "changed", text: "Noted" }), ordinal);
  const wake = (id: string, ordinal: number, source: object, outcome: string) =>
    placed(
      {
        ...itemBase,
        id: TurnItemId.make(id),
        status: "completed",
        completedAt: at(ordinal % 60),
        updatedAt: at(ordinal % 60),
        type: "notification",
        source,
        outcome,
        summary: `#1: checks failed`,
      } as OrchestrationV2TurnItem,
      ordinal,
    );
  const taskRow = (id: string, ordinal: number, fields: object, threadId?: ThreadId) =>
    placed(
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
      ordinal,
      threadId,
    );
  const command = (id: string, ordinal: number, runId: string, fields: object) =>
    placed(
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
        ...fields,
      } as OrchestrationV2TurnItem,
      ordinal,
    );
  const stamp = (number: number, headSha: string, outcome: string, failedChecks?: string[]) => ({
    host: "github.com",
    repository: "example/app",
    number,
    watchStartedAt: iso(0),
    headSha,
    ...(failedChecks === undefined ? {} : { failedChecks }),
    section: { text: `PR ${number}`, outcome, summary: `#${number}: checks failed` },
  });
  const prUrl = (number: number) => `https://github.com/example/app/pull/${number}`;
  const pr = (number: number, headSha: string, checks: string) =>
    `pull_request:github.com/example/app#${number}@${headSha}:${checks}`;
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
  const twentyReported = Array.from({ length: 20 }, (_, n) => failure(`r${n + 1}`, n + 1));
  const runs = [
    { id: RunId.make("run-1"), ordinal: 1, status: "completed", completedAt: at(5) },
    { id: RunId.make("run-2"), ordinal: 2, status: "completed", completedAt: at(30) },
  ];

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
      turnItems: [
        wake(
          "w1",
          6,
          { kind: "delegated_task", taskIds: [NodeId.make("A"), NodeId.make("B")] },
          "failed",
        ),
        report("rep", 7, "delegated_task", "A"),
      ],
      red: ["task:B:rB"],
    },
    {
      name: "two pull requests failing in one wake, with only the first reported",
      turnItems: [
        wake(
          "w1",
          5,
          {
            kind: "monitor",
            pullRequest: stamp(1, "sha1", "failed", ["Lint"]),
            otherPullRequests: [
              stamp(2, "sha2", "failed", ["Lint"]),
              stamp(3, "sha3", "completed"),
            ],
          },
          "failed",
        ),
        report("rep", 6, "pull_request", prUrl(1)),
      ],
      red: [pr(2, "sha2", "Lint")],
    },
    {
      name: "Lint fails and is reported, then Build fails on the same head",
      turnItems: [
        wake(
          "w1",
          5,
          { kind: "monitor", pullRequest: stamp(1, "sha1", "failed", ["Lint"]) },
          "failed",
        ),
        report("rep", 6, "pull_request", prUrl(1)),
        wake(
          "w2",
          7,
          { kind: "monitor", pullRequest: stamp(1, "sha1", "failed", ["Build", "Lint"]) },
          "failed",
        ),
      ],
      red: [pr(1, "sha1", "Build,Lint")],
    },
    {
      name: "a new head with no failures clears the older head's failure",
      turnItems: [
        wake(
          "w1",
          5,
          { kind: "monitor", pullRequest: stamp(1, "sha1", "failed", ["Lint"]) },
          "failed",
        ),
        wake("w2", 7, { kind: "monitor", pullRequest: stamp(1, "sha2", "completed") }, "completed"),
      ],
      red: [],
    },
    {
      name: "a fork after its source reported the Run group",
      visible: [
        taskRow("m1", 3, { failures: [failure("rm1", 5, "g1")] }),
        report("rep", 6, "run_group", "g1"),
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
      name: "a fork of a remote task that failed, was reported and then succeeded",
      // The row keeps its first status; the follow-up's success does not make it a new failure.
      visible: [
        taskRow("t1", 3, { failures: [failure("r1", 5)], completedAt: at(30) }),
        report("rep", 6, "delegated_task", "t1"),
      ],
      red: [],
    },
    {
      name: "a fork after twenty reported failures and a 21st that replaced the oldest",
      subagents: [
        task("t1", "failed", { failures: [...twentyReported.slice(1), failure("r21", 30)] }),
      ],
      visible: [
        taskRow("t1", 3, { failures: [...twentyReported.slice(1), failure("r21", 30)] }),
        report("rep", 25, "delegated_task", "t1"),
      ],
      red: ["task:t1:r21"],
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
      name: "a later failure whose wall clock ran backwards behind an earlier report",
      // The report is stamped later on the clock but written before the failure in thread order.
      subagents: [
        task("t1", "failed", { failures: [{ ...failure("r2", 9), completedAt: iso(1) }] }),
      ],
      turnItems: [
        placed(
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
      name: "a background shell that failed after its run ended, with no wake",
      runs,
      turnItems: [command("bg", 3, "run-1", {})],
      red: ["command:bg"],
    },
    {
      name: "a background command failure clears at the next status line of any kind after it",
      runs,
      turnItems: [
        command("bg", 3, "run-1", {}),
        // During its own run: not after its failure.
        anyLine("same-run", 4),
        placed(
          {
            ...(anyLine("next-run", 7) as object),
            runId: RunId.make("run-2"),
          } as OrchestrationV2TurnItem,
          7,
        ),
      ],
      red: [],
    },
    {
      name: "a foreground command that failed inside its run is no red line",
      runs,
      turnItems: [command("fg", 3, "run-1", { completedAt: at(2) })],
      red: [],
    },
    {
      name: "a reply, a done line, an earlier report and another job's report",
      subagents: [task("t1", "failed", { failures: [failure("r1", 5)] })],
      turnItems: [
        placed(reply("reply", 6), 6),
        report("done", 6, "delegated_task", "t1", "done"),
        report("early", 4, "delegated_task", "t1"),
        report("other", 6, "delegated_task", "x"),
      ],
      red: ["task:t1:r1"],
    },
  ])("$name", ({ subagents = [], turnItems = [], visible = [], runs: caseRuns = [], red }) => {
    const unreported = promachosUnreportedFailures({
      ...source({ subagents: subagents as ReadonlyArray<OrchestrationV2Subagent>, turnItems }),
      runs: caseRuns,
      visibleTurnItems: visible.map((item) => ({ item })),
    } as unknown as Parameters<typeof promachosUnreportedFailures>[0]);
    expect(unreported.map((occurrence) => occurrence.id)).toEqual(red);
  });

  it("folds a job's oldest red lines past twenty into +N more", () => {
    const notices = promachosFailureNotices(
      source({ subagents: [task("t1", "failed", { completedAt: at(0), failures: many })] }),
    );
    expect(notices).toHaveLength(20);
    expect(notices[0]?.notice.label).toBe("Task t1 failed, +1 more");
    expect(notices[1]?.notice.label).toBe("Task t1 failed");
  });
});
