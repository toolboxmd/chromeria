import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  EnvironmentId,
  MessageId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderThread,
  ProviderReplayEntry,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Exit from "effect/Exit";
import * as HttpClient from "effect/http/HttpClient";
import type * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as TestClock from "effect/testing/TestClock";

import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { OPENCODE_PROVIDER } from "@t3tools/provider-opencode/testing";
import * as OpenCode2Client from "@t3tools/provider-opencode/server/v2/OpenCode2Client";
import * as OpenCode2Server from "@t3tools/provider-opencode/server/v2/OpenCode2Server";
import * as OpenCodeRuntime from "@t3tools/provider-opencode/server/OpenCodeRuntime";
import * as OpenCode2AdapterV2 from "@t3tools/provider-opencode/server/v2/adapter";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import {
  OPENCODE2_HTTP_PROTOCOL,
  openCode2AdapterOn,
  openCode2ReplayAdapter,
  openCode2SessionServersReplayAdapter,
  replayServer,
} from "./OpenCode2Adapter.testkit.ts";

/** The pre-AdapterHarness testkit entry point: a replay adapter with its default session open. */
const openCode2ReplayRuntime = (
  entries: ReadonlyArray<ProviderReplayEntry>,
  options?: Parameters<typeof openCode2ReplayAdapter>[1],
) =>
  Effect.gen(function* () {
    const adapter = yield* openCode2ReplayAdapter(entries, options);
    return yield* adapter.openSession({
      threadId: ThreadId.make("thread:opencode2-adapter"),
      providerSessionId: ProviderSessionId.make("provider-session:opencode2-adapter"),
      modelSelection: {
        instanceId: ProviderInstanceId.make("opencode"),
        model: "opencode/big-pickle",
      },
      runtimePolicy: {
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: "/work/opencode2",
        // A bare session opens only on the instance's private bare server.
        ...(options?.bare === undefined ? {} : { bare: options.bare }),
      },
    });
  });

const SESSION = "ses_f148ca2deffeJcwCnRQtb0YFNX";
const WORK = "/work/opencode2";
const instanceId = ProviderInstanceId.make("opencode");
const threadId = ThreadId.make("thread:opencode2-adapter");

const out = (type: string, input?: unknown): ProviderReplayEntry => ({
  type: "expect_outbound",
  frame: input === undefined ? { type } : { type, input },
});
const reply = (operation: string, data: unknown): ProviderReplayEntry => ({
  type: "emit_inbound",
  frame: { type: "sdk.response", operation, data },
});
const replyData = (operation: string, data: unknown) => reply(operation, { data });
const event = (
  type: string,
  data: Record<string, unknown>,
  label?: string,
  version = 1,
): ProviderReplayEntry => ({
  type: "emit_inbound",
  frame: {
    type: "sdk.event",
    event: {
      id: `evt_${type.replaceAll(".", "")}0000`,
      created: 1,
      type,
      ...(type.startsWith("rpc.") ? { location: { directory: WORK } } : {}),
      data,
      durable: { ...durable.durable, version },
    },
  },
  ...(label === undefined ? {} : { label }),
});
const durable = { durable: { aggregateID: SESSION, seq: 1, version: 1 } };
/** Reject invalid fixtures through the native client's strict event decoder. */
const decodeCutInFrame = (frame: unknown) =>
  Effect.gen(function* () {
    const native = yield* OpenCode2Client.make.pipe(
      Effect.provideService(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.succeed(
            HttpClientResponse.fromWeb(
              request,
              new Response(`data: ${JSON.stringify(frame)}\n\n`, {
                headers: { "content-type": "text/event-stream" },
              }),
            ),
          ),
        ),
      ),
    );
    const api = yield* native.connect({ baseUrl: "http://opencode2.cutin", password: "replay" });
    const decoded = yield* api.client.event.subscribe().pipe(Stream.take(1), Stream.runCollect);
    assert.lengthOf(decoded, 1);
  });

const automationRules = ["create", "update", "pause", "resume", "delete"].map((tool) => ({
  action: `automation_${tool}`,
  resource: "*",
  effect: "deny" as const,
}));
const mcpRules = [
  { action: "t3-code-*", resource: "*", effect: "deny" },
  { action: "t3-code-c26f2f1fb6fbbcc2_*", resource: "*", effect: "allow" },
  { action: "t3u-*", resource: "*", effect: "deny" },
  { action: "browser", resource: "*", effect: "deny" },
  ...automationRules,
];
const hiddenNativeActions = [
  "browser",
  "websearch",
  "subagent",
  "todowrite",
  "webfetch",
  "experimental_image_generate",
  "opencode_session_rename",
  "opencode_session_move",
  "opencode_worktree_create",
  "opencode_worktree_list",
  "opencode_models",
  "opencode_automation_create",
  "opencode_automation_list",
  "opencode_automation_pause",
  "opencode_automation_resume",
  "opencode_automation_delete",
  "opencode_artifact_create",
  "opencode_artifact_read",
  "opencode_artifact_update",
  "opencode_artifact_delete",
  "console_watch_watch",
  "console_watch_unwatch",
  "console_watch_watches",
  "console_watch_events",
] as const;
const desktopBrowserRules = [
  ...hiddenNativeActions.map((action) => ({ action, resource: "*", effect: "deny" as const })),
  { action: "skill", resource: "browser", effect: "deny" as const },
];
const t3Rules = [{ action: "*", resource: "*", effect: "allow" }, ...mcpRules];
const TITLE = "Prime check";
const sessionInfo = (overrides: Record<string, unknown> = {}) => ({
  id: SESSION,
  title: TITLE,
  permissions: t3Rules,
  projectID: "global",
  model: { id: "big-pickle", providerID: "opencode", variant: "default" },
  cost: 0,
  tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
  time: { created: 1790656601394, updated: 1790656601394 },
  location: { directory: WORK },
  ...overrides,
});
const modelCatalog = {
  location: { directory: WORK },
  data: [
    {
      id: "big-pickle",
      modelID: "big-pickle",
      providerID: "opencode",
      family: "big-pickle",
      name: "Big Pickle",
      compatibility: { reasoningField: "reasoning_content" },
      package: "@opencode/ai/providers/openai-compatible",
      settings: { apiKey: "public", baseURL: "https://opencode.ai/zen/v1", provider: "opencode" },
      capabilities: { tools: true, input: ["text"], output: ["text"] },
      variants: [],
      time: { released: 1760659200000 },
      cost: [{ input: 0, output: 0, cache: { read: 0, write: 0 } }],
      status: "active",
      enabled: true,
      limit: { context: 200000, input: 160000, output: 32000 },
    },
  ],
};

const PROMPT_ID = "msg_0eb735d41001NJee1EvVePJAK5";
const promptAccepted = replyData("session.prompt", {
  id: PROMPT_ID,
  sessionID: SESSION,
  time: { created: 1790656601410 },
  type: "user",
  payload: { text: "hi" },
  delivery: "steer",
});

const noOpenRequests: ReadonlyArray<ProviderReplayEntry> = [
  out("permission.list", { sessionID: SESSION }),
  replyData("permission.list", []),
  out("session.form.list", { sessionID: SESSION }),
  replyData("session.form.list", []),
];

const withInstructions = (
  entries: ReadonlyArray<ProviderReplayEntry>,
): ReadonlyArray<ProviderReplayEntry> => {
  const first = entries.findIndex(
    (entry) =>
      entry.type === "expect_outbound" &&
      typeof entry.frame === "object" &&
      entry.frame !== null &&
      "type" in entry.frame &&
      [
        "session.prompt",
        "session.command",
        "session.compact",
        "command.list",
        "skill.list",
        "rpc.call",
      ].includes(String(entry.frame.type)),
  );
  return first < 0
    ? entries
    : [
        ...entries.slice(0, first),
        out("session.instructions.entry.put", {
          sessionID: SESSION,
          key: "t3-code",
          value: "<any>",
        }),
        reply("session.instructions.entry.put", null),
        ...entries.slice(first),
      ];
};

const opening: ReadonlyArray<ProviderReplayEntry> = [
  out("event.subscribe"),
  out("model.list", "<any>"),
  reply("model.list", modelCatalog),
];
const bigPickle: ModelSelection = { instanceId, model: "opencode/big-pickle" };
const policy = (runtimeMode: "full-access" | "approval-required" = "full-access") => ({
  runtimeMode,
  interactionMode: "default" as const,
  cwd: WORK,
});

const providerThread = (now: DateTime.Utc): OrchestrationV2ProviderThread => ({
  id: ProviderThreadId.make("provider-thread:opencode2-adapter"),
  driver: OPENCODE_PROVIDER,
  providerInstanceId: instanceId,
  providerSessionId: ProviderSessionId.make("provider-session:opencode2-adapter"),
  appThreadId: threadId,
  ownerNodeId: null,
  nativeThreadRef: { driver: OPENCODE_PROVIDER, nativeId: SESSION, strength: "strong" },
  nativeConversationHeadRef: null,
  status: "idle",
  firstRunOrdinal: null,
  lastRunOrdinal: null,
  handoffIds: [],
  forkedFrom: null,
  createdAt: now,
  updatedAt: now,
});

const turnInput = (
  thread: OrchestrationV2ProviderThread,
  modelSelection: ModelSelection = bigPickle,
  runtimeMode: "full-access" | "approval-required" = "full-access",
) => ({
  appThread: {
    title: TITLE,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
  } as OrchestrationV2AppThread,
  threadId,
  runId: RunId.make("run:opencode2-adapter"),
  runOrdinal: 1,
  providerTurnOrdinal: 1,
  attemptId: RunAttemptId.make("attempt:opencode2-adapter"),
  rootNodeId: NodeId.make("node:opencode2-adapter"),
  providerThread: thread,
  message: {
    messageId: MessageId.make("message:opencode2-adapter"),
    text: "hi",
    attachments: [],
    createdBy: "user" as const,
    creationSource: "web" as const,
    scheduledTaskId: undefined,
    senderThreadId: undefined,
  },
  modelSelection,
  runtimePolicy: policy(runtimeMode),
});

const buildPaths = [
  {
    action: "external_directory",
    resource: "/home/.local/share/opencode/tool-output/*",
    effect: "allow",
  },
];
const agentList = {
  location: { directory: WORK },
  data: [
    {
      id: "build",
      name: "Build",
      request: { settings: {}, headers: {}, body: {} },
      description: "The default agent.",
      mode: "primary",
      hidden: false,
      permissions: [{ action: "*", resource: "*", effect: "allow" }, ...buildPaths],
    },
  ],
};
const colorForm = {
  id: "frm_0eb79ab35001fkvFECSh3wYNVD",
  sessionID: SESSION,
  title: "Questions",
  metadata: { kind: "question" },
  fields: [
    {
      key: "q0",
      title: "Color preference",
      description: "Which color do you prefer?",
      type: "string",
      options: [{ value: "Red", label: "Red" }],
      custom: true,
    },
  ],
};

const terminalOf = (runtime: ProviderAdapter.ProviderAdapterSessionRuntime) =>
  runtime.events.pipe(
    Stream.filter(
      (event): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }> =>
        event.type === "turn.terminal",
    ),
    Stream.runHead,
    Effect.map(Option.getOrUndefined),
  );

it.layer(Layer.merge(McpProviderSessions.layer, NodeCrypto.layer))(
  "OpenCode2 adapter (fork)",
  (it) => {
    const childCreated = (child: string) => ({
      sessionID: child,
      slug: "proud-canyon",
      version: "2.0.18",
      projectID: "global",
      parentID: SESSION,
      location: { directory: WORK },
      subpath: "",
      title: "Sleep",
      agent: "general",
      model: { id: "big-pickle", providerID: "opencode", variant: "default" },
    });
    const withLineage = (thread: OrchestrationV2ProviderThread) => ({
      ...turnInput(thread),
      appThread: {
        id: threadId,
        title: TITLE,
        lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
      } as OrchestrationV2AppThread,
    });
    const CHILD = "ses_f1485c529ffea4URrYruwEg0Ja";
    describe("cut-in outcome", () => {
      /** Real client encoding/decoding and SSE routing, with faults only at HTTP. */
      const decodePromptId = (body: HttpClientRequest.HttpClientRequest["body"]) => {
        const sent: { readonly id?: string } =
          body._tag === "Uint8Array" ? JSON.parse(new TextDecoder().decode(body.body)) : {};
        return { id: sent.id ?? PROMPT_ID };
      };
      const cutInHarnessWith = (startSeen: boolean) =>
        Effect.gen(function* () {
          const collected: Array<ProviderAdapter.ProviderAdapterEvent> = [];
          const interrupts: Array<string> = [];
          const prompts: Array<string> = [];
          let changed = yield* Deferred.make<void>();
          const signal = () =>
            Effect.gen(function* () {
              const previous = changed;
              changed = yield* Deferred.make<void>();
              yield* Deferred.succeed(previous, undefined);
            });
          const until = (check: () => boolean): Effect.Effect<void> =>
            Effect.suspend(() => {
              if (check()) return Effect.void;
              return Effect.gen(function* () {
                const next = changed;
                if (check()) return;
                yield* Deferred.await(next);
                yield* until(check);
              });
            });
          let streamController: ReadableStreamDefaultController<Uint8Array>;
          const encoder = new TextEncoder();
          const streams = { count: 0 };
          let sequence = 0;
          const send = (type: string, data: Record<string, unknown>) =>
            Effect.gen(function* () {
              sequence += 1;
              const frame = {
                id: `evt_cutin${sequence}`,
                created: 1,
                type,
                data: type === "session.execution.interrupted" ? { reason: "user", ...data } : data,
                durable: {
                  ...durable.durable,
                  seq: sequence,
                  version: type === "session.tool.success" ? 2 : 1,
                },
              };
              yield* decodeCutInFrame(frame).pipe(Effect.orDie);
              streamController.enqueue(encoder.encode(`data: ${JSON.stringify(frame)}\n\n`));
            });
          const json = (body: unknown, status = 200) =>
            new Response(JSON.stringify(body), {
              status,
              headers: { "content-type": "application/json" },
            });
          const transport = {
            interrupt: (sessionID: string): Effect.Effect<Response> =>
              send("session.execution.interrupted", { sessionID }).pipe(
                Effect.as(json({ interrupted: true })),
              ),
            /** Runs before the reply that lists the running sessions. */
            beforeActive: Effect.void as Effect.Effect<unknown>,
          };
          const http = HttpClient.make((request, url) =>
            Effect.gen(function* () {
              const path = url.pathname;
              if (path === "/api/event") {
                const stream = new ReadableStream<Uint8Array>({
                  start(controller) {
                    streamController = controller;
                  },
                });
                streams.count += 1;
                yield* signal();
                return HttpClientResponse.fromWeb(
                  request,
                  new Response(stream, { headers: { "content-type": "text/event-stream" } }),
                );
              }
              let response: Response;
              const session = /^\/api\/session\/([^/]+)(.*)$/.exec(path);
              if (session?.[2] === "/interrupt") {
                const sessionID = session[1]!;
                interrupts.push(sessionID);
                yield* signal();
                response = yield* transport.interrupt(sessionID);
              } else if (session?.[2] === "/prompt") {
                prompts.push(session[1]!);
                const { id } = decodePromptId(request.body);
                response = json({
                  data: {
                    ...sessionInfo(),
                    id,
                    sessionID: SESSION,
                    type: "user",
                    payload: { text: "hi" },
                    delivery: "steer",
                  },
                });
              } else if (path === "/api/model") {
                response = json(modelCatalog);
              } else if (path === "/api/shell/sh_1/output") {
                response = json({ data: { output: "", cursor: 0, size: 0, truncated: false } });
              } else if (path === "/api/session/active") {
                yield* transport.beforeActive;
                response = json({ data: {} });
              } else if (session?.[2] === "/message") {
                response = json({ data: [], cursor: {} });
              } else if (session?.[2] === "") {
                response = json({ data: sessionInfo() });
              } else if (session?.[2] === "/background") {
                response = new Response(null, { status: 204 });
              } else if (session?.[2] === "/permission" || session?.[2] === "/form") {
                response = json({ data: [] });
              } else if (path.includes("/instructions/entries/") || path.endsWith("/reply")) {
                response = new Response(null, { status: 204 });
              } else {
                return yield* Effect.die(
                  new Error(`Unexpected cut-in HTTP request: ${request.method} ${path}`),
                );
              }
              return HttpClientResponse.fromWeb(request, response);
            }),
          );
          const native = yield* OpenCode2Client.make.pipe(
            Effect.provideService(HttpClient.HttpClient, http),
          );
          const connection = {
            ...(yield* native.connect({ baseUrl: "http://opencode2.cutin", password: "replay" })),
            url: "http://opencode2.cutin",
            version: "2.0.18",
            external: false,
            environment: {},
          };
          const adapter = yield* OpenCode2AdapterV2.make(instanceId).pipe(
            Effect.provideService(OpenCode2Server.OpenCode2Server, {
              withConnection: (use) => use(connection),
              forget: Effect.void,
              closeIdle: Effect.void,
              isRunning: Effect.succeed(false),
              connections: Stream.empty,
            }),
          );
          const runtime = yield* adapter.openSession({
            threadId,
            providerSessionId: ProviderSessionId.make("provider-session:opencode2-adapter"),
            modelSelection: bigPickle,
            runtimePolicy: policy(),
          });
          yield* runtime.events.pipe(
            Stream.runForEach((event) =>
              Effect.gen(function* () {
                collected.push(event);
                yield* signal();
              }),
            ),
            Effect.forkScoped,
          );
          const thread = yield* runtime.resumeThread({
            providerThread: providerThread(yield* DateTime.now),
            threadId,
            modelSelection: bigPickle,
            runtimePolicy: policy(),
          });
          yield* runtime.startTurn(withLineage(thread));
          if (startSeen) yield* send("session.execution.started", { sessionID: SESSION });
          const launch = (parent: string, child: string, id: string, attach = true) =>
            Effect.gen(function* () {
              const tool = { sessionID: parent, assistantMessageID: `msg_${parent}`, id };
              yield* send("session.tool.input.started", { ...tool, name: "subagent" });
              yield* send("session.tool.called", {
                ...tool,
                name: "subagent",
                input: { prompt: "sleep", description: id, background: true },
                executed: false,
              });
              yield* send("session.created", { ...childCreated(child), parentID: parent });
              if (attach) {
                yield* send("session.tool.progress", {
                  ...tool,
                  metadata: { sessionID: child, status: "running" },
                });
                yield* send("session.execution.started", { sessionID: child });
              }
              // A visible frame after the launch is an ordered-stream milestone.
              yield* send("session.text.ended", {
                sessionID: parent,
                assistantMessageID: `msg_${id}`,
                ordinal: 0,
                text: id,
              });
              yield* until(() =>
                collected.some(
                  (event) => event.type === "message.updated" && event.message.text === id,
                ),
              );
            });
          const cutIn = () =>
            runtime.interruptTurn({
              providerThread: thread,
              providerTurnId: yieldProviderTurnId,
              requestRuntimeRestart: true,
              replacementFollows: true,
            });
          const yieldProviderTurnId = yield* providerTurnId;
          const terminals = () => collected.filter((event) => event.type === "turn.terminal");
          const report = (parent: string, child: string, state = "completed") =>
            send("session.inbox.enqueued", {
              sessionID: parent,
              inboxID: `msg_report_${child}`,
              item: {
                type: "synthetic",
                delivery: "steer",
                payload: {
                  text: "NATURAL_RESULT",
                  metadata: { source: "subagent", childID: child, state },
                },
              },
            });
          return {
            runtime,
            thread,
            collected,
            interrupts,
            prompts,
            transport,
            json,
            send,
            until,
            launch,
            cutIn,
            terminals,
            report,
            streams,
            disconnect: Effect.sync(() => streamController.close()),
          };
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              TestProviderHost.layer().pipe(
                Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
              ),
              IdAllocator.layer,
            ).pipe(Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
          ),
        );
      const cutInHarness = cutInHarnessWith(true);

      it.effect(
        "retains a failed child's tail and answerable question, then retries without a second root interrupt",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.launch(SESSION, CHILD, "child-a");
            h.transport.interrupt = (id) =>
              id === CHILD
                ? Effect.succeed(h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500))
                : h
                    .send("session.execution.interrupted", { sessionID: id })
                    .pipe(Effect.as(h.json({ interrupted: true })));
            const first = yield* h.cutIn().pipe(Effect.exit);
            assert.isTrue(
              Exit.isFailure(first),
              "unconfirmed child cancellation must fail the cut-in",
            );
            assert.lengthOf(h.terminals(), 0);
            assert.isTrue(yield* h.runtime.hasPendingBackgroundWork!);
            const refused = yield* h.runtime
              .startTurn({
                ...withLineage(h.thread),
                attemptId: RunAttemptId.make("attempt:replacement"),
              })
              .pipe(Effect.exit);
            assert.isTrue(Exit.isFailure(refused), "a retained hold must refuse replacement");
            assert.lengthOf(h.prompts, 1);
            yield* h.send("session.tool.input.started", {
              sessionID: CHILD,
              assistantMessageID: "msg_tail",
              id: "child-tool",
              name: "shell",
            });
            yield* h.send("session.tool.success", {
              sessionID: CHILD,
              assistantMessageID: "msg_tail",
              id: "child-tool",
              content: [{ type: "text", text: "CHILD_PARTIAL" }],
              metadata: {},
              executed: false,
            });
            yield* h.send("form.created", { form: { ...colorForm, sessionID: CHILD } });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "runtime_request.updated" &&
                  event.runtimeRequest.status === "pending",
              ),
            );
            assert.equal(
              h.collected.filter(
                (event) =>
                  event.type === "turn_item.updated" &&
                  event.turnItem.type === "command_execution" &&
                  event.turnItem.output === "CHILD_PARTIAL",
              ).length,
              1,
            );
            const question = h.collected.find(
              (event) =>
                event.type === "runtime_request.updated" &&
                event.runtimeRequest.status === "pending",
            );
            assert.equal(question?.type, "runtime_request.updated");
            if (question?.type !== "runtime_request.updated") return;
            yield* h.runtime.respondToRuntimeRequest({
              requestId: question.runtimeRequest.id,
              answers: { q0: ["Red"] },
            });
            h.transport.interrupt = (id) =>
              h
                .send("session.execution.interrupted", { sessionID: id })
                .pipe(Effect.as(h.json({ interrupted: true })));
            yield* h.cutIn();
            yield* h.until(() => h.terminals().length === 1);
            assert.deepEqual(h.interrupts, [SESSION, CHILD, CHILD]);
            assert.isFalse(yield* h.runtime.hasPendingBackgroundWork!);
            const terminalAt = h.collected.findIndex((event) => event.type === "turn.terminal");
            const ends = h.collected.flatMap((event, index) =>
              event.type === "subagent.updated" && event.subagent.status === "interrupted"
                ? [index]
                : [],
            );
            assert.lengthOf(ends, 1);
            assert.isBelow(ends[0]!, terminalAt);
          }).pipe(Effect.scoped),
      );

      it.effect("completes while a shell that a steer moved to the background keeps running", () =>
        Effect.gen(function* () {
          const h = yield* cutInHarness;
          const tool = { sessionID: SESSION, assistantMessageID: "msg_shell", id: "call-shell" };
          yield* h.send("session.tool.input.started", { ...tool, name: "shell" });
          yield* h.send("session.tool.called", {
            ...tool,
            name: "shell",
            input: { command: "sleep 90" },
            executed: false,
          });
          yield* h.send("session.tool.progress", { ...tool, metadata: { shellID: "sh_1" } });
          yield* h.runtime.steerTurn({
            threadId,
            runId: turnInput(h.thread).runId,
            providerThread: h.thread,
            providerTurnId: yield* providerTurnId,
            message: {
              messageId: MessageId.make("message:steer"),
              text: "follow up",
              attachments: [],
              createdBy: "user",
              creationSource: "web",
            },
          });
          yield* h.send("session.tool.success", {
            ...tool,
            content: [{ type: "text", text: "Moved to the background" }],
            metadata: { shellID: "sh_1", status: "running" },
            executed: false,
          });
          const shellTasks = () =>
            h.collected.flatMap((event) =>
              event.type === "provider_thread.updated"
                ? [event.providerThread.pendingBackgroundTasks ?? []]
                : [],
            );
          yield* h.until(() => shellTasks().at(-1)?.length === 1);
          yield* h.cutIn();
          yield* h.until(() => h.terminals().length === 1);
          assert.deepEqual(h.interrupts, [SESSION]);
          assert.deepInclude(shellTasks().at(-1)?.[0], { taskId: "sh_1", awaited: true });
        }).pipe(Effect.scoped),
      );

      it.effect(
        "treats a child request timeout as unconfirmed and releases naturally after the failed attempt",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.launch(SESSION, CHILD, "child-a");
            h.transport.interrupt = (id) =>
              id === CHILD
                ? Effect.never
                : h
                    .send("session.execution.interrupted", { sessionID: id })
                    .pipe(Effect.as(h.json({ interrupted: true })));
            const attempt = yield* h.cutIn().pipe(Effect.exit, Effect.forkScoped);
            yield* h.until(() => h.interrupts.includes(CHILD));
            yield* TestClock.adjust("11 seconds");
            assert.isTrue(Exit.isFailure(yield* Fiber.join(attempt)));
            assert.lengthOf(h.terminals(), 0);
            yield* h.send("session.execution.succeeded", { sessionID: CHILD });
            yield* h.report(SESSION, CHILD);
            yield* h.until(() => h.terminals().length === 1);
            assert.deepEqual(h.interrupts, [SESSION, CHILD]);
            yield* h.send("session.execution.succeeded", { sessionID: CHILD });
            yield* h.send("session.model.selected", {
              sessionID: SESSION,
              model: { providerID: "opencode", id: "big-pickle", variant: "done" },
            });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "provider_thread.updated" &&
                  event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                    "done",
              ),
            );
            assert.lengthOf(h.terminals(), 1);
          }).pipe(Effect.scoped, Effect.provide(TestClock.layer())),
      );

      it.effect(
        "a normal Stop releases a retained cut-in even when its child is still unreachable",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.launch(SESSION, CHILD, "child-a");
            h.transport.interrupt = (id) =>
              id === CHILD
                ? Effect.succeed(h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500))
                : h
                    .send("session.execution.interrupted", { sessionID: id })
                    .pipe(Effect.as(h.json({ interrupted: true })));
            assert.isTrue(Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)));
            yield* h.runtime.interruptTurn({
              providerThread: h.thread,
              providerTurnId: yield* providerTurnId,
              requestRuntimeRestart: true,
            });
            yield* h.until(() => h.terminals().length === 1);
            assert.isTrue(yield* h.runtime.hasPendingBackgroundWork!);
            assert.deepEqual(h.interrupts, [SESSION, CHILD, CHILD]);
          }).pipe(Effect.scoped),
      );

      // Deleting a thread stops its work like this, and its session can be imported meanwhile.
      it.effect(
        "stopping a deleted thread's cut-in leaves the work of a thread that took its session",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            const second = `${CHILD.slice(0, -1)}b`;
            yield* h.launch(SESSION, CHILD, "child-a");
            yield* h.launch(SESSION, second, "child-b");
            h.transport.interrupt = () => Effect.never;
            const cutIn = yield* h.cutIn().pipe(Effect.exit, Effect.forkScoped);
            yield* h.until(() => h.interrupts.length === 1);
            yield* TestClock.adjust("11 seconds");
            assert.isTrue(Exit.isFailure(yield* Fiber.join(cutIn)));

            const importer = ThreadId.make("thread:importer");
            h.transport.interrupt = (id) =>
              (id === CHILD
                ? h.runtime
                    .resumeThread({
                      providerThread: { ...h.thread, appThreadId: importer },
                      threadId: importer,
                      modelSelection: bigPickle,
                      runtimePolicy: policy(),
                    })
                    .pipe(Effect.orDie)
                : Effect.void
              ).pipe(
                Effect.andThen(h.send("session.execution.interrupted", { sessionID: id })),
                Effect.as(h.json({ interrupted: true })),
              );
            yield* h.runtime.interruptTurn({
              providerThread: h.thread,
              providerTurnId: yield* providerTurnId,
              requestRuntimeRestart: true,
            });
            // The held turn is still the deleted thread's own, so its root stops too.
            assert.deepEqual(h.interrupts, [SESSION, CHILD, SESSION]);
          }).pipe(Effect.scoped, Effect.provide(TestClock.layer())),
      );

      it.effect("keeps a child whose no-op cancellation reply does not confirm its end", () =>
        Effect.gen(function* () {
          const h = yield* cutInHarness;
          yield* h.launch(SESSION, CHILD, "child-a");
          h.transport.interrupt = (id) =>
            id === CHILD
              ? Effect.succeed(h.json({ interrupted: false }))
              : h
                  .send("session.execution.interrupted", { sessionID: id })
                  .pipe(Effect.as(h.json({ interrupted: true })));
          assert.isTrue(
            Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)),
            "a no-op reply must not confirm cancellation of a live native child",
          );
          assert.lengthOf(h.terminals(), 0);
          assert.isTrue(yield* h.runtime.hasPendingBackgroundWork!);
          yield* h.send("session.execution.succeeded", { sessionID: CHILD });
          yield* h.until(() => h.terminals().length === 1);
          assert.deepEqual(h.interrupts, [SESSION, CHILD]);
          const child = h.collected.findLast(
            (event) => event.type === "subagent.updated" && event.subagent.title === "child-a",
          );
          assert.equal(child?.type === "subagent.updated" && child.subagent.status, "completed");
        }).pipe(Effect.scoped),
      );

      it.effect(
        "releases after five failed cancellations from a factual parent report even if the child's execution end was lost",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.launch(SESSION, CHILD, "child-a");
            h.transport.interrupt = (id) =>
              id === CHILD
                ? Effect.succeed(h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500))
                : h
                    .send("session.execution.interrupted", { sessionID: id })
                    .pipe(Effect.as(h.json({ interrupted: true })));
            for (let attempt = 0; attempt < 5; attempt += 1) {
              assert.isTrue(Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)));
              assert.lengthOf(h.terminals(), 0);
            }
            yield* h.report(SESSION, CHILD);
            yield* h.send("session.model.selected", {
              sessionID: SESSION,
              model: { providerID: "opencode", id: "big-pickle", variant: "reported" },
            });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "provider_thread.updated" &&
                  event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                    "reported",
              ),
            );
            assert.lengthOf(
              h.terminals(),
              1,
              "a factual report must release the retained owner without another retry",
            );
            assert.deepEqual(h.interrupts, [SESSION, CHILD, CHILD, CHILD, CHILD, CHILD]);
            assert.isFalse(yield* h.runtime.hasPendingBackgroundWork!);
            assert.equal(
              h.collected.filter(
                (event) =>
                  event.type === "provider_turn.updated" &&
                  event.providerTurn.nativeTurnRef?.nativeId === `${CHILD}:turn:1` &&
                  event.providerTurn.status === "completed",
              ).length,
              1,
            );
          }).pipe(Effect.scoped),
      );

      it.effect.each(["cut-in", "Stop"] as const)(
        "retries an unacknowledged root timeout through %s instead of admitting replacement",
        (retry) =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            h.transport.interrupt = () => Effect.never;
            const first = yield* h.cutIn().pipe(Effect.exit, Effect.forkScoped);
            yield* h.until(() => h.interrupts.length === 1);
            yield* TestClock.adjust("11 seconds");
            assert.isTrue(Exit.isFailure(yield* Fiber.join(first)));
            assert.lengthOf(h.terminals(), 0);
            assert.isTrue(yield* h.runtime.hasPendingBackgroundWork!);
            h.transport.interrupt = (id) =>
              h
                .send("session.execution.interrupted", { sessionID: id })
                .pipe(Effect.as(h.json({ interrupted: true })));
            if (retry === "cut-in") yield* h.cutIn();
            else
              yield* h.runtime.interruptTurn({
                providerThread: h.thread,
                providerTurnId: yield* providerTurnId,
                requestRuntimeRestart: true,
              });
            yield* h.until(() => h.terminals().length === 1);
            assert.deepEqual(h.interrupts, [SESSION, SESSION]);
          }).pipe(Effect.scoped, Effect.provide(TestClock.layer())),
      );

      it.effect(
        "keeps an acknowledged root's missing terminal held through failed cleanup and absorbs its late end once",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.launch(SESSION, CHILD, "child-a");
            h.transport.interrupt = (id) =>
              Effect.succeed(
                id === CHILD
                  ? h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500)
                  : h.json({ interrupted: true }),
              );
            const first = yield* h.cutIn().pipe(Effect.exit, Effect.forkScoped);
            yield* h.until(() => h.interrupts.includes(SESSION));
            yield* TestClock.adjust("11 seconds");
            assert.isTrue(Exit.isFailure(yield* Fiber.join(first)));
            assert.lengthOf(h.terminals(), 0);
            h.transport.interrupt = () => Effect.succeed(h.json({ interrupted: true }));
            yield* h.cutIn();
            yield* h.until(() => h.terminals().length === 1);
            assert.deepEqual(h.interrupts, [SESSION, CHILD, CHILD]);
            yield* h.send("session.execution.interrupted", { sessionID: SESSION });
            yield* h.send("session.execution.interrupted", { sessionID: CHILD });
            yield* h.send("session.model.selected", {
              sessionID: SESSION,
              model: { providerID: "opencode", id: "big-pickle", variant: "late-end" },
            });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "provider_thread.updated" &&
                  event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                    "late-end",
              ),
            );
            assert.lengthOf(h.terminals(), 1);
            assert.equal(
              h.collected.filter(
                (event) =>
                  event.type === "subagent.updated" && event.subagent.status === "interrupted",
              ).length,
              1,
            );
          }).pipe(Effect.scoped, Effect.provide(TestClock.layer())),
      );

      it.effect("keeps an unreached nested child observable beneath its reached parent", () =>
        Effect.gen(function* () {
          const h = yield* cutInHarness;
          const nested = "ses_nested000000000000000";
          yield* h.launch(SESSION, CHILD, "child-a");
          yield* h.launch(CHILD, nested, "nested-b");
          h.transport.interrupt = (id) =>
            id === nested
              ? Effect.succeed(h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500))
              : h
                  .send("session.execution.interrupted", { sessionID: id })
                  .pipe(Effect.as(h.json({ interrupted: true })));
          assert.isTrue(Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)));
          assert.lengthOf(h.terminals(), 0);
          for (const title of ["child-a", "nested-b"]) {
            const row = h.collected.findLast(
              (event) => event.type === "subagent.updated" && event.subagent.title === title,
            );
            assert.equal(
              row?.type === "subagent.updated" ? row.subagent.status : undefined,
              "running",
            );
          }
          yield* h.send("form.created", { form: { ...colorForm, sessionID: nested } });
          yield* h.until(() =>
            h.collected.some(
              (event) =>
                event.type === "runtime_request.updated" &&
                event.runtimeRequest.status === "pending",
            ),
          );
          const question = h.collected.find(
            (event) =>
              event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending",
          );
          assert.equal(question?.type, "runtime_request.updated");
          if (question?.type !== "runtime_request.updated") return;
          yield* h.runtime.respondToRuntimeRequest({
            requestId: question.runtimeRequest.id,
            answers: { q0: ["Red"] },
          });
          yield* h.send("session.execution.succeeded", { sessionID: nested });
          yield* h.until(() => h.terminals().length === 1);
          assert.deepEqual(h.interrupts, [SESSION, CHILD, nested]);
          const ends = h.collected.filter(
            (event) => event.type === "subagent.updated" && event.subagent.status !== "running",
          );
          assert.equal(
            ends.filter(
              (event) =>
                event.type === "subagent.updated" &&
                event.subagent.title === "child-a" &&
                event.subagent.status === "interrupted",
            ).length,
            1,
          );
          assert.equal(
            ends.filter(
              (event) =>
                event.type === "subagent.updated" &&
                event.subagent.title === "nested-b" &&
                event.subagent.status === "completed",
            ).length,
            1,
          );
        }).pipe(Effect.scoped),
      );

      it.effect(
        "locally ends an acknowledged busy child follow-up before the held root terminal",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.launch(SESSION, CHILD, "child-a");
            yield* h.send("session.execution.succeeded", { sessionID: CHILD });
            yield* h.report(SESSION, CHILD);
            yield* h.send("session.execution.started", { sessionID: CHILD });
            yield* h.send("session.tool.input.started", {
              sessionID: CHILD,
              assistantMessageID: "msg_followup",
              id: "follow-up-tool",
              name: "shell",
            });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "turn_item.updated" &&
                  event.turnItem.nativeItemRef?.nativeId === `${CHILD}:turn:2:tool:follow-up-tool`,
              ),
            );
            h.transport.interrupt = (id) =>
              id === CHILD
                ? Effect.succeed(h.json({ interrupted: true }))
                : h
                    .send("session.execution.interrupted", { sessionID: id })
                    .pipe(Effect.as(h.json({ interrupted: true })));
            yield* h.cutIn();
            yield* h.until(() => h.terminals().length === 1);
            assert.deepEqual(h.interrupts, [SESSION, CHILD]);
            const rootAt = h.collected.findIndex((event) => event.type === "turn.terminal");
            const childEnds = h.collected.flatMap((event, index) =>
              event.type === "provider_turn.updated" &&
              event.providerTurn.nativeTurnRef?.nativeId === `${CHILD}:turn:2` &&
              event.providerTurn.status === "interrupted"
                ? [index]
                : [],
            );
            assert.lengthOf(childEnds, 1);
            assert.isBelow(childEnds[0]!, rootAt);
            assert.equal(
              h.collected.filter(
                (event) =>
                  event.type === "turn_item.updated" &&
                  event.turnItem.nativeItemRef?.nativeId ===
                    `${CHILD}:turn:2:tool:follow-up-tool` &&
                  event.turnItem.status === "interrupted",
              ).length,
              1,
            );
            assert.isFalse(yield* h.runtime.hasPendingBackgroundWork!);
          }).pipe(Effect.scoped),
      );

      it.effect("reconciles a held cut-in whose child ended while the event stream was down", () =>
        Effect.gen(function* () {
          const h = yield* cutInHarness;
          yield* h.launch(SESSION, CHILD, "child-a");
          h.transport.interrupt = (id) =>
            id === CHILD
              ? Effect.succeed(h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500))
              : h
                  .send("session.execution.interrupted", { sessionID: id })
                  .pipe(Effect.as(h.json({ interrupted: true })));
          assert.isTrue(Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)));
          yield* h.disconnect;
          yield* h.until(() => h.streams.count === 2);
          yield* h.send("session.model.selected", {
            sessionID: SESSION,
            model: { providerID: "opencode", id: "big-pickle", variant: "reconnected" },
          });
          yield* h.until(() =>
            h.collected.some(
              (event) =>
                event.type === "provider_thread.updated" &&
                event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                  "reconnected",
            ),
          );
          assert.lengthOf(
            h.terminals(),
            1,
            "reconciliation must release the held turn when the native session is gone",
          );
          assert.isFalse(yield* h.runtime.hasPendingBackgroundWork!);
        }).pipe(Effect.scoped),
      );

      it.effect("retains a busy root follow-up whose cancellation was not confirmed", () =>
        Effect.gen(function* () {
          const h = yield* cutInHarness;
          yield* h.launch(SESSION, CHILD, "child-a");
          let rootRequests = 0;
          h.transport.interrupt = (id) =>
            Effect.gen(function* () {
              if (id === SESSION) {
                rootRequests += 1;
                if (rootRequests > 1)
                  return h.json(
                    { _tag: "UnknownError", message: "follow-up interrupt failed" },
                    500,
                  );
                yield* h.send("session.execution.interrupted", { sessionID: SESSION });
              } else {
                yield* h.send("session.execution.interrupted", { sessionID: CHILD });
                yield* h.report(SESSION, CHILD);
                yield* h.send("session.execution.started", { sessionID: SESSION });
                yield* h.send("session.model.selected", {
                  sessionID: CHILD,
                  model: { providerID: "opencode", id: "big-pickle", variant: "wake-ready" },
                });
                yield* h.until(() =>
                  h.collected.some(
                    (event) =>
                      event.type === "provider_thread.updated" &&
                      event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                        "wake-ready",
                  ),
                );
              }
              return h.json({ interrupted: true });
            });
          assert.isTrue(
            Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)),
            "a live follow-up must participate in the same cancellation barrier",
          );
          assert.lengthOf(h.terminals(), 0);
          assert.deepEqual(h.interrupts, [SESSION, CHILD, SESSION]);
          yield* h.send("session.execution.succeeded", { sessionID: SESSION });
          yield* h.until(() => h.terminals().length === 1);
        }).pipe(Effect.scoped),
      );

      it.effect(
        "keeps an unreached child follow-up's question answerable after its original call ended",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.launch(SESSION, CHILD, "child-a");
            yield* h.send("session.execution.succeeded", { sessionID: CHILD });
            yield* h.report(SESSION, CHILD);
            yield* h.send("session.execution.started", { sessionID: CHILD });
            yield* h.send("session.model.selected", {
              sessionID: CHILD,
              model: { providerID: "opencode", id: "big-pickle", variant: "follow-up" },
            });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "provider_thread.updated" &&
                  event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                    "follow-up",
              ),
            );
            h.transport.interrupt = (id) =>
              id === CHILD
                ? Effect.succeed(h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500))
                : h
                    .send("session.execution.interrupted", { sessionID: id })
                    .pipe(Effect.as(h.json({ interrupted: true })));
            assert.isTrue(Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)));
            yield* h.send("form.created", { form: { ...colorForm, sessionID: CHILD } });
            yield* h.send("session.model.selected", {
              sessionID: CHILD,
              model: { providerID: "opencode", id: "big-pickle", variant: "asked" },
            });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "provider_thread.updated" &&
                  event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                    "asked",
              ),
            );
            const question = h.collected.find(
              (event) =>
                event.type === "runtime_request.updated" &&
                event.runtimeRequest.status === "pending",
            );
            assert.equal(
              question?.type,
              "runtime_request.updated",
              "the held owner must still expose the follow-up's question",
            );
            if (question?.type !== "runtime_request.updated") return;
            yield* h.runtime.respondToRuntimeRequest({
              requestId: question.runtimeRequest.id,
              answers: { q0: ["Red"] },
            });
            yield* h.send("session.execution.succeeded", { sessionID: CHILD });
            yield* h.until(() => h.terminals().length === 1);
            assert.deepEqual(h.interrupts, [SESSION, CHILD]);
          }).pipe(Effect.scoped),
      );

      it.effect("does not treat a no-op root reply as cancellation of an already sent prompt", () =>
        Effect.gen(function* () {
          const h = yield* cutInHarness;
          h.transport.interrupt = () => Effect.succeed(h.json({ interrupted: false }));
          const cutIn = yield* h.cutIn().pipe(Effect.exit, Effect.forkScoped);
          yield* h.until(() => h.interrupts.length === 1);
          yield* TestClock.adjust("11 seconds");
          assert.isTrue(
            Exit.isFailure(yield* Fiber.join(cutIn)),
            "nothing running is not an acknowledgement that a sent prompt was stopped",
          );
          assert.lengthOf(h.terminals(), 0);
          yield* h.send("session.execution.succeeded", { sessionID: SESSION });
          yield* h.until(() => h.terminals().length === 1);
          assert.equal(h.terminals()[0]?.status, "completed");
        }).pipe(Effect.scoped, Effect.provide(TestClock.layer())),
      );

      it.effect(
        "asks for no run when a cut-in's late start arrives after the stream reconnected",
        () =>
          Effect.gen(function* () {
            const offers: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
            const h = yield* cutInHarnessWith(false).pipe(
              Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
                offer: (request) => Effect.sync(() => void offers.push(request)),
                take: Effect.never,
              }),
            );
            const [reading, resume] = [yield* Deferred.make<void>(), yield* Deferred.make<void>()];
            h.transport.beforeActive = Deferred.succeed(reading, undefined).pipe(
              Effect.andThen(Deferred.await(resume)),
            );
            h.transport.interrupt = () => Effect.succeed(h.json({ interrupted: true }));
            yield* h.disconnect;
            yield* Deferred.await(reading);
            const cutting = yield* h.cutIn().pipe(Effect.forkScoped);
            yield* h.until(() => h.interrupts.includes(SESSION));
            yield* Effect.yieldNow;
            yield* TestClock.adjust("11 seconds");
            yield* Fiber.join(cutting);
            assert.lengthOf(h.terminals(), 1);
            yield* Deferred.succeed(resume, undefined);
            yield* h.send("session.execution.started", { sessionID: SESSION });
            yield* h.send("session.execution.interrupted", { sessionID: SESSION });
            yield* h.send("session.model.selected", {
              sessionID: SESSION,
              model: { providerID: "opencode", id: "big-pickle", variant: "after" },
            });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "provider_thread.updated" &&
                  event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                    "after",
              ),
            );
            assert.lengthOf(offers, 0);
          }).pipe(Effect.scoped, Effect.provide(TestClock.layer())),
      );

      it.effect(
        "interrupts the root before a parallel fixed-point cohort with late nested and announced children",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            const sibling = "ses_sibling00000000000000";
            const nested = "ses_nested000000000000000";
            yield* h.launch(SESSION, CHILD, "child-a");
            const release = yield* Deferred.make<void>();
            h.transport.interrupt = (id) =>
              Effect.gen(function* () {
                if (id === SESSION) {
                  // Native work admitted after the stop request but before execution end.
                  yield* h.launch(SESSION, sibling, "child-b");
                }
                if (id === CHILD) {
                  yield* h.launch(CHILD, nested, "nested-c", false);
                  yield* Deferred.await(release);
                }
                if (id === sibling) yield* Deferred.succeed(release, undefined);
                yield* h.send("session.execution.interrupted", { sessionID: id });
                return h.json({ interrupted: true });
              });
            const cutting = yield* h.cutIn().pipe(Effect.forkScoped);
            yield* h.until(() => h.interrupts.includes(CHILD));
            assert.equal(
              h.interrupts[0],
              SESSION,
              "foreground cancellation must precede the blocked child request",
            );
            yield* Fiber.join(cutting);
            yield* h.until(() => h.terminals().length === 1);
            assert.deepEqual(h.interrupts, [SESSION, CHILD, sibling, nested]);
            assert.isFalse(yield* h.runtime.hasPendingBackgroundWork!);
            assert.equal(
              h.collected.filter(
                (event) =>
                  event.type === "subagent.updated" && event.subagent.status === "interrupted",
              ).length,
              3,
            );
          }).pipe(Effect.scoped),
      );

      it.effect("keeps one factual report for every joined call during a retained cut-in", () =>
        Effect.gen(function* () {
          const h = yield* cutInHarness;
          yield* h.launch(SESSION, CHILD, "joined-a");
          yield* h.launch(SESSION, CHILD, "joined-b");
          h.transport.interrupt = (id) =>
            id === CHILD
              ? Effect.succeed(h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500))
              : h
                  .send("session.execution.interrupted", { sessionID: id })
                  .pipe(Effect.as(h.json({ interrupted: true })));
          assert.isTrue(Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)));
          assert.lengthOf(h.terminals(), 0);
          yield* h.report(SESSION, CHILD);
          yield* h.until(() => h.terminals().length === 1);
          const terminalAt = h.collected.findIndex((event) => event.type === "turn.terminal");
          for (const title of ["joined-a", "joined-b"]) {
            const ends = h.collected.filter(
              (event) =>
                event.type === "subagent.updated" &&
                event.subagent.title === title &&
                event.subagent.status === "completed",
            );
            assert.lengthOf(ends, 1);
            assert.equal(
              ends[0]?.type === "subagent.updated" && ends[0].subagent.result,
              "NATURAL_RESULT",
            );
            assert.isBelow(h.collected.indexOf(ends[0]!), terminalAt);
          }
          assert.deepEqual(h.interrupts, [SESSION, CHILD]);
          assert.isFalse(yield* h.runtime.hasPendingBackgroundWork!);
        }).pipe(Effect.scoped),
      );

      it.effect.each(["acknowledged", "natural", "report", "unknown-report"] as const)(
        "keeps native wake cleanup's unreached child in the cut-in cohort until %s completion",
        (ending) =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.send("session.execution.succeeded", { sessionID: SESSION });
            yield* h.until(() => h.terminals().length === 1);
            // This execution has no T3 turn. Its child belongs to its buffered wake.
            yield* h.send("session.execution.started", { sessionID: SESSION });
            yield* h.send("session.created", childCreated(CHILD));
            yield* h.send("session.execution.started", { sessionID: CHILD });
            yield* h.send("session.execution.succeeded", { sessionID: SESSION });
            yield* h.send("session.model.selected", {
              sessionID: SESSION,
              model: { providerID: "opencode", id: "big-pickle", variant: "wake-held" },
            });
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "provider_thread.updated" &&
                  event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                    "wake-held",
              ),
            );
            h.transport.interrupt = () =>
              Effect.succeed(h.json({ _tag: "UnknownError", message: "interrupt failed" }, 500));
            yield* h.runtime.interruptTurn({
              providerThread: h.thread,
              providerTurnId: yield* providerTurnId,
              requestRuntimeRestart: true,
            });
            assert.deepEqual(h.interrupts, [CHILD]);
            assert.isTrue(
              Exit.isFailure(yield* h.cutIn().pipe(Effect.exit)),
              "a child the native wake cleanup could not stop must block the cut-in",
            );
            assert.isTrue(yield* h.runtime.hasPendingBackgroundWork!);
            if (ending === "unknown-report") {
              yield* h.report(SESSION, CHILD, "running");
              yield* h.send("session.model.selected", {
                sessionID: SESSION,
                model: { providerID: "opencode", id: "big-pickle", variant: "wake-unknown" },
              });
              yield* h.until(() =>
                h.collected.some(
                  (event) =>
                    event.type === "provider_thread.updated" &&
                    event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                      "wake-unknown",
                ),
              );
              assert.isTrue(yield* h.runtime.hasPendingBackgroundWork!);
            }
            if (ending === "acknowledged" || ending === "unknown-report") {
              h.transport.interrupt = () => Effect.succeed(h.json({ interrupted: true }));
              yield* h.cutIn();
            } else {
              if (ending === "natural") {
                yield* h.send("session.execution.succeeded", { sessionID: CHILD });
              } else {
                yield* h.report(SESSION, CHILD);
              }
              yield* h.send("session.model.selected", {
                sessionID: SESSION,
                model: { providerID: "opencode", id: "big-pickle", variant: "wake-ended" },
              });
              yield* h.until(() =>
                h.collected.some(
                  (event) =>
                    event.type === "provider_thread.updated" &&
                    event.providerThread.nativeMetadata?.modelSelection?.options?.[0]?.value ===
                      "wake-ended",
                ),
              );
            }
            assert.isFalse(yield* h.runtime.hasPendingBackgroundWork!);
            const requests = [...h.interrupts];
            yield* h.cutIn();
            assert.deepEqual(
              h.interrupts,
              requests,
              "reached wake children must not be rediscovered",
            );
            assert.deepEqual(
              requests,
              ending === "acknowledged" || ending === "unknown-report"
                ? [CHILD, CHILD, CHILD]
                : [CHILD, CHILD],
            );
            assert.lengthOf(h.terminals(), 1);
            assert.equal(h.terminals()[0]?.status, "completed");
          }).pipe(Effect.scoped),
      );

      it.effect(
        "stops a captured completed target's background without rewriting the completed root",
        () =>
          Effect.gen(function* () {
            const h = yield* cutInHarness;
            yield* h.launch(SESSION, CHILD, "child-a");
            yield* h.send("session.execution.succeeded", { sessionID: SESSION });
            yield* h.until(() => h.terminals().length === 1);
            assert.equal(h.terminals()[0]?.status, "completed");
            yield* h.cutIn();
            yield* h.until(() =>
              h.collected.some(
                (event) =>
                  event.type === "subagent.updated" && event.subagent.status === "interrupted",
              ),
            );
            assert.deepEqual(h.interrupts, [CHILD]);
            assert.lengthOf(h.terminals(), 1);
            assert.equal(h.terminals()[0]?.status, "completed");
            assert.isFalse(yield* h.runtime.hasPendingBackgroundWork!);
          }).pipe(Effect.scoped),
      );
    });

    it.effect("runs a bare session with native-only rules, no T3 instructions and a receipt", () =>
      Effect.gen(function* () {
        const inventory = (type: string, data: unknown) => [
          out(type, "<any>"),
          reply(type, { location: { directory: WORK }, data }),
        ];
        const bareAgent = (id: string) => ({ ...agentList.data[0], id, system: "." });
        const nativeAllow = ["shell", "read", "edit", "glob", "grep", "external_directory"].map(
          (action) => ({ action, resource: "*", effect: "allow" }),
        );
        const bareRules = [
          { action: "*", resource: "*", effect: "deny" },
          { action: "read", resource: "*", effect: "allow" },
          { action: "glob", resource: "*", effect: "allow" },
          { action: "grep", resource: "*", effect: "allow" },
          { action: "read", resource: "*.env", effect: "ask" },
          { action: "read", resource: "*.env.*", effect: "ask" },
          { action: "read", resource: "*.env.example", effect: "allow" },
          ...nativeAllow,
        ];
        const runtime = yield* openCode2ReplayRuntime(
          [
            ...opening,
            ...inventory("agent.get", bareAgent("build")),
            ...inventory("agent.get", bareAgent("plan")),
            ...inventory("plugin.list", []),
            ...inventory("mcp.list", []),
            ...inventory("skill.list", []),
            out("config.get", "<any>"),
            // `config.get` answers with the documents themselves, without a `data` wrapper.
            reply("config.get", [{ type: "document", info: { instructions: [] } }]),
            out("session.create", {
              location: { directory: WORK },
              model: { providerID: "opencode", id: "big-pickle" },
              permissions: bareRules,
            }),
            replyData("session.create", sessionInfo({ permissions: bareRules })),
            // No session.instructions.entry.put: bare sends no T3 Code instructions.
            out("session.prompt", { sessionID: SESSION, text: "<any>" }),
            promptAccepted,
            event("session.execution.succeeded", { sessionID: SESSION }),
          ],
          { bare: { additions: [] } },
        );
        const thread = yield* runtime.ensureThread({
          threadId,
          modelSelection: bigPickle,
          runtimePolicy: { ...policy(), bare: { additions: [] } },
        });
        const terminal = yield* terminalOf(runtime).pipe(Effect.forkScoped);
        yield* runtime.startTurn({
          ...turnInput(thread),
          runtimePolicy: { ...policy(), bare: { additions: [] } },
        });
        assert.equal((yield* Fiber.join(terminal))?.status, "completed");
        const receipt = yield* runtime.getBareReceipt!(thread);
        assert.deepEqual(
          receipt.evidence
            .filter((entry) => entry.status !== "unobserved" || entry.category === "tools")
            .map((entry) => [entry.category, entry.status]),
          [
            ["tools", "unobserved"],
            ["system_text", "observed_retained"],
            ["plugins", "observed_clean"],
            ["mcp", "observed_clean"],
            ["skills", "observed_clean"],
            ["instructions", "observed_clean"],
          ],
        );
        assert.deepEqual(receipt.nativeRecord, {
          harness: "opencode",
          root: "/opencode-data",
          sessionId: SESSION,
        });
      }),
    );

    // Per-thread server names made every thread's prompt differ, so none hit the prefix cache.
    it.effect(
      "runs each thread on its own server under one T3 MCP name with its own credential",
      () =>
        Effect.gen(function* () {
          const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
          const threads = [ThreadId.make("thread:first"), ThreadId.make("thread:second")];
          for (const [index, id] of threads.entries()) {
            yield* mcpSessions.set({
              environmentId: EnvironmentId.make("environment:opencode2-adapter"),
              threadId: id,
              providerSessionId: `mcp:${id}`,
              providerInstanceId: instanceId,
              endpoint: "http://127.0.0.1:3773/mcp",
              authorizationHeader: `Bearer credential-${index}`,
              browserToolsAvailable: false,
            });
            yield* Effect.addFinalizer(() => mcpSessions.clear(id));
          }
          const entries = (index: number) =>
            withInstructions([
              ...opening,
              out("session.get", { sessionID: SESSION }),
              replyData(
                "session.get",
                sessionInfo({
                  permissions: [
                    { action: "*", resource: "*", effect: "allow" },
                    { action: "t3-code-*", resource: "*", effect: "deny" },
                    { action: "t3-code_*", resource: "*", effect: "allow" },
                    { action: "t3u-*", resource: "*", effect: "deny" },
                    { action: "browser", resource: "*", effect: "deny" },
                    ...automationRules,
                  ],
                }),
              ),
              ...noOpenRequests,
              // Loading a stored thread looks for children an earlier process left waiting.
              out("session.active"),
              replyData("session.active", {}),
              out("mcp.add", {
                server: "t3-code",
                "location[directory]": WORK,
                config: {
                  type: "remote",
                  url: "http://127.0.0.1:3773/mcp",
                  headers: {
                    Authorization: `Bearer credential-${index}`,
                    "t3-tool-exposure": "deferred",
                  },
                  oauth: false,
                },
              }),
              reply("mcp.add", null),
              out("mcp.list", { "location[directory]": WORK }),
              reply("mcp.list", {
                location: { directory: WORK },
                data: [{ name: "t3-code", status: { status: "connected" } }],
              }),
              out("session.update", {
                sessionID: SESSION,
                permissions: [
                  { action: "*", resource: "*", effect: "allow" },
                  { action: "t3-code-*", resource: "*", effect: "deny" },
                  { action: "t3-code_*", resource: "*", effect: "allow" },
                  { action: "t3u-*", resource: "*", effect: "deny" },
                  { action: "browser", resource: "*", effect: "deny" },
                  ...automationRules,
                  ...desktopBrowserRules,
                ],
              }),
              reply("session.update", null),
              out("session.prompt", { sessionID: SESSION, text: "<any>" }),
              promptAccepted,
              event("session.execution.succeeded", { sessionID: SESSION }),
              out("mcp.remove", { server: "t3-code", "location[directory]": WORK }),
              reply("mcp.remove", null),
            ]);
          const adapter = yield* openCode2SessionServersReplayAdapter(
            new Map(threads.map((id, index) => [id, entries(index)])),
          );
          assert.isFalse(
            (yield* adapter.getCapabilities()).sessions.supportsMultipleProviderThreadsPerSession,
          );
          const runtimes = yield* Effect.forEach(threads, (id) =>
            adapter.openSession({
              threadId: id,
              providerSessionId: ProviderSessionId.make(`provider-session:${id}`),
              modelSelection: bigPickle,
              runtimePolicy: policy(),
            }),
          );
          for (const [index, id] of threads.entries()) {
            const runtime = runtimes[index]!;
            assert.isFalse(
              runtime.providerSession.capabilities.sessions
                .supportsMultipleProviderThreadsPerSession,
            );
            const thread = yield* runtime.resumeThread({
              providerThread: { ...providerThread(yield* DateTime.now), appThreadId: id },
              threadId: id,
              modelSelection: bigPickle,
              runtimePolicy: policy(),
            });
            const terminal = yield* terminalOf(runtime).pipe(Effect.forkScoped);
            const started = yield* runtime
              .startTurn({ ...turnInput(thread), threadId: id })
              .pipe(Effect.forkScoped);
            yield* TestClock.adjust("250 millis");
            yield* Fiber.join(started);
            assert.equal((yield* Fiber.join(terminal))?.status, "completed");
            yield* runtime.unloadThread!({ providerThread: thread });
          }
        }),
    );

    // Disabling or replacing the instance interrupts a session server's startup.
    it.effect("fails a session open when its instance closes during server startup", () =>
      Effect.gen(function* () {
        const entered = yield* Deferred.make<void>();
        const unused = () =>
          Effect.fail(
            new OpenCodeRuntime.OpenCodeRuntimeError({ operation: "unused", detail: "unused" }),
          );
        const runtime: OpenCodeRuntime.OpenCodeRuntime["Service"] = {
          startOpenCodeServerProcess: () =>
            Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never)),
          connectToOpenCodeServer: unused,
          runOpenCodeCommand: unused,
          createOpenCodeSdkClient: () => ({}) as never,
          loadOpenCodeInventory: unused,
          loadOpenCodeSkills: unused,
        };
        const instance = yield* Scope.make();
        const server = yield* OpenCode2Server.make({
          binaryPath: "opencode",
          serverUrl: "",
          serverPassword: "",
          directory: WORK,
          environment: {},
        }).pipe(
          Effect.provideService(Scope.Scope, instance),
          Effect.provideService(OpenCodeRuntime.OpenCodeRuntime, runtime),
          Effect.provide(
            Layer.mergeAll(
              OpenCode2Client.layer.pipe(
                Layer.provide(
                  Layer.succeed(
                    HttpClient.HttpClient,
                    HttpClient.make(() => Effect.die("no HTTP")),
                  ),
                ),
              ),
              NodeCrypto.layer,
            ),
          ),
        );
        const adapter = yield* openCode2AdapterOn(server);
        const opening = yield* adapter
          .openSession({
            threadId,
            providerSessionId: ProviderSessionId.make("provider-session:closing"),
            modelSelection: bigPickle,
            runtimePolicy: policy(),
          })
          .pipe(Effect.forkScoped);
        yield* Deferred.await(entered);
        yield* Scope.close(instance, Exit.void);
        const settled = yield* Fiber.await(opening).pipe(
          Effect.timeoutOption("1 second"),
          Effect.forkScoped,
        );
        yield* TestClock.adjust("1 second");
        const exit = yield* Fiber.join(settled);
        assert.isTrue(Option.isSome(exit), "the session open never settled");
        if (Option.isSome(exit)) {
          assert.isTrue(Exit.isFailure(exit.value));
          if (Exit.isFailure(exit.value)) assert.isFalse(Cause.hasInterruptsOnly(exit.value.cause));
        }
      }),
    );

    // Threads that shared an instance's session before per-thread processes cannot share one now.
    it.effect(
      "refuses the instance's legacy shared session on its own process, not on a shared server",
      () =>
        Effect.gen(function* () {
          const legacy = IdAllocator.derive.providerSession({ providerInstanceId: instanceId });
          const open = (adapter: ProviderAdapter.ProviderAdapter["Service"]) =>
            adapter.openSession({
              threadId,
              providerSessionId: legacy,
              modelSelection: bigPickle,
              runtimePolicy: policy(),
            });
          const started: Array<string> = [];
          const ownProcesses = yield* openCode2AdapterOn(
            OpenCode2Server.OpenCode2Server.of({
              withConnection: () => Effect.die(new Error("Sessions borrow only their own server.")),
              forget: Effect.void,
              closeIdle: Effect.void,
              isRunning: Effect.succeed(false),
              connections: Stream.empty,
              forSession: (id) =>
                Effect.sync(() => started.push(id)).pipe(
                  Effect.andThen(Effect.die(new Error("A refused session started a process."))),
                ),
            }),
          );
          const refused = yield* open(ownProcesses).pipe(Effect.flip);
          assert.equal(refused._tag, "ProviderAdapterOpenSessionError");
          assert.instanceOf(refused.cause, OpenCode2AdapterV2.OpenCode2LegacySharedSessionError);
          assert.include(String(refused.cause), "Start a new thread.");
          assert.deepEqual(started, []);

          // A configured serverUrl still serves every thread of the instance from one session.
          const shared = yield* openCode2AdapterOn(
            yield* replayServer(
              {
                provider: OPENCODE_PROVIDER,
                protocol: OPENCODE2_HTTP_PROTOCOL,
                version: "2.0.18",
                scenario: "legacy-shared-server",
                entries: opening,
              },
              { external: true },
            ),
          );
          const runtime = yield* open(shared);
          assert.equal(runtime.providerSessionId, legacy);
        }),
    );
  },
);

const providerTurnId = Effect.gen(function* () {
  const ids = yield* IdAllocator.IdAllocatorV2;
  return ids.derive.providerTurn({
    driver: OPENCODE_PROVIDER,
    nativeTurnId: `${SESSION}:attempt:attempt:opencode2-adapter`,
  });
}).pipe(Effect.provide(IdAllocator.layer));
