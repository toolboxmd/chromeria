// @effect-diagnostics nodeBuiltinImport:off
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { assert, describe, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthStandardClientScopes,
  CommandId,
  EnvironmentId,
  EventId,
  IsoDateTime,
  PROMACHOS_VOICE_WS_PATH,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  type RuntimeMode,
  ServerSettings,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { McpSchema } from "effect/ai";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import { HttpRouter, HttpServer } from "effect/http";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import type * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ServerConfig from "../../config.ts";
import type * as Cue from "../../contextmd/Cue.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ResourceWebSocketServer from "../../http/ResourceWebSocketServer.ts";
import { guardHttpResponseWriteErrors } from "../../httpResponseErrorGuard.ts";
import * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as EventStore from "../../orchestration-v2/EventStore.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import { CodexProviderCapabilitiesV2 } from "../../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as ProviderReplayHarness from "../../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as OrchestrationCommandReceipts from "../../persistence/OrchestrationCommandReceipts.ts";
import * as OrchestrationEventStore from "../../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as SecretResolver from "../../secrets/SecretResolver.ts";
import * as ServerSettingsModule from "../../serverSettings.ts";
import { buildGeminiLiveSetupPayload, parseGeminiLiveServerMessage } from "./GeminiLiveClient.ts";
import * as PromachosVoiceConfig from "./PromachosVoiceConfig.ts";
import { createPromachosVoiceContextmdSession } from "./PromachosVoiceContextmd.ts";
import * as PromachosVoiceMcpBridge from "./PromachosVoiceMcpBridge.ts";
import {
  MAX_PROMACHOS_VOICE_SYSTEM_INSTRUCTION_CHARS,
  PROMACHOS_VOICE_TOOL_DECLARATIONS,
  buildPromachosVoiceSystemInstruction,
} from "./PromachosVoicePrompt.ts";
import { promachosVoiceRouteLayer } from "./PromachosVoiceRoute.ts";
import * as PromachosVoiceService from "./PromachosVoiceService.ts";
import * as PromachosVoiceStore from "./PromachosVoiceStore.ts";
import {
  MAX_VOICE_READ_FILE_BYTES,
  MAX_VOICE_RUN_COMMAND_OUTPUT_BYTES,
  executePromachosVoiceToolCall,
} from "./PromachosVoiceTools.ts";

const TEST_GEMINI_API_KEY = "AIzaSyDirectVoiceTestKey1234567890";
const encodeUnknownJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const decodeUnknownJson = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const decodeServerSettingsEffect = Schema.decodeEffect(ServerSettings);

interface AsyncInbox<A> {
  readonly push: (value: A) => void;
  readonly take: Effect.Effect<A>;
}

function createAsyncInbox<A>(): AsyncInbox<A> {
  const buffered: A[] = [];
  const waiters: Array<(value: A) => void> = [];
  return {
    push: (value) => {
      const waiter = waiters.shift();
      if (waiter !== undefined) waiter(value);
      else buffered.push(value);
    },
    take: Effect.promise(
      () =>
        new Promise<A>((resolve) => {
          if (buffered.length > 0) resolve(buffered.shift()!);
          else waiters.push(resolve);
        }),
    ),
  };
}

function takeMatching<A>(inbox: AsyncInbox<A>, predicate: (value: A) => boolean): Effect.Effect<A> {
  return Effect.gen(function* () {
    while (true) {
      const next = yield* inbox.take;
      if (predicate(next)) return next;
    }
  });
}

/**
 * Deterministic OS-level grandchild liveness probe using a loopback TCP socket:
 * `connected` resolves the instant the child process connects; `disconnected` resolves
 * the instant the OS reaps the child and closes its file descriptor (no polling or sleeps).
 */
const startChildLivenessProbe = () =>
  Effect.gen(function* () {
    const connected = yield* Deferred.make<void>();
    const disconnected = yield* Deferred.make<void>();
    const server = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<NodeNet.Server>((resolve) => {
            const srv = NodeNet.createServer((socket) => {
              Deferred.doneUnsafe(connected, Exit.void);
              socket.once("close", () => {
                Deferred.doneUnsafe(disconnected, Exit.void);
              });
            });
            srv.listen(0, "127.0.0.1", () => resolve(srv));
          }),
      ),
      (srv) =>
        Effect.promise(
          () =>
            new Promise<void>((resolve) => {
              srv.close(() => resolve());
            }),
        ),
    );
    const addr = server.address();
    if (typeof addr === "string" || addr === null) {
      throw new Error("Unexpected TCP probe address.");
    }
    return { port: addr.port, connected, disconnected };
  });

const withTempDir = Effect.acquireRelease(
  Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-voice-direct-"))),
  (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
);

const startFakeGeminiLiveServer = () =>
  Effect.gen(function* () {
    const connections = yield* Queue.unbounded<{
      readonly setupDeferred: Deferred.Deferred<Record<string, unknown>>;
      readonly messages: AsyncInbox<Record<string, unknown>>;
      readonly sendJson: (payload: Record<string, unknown>) => Effect.Effect<void>;
    }>();

    const wss = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<NodeWS.WebSocketServer>((resolve) => {
            const server = new NodeWS.WebSocketServer({
              host: "127.0.0.1",
              port: 0,
              perMessageDeflate: false,
            });
            server.once("listening", () => resolve(server));
          }),
      ),
      (server) =>
        Effect.promise(
          () =>
            new Promise<void>((resolve) => {
              for (const client of server.clients) client.terminate();
              server.close(() => resolve());
            }),
        ),
    );

    wss.on("connection", (socket) => {
      const setupDeferred = Deferred.makeUnsafe<Record<string, unknown>>();
      const messages = createAsyncInbox<Record<string, unknown>>();
      let sawSetup = false;

      socket.on("message", (raw) => {
        const text =
          typeof raw === "string"
            ? raw
            : Buffer.isBuffer(raw)
              ? raw.toString("utf8")
              : Array.isArray(raw)
                ? Buffer.concat(raw).toString("utf8")
                : Buffer.from(raw).toString("utf8");
        const parsed = decodeUnknownJson(text) as Record<string, unknown>;
        if (!sawSetup && "setup" in parsed) {
          sawSetup = true;
          Deferred.doneUnsafe(setupDeferred, Exit.succeed(parsed));
          socket.send(encodeUnknownJson({ setupComplete: {} }));
          return;
        }
        messages.push(parsed);
      });

      Queue.offerUnsafe(connections, {
        setupDeferred,
        messages,
        sendJson: (payload) =>
          Effect.sync(() => {
            if (socket.readyState === NodeWS.WebSocket.OPEN) {
              socket.send(encodeUnknownJson(payload));
            }
          }),
      });
    });

    const address = wss.address();
    if (typeof address === "string" || address === null) {
      throw new Error("Unexpected WebSocketServer address.");
    }
    return {
      url: `ws://127.0.0.1:${address.port}/ws`,
      nextConnection: Queue.take(connections),
    };
  });

const connectClientVoiceWs = (url: string) =>
  Effect.gen(function* () {
    const jsonFrames = createAsyncInbox<Record<string, unknown>>();
    const closed = Deferred.makeUnsafe<{ readonly code: number; readonly reason: string }>();
    const socket = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<NodeWS.WebSocket>((resolve, reject) => {
            const ws = new NodeWS.WebSocket(url, { perMessageDeflate: false });
            ws.once("open", () => resolve(ws));
            ws.once("error", reject);
          }),
      ),
      (ws) =>
        Effect.sync(() => {
          if (
            ws.readyState === NodeWS.WebSocket.OPEN ||
            ws.readyState === NodeWS.WebSocket.CONNECTING
          ) {
            ws.close(1000);
          }
        }),
    );

    socket.on("message", (raw, isBinary) => {
      if (isBinary) return;
      const text =
        typeof raw === "string"
          ? raw
          : Buffer.isBuffer(raw)
            ? raw.toString("utf8")
            : Array.isArray(raw)
              ? Buffer.concat(raw).toString("utf8")
              : Buffer.from(raw).toString("utf8");
      jsonFrames.push(decodeUnknownJson(text) as Record<string, unknown>);
    });
    socket.on("close", (code, reason) => {
      Deferred.doneUnsafe(closed, Exit.succeed({ code, reason: reason.toString("utf8") }));
    });

    return {
      jsonFrames,
      closed,
      sendJson: (payload: Record<string, unknown>) =>
        Effect.sync(() => {
          socket.send(encodeUnknownJson(payload));
        }),
    };
  });

describe("Direct Promachos voice agent (#1272)", () => {
  it("builds Gemini 4 Live setup with MEDIUM thinking and NON_BLOCKING tools while preserving non-gemini-4 compatibility", () => {
    const sampleTools = [{ name: "run_command", description: "Run shell" }] as const;
    const payloadDefault = buildGeminiLiveSetupPayload({
      model: "gemini-4-live",
      voice: "Puck",
      language: "auto",
      systemInstruction: "Direct Promachos",
      tools: sampleTools,
      resumptionHandle: null,
    }).setup as {
      generationConfig: Record<string, unknown>;
      tools: Array<{ functionDeclarations: Array<Record<string, unknown>> }>;
    };
    assert.deepEqual(payloadDefault.generationConfig.thinkingConfig, { thinkingLevel: "MEDIUM" });
    assert.equal(payloadDefault.tools[0]!.functionDeclarations[0]!.behavior, "NON_BLOCKING");
    assert.isUndefined((sampleTools[0] as Record<string, unknown>).behavior);

    const payloadMinimal = buildGeminiLiveSetupPayload({
      model: "gemini-4-live",
      voice: "Puck",
      language: "auto",
      systemInstruction: "Direct Promachos",
      tools: sampleTools,
      thinkingLevel: "MINIMAL",
      resumptionHandle: null,
    }).setup as {
      generationConfig: Record<string, unknown>;
      tools: Array<{ functionDeclarations: Array<Record<string, unknown>> }>;
    };
    assert.deepEqual(payloadMinimal.generationConfig.thinkingConfig, { thinkingLevel: "MINIMAL" });
    assert.isUndefined(payloadMinimal.tools[0]!.functionDeclarations[0]!.behavior);

    const payload38 = buildGeminiLiveSetupPayload({
      model: "gemini-3.8-live",
      voice: "Puck",
      language: "auto",
      systemInstruction: "Direct Promachos",
      tools: sampleTools,
      resumptionHandle: null,
    }).setup as {
      generationConfig: Record<string, unknown>;
      tools: Array<{ functionDeclarations: Array<Record<string, unknown>> }>;
    };
    assert.isUndefined(payload38.generationConfig.thinkingConfig);
    assert.isUndefined(payload38.tools[0]!.functionDeclarations[0]!.behavior);

    assert.deepEqual(
      parseGeminiLiveServerMessage({
        serverContent: { turnComplete: true, interactionStatus: "IN_PROGRESS" },
      }),
      [{ type: "turn_complete", interactionStatus: "IN_PROGRESS" }],
    );
    assert.deepEqual(
      parseGeminiLiveServerMessage({
        serverContent: { turnComplete: true, interactionStatus: "IDLE" },
      }),
      [{ type: "turn_complete", interactionStatus: "IDLE" }],
    );
    assert.deepEqual(
      parseGeminiLiveServerMessage({
        serverContent: { turnComplete: true },
      }),
      [{ type: "turn_complete" }],
    );
  });

  it.effect(
    "loads AGENTS.md, PREFERENCES.md, and direction files into bounded voice system instructions",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const workspace = yield* withTempDir;
          NodeFS.writeFileSync(
            NodePath.join(workspace, "AGENTS.md"),
            "Persona from AGENTS.md.\n" + "A".repeat(10_000),
          );
          NodeFS.writeFileSync(
            NodePath.join(workspace, "PREFERENCES.md"),
            "Personal preference: Warsaw time only.\n" + "P".repeat(6_000),
          );
          NodeFS.writeFileSync(NodePath.join(workspace, "VISION.md"), "Vision: one workspace.");
          NodeFS.writeFileSync(
            NodePath.join(workspace, "MISSION.md"),
            "Mission: stay close to upstream.",
          );
          NodeFS.writeFileSync(
            NodePath.join(workspace, "OBJECTIVE.md"),
            "Objective: Promachos works.",
          );

          const projectId = ProjectId.make("project-promachos-prompt");
          const threadId = ThreadId.make("thread-promachos-prompt");
          const settings = yield* decodeServerSettingsEffect({
            promachosHome: projectId,
          });
          const layer = Layer.mergeAll(
            NodeServices.layer,
            ServerSettingsModule.layerTest(settings),
            Layer.mock(ProjectStore.ProjectStoreV2)({
              get: (id) =>
                Effect.succeed(
                  id === projectId
                    ? {
                        _tag: "Some",
                        value: {
                          projectId,
                          title: "Promachos",
                          workspaceRoot: workspace,
                        },
                      }
                    : { _tag: "None" },
                ) as never,
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getThreadRecords: () => Effect.succeed(null) as never,
            }),
          );

          const instruction = yield* buildPromachosVoiceSystemInstruction({
            threadId,
            language: "auto",
          }).pipe(Effect.provide(layer));

          assert.include(instruction, "Persona from AGENTS.md.");
          assert.include(instruction, "## Personal Preferences");
          assert.include(instruction, "Personal preference: Warsaw time only.");
          assert.include(instruction, "## Project Direction");
          assert.include(instruction, "Vision: one workspace.");
          assert.include(instruction, "Mission: stay close to upstream.");
          assert.include(instruction, "Objective: Promachos works.");
          assert.include(instruction, "NEVER claim you are checking");
          assert.include(
            instruction,
            "Keep spoken responses short, conversational, and free of raw markdown or verbose code dumps unless the user asks for details.",
          );
          assert.isAtMost(instruction.length, MAX_PROMACHOS_VOICE_SYSTEM_INSTRUCTION_CHARS);

          for (const decl of PROMACHOS_VOICE_TOOL_DECLARATIONS) {
            assert.equal(decl.parameters.type, "OBJECT");
          }
        }),
      ),
  );

  it.live(
    "executes read_file, run_command (full-access gate, timeout/kill, interruption/kill, truncation), and ContextMD exact-key block/lift + error post-match + Cue deduplication/offline fallback",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const workspace = yield* withTempDir;
          const homeDir = yield* withTempDir;
          NodeFS.mkdirSync(NodePath.join(workspace, ".git"));
          NodeFS.mkdirSync(NodePath.join(workspace, "library"));

          const sampleText = "line1\nline2\nline3\nline4\n";
          NodeFS.writeFileSync(NodePath.join(workspace, "notes.txt"), sampleText);
          NodeFS.writeFileSync(NodePath.join(workspace, "large.txt"), "X".repeat(12_000));
          NodeFS.writeFileSync(
            NodePath.join(workspace, "bin.dat"),
            Buffer.from([0x89, 0x50, 0x00, 0x47]),
          );
          NodeFS.writeFileSync(NodePath.join(homeDir, "home-note.txt"), "from-tilde-home");

          const targetRuleFile = NodePath.join(workspace, "RUNBOOK.md");
          NodeFS.writeFileSync(targetRuleFile, "Runbook step 1\nRunbook step 2\n");

          NodeFS.writeFileSync(
            NodePath.join(workspace, "library", "inline-rule.md"),
            [
              "---",
              "id: inline-cmd-rule",
              "command: echo-inline-check",
              "must-know-before: true",
              "---",
              "Always verify inline preconditions before running echo-inline-check.",
            ].join("\n"),
          );
          NodeFS.writeFileSync(
            NodePath.join(workspace, "library", "pointer-rule.md"),
            [
              "---",
              "id: pointer-cmd-rule",
              "command: deploy-check",
              "must-know-before: true",
              `target: ${targetRuleFile}`,
              "---",
              "Follow RUNBOOK.md before running deploy-check.",
            ].join("\n"),
          );
          NodeFS.writeFileSync(
            NodePath.join(workspace, "library", "path-rule.md"),
            [
              "---",
              "id: path-guard-rule",
              "path: protected.cfg",
              "must-know-before: true",
              `target: ${targetRuleFile}`,
              "---",
              "Read RUNBOOK.md before inspecting protected.cfg.",
            ].join("\n"),
          );
          NodeFS.writeFileSync(NodePath.join(workspace, "protected.cfg"), "mode=strict\n");
          NodeFS.writeFileSync(
            NodePath.join(workspace, "library", "error-rule.md"),
            [
              "---",
              "id: error-econnrefused",
              'error: "connection refused on port"',
              "---",
              "Start the local daemon before retrying port connections.",
            ].join("\n"),
          );
          NodeFS.writeFileSync(
            NodePath.join(workspace, "library", "cue-mail.md"),
            [
              "---",
              "id: cue-mail-rule",
              "name: Mail check",
              "applies: When the user asks about inbox or email",
              "---",
              "Use himalaya envelope list to check email.",
            ].join("\n"),
          );

          const servingConfigPath = NodePath.join(workspace, "serving.json");
          NodeFS.writeFileSync(
            servingConfigPath,
            JSON.stringify({ exact_keys: [], cue: [], cue_url: "http://127.0.0.1:9998" }),
          );

          const fullThreadId = ThreadId.make("thread-direct-full");
          const autoThreadId = ThreadId.make("thread-direct-auto");
          const now = DateTime.makeUnsafe("2026-12-11T10:00:00.000Z");
          const makeThreadShell = (id: ThreadId, runtimeMode: RuntimeMode) => ({
            id,
            projectId: ProjectId.make("proj-direct"),
            title: "Direct Voice Test",
            runtimeMode,
            interactionMode: "default" as const,
            createdAt: now,
            updatedAt: now,
            deletedAt: null,
            archivedAt: null,
          });

          const baseLayer = Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            NodeCrypto.layerDigest,
            Layer.succeed(HostProcess.HomeDirectory, homeDir),
            Layer.mock(Orchestrator.OrchestratorV2)({}),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getThread: (id) =>
                Effect.succeed(
                  id === fullThreadId
                    ? makeThreadShell(fullThreadId, "full-access")
                    : makeThreadShell(autoThreadId, "auto"),
                ) as never,
            }),
          );

          yield* Effect.gen(function* () {
            const cueTransport: Cue.Transport = async (_method, path) => {
              if (path === "/score") {
                return {
                  kind: "reply",
                  status: 200,
                  body: JSON.stringify({
                    adapter: "test",
                    threshold: 0.5,
                    scores: { "cue-mail-rule": 0.91 },
                  }),
                };
              }
              return { kind: "connect_failed" };
            };
            const contextmd = yield* createPromachosVoiceContextmdSession({
              workspaceRoot: workspace,
              configPath: servingConfigPath,
              cueTransportFactory: () => cueTransport,
            });

            // 1. Cue scoring hits once and deduplicates on the second call; offline Cue fails open cleanly.
            const cueHit1 = yield* contextmd.scoreUserSpeech({
              entries: [],
              latestUserText: "Check my inbox please",
            });
            assert.isNotNull(cueHit1);
            assert.deepEqual(cueHit1!.entryIds, ["cue-mail-rule"]);
            assert.include(cueHit1!.text, "himalaya envelope list");

            const cueHit2 = yield* contextmd.scoreUserSpeech({
              entries: [],
              latestUserText: "Any new emails?",
            });
            assert.isNull(cueHit2);

            const offlineContextmd = yield* createPromachosVoiceContextmdSession({
              workspaceRoot: workspace,
              configPath: servingConfigPath,
              cueTransportFactory: () => async () => ({ kind: "connect_failed" }),
            });
            const offlineRes = yield* offlineContextmd.scoreUserSpeech({
              entries: [],
              latestUserText: "Check my inbox",
            });
            assert.isNull(offlineRes);

            // 2. read_file: relative path, line slicing, ~/ expansion, 8 KB truncation, binary refusal.
            const readSlice = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: {
                id: "rf-1",
                name: "read_file",
                args: { path: "notes.txt", startLine: 2, endLine: 3 },
              },
            });
            assert.equal(readSlice.status, "completed");
            assert.equal(readSlice.response.content, "line2\nline3");
            assert.equal(readSlice.response.truncated, false);

            const readTilde = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rf-2", name: "read_file", args: { path: "~/home-note.txt" } },
            });
            assert.equal(readTilde.status, "completed");
            assert.equal(readTilde.response.content, "from-tilde-home");

            const readLarge = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rf-3", name: "read_file", args: { path: "large.txt" } },
            });
            assert.equal(readLarge.status, "completed");
            assert.equal(readLarge.response.truncated, true);
            assert.isAtMost(
              Buffer.byteLength(String(readLarge.response.content), "utf8"),
              MAX_VOICE_READ_FILE_BYTES,
            );

            const readBinary = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rf-4", name: "read_file", args: { path: "bin.dat" } },
            });
            assert.equal(readBinary.status, "refused");
            assert.equal(readBinary.response.reason, "binary_file");

            // 3. run_command: refused on non-full-access thread.
            const refusedAuto = yield* executePromachosVoiceToolCall({
              threadId: autoThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rc-auto", name: "run_command", args: { command: "echo hi" } },
            });
            assert.equal(refusedAuto.status, "refused");
            assert.equal(refusedAuto.response.reason, "runtime_mode_restricted");

            // 4. ContextMD inline must-know-before intercepts first call, lifts on retry.
            const markerFile = NodePath.join(workspace, "inline-ran.txt");
            const inlineCmd = `echo-inline-check() { echo ran > ${JSON.stringify(markerFile)}; echo ok-inline; }; echo-inline-check`;
            const blockedInline = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rc-inline-1", name: "run_command", args: { command: inlineCmd } },
            });
            assert.equal(blockedInline.status, "refused");
            assert.equal(blockedInline.response.reason, "contextmd_must_know_before");
            assert.include(
              String(blockedInline.response.message),
              "Always verify inline preconditions",
            );
            assert.isFalse(NodeFS.existsSync(markerFile));

            const retriedInline = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rc-inline-2", name: "run_command", args: { command: inlineCmd } },
            });
            assert.equal(retriedInline.status, "completed");
            assert.equal(retriedInline.response.exitCode, 0);
            assert.include(String(retriedInline.response.output), "ok-inline");
            assert.isTrue(NodeFS.existsSync(markerFile));

            // 5. Pointer must-know-before on path: and command:: partial read does NOT lift; full read lifts both.
            const blockedPath = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rf-path-1", name: "read_file", args: { path: "protected.cfg" } },
            });
            assert.equal(blockedPath.status, "refused");
            assert.equal(blockedPath.response.reason, "contextmd_must_know_before");
            assert.include(String(blockedPath.response.message), targetRuleFile);

            const partialRunbook = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: {
                id: "rf-rb-part",
                name: "read_file",
                args: { path: "RUNBOOK.md", startLine: 1, endLine: 1 },
              },
            });
            assert.equal(partialRunbook.status, "completed");

            const stillBlockedCmd = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: {
                id: "rc-ptr-1",
                name: "run_command",
                args: { command: "deploy-check() { echo deployed; }; deploy-check" },
              },
            });
            assert.equal(stillBlockedCmd.status, "refused");
            assert.equal(stillBlockedCmd.response.reason, "contextmd_must_know_before");

            const fullRunbook = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rf-rb-full", name: "read_file", args: { path: "RUNBOOK.md" } },
            });
            assert.equal(fullRunbook.status, "completed");

            const unblockedPath = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: { id: "rf-path-2", name: "read_file", args: { path: "protected.cfg" } },
            });
            assert.equal(unblockedPath.status, "completed");
            assert.equal(unblockedPath.response.content, "mode=strict\n");

            const unblockedCmd = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: {
                id: "rc-ptr-2",
                name: "run_command",
                args: { command: "deploy-check() { echo deployed; }; deploy-check" },
              },
            });
            assert.equal(unblockedCmd.status, "completed");
            assert.include(String(unblockedCmd.response.output), "deployed");

            // 6. Post-command error: exact-key match on non-zero exit + deduplication.
            const errCmd1 = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: {
                id: "rc-err-1",
                name: "run_command",
                args: { command: "echo 'Connection refused on port 8080' >&2; exit 1" },
              },
            });
            assert.equal(errCmd1.status, "completed");
            assert.equal(errCmd1.response.exitCode, 1);
            assert.include(
              String(errCmd1.response.contextmd),
              "Start the local daemon before retrying port connections.",
            );

            const errCmd2 = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: {
                id: "rc-err-2",
                name: "run_command",
                args: { command: "echo 'Connection refused on port 9090' >&2; exit 1" },
              },
            });
            assert.isUndefined(errCmd2.response.contextmd);

            // 7. Output cap at 6 KB.
            const bigOutput = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              call: {
                id: "rc-big",
                name: "run_command",
                args: { command: "node -e \"process.stdout.write('Z'.repeat(20000))\"" },
              },
            });
            assert.equal(bigOutput.status, "completed");
            assert.equal(bigOutput.response.truncated, true);
            assert.isAtMost(
              Buffer.byteLength(String(bigOutput.response.output), "utf8"),
              MAX_VOICE_RUN_COMMAND_OUTPUT_BYTES + 128,
            );

            // 8. Timeout kills entire grandchild process tree (verified deterministically via loopback TCP socket).
            const timeoutProbe = yield* startChildLivenessProbe();
            const timedOut = yield* executePromachosVoiceToolCall({
              threadId: fullThreadId,
              sessionScopes: AuthStandardClientScopes,
              workspaceRoot: workspace,
              contextmd,
              shellTimeoutMs: 1_000,
              maxShellTimeoutMs: 5_000,
              call: {
                id: "rc-timeout",
                name: "run_command",
                args: {
                  command: `node -e "require('net').connect(${timeoutProbe.port},'127.0.0.1'); setInterval(()=>{},60000)"`,
                  timeoutMs: 1_000,
                },
              },
            });
            assert.equal(timedOut.status, "completed");
            assert.equal(timedOut.response.timedOut, true);
            yield* Deferred.await(timeoutProbe.connected);
            yield* Deferred.await(timeoutProbe.disconnected);

            // 9. Fiber interruption (tool_call_cancellation / hangup) kills grandchild process tree immediately.
            const cancelProbe = yield* startChildLivenessProbe();
            const cancelFiber = yield* Effect.forkChild(
              executePromachosVoiceToolCall({
                threadId: fullThreadId,
                sessionScopes: AuthStandardClientScopes,
                workspaceRoot: workspace,
                contextmd,
                call: {
                  id: "rc-cancel",
                  name: "run_command",
                  args: {
                    command: `node -e "require('net').connect(${cancelProbe.port},'127.0.0.1'); setInterval(()=>{},60000)"`,
                    timeoutMs: 30_000,
                  },
                },
              }),
            );
            yield* Deferred.await(cancelProbe.connected);
            yield* Fiber.interrupt(cancelFiber);
            yield* Deferred.await(cancelProbe.disconnected);
          }).pipe(Effect.provide(baseLayer));
        }),
      ),
  );

  it.effect(
    "bridges in-process Chromeria MCP tools with exclusion list, scope enforcement, delegate_task idle routing, and 8 KB response cap",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadId = ThreadId.make("thread-mcp-bridge");
          const projectId = ProjectId.make("proj-mcp-bridge");
          const launchedCalls: Array<Record<string, unknown>> = [];
          const readCalls: Array<Record<string, unknown>> = [];
          const now = DateTime.makeUnsafe("2026-12-11T10:00:00.000Z");

          const fakeExecutorLayer = Layer.succeed(
            McpHttpServer.InProcessMcpExecutor,
            McpHttpServer.InProcessMcpExecutor.of({
              listTools: () => [
                {
                  name: "web_search",
                  description: "Search the web",
                  inputSchema: { type: "object", properties: { query: { type: "string" } } },
                },
                {
                  name: "t3_thread_launch",
                  description: "Launch a visible thread via Prism",
                  inputSchema: { type: "object", properties: { message: { type: "string" } } },
                },
                {
                  name: "t3_thread_read",
                  description: "Read a thread",
                  inputSchema: { type: "object", properties: { threadId: { type: "string" } } },
                },
                {
                  name: "preview_open",
                  description: "Open browser preview",
                  inputSchema: { type: "object", properties: {} },
                },
                {
                  name: "device_open",
                  description: "Open mobile device simulator",
                  inputSchema: { type: "object", properties: {} },
                },
                {
                  name: "html_render",
                  description: "Render HTML card",
                  inputSchema: { type: "object", properties: {} },
                },
                {
                  name: "t3_pending_request_respond",
                  description: "Respond to pending approval request",
                  inputSchema: { type: "object", properties: {} },
                },
              ],
              callTool: ({ name, arguments: payload }) => {
                if (name === "web_search") {
                  return Effect.succeed(
                    new McpSchema.CallToolResult({
                      structuredContent: {
                        query: payload.query,
                        results: [{ title: "Chromeria", snippet: "B".repeat(12_000) }],
                      },
                      content: [{ type: "text", text: "B".repeat(12_000) }],
                    }),
                  );
                }
                if (name === "t3_thread_launch") {
                  launchedCalls.push(payload);
                  return Effect.succeed(
                    new McpSchema.CallToolResult({
                      structuredContent: {
                        threadId: "thread-launched-1",
                        runId: "run-launched-1",
                        status: "running",
                      },
                      content: [
                        { type: "text", text: JSON.stringify({ threadId: "thread-launched-1" }) },
                      ],
                    }),
                  );
                }
                if (name === "t3_thread_read") {
                  readCalls.push(payload);
                  return Effect.succeed(
                    new McpSchema.CallToolResult({
                      structuredContent: {
                        threadId: payload.threadId,
                        status: "completed",
                      },
                      content: [{ type: "text", text: "completed" }],
                    }),
                  );
                }
                return Effect.die(`Excluded tool ${name} must never execute from voice`);
              },
            }),
          );

          const layer = PromachosVoiceMcpBridge.layer.pipe(
            Layer.provide(fakeExecutorLayer),
            Layer.provideMerge(
              Layer.mergeAll(
                NodeServices.layer,
                NodeCrypto.layer,
                ServerSettingsModule.layerTest(),
                Layer.mock(ServerEnvironment.ServerEnvironment)({
                  getEnvironmentId: Effect.succeed(EnvironmentId.make("env-voice-test")),
                }),
                Layer.mock(Orchestrator.OrchestratorV2)({}),
                Layer.mock(ProjectionStore.ProjectionStoreV2)({
                  getThreadRecords: () =>
                    Effect.succeed({
                      thread: {
                        id: threadId,
                        projectId,
                        title: "Promachos",
                        runtimeMode: "full-access",
                        interactionMode: "default",
                        createdAt: now,
                        updatedAt: now,
                        deletedAt: null,
                        archivedAt: null,
                      },
                      runs: [],
                    }) as never,
                }),
              ),
            ),
          );

          yield* Effect.gen(function* () {
            const bridge = yield* PromachosVoiceMcpBridge.PromachosVoiceMcpBridge;

            const searchAll = yield* executePromachosVoiceToolCall({
              threadId,
              sessionId: "sess-1",
              sessionScopes: AuthStandardClientScopes,
              mcpBridge: bridge,
              call: { id: "s1", name: "t3_tool_search", args: { query: "" } },
            });
            assert.equal(searchAll.status, "completed");
            const foundNames = (
              searchAll.response.tools as ReadonlyArray<{ readonly name: string }>
            ).map((t) => t.name);
            assert.include(foundNames, "web_search");
            assert.notInclude(foundNames, "preview_open");
            assert.notInclude(foundNames, "device_open");
            assert.notInclude(foundNames, "html_render");
            assert.notInclude(foundNames, "t3_pending_request_respond");

            for (const blocked of [
              "preview_open",
              "device_open",
              "html_render",
              "t3_pending_request_respond",
              "request_secret",
            ]) {
              const refused = yield* executePromachosVoiceToolCall({
                threadId,
                sessionId: "sess-1",
                sessionScopes: AuthStandardClientScopes,
                mcpBridge: bridge,
                call: { id: `blk-${blocked}`, name: "t3_tool_call", args: { name: blocked } },
              });
              assert.equal(refused.status, "refused");
              assert.equal(refused.response.reason, "tool_excluded_from_voice");
            }

            const webRes = yield* executePromachosVoiceToolCall({
              threadId,
              sessionId: "sess-1",
              sessionScopes: AuthStandardClientScopes,
              mcpBridge: bridge,
              call: { id: "ws-1", name: "web_search", args: { query: "chromeria" } },
            });
            assert.equal(webRes.status, "completed");
            assert.equal(webRes.response.truncated, true);
            assert.isAtMost(
              Buffer.byteLength(JSON.stringify(webRes.response), "utf8"),
              PromachosVoiceMcpBridge.MAX_VOICE_MCP_RESPONSE_BYTES + 256,
            );

            const readOnlyDelegate = yield* executePromachosVoiceToolCall({
              threadId,
              sessionId: "sess-ro",
              sessionScopes: [AuthOrchestrationReadScope],
              mcpBridge: bridge,
              call: {
                id: "del-ro",
                name: "delegate_task",
                args: { task: "Check browser UI", prismRole: "computer-use" },
              },
            });
            assert.equal(readOnlyDelegate.status, "refused");
            assert.equal(readOnlyDelegate.response.reason, "insufficient_scope");

            const delegateRes = yield* executePromachosVoiceToolCall({
              threadId,
              sessionId: "sess-1",
              sessionScopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
              mcpBridge: bridge,
              call: {
                id: "del-1",
                name: "delegate_task",
                args: {
                  task: "Fix login bug in web client",
                  prismRole: "worker",
                  lane: "medium",
                  isolation: "worktree",
                },
              },
            });
            assert.equal(delegateRes.status, "completed");
            assert.equal(delegateRes.response.delegatedVia, "t3_thread_launch");
            assert.equal(delegateRes.response.taskId, "thread-launched-1");
            assert.equal(launchedCalls.length, 1);
            assert.equal(launchedCalls[0]!.prismRole, "worker");
            assert.equal(launchedCalls[0]!.lane, "medium");
            assert.deepEqual(launchedCalls[0]!.workspaceStrategy, { type: "worktree" });

            const statusRes = yield* executePromachosVoiceToolCall({
              threadId,
              sessionId: "sess-1",
              sessionScopes: AuthStandardClientScopes,
              mcpBridge: bridge,
              call: { id: "ts-1", name: "task_status", args: { taskId: "thread-launched-1" } },
            });
            assert.equal(statusRes.status, "completed");
            assert.equal(readCalls.length, 1);
            assert.equal(readCalls[0]!.threadId, "thread-launched-1");
          }).pipe(Effect.provide(layer));
        }),
      ),
  );

  it.live(
    "keeps UI non-idle on interactionStatus IN_PROGRESS and injects async Cue matches on finalized user speech",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const scope = yield* Scope.Scope;
          const fakeGemini = yield* startFakeGeminiLiveServer();
          const workspace = yield* withTempDir;
          NodeFS.mkdirSync(NodePath.join(workspace, ".git"));
          NodeFS.mkdirSync(NodePath.join(workspace, "library"));
          NodeFS.writeFileSync(NodePath.join(workspace, "AGENTS.md"), "Call me Promachos.");
          NodeFS.writeFileSync(
            NodePath.join(workspace, "library", "cue-calendar.md"),
            [
              "---",
              "id: cue-calendar-tool",
              "name: Calendar lookup",
              "applies: When the user asks about their schedule or meetings",
              "---",
              "Use gcalcli agenda for checking the user's calendar.",
            ].join("\n"),
          );

          const servingConfigPath = NodePath.join(workspace, "serving.json");
          NodeFS.writeFileSync(
            servingConfigPath,
            JSON.stringify({
              exact_keys: [],
              cue: [],
              cue_url: "http://127.0.0.1:9999",
            }),
          );

          const cueScoredDeferred = Deferred.makeUnsafe<void>();
          const fakeCueTransport = (): Cue.Transport => async (_method, path, body) => {
            if (path === "/score") {
              const parsed = JSON.parse(body ?? "{}") as { entries?: Array<{ id: string }> };
              const scores: Record<string, number> = {};
              for (const entry of parsed.entries ?? []) {
                scores[entry.id] = entry.id === "cue-calendar-tool" ? 0.92 : 0.01;
              }
              Deferred.doneUnsafe(cueScoredDeferred, Exit.void);
              return {
                kind: "reply",
                status: 200,
                body: JSON.stringify({
                  adapter: "test-cue",
                  threshold: 0.5,
                  scores,
                }),
              };
            }
            return { kind: "reply", status: 404, body: "" };
          };

          const projectId = ProjectId.make("project-voice-live-direct");
          const threadId = ThreadId.make("thread-voice-live-direct");

          const baseSettings = yield* decodeServerSettingsEffect({
            promachosHome: projectId,
            cloudSpeechCredentials: { gemini: TEST_GEMINI_API_KEY },
          });

          const runtimeBase = Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            NodeCrypto.layerDigest,
          );
          const layerConfig = ServerConfig.layerTest(workspace, {
            prefix: "t3-voice-direct-srv-",
          }).pipe(Layer.provide(runtimeBase));
          const layerDb = SqlitePersistence.layerMemory.pipe(Layer.provide(runtimeBase));
          const layerSecrets = ServerSecretStore.layer.pipe(
            Layer.provide(Layer.mergeAll(layerConfig, runtimeBase)),
          );
          const layerSettings = ServerSettingsModule.layerTest(baseSettings);
          const layerSecretResolver = SecretResolver.layer.pipe(
            Layer.provide(Layer.mergeAll(layerConfig, layerSecrets, layerSettings, runtimeBase)),
          );
          const layerEnvId = Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
            getEnvironmentId: Effect.succeed(EnvironmentId.make("env-voice-direct-test")),
          });
          const layerSessionStore = SessionStore.layer.pipe(
            Layer.provide(
              Layer.mergeAll(layerConfig, layerSecrets, layerDb, layerEnvId, runtimeBase),
            ),
          );
          const layerEventInfra = Layer.mergeAll(
            OrchestrationEventStore.layer,
            OrchestrationCommandReceipts.layer,
          ).pipe(Layer.provide(layerDb));
          const layerEventStore = EventStore.layerFromOrchestrationEventStore.pipe(
            Layer.provide(layerEventInfra),
          );
          const layerReceipts = CommandReceiptStore.layerFromApplicationReceipts.pipe(
            Layer.provide(layerEventInfra),
          );
          const stubCodexAdapter = {
            instanceId: ProviderInstanceId.make("codex"),
            driver: ProviderDriverKind.make("codex"),
            getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
            planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
            openSession: () => Effect.die("No provider process needed for direct voice test"),
          } as ProviderAdapter.ProviderAdapterV2["Service"];
          const layerOrchestration = ProviderReplayHarness.layerWithRegistry(
            { name: "promachos-voice-direct" },
            ProviderAdapterRegistry.layerFromAdapters([stubCodexAdapter]),
            { databaseLayer: layerDb, runEffectWorker: false },
          );
          const layerProjectStore = ProjectStore.layer.pipe(Layer.provide(layerDb));
          const layerVoiceStore = PromachosVoiceStore.layer.pipe(Layer.provide(layerDb));
          const layerVoiceConfig = PromachosVoiceConfig.makeLayer({
            endpointUrl: fakeGemini.url,
            contextmdConfigPath: servingConfigPath,
            contextmdCueTransport: fakeCueTransport,
            titleGenerator: () => Effect.succeed("Direct Voice Check"),
          });
          const layerVoiceService = PromachosVoiceService.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                layerVoiceStore,
                layerVoiceConfig,
                layerSettings,
                layerSecretResolver,
                layerSessionStore,
                layerOrchestration,
                layerProjectStore,
                layerEventStore,
                layerReceipts,
                IdAllocator.layer,
              ).pipe(Layer.provideMerge(runtimeBase)),
            ),
          );
          const voiceLayer = Layer.mergeAll(
            layerDb,
            layerConfig,
            layerSecrets,
            layerSettings,
            layerSecretResolver,
            layerSessionStore,
            layerEventInfra,
            layerEventStore,
            layerReceipts,
            layerOrchestration,
            layerProjectStore,
            IdAllocator.layer,
            layerVoiceStore,
            layerVoiceService,
          ).pipe(Layer.provideMerge(runtimeBase));

          const context = yield* Layer.buildWithScope(voiceLayer, scope);
          const nativeHttp = guardHttpResponseWriteErrors(NodeHttp.createServer());
          const httpLayer = ResourceWebSocketServer.layer(() => nativeHttp, {
            host: "127.0.0.1",
            port: 0,
            gracefulShutdownTimeout: "10 millis",
            websocket: { perMessageDeflate: true },
          });
          const routeLayer = HttpRouter.serve(promachosVoiceRouteLayer, {
            disableLogger: true,
          }).pipe(Layer.provide(Layer.succeedContext(context)), Layer.provideMerge(httpLayer));
          const httpCtx = yield* Layer.buildWithScope(routeLayer, scope);
          const httpServer = Context.get(httpCtx, HttpServer.HttpServer);
          const wsOrigin = HttpServer.formatAddress(httpServer.address).replace(/^http:/, "ws:");

          const projectStore = Context.get(context, ProjectStore.ProjectStoreV2);
          const orchestrator = Context.get(context, Orchestrator.OrchestratorV2);
          const sessions = Context.get(context, SessionStore.SessionStore);
          const voice = Context.get(context, PromachosVoiceService.PromachosVoiceService);

          const seedIso = IsoDateTime.make("2026-12-11T10:00:00.000Z");
          yield* projectStore.apply({
            sequence: 0,
            eventId: EventId.make(`created:${projectId}`),
            aggregateKind: "project",
            aggregateId: projectId,
            occurredAt: seedIso,
            commandId: null,
            causationEventId: null,
            correlationId: null,
            metadata: {},
            type: "project.created",
            payload: {
              projectId,
              title: "Promachos",
              workspaceRoot: workspace,
              defaultModelSelection: null,
              scripts: [],
              createdAt: seedIso,
              updatedAt: seedIso,
            },
          });
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd-create-direct-thread"),
            threadId,
            projectId,
            title: "Promachos Direct",
            modelSelection: {
              instanceId: ProviderInstanceId.make("codex"),
              model: "gpt-5.4",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            prismRole: "promachos",
            createdBy: "user",
            creationSource: "server",
          });

          const issued = yield* sessions.issue({
            subject: "test-subject:direct",
            method: "dpop-access-token",
            scopes: AuthStandardClientScopes,
            proofKeyThumbprint: "thumb-direct",
            ttl: Duration.hours(1),
            client: { label: "Direct voice test", deviceType: "desktop" },
          });
          const session: EnvironmentAuth.AuthenticatedSession = {
            sessionId: issued.sessionId,
            subject: "test-subject:direct",
            method: "dpop-access-token",
            scopes: issued.scopes,
            proofKeyThumbprint: "thumb-direct",
          };

          const started = yield* voice.startVoiceCall(session, { threadId });
          const client = yield* connectClientVoiceWs(
            `${wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started.token)}`,
          );
          const conn = yield* fakeGemini.nextConnection;
          yield* Deferred.await(conn.setupDeferred);
          yield* takeMatching(client.jsonFrames, (f) => f.type === "ready");
          yield* takeMatching(
            client.jsonFrames,
            (f) => f.type === "state" && f.state === "listening",
          );

          // 1. Finalized user speech triggers async Cue scoring and injects [ContextMD] with turnComplete: false.
          yield* conn.sendJson({
            serverContent: {
              inputTranscription: { text: "What meetings do I have today?", finished: true },
            },
          });
          yield* Deferred.await(cueScoredDeferred);
          const cueInjection = yield* takeMatching(conn.messages, (m) => "clientContent" in m);
          const cc = cueInjection.clientContent as {
            turnComplete: boolean;
            turns: Array<{ role: string; parts: Array<{ text: string }> }>;
          };
          assert.equal(cc.turnComplete, false);
          assert.equal(cc.turns[0]!.role, "user");
          assert.include(cc.turns[0]!.parts[0]!.text, "[ContextMD]");
          assert.include(cc.turns[0]!.parts[0]!.text, "gcalcli agenda");

          // 2. Turn with tool call: audio + turnComplete(IN_PROGRESS) must NOT emit state:"listening";
          //    toolCall executes read_file, sends toolResponse, then final turnComplete(IDLE) emits "listening".
          const pcmB64 = Buffer.from(new Uint8Array([1, 2, 3, 4])).toString("base64");
          yield* conn.sendJson({
            serverContent: {
              modelTurn: {
                parts: [{ inlineData: { mimeType: "audio/pcm;rate=24000", data: pcmB64 } }],
              },
            },
          });
          yield* takeMatching(
            client.jsonFrames,
            (f) => f.type === "state" && f.state === "speaking",
          );

          yield* conn.sendJson({
            serverContent: { turnComplete: true, interactionStatus: "IN_PROGRESS" },
          });
          yield* conn.sendJson({
            toolCall: {
              functionCalls: [{ id: "vc-read-1", name: "read_file", args: { path: "AGENTS.md" } }],
            },
          });

          const toolRespMsg = yield* takeMatching(conn.messages, (m) => "toolResponse" in m);
          const funcResps = (
            toolRespMsg.toolResponse as {
              functionResponses: Array<{
                id: string;
                name: string;
                response: Record<string, unknown>;
              }>;
            }
          ).functionResponses;
          assert.equal(funcResps[0]!.id, "vc-read-1");
          assert.equal(funcResps[0]!.response.content, "Call me Promachos.");

          const seenStatesBeforeIdle: string[] = [];
          while (true) {
            const frame = yield* client.jsonFrames.take;
            if (frame.type === "state") {
              seenStatesBeforeIdle.push(String(frame.state));
            }
            if (frame.type === "tool_event" && frame.status === "completed") {
              break;
            }
          }
          assert.notInclude(seenStatesBeforeIdle, "listening");

          yield* conn.sendJson({
            serverContent: { turnComplete: true, interactionStatus: "IDLE" },
          });
          yield* takeMatching(
            client.jsonFrames,
            (f) => f.type === "state" && f.state === "listening",
          );

          yield* client.sendJson({ type: "hangup" });
          yield* Deferred.await(client.closed);
        }),
      ),
  );
});
