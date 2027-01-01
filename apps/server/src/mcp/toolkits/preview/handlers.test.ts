import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as TestClock from "effect/testing/TestClock";
import * as Deferred from "effect/Deferred";
import * as Stream from "effect/Stream";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as Broker from "../../PreviewAutomationBroker.ts";
import * as Receipts from "../../McpRequestReceipts.ts";
import * as Threads from "../../../orchestration-v2/ThreadManagementService.ts";
import { liveThreadShell } from "../../McpToolAccess.testkit.ts";
import * as PreviewHandlers from "./handlers.ts";
import { PreviewStandardToolkit } from "./tools.ts";
import { SERVER_BROWSER_AUTOMATION_CLIENT_ID } from "@t3tools/contracts/previewAutomation";
import { describe, expect, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PreviewTabId } from "@t3tools/contracts/preview";
import type { PreviewAutomationRequest } from "@t3tools/contracts/previewAutomation";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import { createPendingAttachmentId } from "../../../attachmentStore.ts";
import * as Sqlite from "../../../persistence/Sqlite.ts";
import * as Secrets from "../../../auth/ServerSecretStore.ts";
import * as Staging from "../../../assets/AttachmentStaging.ts";
import * as Invocation from "../../McpInvocationContext.ts";
import * as ServerConfig from "../../../config.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { liveThreadsLayer } from "../../McpToolAccess.testkit.ts";
import * as PreviewAutomationBroker from "../../PreviewAutomationBroker.ts";
import {
  captchaPlan,
  claimPreviewRecording,
  compactTreeForSolver,
  layerStandard,
  remapCaptchaPlan,
  solveCaptcha,
} from "./handlers.ts";
import * as Manager from "../../../preview/Manager.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as TextGeneration from "../../../textGeneration/TextGeneration.ts";
import type {
  CaptchaAnswerGenerationInput,
  CaptchaAnswerGenerationResult,
} from "@t3tools/provider-core/server/textGeneration";

it.effect("preview_open navigates the opened tab to a dev server in one tool call", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
      const connected = yield* Deferred.make<void>();
      const tabId = PreviewTabId.make("opened-tab");
      const target = {
        kind: "environment-port" as const,
        port: 3000,
        path: "/settings?tab=account",
      };
      const requests: PreviewAutomationRequest[] = [];
      const status = {
        available: true,
        visible: false,
        tabId,
        url: "http://localhost:3000/settings?tab=account",
        title: "Settings",
        loading: false,
      };
      const events = yield* broker.connect({
        clientId: "client-1",
        environmentId: scope.environmentId,
      });
      yield* Stream.runForEach(events, (event) => {
        if (event.type === "connected") return Deferred.succeed(connected, undefined);
        requests.push(event.request);
        return broker.respond({
          clientId: "client-1",
          connectionId: event.connectionId,
          requestId: event.request.requestId,
          ok: true,
          result: event.request.operation === "open" ? { ...status, url: "about:blank" } : status,
        });
      }).pipe(Effect.forkScoped);
      yield* Deferred.await(connected);
      const toolkit = yield* PreviewStandardToolkit.pipe(
        Effect.provide(McpToolAccess.HandlersLayer.layer(layerStandard)),
      );
      const results = yield* toolkit
        .handle("preview_open", {
          url: "http://localhost:3000",
          target,
          open: false,
          reuseExistingTab: false,
        })
        .pipe(Stream.unwrap, Stream.runCollect);
      expect(results.at(-1)?.result).toEqual(status);
      expect(requests.map(({ operation, input }) => ({ operation, input }))).toEqual([
        { operation: "open", input: { open: false, show: false, reuseExistingTab: false } },
        { operation: "navigate", input: { target } },
      ]);
      expect(requests[1]?.tabId).toBe(tabId);
      expect(requests[1]?.tabIdExplicit).toBe(true);
    }).pipe(
      Effect.provideService(McpInvocationContext.McpInvocationContext, {
        environmentId: EnvironmentId.make("environment-1"),
        requestNamespace: "provider-session-1",
        thread: {
          threadId: ThreadId.make("thread-1"),
          providerSessionId: "provider-session-1",
          providerInstanceId: ProviderInstanceId.make("codex"),
        },
        client: undefined,
        capabilities: new Set(["preview"] as const),
        issuedAt: 1,
      }),
      Effect.provide(
        Layer.mergeAll(PreviewAutomationBroker.layer, liveThreadsLayer).pipe(
          Layer.provide(
            Layer.mergeAll(Layer.merge(NodeServices.layer, NodeCrypto.layer), NodeCrypto.layer),
          ),
        ),
      ),
    ),
  ),
);

const recordingScope: Invocation.McpInvocationScope = {
  environmentId: EnvironmentId.make("preview-test"),
  requestNamespace: "native-recording",
  issuedAt: 0,
  capabilities: new Set(["preview"]),
  client: undefined,
  thread: {
    threadId: ThreadId.make("thread-1"),
    providerSessionId: "native-recording",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
};
const recordingLayer = Staging.layer.pipe(
  Layer.provideMerge(
    Sqlite.layerMemory.pipe(
      Layer.provideMerge(Secrets.layer),
      Layer.provideMerge(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-preview-recording-" }),
      ),
      Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
    ),
  ),
);

describe("claimPreviewRecording", () => {
  it.effect("overlapping and repeated claims return the same retained recording", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const uploadedAttachmentId = createPendingAttachmentId(".webm");
      const pendingPath = path.join(config.attachmentsDir, `${uploadedAttachmentId}.webm`);
      yield* fileSystem.makeDirectory(config.attachmentsDir, { recursive: true });
      yield* fileSystem.writeFileString(pendingPath, "video!");
      const response = {
        id: "desktop-recording",
        tabId: "tab-1",
        path: "/desktop/recording.webm",
        mimeType: "video/webm",
        sizeBytes: 6,
        createdAt: "2026-09-07T00:00:00.000Z",
        uploadedAttachmentId,
      };
      const claim = claimPreviewRecording(ThreadId.make("thread-1"), response);
      const [first, second] = yield* Effect.all([claim, claim], { concurrency: "unbounded" });
      expect(first).toEqual(second);
      expect(yield* claim).toEqual(first);
      expect(yield* fileSystem.readFileString(first.path)).toBe("video!");
      expect(yield* fileSystem.exists(pendingPath)).toBe(true);
      const wrongThread = yield* claimPreviewRecording(ThreadId.make("thread-2"), response).pipe(
        Effect.result,
      );
      expect(wrongThread._tag).toBe("Failure");
      const wrongPath = yield* claimPreviewRecording(ThreadId.make("thread-1"), {
        ...response,
        uploadedAttachmentId: `../${uploadedAttachmentId}`,
      }).pipe(Effect.result);
      expect(wrongPath._tag).toBe("Failure");
    }).pipe(
      Effect.provide(
        recordingLayer.pipe(
          Layer.provideMerge(Layer.succeed(Invocation.McpInvocationContext, recordingScope)),
          Layer.provideMerge(ServerSettings.layerTest({ enableAgentBrowserAccess: true })),
          Layer.provideMerge(
            Layer.mock(Threads.ThreadManagementService)({
              getThreadShell: (id) => Effect.succeed(liveThreadShell(id, {})),
            }),
          ),
        ),
      ),
    ),
  );

  it.effect("rejects an incomplete uploaded recording and keeps the pending file", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const uploadedAttachmentId = createPendingAttachmentId(".webm");
      const pendingPath = path.join(config.attachmentsDir, `${uploadedAttachmentId}.webm`);
      yield* fileSystem.makeDirectory(config.attachmentsDir, { recursive: true });
      yield* fileSystem.writeFileString(pendingPath, "video!");
      const response = {
        id: "desktop-recording",
        tabId: "tab-1",
        path: "/desktop/recording.webm",
        mimeType: "video/webm",
        sizeBytes: 5,
        createdAt: "2026-09-07T00:00:00.000Z",
        uploadedAttachmentId,
      };
      const failure = yield* claimPreviewRecording(ThreadId.make("thread-1"), response).pipe(
        Effect.flip,
      );
      expect(failure._tag).toBe("PreviewAutomationRecordingTransferError");
      expect(yield* fileSystem.exists(pendingPath)).toBe(true);
    }).pipe(
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-preview-recording-" }).pipe(
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    ),
  );
});

const vaultMcpClient = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "vault-receipt-test", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "vault-receipt-test", version: "1" },
  },
  getClient: Effect.die("unused"),
});

it.effect.each([
  ["preview_fill_credential", "completed"],
  ["preview_fill_credential", "unresolved"],
  ["preview_fill_credential", "legacy"],
] as const)("vault379: registered %s preserves %s boundaries", ([name, scenario]) => {
  let live = true;
  const database = Sqlite.layerMemory.pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-vault-receipts-" })),
    Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
  );
  const services = Layer.mergeAll(
    Receipts.layer,
    Layer.effect(Broker.PreviewAutomationBroker, Broker.make),
    Layer.mock(Threads.ThreadManagementService)({
      getThreadShell: (id) =>
        Effect.succeed(liveThreadShell(id, live ? {} : { activeRunId: null })),
    }),
  ).pipe(Layer.provideMerge(database));
  const registered = McpHttpServer.toolkitRegistration(
    PreviewStandardToolkit,
    PreviewHandlers.layerStandard,
  ).pipe(Layer.provideMerge(McpHttpServer.layerInProcessMcpServer), Layer.provideMerge(services));
  return Effect.scoped(
    Effect.gen(function* () {
      const broker = yield* Broker.PreviewAutomationBroker;
      const server = yield* McpServer.McpServer;
      const ready = yield* Deferred.make<void>();
      const tabId = PreviewTabId.make("vault-tab");
      const operation = "fillCredential";
      const result = {
        filled: true,
        item: "synthetic-item",
        field: "password",
        site: "example.test",
        tabId,
      };
      let effects = 0;
      let loseReply = false;
      yield* Stream.runForEach(
        yield* broker.connect({
          clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
          environmentId: recordingScope.environmentId,
          supportedOperations: [operation, "status"],
        }),
        (event) =>
          Effect.gen(function* () {
            if (event.type === "connected") {
              yield* Deferred.succeed(ready, undefined);
              return;
            }
            const request = event.request;
            if (request.operation === operation) effects++;
            yield* broker.respond({
              clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
              connectionId: event.connectionId,
              requestId: request.requestId,
              ...(request.operation === operation && loseReply
                ? {
                    ok: false,
                    error: {
                      _tag: "PreviewAutomationExecutionError",
                      message: "synthetic reply lost after effect",
                    },
                  }
                : {
                    ok: true,
                    result: request.operation === "status" ? { available: true } : result,
                  }),
            });
          }),
      ).pipe(Effect.forkScoped);
      yield* Deferred.await(ready);
      const call = (key: string, scope: Invocation.McpInvocationScope = recordingScope) =>
        server
          .callTool({
            name,
            arguments: {
              tabId,
              item: "synthetic-item",
              field: "password",
              locator: "#password",
              clientRequestId: key,
            },
          })
          .pipe(
            Effect.provideService(Invocation.McpInvocationContext, scope),
            Effect.provideService(McpSchema.McpServerClient, vaultMcpClient),
          );
      if (scenario === "completed") {
        const first = yield* call("completed");
        expect(first.isError, JSON.stringify(first)).not.toBe(true);
        expect(first.structuredContent).toMatchObject(result);
        expect((yield* call("completed")).structuredContent).toEqual(first.structuredContent);
        expect(effects).toBe(1);
        live = false;
        const revoked = yield* call("completed");
        expect(JSON.stringify(revoked)).toContain("parent_not_active");
        expect(effects).toBe(1);
      } else if (scenario === "legacy") {
        const legacy = yield* call("legacy", {
          ...recordingScope,
          client: {
            sessionId: "legacy-peer",
            label: "Legacy",
            access: "full-access",
            linked: true,
          },
        });
        expect(JSON.stringify(legacy)).toContain("capability_denied");
        expect(effects).toBe(0);
      } else {
        loseReply = true;
        const uncertain = yield* call("unresolved");
        expect(JSON.stringify(uncertain)).toContain("outcome_unknown");
        expect(JSON.stringify(uncertain)).toContain("dispatch_started");
        expect(effects).toBe(1);
        expect(JSON.stringify(yield* call("unresolved"))).toContain("outcome_unknown");
        expect(effects).toBe(1);
      }
    }),
  ).pipe(Effect.provide(registered));
});

it.each([
  ["t3-f310ecf3-lq-f13e7", "aria-ref=t3-f310ecf3-lq-f13e7"],
  ["t3-f310ecf3-lq-e5", "aria-ref=t3-f310ecf3-lq-e5"],
  ["ref=t3-f310ecf3-lq-e5", "aria-ref=t3-f310ecf3-lq-e5"],
  ["aria-ref=t3-f310ecf3-lq-e5", "aria-ref=t3-f310ecf3-lq-e5"],
  ["#recaptcha-anchor", "#recaptcha-anchor"],
  ['role=checkbox[name="I\'m not a robot"]', 'role=checkbox[name="I\'m not a robot"]'],
])("captchaPlan sends solver locator %s as %s", (locator, expected) => {
  const [click] = captchaPlan({ present: true, kind: "click", locator }) ?? [];
  expect(click?.input).toEqual({ locator: expected });
  const [drag] =
    captchaPlan({ present: true, kind: "drag", source: locator, target: locator }) ?? [];
  expect(drag?.input).toEqual({ source: expected, target: expected });
  const [hold] = captchaPlan({ present: true, kind: "hold", locator }) ?? [];
  expect(hold?.input).toEqual({ locator: expected, holdMs: 12_000 });
});

it("captchaPlan drags a handle by its pixels and drops a drag that names no end", () => {
  expect(
    captchaPlan({ present: true, kind: "drag", source: "#handle", toX: 290, toY: 122 }),
  ).toEqual([{ operation: "drag", input: { source: "#handle", to: { x: 290, y: 122 } } }]);
  expect(captchaPlan({ present: true, kind: "drag", x: 30, y: 120, toX: 290 })).toBeNull();
  expect(captchaPlan({ present: true, kind: "hold" })).toBeNull();
});

it("captchaPlan keeps a grid's first tile, its remaining tiles and Verify in order", () => {
  expect(
    captchaPlan({
      present: true,
      kind: "click",
      locator: "t3-f310ecf3-lq-f13e7",
      steps: [{ locator: "t3-f310ecf3-lq-f13e8" }, { x: 12, y: 34 }, { locator: "#verify" }],
    }),
  ).toEqual([
    { operation: "click", input: { locator: "aria-ref=t3-f310ecf3-lq-f13e7" } },
    { operation: "click", input: { locator: "aria-ref=t3-f310ecf3-lq-f13e8" } },
    { operation: "click", input: { x: 12, y: 34 } },
    { operation: "click", input: { locator: "#verify" } },
  ]);
});

it("captchaPlan drops a step that names nothing to click and falls back past blank locators", () => {
  expect(
    captchaPlan({
      present: true,
      kind: "click",
      locator: "   ",
      x: 10,
      y: 20,
      steps: [{}, { x: 5 }, { locator: "  ", x: 30, y: 40 }],
    }),
  ).toEqual([
    { operation: "click", input: { x: 10, y: 20 } },
    { operation: "click", input: { x: 30, y: 40 } },
  ]);
  expect(
    captchaPlan({
      present: true,
      kind: "type",
      text: "K7PQ2",
      x: 200,
      y: 316,
      steps: [{ locator: "#submit" }],
    }),
  ).toEqual([
    { operation: "click", input: { x: 200, y: 316 } },
    { operation: "type", input: { text: "K7PQ2", clear: true } },
    { operation: "click", input: { locator: "#submit" } },
  ]);
  expect(captchaPlan({ present: true, kind: "type", text: "", locator: "#captcha" })).toBeNull();
});

it("captchaPlan caps a grid's steps at the largest challenge", () => {
  const steps = Array.from({ length: 20 }, (_, i) => ({ locator: `#tile-${i}` }));
  expect(captchaPlan({ present: true, kind: "click", locator: "#first", steps })?.length).toBe(17);
});

it("remapCaptchaPlan follows a grid's refs onto a fresher tree, or refuses", () => {
  const read = [
    '- iframe "recaptcha challenge expires in two minutes" [ref=t3-abc-2-e2] [box=0,0,400,580]:',
    '  - button "Tile" [ref=t3-abc-2-f2e3] [box=0,120,100,100]',
    '  - button "Tile" [ref=t3-abc-2-f2e4] [box=100,120,100,100]',
    '  - button "Verify" [ref=t3-abc-2-f2e9] [box=300,520,100,40]',
  ].join("\n");
  const plan = [
    { operation: "click" as const, input: { locator: "aria-ref=t3-abc-2-f2e4" } },
    { operation: "click" as const, input: { x: 5, y: 6 } },
    { operation: "click" as const, input: { locator: "aria-ref=t3-abc-2-f2e9" } },
  ];
  // A new generation keeps each element's native ref; a tile swapped in place keeps its box.
  const fresh = [
    '- iframe "recaptcha challenge expires in two minutes" [ref=t3-abc-3-e2] [box=0,0,400,580]:',
    '  - button "Tile" [ref=t3-abc-3-f2e3] [box=0,120,100,100]',
    '  - button "Tile" [ref=t3-abc-3-f2e12] [box=100,120,100,100]',
    '  - button "Verify" [active] [ref=t3-abc-3-f2e9] [box=300,520,100,40]',
  ].join("\n");
  expect(remapCaptchaPlan(plan, read, fresh)).toEqual([
    { operation: "click", input: { locator: "aria-ref=t3-abc-3-f2e12" } },
    { operation: "click", input: { x: 5, y: 6 } },
    { operation: "click", input: { locator: "aria-ref=t3-abc-3-f2e9" } },
  ]);
  // A new round re-renders the grid: Verify is gone and no step may guess at its replacement.
  const newRound = fresh.replace(
    'button "Verify" [active] [ref=t3-abc-3-f2e9]',
    'button "Skip" [ref=t3-abc-3-f2e20]',
  );
  expect(remapCaptchaPlan(plan, read, newRound)).toBeNull();
  // Two candidates in the same place are ambiguous, not a match.
  const ambiguous = fresh.replace("t3-abc-3-f2e3] [box=0,120", "t3-abc-3-f2e13] [box=100,120");
  expect(remapCaptchaPlan(plan.slice(0, 1), read, ambiguous)).toBeNull();
  // Single-quoted YAML lines (names containing ": ") and drag source/target refs remap too.
  const quotedRead = [
    "- 'button \"Slider: knob\" [ref=t3-abc-2-e1] [box=10,20,40,40]'",
    "- 'generic \"Target: slot\" [ref=t3-abc-2-e2] [box=210,20,40,40]'",
  ].join("\n");
  const quotedFresh = [
    "- 'button \"Slider: knob\" [ref=t3-abc-3-e1] [box=10,20,40,40]'",
    "- 'generic \"Target: slot\" [ref=t3-abc-3-e9] [box=210,20,40,40]'",
  ].join("\n");
  expect(
    remapCaptchaPlan(
      [
        {
          operation: "drag",
          input: { source: "aria-ref=t3-abc-2-e1", target: "aria-ref=t3-abc-2-e2" },
        },
      ],
      quotedRead,
      quotedFresh,
    ),
  ).toEqual([
    {
      operation: "drag",
      input: { source: "aria-ref=t3-abc-3-e1", target: "aria-ref=t3-abc-3-e9" },
    },
  ]);
});

it("compactTreeForSolver drops bulky unselected select options and bounds huge trees around captchas", () => {
  const longForm = [
    '- combobox "Country" [ref=t3-abc-1-e1] [box=20,20,200,24]:',
    '  - option "Country 0" [selected] [box=0,0,0,0]',
    ...Array.from({ length: 240 }, (_, i) => `  - option "Country ${i + 1}" [box=0,0,0,0]`),
    '- combobox "Captcha pick" [ref=t3-abc-1-e2] [box=20,60,200,24]:',
    ...Array.from({ length: 4 }, (_, i) => `  - option "Choice ${i}" [box=0,0,0,0]`),
    '- textbox "Type the characters in the image" [ref=t3-abc-1-e3] [box=20,120,200,24]',
  ].join("\n");
  const compacted = compactTreeForSolver(longForm)!;
  expect(compacted).toContain('option "Country 0" [selected]');
  expect(compacted).toContain("240 options omitted");
  expect(compacted).not.toContain('option "Country 1"');
  // Small selects keep all their options for select-based captchas.
  expect(compacted).toContain('option "Choice 3"');
  expect(compacted).toContain("t3-abc-1-e3");

  // An oversized non-option tree (>20k chars) stays within 20k and keeps the captcha refs at the bottom.
  const huge = [
    ...Array.from({ length: 400 }, (_, i) => `- paragraph: ${"x".repeat(70)} item ${i}`),
    '- textbox "Type the characters in the image" [ref=t3-abc-1-e99] [box=20,120,200,24]',
    '- button "Continue" [ref=t3-abc-1-e100] [box=20,160,100,24]',
  ].join("\n");
  expect(huge.length).toBeGreaterThan(25_000);
  const windowed = compactTreeForSolver(huge)!;
  expect(windowed.length).toBeLessThanOrEqual(20_000);
  expect(windowed).toContain("t3-abc-1-e99");
  expect(windowed).toContain("t3-abc-1-e100");
});

// Broker replies cross asynchronous boundaries. Advance only the settle delay as it
// is scheduled, leaving request deadlines under the test clock.
const settleClock = TestClock.testClockWith((clock) =>
  Effect.succeed<Clock.Clock>({
    ...clock,
    sleep: (duration) =>
      Duration.toMillis(duration) === 100 ? clock.adjust(duration) : clock.sleep(duration),
  }),
);

const solveCaptchaSnapshot = (visibleText: string, tree?: string) => ({
  url: "https://shop.test/cart",
  title: "Cart",
  loading: false,
  visibleText,
  accessibilityTree: tree ?? [{ role: "img", name: visibleText }],
  consoleEntries: [],
  networkEntries: [],
  actionTimeline: [],
  screenshot: { mimeType: "image/png" as const, data: "AA==", width: 10, height: 10 },
});

// A challenge the model can misread as gone: an open grid with tiles, no solved checkbox.
const OPEN_CHALLENGE_TREE = [
  '- iframe "recaptcha challenge" [ref=t3-f310ecf3-ls-e1]:',
  '  - img "captcha tile" [ref=t3-f310ecf3-ls-e2]',
  '  - button "Verify" [ref=t3-f310ecf3-ls-e3]',
].join("\n");

// A grid answers its first tile, then the remaining tiles and its Verify in one answer.
const GRID_ANSWERS: ReadonlyArray<CaptchaAnswerGenerationResult> = [
  { present: true, kind: "click", locator: "#tile-1" },
  {
    present: true,
    kind: "click",
    locator: "#tile-2",
    steps: [{ locator: "#tile-3" }, { locator: "#verify" }],
  },
];

it.effect.each([
  ["solved", "checked out"],
  ["grid", "captcha 4821"],
  ["late-solve", "captcha 4821"],
  ["false-solved", "captcha 4821"],
  ["not-solved", "captcha 4821"],
  ["act-fails", "captcha 4821"],
  ["hold", "captcha 4821"],
  ["slider-retry", "captcha 4821"],
] as const)(
  "preview_solve_captcha %s solves in-page or reveals the tab",
  ([scenario, secondText]) => {
    let reveals = 0;
    let solverCalls = 0;
    let lastSolverInput: CaptchaAnswerGenerationInput | undefined;
    const database = Sqlite.layerMemory.pipe(
      Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-solve-captcha-" })),
      Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
    );
    const services = Layer.mergeAll(
      Receipts.layer,
      Layer.effect(Broker.PreviewAutomationBroker, Broker.make),
      Layer.mock(Threads.ThreadManagementService)({
        getThreadShell: (id) => Effect.succeed(liveThreadShell(id, {})),
      }),
      Layer.effect(
        TextGeneration.TextGeneration,
        Effect.succeed(
          TextGeneration.TextGeneration.of({
            generateTranscriptionPostProcessing: () => Effect.die("unused"),
            generateCommitMessage: () => Effect.die("unused"),
            generatePrContent: () => Effect.die("unused"),
            generateBranchName: () => Effect.die("unused"),
            generateThreadTitle: () => Effect.die("unused"),
            generateReviewGuide: () => Effect.die("unused"),
            generateCaptchaAnswer: (input) =>
              Effect.sync(() => {
                lastSolverInput = input;
                solverCalls++;
                const plan: CaptchaAnswerGenerationResult = {
                  present: true,
                  kind: "type",
                  text: "4821",
                  locator: "#captcha",
                };
                // Solved: a later read sees the widget gone. Not solved: the widget stands and
                // every read answers it. A late solve: the twelve passes all answer it and only
                // the confirmation after them sees it gone.
                if (scenario === "solved" || scenario === "false-solved")
                  return solverCalls === 1 ? plan : { present: false };
                if (scenario === "grid") return GRID_ANSWERS[solverCalls - 1] ?? { present: false };
                if (scenario === "late-solve") return solverCalls <= 12 ? plan : { present: false };
                // HUMAN's button has no ref, so the model names its pixels.
                if (scenario === "hold")
                  return solverCalls === 1
                    ? { present: true, kind: "hold", x: 40, y: 60 }
                    : { present: false };
                // A timed-out DataDome slider shows Retry; the fresh slider's handle is not in the tree.
                if (scenario === "slider-retry")
                  return (
                    (
                      [
                        { present: true, kind: "click", x: 200, y: 300 },
                        { present: true, kind: "drag", x: 30, y: 120, toX: 290, toY: 122 },
                      ] satisfies ReadonlyArray<CaptchaAnswerGenerationResult>
                    )[solverCalls - 1] ?? { present: false }
                  );
                return plan;
              }),
          }),
        ),
      ),
      Layer.effect(
        Manager.PreviewManager,
        Effect.succeed(
          Manager.PreviewManager.of({
            transfer: () => Effect.die("unused"),
            open: () => Effect.die("unused"),
            reportStatus: () => Effect.die("unused"),
            markHeadless: () => Effect.die("unused"),
            announce: () => Effect.die("unused"),
            requestReveal: () =>
              Effect.sync(() => {
                reveals++;
                return { offscreen: Effect.never };
              }),
            setSiteHold: () => Effect.die("unused"),
            resize: () => Effect.die("unused"),
            adjust: () => Effect.die("unused"),
            close: () => Effect.die("unused"),
            registerSiteHoldClear: () => Effect.die("unused"),
            registerBeforeClose: () => Effect.die("unused"),
            list: () => Effect.die("unused"),
            events: Stream.empty,
            subscribeServerEvents: Effect.die("unused"),
            subscribeEvents: Effect.die("unused"),
          }),
        ),
      ),
      ServerSettings.layerTest({
        providerInstances: {
          [ProviderInstanceId.make("claude-code")]: { driver: "claudeAgent" },
        },
        defaultModelSelection: {
          instanceId: ProviderInstanceId.make("claude-code"),
          model: "claude-x",
        },
      }),
    ).pipe(Layer.provideMerge(database));
    const registered = McpHttpServer.toolkitRegistration(
      PreviewStandardToolkit,
      PreviewHandlers.layerStandard,
    ).pipe(Layer.provideMerge(McpHttpServer.layerInProcessMcpServer), Layer.provideMerge(services));
    return Effect.scoped(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const ready = yield* Deferred.make<void>();
        const tabId = PreviewTabId.make("solve-tab");
        let snapshots = 0;
        let treeReads = 0;
        let acts = 0;
        let statusCalls = 0;
        const stepTimeouts: Array<number | undefined> = [];
        const actions: Array<{ readonly operation: string; readonly input: unknown }> = [];
        yield* Stream.runForEach(
          yield* broker.connect({
            clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
            environmentId: recordingScope.environmentId,
            supportedOperations: ["snapshot", "type", "click", "drag", "status"],
          }),
          (event) =>
            Effect.gen(function* () {
              if (event.type === "connected") {
                yield* Deferred.succeed(ready, undefined);
                return;
              }
              const request = event.request;
              if (request.operation === "status") statusCalls++;
              if (request.operation !== "snapshot" && request.operation !== "status")
                actions.push({ operation: request.operation, input: request.input });
              if (request.operation === "snapshot") {
                if ((request.input as { readonly pixelsRequired?: boolean }).pixelsRequired)
                  snapshots++;
                else treeReads++;
              }
              if (
                request.operation === "type" ||
                request.operation === "click" ||
                request.operation === "drag"
              ) {
                acts++;
                stepTimeouts.push(
                  (request.input as { readonly timeoutMs?: number } | undefined)?.timeoutMs,
                );
              }
              if (request.operation === "type" && scenario === "act-fails") {
                yield* broker.respond({
                  clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
                  connectionId: event.connectionId,
                  requestId: request.requestId,
                  ok: false,
                  error: {
                    _tag: "PreviewAutomationTimeoutError",
                    message: 'No element matches "t3-f310ecf3-ls-f13e7".',
                  },
                });
                return;
              }
              yield* broker.respond({
                clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
                connectionId: event.connectionId,
                requestId: request.requestId,
                ok: true,
                result:
                  request.operation === "status"
                    ? {
                        available: true,
                        visible: true,
                        tabId,
                        url: "https://shop.test/cart",
                        title: "Cart",
                        loading: false,
                      }
                    : request.operation === "snapshot"
                      ? solveCaptchaSnapshot(
                          snapshots === 1 ? "captcha 4821" : secondText,
                          scenario === "false-solved" ? OPEN_CHALLENGE_TREE : undefined,
                        )
                      : {},
              });
            }),
        ).pipe(Effect.forkScoped);
        yield* Deferred.await(ready);
        const result = yield* solveCaptcha({ tabId }).pipe(
          Effect.provideService(Invocation.McpInvocationContext, recordingScope),
          Effect.provideService(Clock.Clock, yield* settleClock),
        );
        // The solver reads the page tree, not pixels alone: refs must reach it.
        expect(lastSolverInput?.accessibilityTree ?? "").toContain("img");
        // With tabId supplied, solveCaptcha skips startup and per-action status round trips,
        // and caps each step timeout well below Playwright's 15 s default.
        expect(statusCalls).toBe(0);
        if (scenario === "hold") {
          // The press stays down for the check to fill; its step outlasts the hold.
          expect(result).toEqual({ solved: true, revealed: false, kind: "hold" });
          expect(actions).toEqual([
            { operation: "click", input: { x: 40, y: 60, holdMs: 12_000, timeoutMs: 15_000 } },
          ]);
        } else if (scenario === "slider-retry") {
          expect(result).toEqual({ solved: true, revealed: false, kind: "drag" });
          expect(actions).toEqual([
            { operation: "click", input: { x: 200, y: 300, timeoutMs: 3_000 } },
            {
              operation: "drag",
              input: { from: { x: 30, y: 120 }, to: { x: 290, y: 122 }, timeoutMs: 6_000 },
            },
          ]);
        } else expect(stepTimeouts.every((timeout) => timeout === 3_000)).toBe(true);
        if (scenario === "solved") {
          expect(result).toMatchObject({ solved: true, revealed: false });
          expect(reveals).toBe(0);
          expect(acts).toBe(1);
          expect(snapshots).toBe(2);
          // Pass 1 checks the cheap tree first, then settles with two agreeing reads.
          expect(treeReads).toBe(3);
        } else if (scenario === "grid") {
          // One call clears a grid: the first tile, then the remaining tiles and Verify land
          // together, and the next read sees the widget gone.
          expect(result).toMatchObject({ solved: true, revealed: false });
          expect(reveals).toBe(0);
          expect(acts).toBe(4);
          expect(snapshots).toBe(3);
        } else if (scenario === "late-solve") {
          // The confirmation after the last pass catches a solve the passes never saw.
          expect(result).toMatchObject({ solved: true, revealed: false });
          expect(reveals).toBe(0);
          expect(acts).toBe(12);
          expect(snapshots).toBe(13);
        } else if (scenario === "false-solved") {
          // The model called an open challenge gone; the tree keeps it not-solved.
          expect(result).toMatchObject({ solved: false, revealed: true });
          expect(reveals).toBe(1);
          expect(acts).toBe(1);
        } else if (scenario === "not-solved") {
          expect(result).toMatchObject({ solved: false, revealed: true });
          expect(result.detail).toContain("The widget survived");
          expect(reveals).toBe(1);
          expect(acts).toBe(12);
          expect(snapshots).toBe(13);
        } else if (scenario === "act-fails") {
          // A failed action must say so, not report a widget that survived.
          expect(result).toMatchObject({ solved: false, revealed: true });
          expect(result.detail).toContain("did not land");
          expect(reveals).toBe(1);
        }
      }),
    ).pipe(Effect.provide(registered));
  },
);

const snapshotWithTree = (accessibilityTree: string) => ({
  url: "https://shop.test/signup",
  title: "Signup",
  loading: false,
  visibleText: "Signup",
  accessibilityTree,
  consoleEntries: [],
  networkEntries: [],
  actionTimeline: [],
  screenshot: { mimeType: "image/png" as const, data: "AA==", width: 10, height: 10 },
});

const UNCHECKED_RECAPTCHA = [
  '- iframe "reCAPTCHA" [ref=t3-abc-1-e1]:',
  '  - checkbox "I\'m not a robot" [ref=t3-abc-1-f1e5]',
].join("\n");

// The checkbox spins for about 0.2 s after its click before the grid opens.
const SPINNING_RECAPTCHA = [
  '- iframe "reCAPTCHA" [active] [ref=t3-abc-1-e1]:',
  '  - checkbox "I\'m not a robot" [disabled] [ref=t3-abc-1-f1e5]',
].join("\n");

const CHECKED_RECAPTCHA = [
  '- iframe "reCAPTCHA" [ref=t3-abc-2-e1]:',
  '  - checkbox "I\'m not a robot" [checked] [ref=t3-abc-2-f1e5]',
].join("\n");

const OPEN_RECAPTCHA_GRID = [
  '- iframe "reCAPTCHA" [ref=t3-abc-2-e1]:',
  '  - checkbox "I\'m not a robot" [ref=t3-abc-2-f1e5]',
  '- iframe "recaptcha challenge expires in two minutes" [ref=t3-abc-2-e2]:',
  '  - button "Get a new challenge" [ref=t3-abc-2-f2e1]',
  '  - button "Tile" [ref=t3-abc-2-f2e3]',
  '  - button "Tile" [ref=t3-abc-2-f2e4]',
  '  - button "Verify" [ref=t3-abc-2-f2e9]',
].join("\n");

// The same grid as a later read issues it: every snapshot re-issues the ref generation.
const gridInGeneration = (generation: number) =>
  OPEN_RECAPTCHA_GRID.replaceAll("t3-abc-2-", `t3-abc-${generation}-`);

// Apple's own captcha: an image of characters above its textbox, at the bottom of a long form
// whose 700 region and country options come first.
const textCaptchaAt = (top: number) =>
  [
    ...Array.from({ length: 700 }, (_, i) => `  - option "Country number ${i}" [box=0,0,0,0]`),
    '- textbox "Company name" [ref=t3-abc-1-e2] [box=40,120,300,32]',
    `- img "Captcha" [ref=t3-abc-1-e6] [box=40,${top - 110},300,100]`,
    `- textbox "Type the characters in the image" [ref=t3-abc-1-e7] [box=40,${top},300,32]`,
    `- button "Continue" [cursor=pointer] [ref=t3-abc-1-e8] [box=40,${top + 50},120,32]`,
  ].join("\n");

it.effect.each([
  "checkbox-direct",
  "checkbox-then-grid",
  "covered-checkbox-falls-back-to-solver",
  "open-grid-first-pass",
  "failed-step-feedback",
  "failed-act-then-unseen",
  "no-extra-read-after-solver-null",
  "stale-ref-remap",
  "checkbox-guard",
  "text-captcha-below-fold",
  "text-captcha-quoted-label",
  "widget-unseen",
] as const)("solveCaptcha optimization: %s", (scenario) => {
  let solverCalls = 0;
  const solverInputs: Array<CaptchaAnswerGenerationInput> = [];
  const database = Sqlite.layerMemory.pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-solve-fast-" })),
    Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
  );
  const services = Layer.mergeAll(
    Receipts.layer,
    Layer.effect(Broker.PreviewAutomationBroker, Broker.make),
    Layer.mock(Threads.ThreadManagementService)({
      getThreadShell: (id) => Effect.succeed(liveThreadShell(id, {})),
    }),
    Layer.effect(
      TextGeneration.TextGeneration,
      Effect.succeed(
        TextGeneration.TextGeneration.of({
          generateTranscriptionPostProcessing: () => Effect.die("unused"),
          generateCommitMessage: () => Effect.die("unused"),
          generatePrContent: () => Effect.die("unused"),
          generateBranchName: () => Effect.die("unused"),
          generateThreadTitle: () => Effect.die("unused"),
          generateReviewGuide: () => Effect.die("unused"),
          generateCaptchaAnswer: (input) => {
            solverInputs.push(input);
            solverCalls++;
            if (scenario === "stale-ref-remap") {
              const read = /t3-abc-(\d+)-/.exec(input.accessibilityTree ?? "")?.[1];
              return Effect.succeed({
                present: true,
                kind: "click",
                locator: `aria-ref=t3-abc-${read}-f2e3`,
                steps: [
                  { locator: `t3-abc-${read}-f2e4` },
                  { locator: `aria-ref=t3-abc-${read}-f2e9` },
                ],
              });
            }
            if (
              scenario === "text-captcha-below-fold" ||
              scenario === "text-captcha-quoted-label"
            ) {
              // A viewport capture shows the widget only once its box is inside the viewport.
              const tree = input.accessibilityTree ?? "";
              return Effect.succeed(
                tree.includes("[box=40,1475,") || solverCalls > 1
                  ? { present: false }
                  : {
                      present: true,
                      kind: "type",
                      text: "K7PQ2",
                      locator: "aria-ref=t3-abc-1-e7",
                      steps: [{ locator: "aria-ref=t3-abc-1-e8" }],
                    },
              );
            }
            if (scenario === "checkbox-guard") {
              // The model reaches for the checkbox under an open grid, then answers the grid.
              const read = /t3-abc-(\d+)-/.exec(input.accessibilityTree ?? "")?.[1];
              return Effect.succeed(
                solverCalls === 1
                  ? { present: true, kind: "click", locator: `aria-ref=t3-abc-${read}-f1e5` }
                  : {
                      present: true,
                      kind: "click",
                      locator: `aria-ref=t3-abc-${read}-f1e5`,
                      steps: [{ locator: `aria-ref=t3-abc-${read}-f2e3` }],
                    },
              );
            }
            if (scenario === "covered-checkbox-falls-back-to-solver") {
              return Effect.succeed({
                present: true,
                kind: "click",
                locator: "#dismiss-cookie-banner",
                steps: [{ locator: "aria-ref=t3-abc-1-f1e5" }],
              });
            }
            if (scenario === "checkbox-then-grid" || scenario === "open-grid-first-pass") {
              return Effect.succeed({
                present: true,
                kind: "click",
                locator: "#tile-1",
                steps: [{ locator: "#tile-2" }, { locator: "t3-abc-2-f2e9" }],
              });
            }
            if (scenario === "failed-act-then-unseen") {
              return Effect.succeed(
                solverCalls === 1
                  ? { present: true, kind: "click", locator: "#stale" }
                  : { present: false },
              );
            }
            if (scenario === "failed-step-feedback") {
              if (solverCalls === 1) {
                return Effect.succeed({ present: true, kind: "click", locator: "#stale" });
              }
              if (solverCalls === 2) {
                return Effect.succeed({ present: true, kind: "click", locator: "#working" });
              }
              return Effect.succeed({ present: false });
            }
            if (scenario === "no-extra-read-after-solver-null") {
              if (solverCalls === 1) {
                return Effect.succeed({ present: true, kind: "click", locator: "#tile-1" });
              }
              return Effect.fail(
                new (class extends Error {
                  readonly _tag = "TextGenerationError" as const;
                })("timed out") as never,
              );
            }
            return Effect.succeed({ present: false });
          },
        }),
      ),
    ),
    ServerSettings.layerTest({
      providerInstances: {
        [ProviderInstanceId.make("claude-code")]: { driver: "claudeAgent" },
      },
      defaultModelSelection: {
        instanceId: ProviderInstanceId.make("claude-code"),
        model: "claude-x",
      },
    }),
  ).pipe(Layer.provideMerge(database));
  const registered = McpHttpServer.toolkitRegistration(
    PreviewStandardToolkit,
    PreviewHandlers.layerStandard,
  ).pipe(Layer.provideMerge(McpHttpServer.layerInProcessMcpServer), Layer.provideMerge(services));
  return Effect.scoped(
    Effect.gen(function* () {
      const broker = yield* Broker.PreviewAutomationBroker;
      const ready = yield* Deferred.make<void>();
      const tabId = PreviewTabId.make("fast-tab");
      let snapshots = 0;
      let treeReads = 0;
      let generation = 0;
      let landedClicks = 0;
      let swapped = false;
      let spinningReads = 0;
      let scrolledToCaptcha = false;
      let bannerDismissed = false;
      const operations: Array<string> = [];
      const reads: number[] = [];
      let statusCalls = 0;
      const clicks: Array<{ readonly locator?: string; readonly timeoutMs?: number }> = [];
      yield* Stream.runForEach(
        yield* broker.connect({
          clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
          environmentId: recordingScope.environmentId,
          supportedOperations: ["snapshot", "click", "type", "evaluate", "status"],
        }),
        (event) =>
          Effect.gen(function* () {
            if (event.type === "connected") {
              yield* Deferred.succeed(ready, undefined);
              return;
            }
            const request = event.request;
            operations.push(request.operation);
            if (request.operation === "status") statusCalls++;
            if (request.operation === "evaluate") {
              const expression = (request.input as { readonly expression: string }).expression;
              const scrolls = !scrolledToCaptcha && expression.includes("1475");
              scrolledToCaptcha ||= scrolls;
              yield* broker.respond({
                clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
                connectionId: event.connectionId,
                requestId: request.requestId,
                ok: true,
                result: { value: scrolls, evaluatedIn: "isolated" },
              });
              return;
            }
            if (request.operation === "snapshot") {
              generation++;
              if ((request.input as { readonly pixelsRequired?: boolean }).pixelsRequired)
                snapshots++;
              else {
                treeReads++;
                reads.push(yield* Clock.currentTimeMillis);
              }
            }
            if (request.operation === "click") {
              const clickInput = request.input as {
                readonly locator?: string;
                readonly timeoutMs?: number;
              };
              clicks.push(clickInput);
              // A frame swap after the first tile revokes every ref the model read.
              if (scenario === "stale-ref-remap" && landedClicks === 1 && !swapped) {
                swapped = true;
                generation++;
              }
              if (
                scenario === "stale-ref-remap" &&
                !(clickInput.locator ?? "").startsWith(`aria-ref=t3-abc-${generation}-`)
              ) {
                yield* broker.respond({
                  clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
                  connectionId: event.connectionId,
                  requestId: request.requestId,
                  ok: false,
                  error: {
                    _tag: "PreviewAutomationInvalidSelectorError",
                    message: "This element ref is stale.",
                    detail: { staleRef: true },
                  },
                });
                return;
              }
              if (scenario === "covered-checkbox-falls-back-to-solver") {
                if (clickInput.locator === "#dismiss-cookie-banner") {
                  bannerDismissed = true;
                } else if (!bannerDismissed) {
                  yield* broker.respond({
                    clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
                    connectionId: event.connectionId,
                    requestId: request.requestId,
                    ok: false,
                    error: {
                      _tag: "PreviewAutomationTimeoutError",
                      message: "Playwright last saw: element intercepts pointer events.",
                      detail: { reason: "Playwright last saw: element intercepts pointer events." },
                    },
                  });
                  return;
                }
              }
              if (
                (scenario === "failed-step-feedback" || scenario === "failed-act-then-unseen") &&
                clickInput.locator === "#stale"
              ) {
                yield* broker.respond({
                  clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
                  connectionId: event.connectionId,
                  requestId: request.requestId,
                  ok: false,
                  error: {
                    _tag: "PreviewAutomationTimeoutError",
                    message: 'No element matches "#stale".',
                    detail: { reason: 'No element matches "#stale".' },
                  },
                });
                return;
              }
              landedClicks++;
            }
            // The page is what the landed clicks made it.
            const tree =
              scenario === "checkbox-direct"
                ? landedClicks === 0
                  ? UNCHECKED_RECAPTCHA
                  : CHECKED_RECAPTCHA
                : scenario === "covered-checkbox-falls-back-to-solver"
                  ? landedClicks < 2
                    ? UNCHECKED_RECAPTCHA
                    : CHECKED_RECAPTCHA
                  : scenario === "checkbox-then-grid"
                    ? landedClicks === 0
                      ? UNCHECKED_RECAPTCHA
                      : landedClicks === 1
                        ? (spinningReads += request.operation === "snapshot" ? 1 : 0) <= 3
                          ? SPINNING_RECAPTCHA
                          : OPEN_RECAPTCHA_GRID
                        : landedClicks < 4
                          ? OPEN_RECAPTCHA_GRID
                          : CHECKED_RECAPTCHA
                    : scenario === "open-grid-first-pass"
                      ? landedClicks < 3
                        ? OPEN_RECAPTCHA_GRID
                        : CHECKED_RECAPTCHA
                      : scenario === "stale-ref-remap"
                        ? landedClicks < 3
                          ? gridInGeneration(generation)
                          : CHECKED_RECAPTCHA
                        : scenario === "checkbox-guard"
                          ? landedClicks < 1
                            ? gridInGeneration(generation)
                            : CHECKED_RECAPTCHA
                          : scenario === "text-captcha-below-fold"
                            ? textCaptchaAt(scrolledToCaptcha ? 300 : 1475).slice(
                                0,
                                // The host's cap on every tree but a full one.
                                (request.input as { readonly fullTree?: boolean }).fullTree
                                  ? undefined
                                  : 20_000,
                              )
                            : scenario === "text-captcha-quoted-label"
                              ? [
                                  '- textbox "Hidden captcha" [ref=t3-abc-1-e1] [box=0,0,0,0]',
                                  `- 'textbox "Captcha: Enter characters" [ref=t3-abc-1-e7] [box=40,${scrolledToCaptcha ? 300 : 1475},300,32]'`,
                                  `- button "Continue" [ref=t3-abc-1-e8] [box=40,${scrolledToCaptcha ? 350 : 1525},120,32]`,
                                ].join("\n")
                              : '- img "captcha"';
            yield* broker.respond({
              clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
              connectionId: event.connectionId,
              requestId: request.requestId,
              ok: true,
              result:
                request.operation === "snapshot"
                  ? snapshotWithTree(tree)
                  : request.operation === "status"
                    ? { available: true, visible: true, tabId }
                    : {},
            });
          }),
      ).pipe(Effect.forkScoped);
      yield* Deferred.await(ready);
      const result = yield* solveCaptcha({ tabId }).pipe(
        Effect.provideService(Invocation.McpInvocationContext, recordingScope),
        Effect.provideService(Clock.Clock, yield* settleClock),
      );
      expect(statusCalls).toBe(0);
      if (scenario === "checkbox-direct") {
        expect(result).toEqual({ solved: true, revealed: false, kind: "click" });
        expect(solverCalls).toBe(0);
        // Pass 1 clicks the checkbox from the lightweight tree and settle confirms it: zero PNGs.
        expect(snapshots).toBe(0);
        expect(treeReads).toBe(2);
        expect(clicks).toEqual([{ locator: "aria-ref=t3-abc-1-f1e5", timeoutMs: 3_000 }]);
      } else if (scenario === "covered-checkbox-falls-back-to-solver") {
        // A failed direct checkbox click tries once, then hands the failure to the solver.
        expect(result).toEqual({ solved: true, revealed: false, kind: "click" });
        expect(solverCalls).toBe(1);
        expect(solverInputs[0]?.previousFailure).toContain("intercepts pointer events");
        expect(snapshots).toBe(1);
        expect(clicks.map((c) => c.locator)).toEqual([
          "aria-ref=t3-abc-1-f1e5",
          "#dismiss-cookie-banner",
          "aria-ref=t3-abc-1-f1e5",
        ]);
      } else if (scenario === "checkbox-then-grid") {
        expect(result).toEqual({ solved: true, revealed: false, kind: "click" });
        // reads[0] is pass-1 tree inspection; settle reads[1] and reads[2] are separated by the settle interval.
        expect(reads[2]!).toBeGreaterThan(reads[1]!);
        // The model reads the open grid, never the spinning checkbox before it, with only one PNG.
        expect(solverCalls).toBe(1);
        expect(solverInputs[0]?.accessibilityTree).toContain('button "Verify"');
        expect(snapshots).toBe(1);
        expect(clicks.map((c) => c.locator)).toEqual([
          "aria-ref=t3-abc-1-f1e5",
          "#tile-1",
          "#tile-2",
          "aria-ref=t3-abc-2-f2e9",
        ]);
      } else if (scenario === "open-grid-first-pass") {
        expect(result).toEqual({ solved: true, revealed: false, kind: "click" });
        expect(solverCalls).toBe(1);
        expect(snapshots).toBe(1);
        expect(clicks.map((c) => c.locator)).toEqual([
          "#tile-1",
          "#tile-2",
          "aria-ref=t3-abc-2-f2e9",
        ]);
      } else if (scenario === "failed-act-then-unseen") {
        // When zero steps landed, a later present:false must not claim solved.
        expect(result).toMatchObject({ solved: false, revealed: false });
        expect(result.detail).toContain("did not land");
      } else if (scenario === "failed-step-feedback") {
        expect(result).toEqual({ solved: true, revealed: false, kind: "click" });
        expect(solverCalls).toBe(3);
        expect(solverInputs[0]?.previousFailure).toBeUndefined();
        expect(solverInputs[1]?.previousFailure).toContain("3000ms");
        expect(solverInputs[1]?.previousFailure).toContain('No element matches "#stale".');
        expect(solverInputs[2]?.previousFailure).toBeUndefined();
        expect(clicks).toEqual([
          { locator: "#stale", timeoutMs: 3_000 },
          { locator: "#working", timeoutMs: 3_000 },
        ]);
      } else if (scenario === "stale-ref-remap") {
        // One tree read carries the rest of the grid onto fresh refs; no second model read.
        expect(result).toEqual({ solved: true, revealed: false, kind: "click" });
        expect(solverCalls).toBe(1);
        expect(snapshots).toBe(1);
        expect(clicks.map((c) => c.locator)).toEqual([
          "aria-ref=t3-abc-2-f2e3",
          "aria-ref=t3-abc-2-f2e4",
          "aria-ref=t3-abc-4-f2e4",
          "aria-ref=t3-abc-4-f2e9",
        ]);
      } else if (scenario === "checkbox-guard") {
        // The checkbox is never clicked under the open grid, and the model is told why.
        expect(result).toEqual({ solved: true, revealed: false, kind: "click" });
        expect(solverCalls).toBe(2);
        expect(solverInputs[1]?.previousFailure).toContain("checkbox click was skipped");
        expect(clicks.map((c) => c.locator)).toEqual(["aria-ref=t3-abc-3-f2e3"]);
        expect(snapshots).toBe(2);
      } else if (scenario === "text-captcha-below-fold") {
        // Pass 1 reads the cheap tree, jumps the widget into view, then takes one PNG and compacts
        // bulky select options before calling the solver.
        expect(result).toEqual({ solved: true, revealed: false, kind: "type" });
        expect(operations.slice(0, 4)).toEqual(["snapshot", "evaluate", "snapshot", "type"]);
        expect(snapshots).toBe(2);
        expect(solverInputs[0]?.accessibilityTree).toContain("[box=40,300,");
        expect(solverInputs[0]?.accessibilityTree).toContain("700 options omitted");
        expect(solverInputs[0]?.accessibilityTree).not.toContain('option "Country number 1"');
        expect(clicks.map((c) => c.locator)).toEqual(["aria-ref=t3-abc-1-e8"]);
      } else if (scenario === "text-captcha-quoted-label") {
        expect(result).toEqual({ solved: true, revealed: false, kind: "type" });
        expect(operations).toContain("evaluate");
      } else if (scenario === "widget-unseen") {
        expect(result).toMatchObject({ solved: false, revealed: false });
        expect(result.detail).toBe("The solver saw no captcha widget in the page capture.");
        expect(solverCalls).toBe(1);
      } else {
        expect(result).toMatchObject({ solved: false, revealed: false });
        expect(snapshots).toBe(2);
        expect(solverCalls).toBe(2);
      }
    }),
  ).pipe(Effect.provide(registered));
});

it.effect(
  "preview_act skips the follow-up status round trip when the host reports pageUrl and falls back when omitted",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
        const connected = yield* Deferred.make<void>();
        const tabId = PreviewTabId.make("act-tab");
        let reportPageUrl = true;
        const operations: string[] = [];
        const events = yield* broker.connect({
          clientId: "client-1",
          environmentId: scope.environmentId,
          supportedOperations: ["click", "dialog", "status"],
        });
        yield* Stream.runForEach(events, (event) => {
          if (event.type === "connected") return Deferred.succeed(connected, undefined);
          operations.push(event.request.operation);
          if (event.request.operation === "status") {
            return broker.respond({
              clientId: "client-1",
              connectionId: event.connectionId,
              requestId: event.request.requestId,
              ok: true,
              result: {
                available: true,
                visible: true,
                tabId,
                url: "https://legacy.example/page",
                title: "Legacy",
                loading: false,
              },
            });
          }
          if (event.request.operation === "dialog") {
            return broker.respond({
              clientId: "client-1",
              connectionId: event.connectionId,
              requestId: event.request.requestId,
              ok: true,
              result: {
                available: true,
                visible: true,
                tabId,
                url: "https://example.test/dialog",
                title: "Dialog",
                loading: false,
              },
            });
          }
          return broker.respond({
            clientId: "client-1",
            connectionId: event.connectionId,
            requestId: event.request.requestId,
            ok: true,
            result: {},
            ...(reportPageUrl ? { pageUrl: "https://example.test/fast" } : {}),
          });
        }).pipe(Effect.forkScoped);
        yield* Deferred.await(connected);
        const toolkit = yield* PreviewStandardToolkit.pipe(
          Effect.provide(McpToolAccess.HandlersLayer.layer(layerStandard)),
        );

        const fast = yield* toolkit
          .handle("preview_act", { action: "click", tabId, locator: "#go" })
          .pipe(Stream.unwrap, Stream.runCollect);
        expect(fast.at(-1)?.result).toEqual({
          toolIcon: { _tag: "website", pageUrl: "https://example.test/fast" },
        });
        expect(operations).toEqual(["click"]);

        operations.length = 0;
        reportPageUrl = false;
        const fallback = yield* toolkit
          .handle("preview_act", { action: "click", tabId, locator: "#go" })
          .pipe(Stream.unwrap, Stream.runCollect);
        expect(fallback.at(-1)?.result).toEqual({
          toolIcon: { _tag: "website", pageUrl: "https://legacy.example/page" },
        });
        expect(operations).toEqual(["click", "status"]);

        operations.length = 0;
        yield* toolkit
          .handle("preview_dialog", { tabId, accept: true })
          .pipe(Stream.unwrap, Stream.runCollect);
        expect(operations).toEqual(["dialog"]);
      }).pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, {
          environmentId: EnvironmentId.make("environment-1"),
          requestNamespace: "provider-session-1",
          thread: {
            threadId: ThreadId.make("thread-1"),
            providerSessionId: "provider-session-1",
            providerInstanceId: ProviderInstanceId.make("codex"),
          },
          client: undefined,
          capabilities: new Set(["preview"] as const),
          issuedAt: 1,
        }),
        Effect.provide(
          Layer.mergeAll(PreviewAutomationBroker.layer, liveThreadsLayer).pipe(
            Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      ),
    ),
);
