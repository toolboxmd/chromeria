import * as NodeEvents from "node:events";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- A raw socket stalls a response body mid-read, which routed fixtures cannot.
import * as NodeHttp from "node:http";
import * as NodeVM from "node:vm";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PreviewTabId } from "@t3tools/contracts/preview";
import type {
  PreviewAutomationLoadError,
  PreviewAutomationSnapshot,
  PreviewAutomationStatus,
} from "@t3tools/contracts/previewAutomation";
import { PreviewCredentialError } from "@t3tools/contracts/previewCredential";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { chromium, type Browser, type BrowserContext, type Page } from "playwright-core";
import { beforeEach, expect, vi } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as Broker from "../mcp/PreviewAutomationBroker.ts";
import * as CredentialVault from "./CredentialVault.ts";
import * as DesktopChannel from "./DesktopBrowserChannel.ts";
import * as Manager from "./Manager.ts";
import * as PreviewAgentActivity from "./PreviewAgentActivity.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import { SiteHolds } from "./SiteHold.ts";
import { ChallengeSolver, type ChallengeAction } from "./ChallengeSolver.ts";
import * as ServerBrowser from "./ServerBrowser.ts";
import { ServerBrowserOperationError } from "./ServerBrowserPage.ts";
import { grantPreviewPermissions, type ChromeIdentity } from "./ServerBrowserContexts.ts";
import {
  resetSettlementTestkit,
  setThreadShell,
  settlementLayer,
  settleThread,
  unsettleThread,
} from "./BrowserSettlement.testkit.ts";
import * as PreviewBrowser from "./PreviewBrowser.ts";

const fakeContextsLayer = Layer.succeed(ServerBrowser.ServerBrowserContextsProvider, {
  grantPreviewPermissions: async (context, page) => {
    if (context === realContextOverride) await grantPreviewPermissions(context, page);
  },
  presentAsChrome: async () => {},
  create: (options) => ({
    async contextFor(profileId: string, isolationKey?: string) {
      if (realContextOverride) return realContextOverride;
      contextRequests.push({ profileId, isolated: isolationKey !== undefined });
      if (contextFailure) throw contextFailure;
      contextStarted?.();
      await contextGate?.promise;
      const context = makeContext(options.onContextClose);
      const setupFailure = pageSetupFailure;
      if (setupFailure) {
        context.newCDPSession = async () => {
          throw setupFailure;
        };
      }
      contexts.push(context);
      return context as unknown as BrowserContext;
    },
    async scratchPage() {
      return encoderPageOverride ?? (makeEncoderPage() as unknown as Page);
    },
    async connectDesktopPage(endpoint: string) {
      const context = makeContext(undefined, desktopPageUrl);
      const browser = { close: vi.fn(async () => {}) };
      desktopConnections.push({ endpoint, context, browser });
      desktopConnectionStarted?.resolve();
      await desktopConnectionGate?.promise;
      return { browser: browser as unknown as Browser, page: context.page as unknown as Page };
    },
    async clearProfile() {},
    async close() {
      for (const context of contexts) await context.close();
    },
    // Fork: presentAsChrome is faked, and permissions go through the browser session.
    identity: {} as ChromeIdentity,
    openContextFor: () => undefined,
    async reservedPage() {
      throw new Error("The fake contexts have no reserved page.");
    },
  }),
});

function makeFrame() {
  const frame = {
    copy: "",
    detached: false,
    isDetached: () => frame.detached,
    recording: Promise.withResolvers<void>(),
  };
  return frame;
}

const PNG_HEADER = (() => {
  const header = Buffer.alloc(24);
  header.write("IHDR", 12);
  header.writeUInt32BE(1280, 16);
  header.writeUInt32BE(800, 20);
  return header.toString("base64");
})();

function makeSession(
  frame: ReturnType<typeof makeFrame> | undefined,
  viewport: { width: number; height: number },
  // A desktop close listens for `pagehide` through a binding on the page's session.
  onPagehideBinding?: (fire: () => void) => void,
) {
  const events = new NodeEvents.EventEmitter();
  return {
    on: vi.fn((name: string, callback: (...args: unknown[]) => void) => events.on(name, callback)),
    off: vi.fn((name: string, callback: (...args: unknown[]) => void) =>
      events.off(name, callback),
    ),
    emit: (name: string, ...args: unknown[]) => events.emit(name, ...args),
    emitAsync: (name: string, ...args: unknown[]) =>
      Promise.all(events.listeners(name).map((listener) => listener(...args))),
    detach: vi.fn(async () => {}),
    send: vi.fn(async (method: string, input?: unknown): Promise<Record<string, unknown>> => {
      if (method === "Fetch.enable" && initialAuthChallenge) {
        events.emit("Fetch.authRequired", initialAuthChallenge);
      }
      const pagehide = (input as { expression?: string } | undefined)?.expression?.match(
        /pagehide", \(\) => (\w+)\(/,
      )?.[1];
      if (method === "Runtime.evaluate" && pagehide && onPagehideBinding) {
        onPagehideBinding(() => events.emit("Runtime.bindingCalled", { name: pagehide }));
        return { result: { type: "undefined" } };
      }
      if (method === "Page.getNavigationHistory") return { currentIndex: 0, entries: [{}] };
      if (method === "Target.getTargetInfo") return { targetInfo: { browserContextId: "context" } };
      if (method === "Page.getLayoutMetrics") return { cssVisualViewport: { pageX: 0, pageY: 0 } };
      if (method === "Page.captureScreenshot") {
        if ((input as { format: string }).format === "jpeg" && heldStill) await heldStill();
        // A snapshot sizes its screenshot from the PNG header; viewers get JPEG frames as-is.
        return { data: (input as { format: string }).format === "png" ? PNG_HEADER : "ZnJhbWU=" };
      }
      // Snapshots shrink their screenshot in the page; the header stands in for the result.
      if (method === "Runtime.callFunctionOn") return { result: { value: PNG_HEADER } };
      if (method === "Page.getFrameTree") return { frameTree: { frame: { id: "main" } } };
      if (method === "Page.createIsolatedWorld") {
        const worldContexts: Record<string, number> = {
          "t3-preview-viewport": 9,
          "t3-preview-title": 11,
          "t3-preview": 1,
        };
        return {
          executionContextId: worldContexts[(input as { worldName: string }).worldName] ?? 7,
        };
      }
      // A title watch answers at once and reports a change through its binding.
      if (method === "Runtime.evaluate" && (input as { contextId?: number }).contextId === 11)
        return { result: { type: "undefined" } };
      if (method === "Runtime.evaluate" && (input as { contextId?: number }).contextId === 1) {
        return { result: { value: [] } };
      }
      if (method === "Page.addScriptToEvaluateOnNewDocument") frame?.recording.resolve();
      // The recorder drops its last copy on every copy or cut key it sees.
      if (
        method === "Input.dispatchKeyEvent" &&
        ["copy", "cut"].includes((input as { commands?: Array<string> }).commands?.[0] ?? "")
      ) {
        if (focusedFrame) focusedFrame.copy = keyCopy;
        else pageCopy = keyCopy;
      }
      if (method === "Runtime.evaluate" && (input as { contextId?: number }).contextId === 7) {
        const value = frame ? frame.copy : pageCopy;
        if (frame) frame.copy = "";
        else pageCopy = "";
        return { result: { value } };
      }
      if (method === "Runtime.evaluate" && (input as { contextId?: number }).contextId === 9)
        return desktopSizeAnswer?.() ?? { result: { value: { ...viewport } } };
      return { result: { value: "evaluated" } };
    }),
  };
}

function fileChooserElement(accept: string) {
  return {
    getAttribute: async () => accept,
    evaluate: (probe: (element: { ownerDocument: unknown }) => boolean) =>
      Promise.resolve(
        probe({
          ownerDocument: (globalThis as typeof globalThis & { document?: unknown }).document,
        }),
      ),
  };
}

function makeContext(onClose?: (context: BrowserContext) => void, initialUrl = "about:blank") {
  const events = new NodeEvents.EventEmitter();
  const nativeFileChooser = vi.fn();
  const setChooserFiles = vi.fn(async (_files: unknown) => {});
  const sessions: ReturnType<typeof makeSession>[] = [];
  let url = initialUrl;
  const cssViewport = { width: 1920, height: 1080 };
  let closed = false;
  let contextClosed = false;
  const page = {
    on: (name: string, callback: (...args: unknown[]) => void) => events.on(name, callback),
    once: (name: string, callback: (...args: unknown[]) => void) => events.once(name, callback),
    off: (name: string, callback: (...args: unknown[]) => void) => events.off(name, callback),
    emit: (name: string, ...args: unknown[]) => events.emit(name, ...args),
    nativeFileChooser,
    setChooserFiles,
    openFileChooser: () => {
      if (
        !events.emit("filechooser", {
          isMultiple: () => false,
          element: () => fileChooserElement(".csv"),
          setFiles: setChooserFiles,
        })
      ) {
        nativeFileChooser();
      }
    },
    emitAsync: (name: string, ...args: unknown[]) =>
      Promise.all(events.listeners(name).map((listener) => listener(...args))),
    setDefaultTimeout: vi.fn(),
    setDefaultNavigationTimeout: vi.fn(),
    context: () => context,
    mainFrame: () => page,
    frames: () => [page],
    url: () => url,
    commit: (next: string) => {
      url = next;
    },
    title: vi.fn(async () => "test page"),
    viewportSize: vi.fn((): ReturnType<Page["viewportSize"]> => null),
    goto: vi.fn(async (next: string, _options?: { timeout?: number; waitUntil?: string }) => {
      const pending = initialNavigation;
      initialNavigation = null;
      await pending?.();
      url = next;
      events.emit("load");
    }),
    goBack: vi.fn(async () => {}),
    goForward: vi.fn(async () => {}),
    reload: vi.fn(async () => {}),
    emulateMedia: vi.fn(async () => {}),
    waitForLoadState: vi.fn(async (_state?: string, _options?: { timeout?: number }) => {}),
    consoleMessages: vi.fn(async () => []),
    pageErrors: vi.fn(async () => []),
    content: vi.fn(async () => "<h1>Existing account page</h1><p>Private reading fixture</p>"),
    evaluate: vi.fn(async (script?: unknown) =>
      String(script).includes("getEntriesByType")
        ? []
        : { url, title: "test page", loading: false, visibleText: "delete" },
    ),
    ariaSnapshot: vi.fn(async () => '- button "delete" [ref=e1]'),
    locator: vi.fn((): unknown => {
      throw new Error("Unexpected locator action");
    }),
    isClosed: () => closed,
    // Models Playwright: unload handlers always run, but `beforeunload` only with
    // `runBeforeUnload`, and a guarding page stays open behind a `beforeunload` dialog.
    beforeUnload: "none" as "none" | "listen" | "guard",
    unloadEvents: [] as string[],
    beforeUnloadDialog: null as null | {
      accept: ReturnType<typeof vi.fn>;
      dismiss: ReturnType<typeof vi.fn>;
    },
    // Set to hold the page open after `beforeunload` until resolved, as Playwright's
    // `runBeforeUnload` close resolves before the page actually closes.
    unloadGate: null as PromiseWithResolvers<void> | null,
    removed: false,
    pagehideBinding: null as (() => void) | null,
    pagehideWatched: Promise.withResolvers<void>(),
    exposeFunction: vi.fn(async (_name: string, callback: () => void) => {
      page.pagehideBinding = callback;
      page.pagehideWatched.resolve();
    }),
    close: vi.fn(async (options?: { runBeforeUnload?: boolean }) => {
      if (closed) return;
      const finish = () => {
        if (closed || page.removed) return;
        page.unloadEvents.push("pagehide");
        page.pagehideBinding?.();
        page.unloadEvents.push("visibilitychange");
        closed = true;
        events.emit("close");
      };
      if (!options?.runBeforeUnload || page.beforeUnload === "none") return finish();
      page.unloadEvents.push("beforeunload");
      if (page.beforeUnload === "listen" && page.unloadGate) {
        void page.unloadGate.promise.then(finish);
        return;
      }
      if (page.beforeUnload === "listen") return finish();
      const dialog = {
        type: () => "beforeunload",
        message: () => "",
        defaultValue: () => "",
        accept: vi.fn(async () => finish()),
        dismiss: vi.fn(async () => {}),
      };
      page.beforeUnloadDialog = dialog;
      events.emit("dialog", dialog);
    }),
  };
  const context = {
    page,
    sessions,
    cssViewport,
    // Permission overrides go through the browser's own session.
    browser: () => ({ newBrowserCDPSession: async () => ({ send: async () => ({}) }) }),
    newPage: async () => page as unknown as Page,
    newCDPSession: async (target: unknown) => {
      const session = makeSession(
        target === page || (typeof target === "object" && target !== null && "mainFrame" in target)
          ? undefined
          : (target as ReturnType<typeof makeFrame>),
        cssViewport,
        (fire) => {
          page.pagehideBinding = fire;
          page.pagehideWatched.resolve();
        },
      );
      sessions.push(session);
      return session;
    },
    closing: Promise.withResolvers<void>(),
    close: vi.fn(async () => {
      if (contextClosed) return;
      contextClosed = true;
      context.closing.resolve();
      await page.close();
      onClose?.(context as unknown as BrowserContext);
    }),
  };
  return context;
}

// Runs the real encoder script against fake canvas and MediaRecorder globals.
function makeEncoderPage() {
  let paintedFrame = "";
  const canvas = {
    width: 0,
    height: 0,
    getContext: () => ({
      drawImage(bitmap: { pixels: string }) {
        paintedFrame = bitmap.pixels;
      },
      fillRect() {},
    }),
    captureStream: (frameRate?: number) => ({
      frameRate,
      getTracks: () => [],
      getVideoTracks: () => [{ requestFrame() {} }],
    }),
  };
  const video = {
    play: async () => {},
    pause() {},
    requestVideoFrameCallback: (callback: () => void) => queueMicrotask(callback),
  };
  class FakeMediaRecorder {
    static isTypeSupported = (type: string) => type === "video/webm";
    mimeType = "video/webm";
    state = "inactive";
    onstart: (() => void) | null = null;
    onstop: (() => void) | null = null;
    ondataavailable: ((event: { data: Blob }) => void) | null = null;
    readonly stream: { frameRate?: number };
    constructor(stream: { frameRate?: number }, options: { videoBitsPerSecond: number }) {
      this.stream = stream;
      encoderStreams.push({
        frameRate: stream.frameRate,
        bitsPerSecond: options.videoBitsPerSecond,
      });
    }
    start() {
      this.state = "recording";
      this.onstart?.();
    }
    stop() {
      this.state = "inactive";
      this.ondataavailable?.({ data: new Blob([paintedFrame]) });
      this.onstop?.();
    }
  }
  const sandbox: Record<string, unknown> = {
    document: { createElement: (tag: string) => (tag === "video" ? video : canvas) },
    Path2D: function Path2D() {},
    MediaRecorder: FakeMediaRecorder,
    createImageBitmap: async (blob: Blob) => {
      await decodeGate?.promise;
      return { width: 1280, height: 800, pixels: await blob.text(), close() {} };
    },
    atob,
    btoa,
    Blob,
    performance,
    setInterval,
    clearInterval,
  };
  sandbox.window = sandbox;
  const context = NodeVM.createContext(sandbox);
  return {
    ...makeContext().page,
    evaluate: vi.fn(async (script: string | ((arg: unknown) => unknown), arg?: unknown) =>
      typeof script === "string"
        ? NodeVM.runInContext(script, context)
        : NodeVM.runInContext(`(${script.toString()})`, context)(arg),
    ),
  };
}

const contexts: ReturnType<typeof makeContext>[] = [];
let encoderPageOverride: Page | undefined;
let realContextOverride: BrowserContext | undefined;

const encoderStreams: Array<{ frameRate: number | undefined; bitsPerSecond: number }> = [];
let decodeGate: PromiseWithResolvers<void> | null = null;
const contextRequests: Array<{ profileId: string; isolated: boolean }> = [];
let heldStill: (() => Promise<void>) | null = null;
let contextGate: PromiseWithResolvers<void> | null = null;
let contextStarted: (() => void) | null = null;
let pageCopy = "";
let keyCopy = "";
let focusedFrame: ReturnType<typeof makeFrame> | null = null;
/** What each solver attempt does, by number; without one, an attempt fails. */
let challengeAttempt:
  | ((attempt: number, act: ChallengeAction) => Effect.Effect<boolean, ServerBrowserOperationError>)
  | null = null;
let challengeAttempts = 0;
let contextFailure: Error | null = null;
let pageSetupFailure: Error | null = null;
let initialNavigation: (() => Promise<void>) | null = null;
let initialAuthChallenge: typeof basicChallenge | null = null;
let vaultValue: string | null = null;
let desktopRendersNext = false;
let desktopPageUrl = "about:blank";
let desktopConnectionGate: PromiseWithResolvers<void> | null = null;
let desktopConnectionStarted: PromiseWithResolvers<void> | null = null;
/** Replaces the answer to the desktop page's size reads. */
let desktopSizeAnswer: (() => Promise<Record<string, unknown>>) | null = null;
const desktopDetaches = new NodeEvents.EventEmitter();
let desktopDetachReady = Promise.withResolvers<void>();
let desktopReleased = Promise.withResolvers<void>();
const desktopTabs = new Set<string>();
const desktopRenders = (tabId: string) => {
  if (desktopRendersNext) {
    desktopRendersNext = false;
    desktopTabs.add(tabId);
  }
  return desktopTabs.has(tabId);
};
/** When set, a desktop that has not attached a tab waits for it the way the real channel does. */
let desktopAttachesLate = false;
let desktopAttachWaiting = Promise.withResolvers<void>();
const shownDesktopTabs = new (class extends Set<string> {
  override add(tabId: string) {
    super.add(tabId);
    desktopDetaches.emit("shown", tabId);
    return this;
  }
})();
const releasedDesktopTabs: Array<string> = [];
const desktopViewerSizes: Array<string | null> = [];
const desktopViewerSizeOffers = new NodeEvents.EventEmitter();
const desktopLoadFailures = new Map<string, PreviewAutomationLoadError>();
const desktopTurns = new NodeEvents.EventEmitter();
const desktopConnections: Array<{
  endpoint: string;
  context: ReturnType<typeof makeContext>;
  browser: { close: ReturnType<typeof vi.fn<() => Promise<void>>> };
}> = [];
const testThread = {
  threadId: ThreadId.make("browser-test-thread"),
  providerSessionId: "agent-a",
  providerInstanceId: ProviderInstanceId.make("codex"),
};
const scope = {
  environmentId: EnvironmentId.make("browser-test-environment"),
  thread: testThread,
  client: undefined,
  requestNamespace: "browser-test",
  capabilities: new Set(["preview"] as const),
  issuedAt: 1,
};
const asSession = (providerSessionId: string) => ({
  ...scope,
  thread: { ...testThread, providerSessionId },
});
const asAgent = (name: string, providerSessionId = name) => ({
  ...scope,
  thread: {
    ...testThread,
    threadId: ThreadId.make(`browser-test-thread-${name}`),
    providerSessionId,
  },
});
const dependencies = Layer.mergeAll(
  settlementLayer,
  Broker.layer,
  Layer.succeed(CredentialVault.CredentialVault, {
    uris: () => Effect.succeed(["example.test"]),
    read: () =>
      Effect.suspend(() =>
        vaultValue === null
          ? Effect.fail(new PreviewCredentialError({ reason: "vaultNotConfigured" }))
          : Effect.succeed(vaultValue),
      ),
  }),
  Manager.layer,
  Layer.succeed(ChallengeSolver, {
    solve: (act) =>
      Effect.suspend(() => {
        const attempt = ++challengeAttempts;
        return challengeAttempt?.(attempt, act) ?? Effect.succeed(false);
      }).pipe(Effect.map((solved) => ({ solved }))),
  }),
  // Fork: credential fills may ask for a secret; these cases never do.
  Layer.succeed(
    SecretRequests.SecretRequests,
    SecretRequests.SecretRequests.of({
      answer: () => Effect.die("unused secret requests"),
      saved: () => Effect.die("unused secret requests"),
      consume: () => Effect.die("unused secret requests"),
      saveToFile: () => Effect.die("unused secret requests"),
      savePasted: () => Effect.die("unused secret requests"),
      saveCaptured: () => Effect.die("unused secret requests"),
    }),
  ),
  Layer.succeed(ServerEnvironment.ServerEnvironment, {
    getEnvironmentId: Effect.succeed(scope.environmentId),
    getDescriptor: Effect.die("unused descriptor"),
  }),
  Layer.succeed(PreviewBrowser.PreviewBrowser, {
    executable: Effect.die("mock Chromium does not need an executable"),
    installed: Effect.die("mock Chromium does not need an executable"),
  }),
  Layer.succeed(DesktopChannel.DesktopBrowserChannel, {
    available: true,
    awaitAttached: (key, timeout) =>
      !desktopAttachesLate || desktopRenders(key.tabId)
        ? Effect.sync(() => desktopRenders(key.tabId))
        : Effect.raceFirst(
            Stream.callback<string>((queue) =>
              Effect.acquireRelease(
                Effect.sync(() => {
                  const onAttach = (attached: { tabId: string }) =>
                    Queue.offerUnsafe(queue, attached.tabId);
                  desktopDetaches.on("attach", onAttach);
                  return onAttach;
                }),
                (onAttach) => Effect.sync(() => desktopDetaches.off("attach", onAttach)),
              ),
            ).pipe(
              Stream.filter((tabId) => tabId === key.tabId),
              Stream.runHead,
              Effect.as(true),
            ),
            Effect.sync(() => desktopAttachWaiting.resolve()).pipe(
              // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- The fake channel's attach timeout, advanced by TestClock.
              Effect.andThen(Effect.sleep(timeout)),
              Effect.as(false),
            ),
          ),
    detached: Stream.callback<{ threadId: string; tabId: string }>((queue) =>
      Effect.acquireRelease(
        Effect.sync(() => {
          const onDetach = (key: { threadId: string; tabId: string }) =>
            Queue.offerUnsafe(queue, key);
          desktopDetaches.on("detach", onDetach);
          desktopDetachReady.resolve();
          return onDetach;
        }),
        (onDetach) => Effect.sync(() => desktopDetaches.off("detach", onDetach)),
      ),
    ),
    attached: Stream.callback<{ threadId: string; tabId: string }>((queue) =>
      Effect.acquireRelease(
        Effect.sync(() => {
          const onAttach = (key: { threadId: string; tabId: string }) =>
            Queue.offerUnsafe(queue, key);
          desktopDetaches.on("attach", onAttach);
          return onAttach;
        }),
        (onAttach) => Effect.sync(() => desktopDetaches.off("attach", onAttach)),
      ),
    ),
    isAttached: (key) => Effect.sync(() => desktopRenders(key.tabId)),
    isRecording: () => false,
    isShown: (key) => shownDesktopTabs.has(key.tabId),
    awaitShown: (key, timeout) =>
      shownDesktopTabs.has(key.tabId)
        ? Effect.succeed(true)
        : Effect.callback<boolean>((resume) => {
            const onShown = (tabId: string) => {
              if (tabId === key.tabId) resume(Effect.succeed(true));
            };
            desktopDetaches.on("shown", onShown);
            return Effect.sync(() => desktopDetaches.off("shown", onShown));
          }).pipe(Effect.timeoutOrElse({ duration: timeout, orElse: () => Effect.succeed(false) })),
    loadFailure: (key) => desktopLoadFailures.get(key.tabId),
    endpoint: (key) =>
      Effect.acquireRelease(Effect.succeed(`ws://desktop/${key.tabId}`), () =>
        Effect.sync(() => {
          releasedDesktopTabs.push(key.tabId);
          desktopDetaches.emit("release", key.tabId);
          desktopReleased.resolve();
        }),
      ),
    pointer: () => Effect.void,
    viewerSize: (_key, size) =>
      Effect.sync(() => {
        desktopViewerSizes.push(size && `${size.width}x${size.height}`);
        desktopViewerSizeOffers.emit("offer");
      }),
    turn: (threadId, active) => Effect.sync(() => desktopTurns.emit("turn", threadId, active)),
  }),
  PreviewAgentActivity.layer,
  fakeContextsLayer,
).pipe(
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-server-browser-" })),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
const layer = ServerBrowser.layer.pipe(Layer.provideMerge(dependencies));
const ready = Effect.gen(function* () {
  const browser = yield* ServerBrowser.ServerBrowser;
  const broker = yield* Broker.PreviewAutomationBroker;
  yield* Effect.yieldNow;
  const opened = yield* broker.invoke<PreviewAutomationStatus>({
    scope,
    operation: "open",
    input: { reuseExistingTab: false, show: false },
  });
  const tabId = PreviewTabId.make(opened.tabId!);
  return { browser, broker, tabId };
});
const viewerInput = (tabId: string, canOperate: boolean) => ({
  threadId: scope.thread.threadId,
  tabId,
  canOperate,
  maxWidth: 1280,
  maxHeight: 800,
  quality: 70,
});
/** Fills a viewer's output with frames; resolves once every one of them is acknowledged. */
const stallViewer = (viewer: ServerBrowser.ServerBrowserViewer) => {
  const output = viewer.output as unknown as Queue.Queue<ServerBrowser.ServerBrowserViewerOutput>;
  const acked = Promise.withResolvers<void>();
  let unacked = 0;
  const ack = Effect.sync(() => {
    if (--unacked === 0) acked.resolve();
  });
  while (Queue.offerUnsafe(output, { _tag: "frame", data: Buffer.alloc(0), ack })) unacked++;
  return Effect.promise(() => acked.promise);
};

beforeEach(() => {
  resetSettlementTestkit();
  contexts.length = 0;
  encoderPageOverride = undefined;
  realContextOverride = undefined;
  encoderStreams.length = 0;
  decodeGate = null;
  contextRequests.length = 0;
  contextGate = null;
  heldStill = null;
  contextStarted = null;
  challengeAttempt = null;
  challengeAttempts = 0;
  contextFailure = null;
  pageSetupFailure = null;
  initialNavigation = null;
  initialAuthChallenge = null;
  vaultValue = null;
  pageCopy = "";
  keyCopy = "";
  focusedFrame = null;
  desktopTabs.clear();
  shownDesktopTabs.clear();
  desktopLoadFailures.clear();
  desktopRendersNext = false;
  desktopAttachesLate = false;
  desktopAttachWaiting = Promise.withResolvers<void>();
  desktopPageUrl = "about:blank";
  desktopConnectionGate = null;
  desktopConnectionStarted = null;
  desktopSizeAnswer = null;
  desktopDetachReady = Promise.withResolvers<void>();
  desktopReleased = Promise.withResolvers<void>();
  releasedDesktopTabs.length = 0;
  desktopViewerSizes.length = 0;
  desktopConnections.length = 0;
});

it.live.each([
  { baseline: "1", reason: undefined, cleanupThrows: false },
  { baseline: "undefined", reason: "malformed_payload", cleanupThrows: false },
  { baseline: "'x'.repeat(1024 * 1024)", reason: "overflow", cleanupThrows: false },
  { baseline: "undefined", reason: "malformed_payload", cleanupThrows: true },
])("page watch cleans up before detaching CDP: %j", ({ baseline, reason, cleanupThrows }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const source = new EventTarget();
      const realm = NodeVM.createContext({ TextEncoder, source, callbacks: 0, cleanups: 0 });
      const events = new NodeEvents.EventEmitter();
      const commands: string[] = [];
      let detached = false;
      let dispose: (() => void) | undefined;
      const session = {
        ...makeSession(undefined, { width: 1280, height: 720 }),
        on: vi.fn((name: string, listener: () => void) => events.on(name, listener)),
        off: vi.fn((name: string, listener: () => void) => events.off(name, listener)),
        detach: vi.fn(async () => {
          commands.push("detach");
          detached = true;
        }),
        send: vi.fn(async (method: string, input?: unknown): Promise<Record<string, unknown>> => {
          commands.push(method);
          if (detached) throw new Error("CDP session detached");
          const params = input as Record<string, unknown>;
          if (method === "Page.getFrameTree") return { frameTree: { frame: { id: "main" } } };
          if (method === "Runtime.enable")
            events.emit("Runtime.executionContextCreated", {
              context: { id: 17, auxData: { isDefault: true, frameId: "main" } },
            });
          if (method === "Runtime.addBinding") {
            const name = String(params.name);
            realm[name] = (payload: string) =>
              events.emit("Runtime.bindingCalled", { name, payload, executionContextId: 17 });
          }
          if (method === "Runtime.evaluate") {
            dispose = NodeVM.runInContext(String(params.expression), realm) as () => void;
            return { result: { type: "function", objectId: "cleanup-17" } };
          }
          if (method === "Runtime.callFunctionOn") dispose?.();
          return {};
        }),
      };
      vi.spyOn(contexts[0]!, "newCDPSession").mockResolvedValue(session);
      const start = broker.invoke<{ watchId: string; epoch: string }>({
        scope,
        tabId,
        operation: "watchStart",
        input: {
          subscription: `(emit) => {
            const listener = () => { globalThis.callbacks++; emit(1); };
            source.addEventListener('change', listener);
            emit(${baseline});
            return () => {
              globalThis.cleanups++;
              source.removeEventListener('change', listener);
              ${cleanupThrows ? "throw new Error('cleanup failed');" : ""}
            };
          }`,
        },
      });
      if (reason) {
        expect(yield* start.pipe(Effect.flip)).toMatchObject({ reason });
      } else {
        const started = yield* start;
        source.dispatchEvent(new Event("change"));
        expect(realm.callbacks).toBe(1);
        yield* broker.invoke({ scope, tabId, operation: "watchStop", input: started });
        const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
        yield* viewer.input({ type: "takeControl" });
        const before = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "status",
          input: {},
        });
        const retained = yield* browser.readWatch!(
          {
            ...started,
            threadId: scope.thread.threadId,
            after: 0,
            timeoutMs: 0,
          },
          Effect.void,
        ).pipe(Effect.flip);
        expect(retained).toMatchObject({ reason: "stopped" });
        yield* broker.invoke({ scope, tabId, operation: "watchStop", input: started });
        const refused = yield* broker
          .invoke<void>({
            scope,
            tabId,
            operation: "watchStart",
            input: { subscription: "(emit) => emit(1)" },
          })
          .pipe(Effect.flip);
        expect(refused).toMatchObject({ reason: "humanControl" });
        const after = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "status",
          input: {},
        });
        expect(after.control).toEqual(before.control);
      }
      expect(realm.cleanups).toBe(1);
      const callbacks = realm.callbacks;
      source.dispatchEvent(new Event("change"));
      expect(realm.callbacks).toBe(callbacks);
      expect(session.detach).toHaveBeenCalledTimes(1);
      expect(commands.indexOf("Runtime.callFunctionOn")).toBeLessThan(commands.indexOf("detach"));
      expect(commands).toContain("Runtime.releaseObject");
      expect(commands).toContain("Runtime.removeBinding");
      expect(events.listenerCount("Runtime.bindingCalled")).toBe(0);
    }).pipe(Effect.provide(layer)),
  ),
);

it.effect(
  "an agent tab uses the host's time for system appearance and honors an explicit choice",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const hour = vi.spyOn(Date.prototype, "getHours").mockReturnValue(23);
        yield* Effect.addFinalizer(() => Effect.sync(() => hour.mockRestore()));
        const { broker, tabId } = yield* ready;
        const { page } = contexts[0]!;
        expect(page.emulateMedia).toHaveBeenLastCalledWith({ colorScheme: "dark" });

        const setAppearance = (colorScheme: "light" | "dark" | "system") =>
          broker.invoke({ scope, tabId, operation: "setColorScheme", input: { colorScheme } });
        yield* setAppearance("light");
        expect(page.emulateMedia).toHaveBeenLastCalledWith({ colorScheme: "light" });
        hour.mockReturnValue(12);
        yield* setAppearance("dark");
        expect(page.emulateMedia).toHaveBeenLastCalledWith({ colorScheme: "dark" });
        yield* setAppearance("system");
        expect(page.emulateMedia).toHaveBeenLastCalledWith({ colorScheme: "light" });
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect(
  "a resumed run of the same thread keeps control of its tabs and popups after MCP credential renewal",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, broker, tabId } = yield* ready;
        const popup = yield* openPopup(contexts[0]!.page, tabId);
        // Finished delegates release their provider session and get a new MCP credential on resume.
        const nextRun = asSession("agent-a-run-2");

        for (const target of [tabId, popup.tabId]) {
          const status = yield* broker.invoke<PreviewAutomationStatus>({
            scope: nextRun,
            tabId: target,
            operation: "status",
            input: {},
          });
          expect(status.control).toMatchObject({
            owner: "agent",
            ownedByCaller: true,
            generation: 0,
          });
          expect(
            yield* broker.invoke({
              scope: nextRun,
              tabId: target,
              operation: "evaluate",
              input: { expression: "location.href" },
            }),
          ).toMatchObject({ value: "evaluated" });
          yield* broker.invoke({
            scope: nextRun,
            tabId: target,
            operation: "navigate",
            input: { url: `http://localhost:5173/resumed/${target}` },
          });
        }
        expect(contexts[0]!.page.goto).toHaveBeenCalledWith(
          `http://localhost:5173/resumed/${tabId}`,
          expect.anything(),
        );
        expect(popup.popup.page.goto).toHaveBeenCalledWith(
          `http://localhost:5173/resumed/${popup.tabId}`,
          expect.anything(),
        );

        // Parent, sibling, and other threads stay isolated even when sharing a provider session.
        const siblingSameSession = yield* broker
          .invoke<void>({
            scope: asAgent("sibling", nextRun.thread.providerSessionId),
            tabId,
            operation: "navigate",
            input: { url: "http://localhost:5173/sibling" },
          })
          .pipe(Effect.flip);
        expect(siblingSameSession).toMatchObject({ _tag: "PreviewAutomationTabNotFoundError" });

        // Closing the popup leaves one owned tab that default preview_open reuses on the resumed run.
        yield* broker.invoke({ scope: nextRun, tabId: popup.tabId, operation: "close", input: {} });
        const reused = yield* broker.invoke<PreviewAutomationStatus>({
          scope: nextRun,
          operation: "open",
          input: { url: "http://localhost:5173/reused", show: false },
        });
        expect(reused.tabId).toBe(tabId);

        // Explicit human takeover still blocks actions from the resumed thread until released.
        const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
        yield* viewer.input({ type: "takeControl" });
        const blockedByHuman = yield* broker
          .invoke<void>({
            scope: nextRun,
            tabId,
            operation: "evaluate",
            input: { expression: "blocked()" },
          })
          .pipe(Effect.flip);
        expect(blockedByHuman).toMatchObject({
          _tag: "PreviewAutomationControlInterruptedError",
          reason: "humanControl",
        });

        yield* viewer.input({ type: "releaseControl" });
        yield* broker.invoke({ scope: nextRun, tabId, operation: "close", input: {} });
        const afterClose = yield* broker.invoke<PreviewAutomationStatus>({
          scope: nextRun,
          operation: "status",
          input: {},
        });
        expect(afterClose.tabs).not.toEqual(
          expect.arrayContaining([expect.objectContaining({ tabId })]),
        );
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("keeps the fixed viewport when zoom returns to 100%", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const browser = yield* ServerBrowser.ServerBrowser;
      const manager = yield* Manager.PreviewManager;
      const { tabId } = yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
        viewport: { _tag: "freeform", width: 390, height: 844 },
        zoomFactor: 1.5,
      });
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      const cdp = contexts[0]!.sessions[0]!;
      expect(cdp.send).toHaveBeenCalledWith(
        "Emulation.setDeviceMetricsOverride",
        expect.objectContaining({ width: 260, height: 563, deviceScaleFactor: 3 }),
      );
      const broker = yield* Broker.PreviewAutomationBroker;
      yield* Effect.yieldNow;
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId: PreviewTabId.make(tabId),
        operation: "status",
        input: {},
      });
      expect(status.viewport).toEqual({ width: 260, height: 563 });
      cdp.send.mockClear();
      const resetViewport = Stream.fromQueue(viewer.output).pipe(
        Stream.filter(
          (item) => item._tag === "viewport" && item.width === 390 && item.height === 844,
        ),
        Stream.runHead,
      );
      yield* manager.adjust({ threadId: scope.thread.threadId, tabId, zoomFactor: 1 });
      expect(Option.isSome(yield* resetViewport)).toBe(true);
      expect(cdp.send.mock.calls.filter(([method]) => method.startsWith("Emulation."))).toEqual([
        [
          "Emulation.setDeviceMetricsOverride",
          { width: 390, height: 844, deviceScaleFactor: 2, mobile: false },
        ],
      ]);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("tells the viewer when taking or releasing control fails", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      let authorized = true;
      const viewer = yield* browser.attachViewer({
        ...viewerInput(tabId, true),
        authorize: async () => {
          if (!authorized) throw new Error("grant revoked");
        },
      });
      const failure = (action: "take" | "release") =>
        Stream.fromQueue(viewer.output).pipe(
          Stream.filter((output) => output._tag === "controlFailed"),
          Stream.take(1),
          Stream.runCollect,
          Effect.map((outputs) =>
            expect([...outputs]).toEqual([{ _tag: "controlFailed", action }]),
          ),
        );
      authorized = false;
      yield* viewer.input({ type: "takeControl" });
      yield* failure("take");
      authorized = true;
      yield* viewer.input({ type: "takeControl" });
      authorized = false;
      yield* viewer.input({ type: "releaseControl" });
      yield* failure("release");
      // A stalled viewer whose queue is full of frames still learns of the failure.
      const acked = stallViewer(viewer);
      yield* viewer.input({ type: "releaseControl" });
      yield* failure("release");
      yield* acked;
    }),
  ).pipe(Effect.provide(layer)),
);

const basicChallenge = {
  requestId: "auth-1",
  frameId: "main",
  resourceType: "Document",
  request: { url: "http://localhost:18914/", method: "GET", headers: {} },
  authChallenge: {
    source: "Server",
    origin: "http://localhost:18914",
    scheme: "basic",
    realm: "test",
  },
};

it.effect.each(["client", "all", "concurrent"] as const)(
  "closing a desktop tab waits for unload before removal (%s)",
  (source) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { broker } = yield* ready;
        const manager = yield* Manager.PreviewManager;
        desktopRendersNext = true;
        // Agents' own tabs are server pages, so the desktop tab comes from a person.
        const desktopTab = yield* manager.open({
          threadId: testThread.threadId,
          runtime: "server",
        });
        const tabId = PreviewTabId.make(desktopTab.tabId);
        yield* broker.invoke({ scope, tabId, operation: "open", input: { open: false } });
        const { context, browser } = desktopConnections[0]!;
        const page = context.page;
        // The desktop removes the webview once the session closes, dropping an unload in progress.
        const events = yield* manager.subscribeEvents;
        const sessionClosed = Promise.withResolvers<void>();
        yield* Effect.gen(function* () {
          while ((yield* PubSub.take(events)).type !== "closed");
          page.removed = true;
          sessionClosed.resolve();
        }).pipe(Effect.forkScoped);
        page.beforeUnload = "listen";
        page.unloadGate = Promise.withResolvers<void>();
        const close = () => manager.close({ threadId: testThread.threadId, tabId });
        const closing = yield* (
          source === "all"
            ? manager.close({ threadId: testThread.threadId })
            : source === "concurrent"
              ? Effect.all([close(), close()], { concurrency: "unbounded", discard: true })
              : close()
        ).pipe(Effect.forkScoped);
        // The page finishes unloading once the server listens for it, or too late if it never does.
        yield* Effect.promise(() =>
          Promise.race([page.pagehideWatched.promise, sessionClosed.promise]),
        );
        expect(browser.close).not.toHaveBeenCalled();
        const openedDuringClose =
          source === "all"
            ? yield* manager.open({ threadId: testThread.threadId, runtime: "server" })
            : undefined;
        page.unloadGate.resolve();
        yield* Fiber.join(closing);
        yield* Effect.promise(() => desktopReleased.promise);
        expect(page.unloadEvents).toEqual(["beforeunload", "pagehide", "visibilitychange"]);
        expect(browser.close).toHaveBeenCalledTimes(1);
        if (openedDuringClose) {
          const remaining = yield* manager.list({ threadId: testThread.threadId });
          expect(remaining.sessions.map((session) => session.tabId)).toContain(
            openedDuringClose.tabId,
          );
        }
      }),
    ).pipe(Effect.provide(layer)),
);

it.live("a person's popup from an agent's tab stays a server page the desktop cannot host", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      const popup = makeContext();
      const manager = yield* Manager.PreviewManager;
      const events = yield* manager.subscribeEvents;
      contexts[0]!.page.emit("popup", popup.page);
      let event = yield* PubSub.take(events);
      while (event.type !== "opened" || event.snapshot.tabId === tabId)
        event = yield* PubSub.take(events);
      const popupTab = event.snapshot;
      const sessions = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
      expect(popupTab.automationOwner).toBeUndefined();
      expect(popupTab.serverPage).toBe(true);
      expect(sessions.find((session) => session.tabId === tabId)?.serverPage).toBe(true);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect.each([
  { type: "mouse", action: "move", x: 7, button: "none", buttons: 0 },
  { type: "wheel", x: 7, deltaY: 12 },
])("fences queued coalesced $type input and releases its reservations", (input) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      let authorized = true;
      let pauseAuthorization: (() => Promise<void>) | undefined;
      const viewer = yield* browser.attachViewer({
        ...viewerInput(tabId, true),
        authorize: async () => {
          const pause = pauseAuthorization;
          pauseAuthorization = undefined;
          await pause?.();
          if (!authorized) throw new Error("grant revoked");
        },
      });
      yield* viewer.input({ type: "takeControl" });
      const session = contexts[0]!.sessions.at(-1)!;
      const send = session.send.getMockImplementation()!;
      const started = Promise.withResolvers<void>();
      const finish = Promise.withResolvers<void>();
      yield* Effect.addFinalizer(() => Effect.sync(() => finish.resolve()));
      session.send.mockClear();
      session.send.mockImplementationOnce(async (method, payload) => {
        started.resolve();
        await finish.promise;
        return send(method, payload);
      });
      const running = yield* viewer
        .input({ type: "text", text: "running" })
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* Effect.promise(() => started.promise);
      const waiting = yield* Effect.forEach(Array.from({ length: 63 }), () =>
        viewer.input(input).pipe(Effect.forkScoped({ startImmediately: true })),
      );
      expect(yield* viewer.input(input).pipe(Effect.flip)).toMatchObject({
        _tag: "BrowserInputOverloaded",
      });
      authorized = false;
      finish.resolve();
      yield* Effect.forEach([running, ...waiting], Fiber.join);
      expect(session.send.mock.calls.filter(([method]) => method.startsWith("Input."))).toEqual([
        ["Input.insertText", { text: "running" }],
      ]);
      authorized = true;
      yield* viewer.input(input);
      expect(session.send).toHaveBeenCalledWith(
        "Input.dispatchMouseEvent",
        expect.objectContaining({ x: 7 }),
      );

      session.send.mockClear();
      const blocked = Promise.withResolvers<void>();
      const unblock = Promise.withResolvers<void>();
      yield* Effect.addFinalizer(() => Effect.sync(() => unblock.resolve()));
      session.send.mockImplementationOnce(async (method, payload) => {
        blocked.resolve();
        await unblock.promise;
        return send(method, payload);
      });
      const active = yield* viewer
        .input({ type: "text", text: "active" })
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* Effect.promise(() => blocked.promise);
      const stale = yield* viewer.input(input).pipe(Effect.forkScoped({ startImmediately: true }));
      yield* Queue.clear(viewer.output);
      const released = yield* viewer
        .input({ type: "releaseControl" })
        .pipe(Effect.forkScoped({ startImmediately: true }));
      const releasedControl = yield* Queue.take(viewer.output);
      expect(releasedControl).toMatchObject({ _tag: "control", controller: "agent" });
      const retaken = yield* viewer
        .input({ type: "takeControl" })
        .pipe(Effect.forkScoped({ startImmediately: true }));
      expect(yield* Queue.take(viewer.output)).toMatchObject({
        _tag: "control",
        controller: "you",
      });
      unblock.resolve();
      yield* Effect.forEach([active, stale, released, retaken], Fiber.join);
      expect(session.send.mock.calls.filter(([method]) => method.startsWith("Input."))).toEqual([
        ["Input.insertText", { text: "active" }],
      ]);
      yield* viewer.input(input);
      expect(session.send).toHaveBeenCalledWith(
        "Input.dispatchMouseEvent",
        expect.objectContaining({ x: 7 }),
      );
      session.send.mockClear();
      const authorizing = Promise.withResolvers<void>();
      const proceed = Promise.withResolvers<void>();
      yield* Effect.addFinalizer(() => Effect.sync(() => proceed.resolve()));
      pauseAuthorization = async () => {
        authorizing.resolve();
        await proceed.promise;
      };
      const authorizingInput = yield* viewer
        .input(input)
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* Effect.promise(() => authorizing.promise);
      yield* Queue.clear(viewer.output);
      const releaseDuringAuthorization = yield* viewer
        .input({ type: "releaseControl" })
        .pipe(Effect.forkScoped({ startImmediately: true }));
      expect(yield* Queue.take(viewer.output)).toMatchObject({
        _tag: "control",
        controller: "agent",
      });
      const retakeDuringAuthorization = yield* viewer
        .input({ type: "takeControl" })
        .pipe(Effect.forkScoped({ startImmediately: true }));
      expect(yield* Queue.take(viewer.output)).toMatchObject({
        _tag: "control",
        controller: "you",
      });
      proceed.resolve();
      yield* Effect.forEach(
        [authorizingInput, releaseDuringAuthorization, retakeDuringAuthorization],
        Fiber.join,
      );
      expect(session.send.mock.calls.filter(([method]) => method.startsWith("Input."))).toEqual([]);
      yield* viewer.input(input);
      expect(session.send).toHaveBeenCalledWith(
        "Input.dispatchMouseEvent",
        expect.objectContaining({ x: 7 }),
      );
    }),
  ).pipe(Effect.provide(layer)),
);

/** A controlling viewer on a real Chromium page; `click` presses and releases at a point. */
const realSelectPage = (html: string) =>
  Effect.gen(function* () {
    const chromiumBrowser = yield* Effect.acquireRelease(
      Effect.promise(() => chromium.launch({ headless: true })),
      (launched) => Effect.promise(() => launched.close()),
    );
    const context = yield* Effect.promise(() => chromiumBrowser.newContext());
    realContextOverride = context;
    const { browser, tabId } = yield* ready;
    const page = context.pages()[0]!;
    yield* Effect.promise(() => page.setContent(html));
    const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
    yield* viewer.input({ type: "takeControl" });
    yield* Queue.clear(viewer.output);
    const click = (x: number, y: number, modifiers = 0) =>
      Effect.gen(function* () {
        const press = { type: "mouse", button: "left", x, y, clickCount: 1, modifiers };
        yield* viewer.input({ ...press, action: "down", buttons: 1 });
        yield* viewer.input({ ...press, action: "up", buttons: 0 });
      });
    const output = (tag: string) =>
      Queue.clear(viewer.output).pipe(
        Effect.map((items) => items.filter((item) => (item as { _tag: string })._tag === tag)),
      ) as Effect.Effect<Array<{ _tag: string; id: string; options?: unknown }>>;
    const evaluate = (expression: string) => Effect.promise(() => page.evaluate(expression));
    return { page, viewer, click, output, evaluate };
  });

it.live(
  "a viewer's input looks like a person's, and unrelated permissions stay at their defaults",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { viewer, click, evaluate } = yield* realSelectPage(
          `<input id="field" style="position: absolute; left: 40px; top: 20px; width: 200px">
        <script>
          window.seen = [];
          for (const type of ["keydown", "keyup"])
            addEventListener(type, (event) => seen.push(type + ":" + event.keyCode));
          addEventListener("pointerdown", (event) => seen.push("pressure:" + event.pressure));
        </script>`,
        );
        yield* click(140, 30);
        yield* viewer.input({ type: "key", action: "down", key: "b", code: "KeyB", text: "b" });
        yield* viewer.input({ type: "key", action: "up", key: "b", code: "KeyB" });
        // A key still held when the viewer lets go is released with its own code too.
        yield* viewer.input({ type: "key", action: "down", key: "c", code: "KeyC", text: "c" });
        yield* viewer.input({ type: "releaseControl" });
        expect(yield* evaluate("seen")).toEqual([
          "pressure:0.5",
          "keydown:66",
          "keyup:66",
          "keydown:67",
          "keyup:67",
        ]);
        expect(
          yield* evaluate(
            `Promise.all(["notifications", "geolocation", "clipboard-write"].map((name) => navigator.permissions.query({ name }).then((state) => state.state)))`,
          ),
          "other permissions stay at their default",
        ).toEqual(["prompt", "prompt", "granted"]);
      }),
    ).pipe(Effect.provide(layer)),
);

it.live("clipboard-write stays granted in a tab after another tab of its profile closes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      realContextOverride = yield* Effect.promise(() => chromiumBrowser.newContext());
      const broker = yield* Broker.PreviewAutomationBroker;
      const open = () =>
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { reuseExistingTab: false, show: false, profileId: "default" },
        });
      const first = PreviewTabId.make((yield* open()).tabId!);
      const second = PreviewTabId.make((yield* open()).tabId!);
      yield* broker.invoke({ scope, operation: "close", input: {}, tabId: first });
      expect(
        yield* broker.invoke({
          scope,
          operation: "evaluate",
          input: {
            expression:
              "navigator.permissions.query({ name: 'clipboard-write' }).then((s) => s.state)",
          },
          tabId: second,
        }),
      ).toMatchObject({ value: "granted" });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live(
  "a failed clipboard-write grant is retried, and tabs opening together share one grant",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const chromiumBrowser = yield* Effect.acquireRelease(
          Effect.promise(() => chromium.launch({ headless: true })),
          (launched) => Effect.promise(() => launched.close()),
        );
        const context = yield* Effect.promise(() => chromiumBrowser.newContext());
        realContextOverride = context;
        const realSession = chromiumBrowser.newBrowserCDPSession.bind(chromiumBrowser);
        let sessions = 0;
        let grants = 0;
        chromiumBrowser.newBrowserCDPSession = async () => {
          sessions++;
          if (sessions === 1) throw new Error("no browser session");
          const session = await realSession();
          const send = session.send.bind(session) as (...args: unknown[]) => Promise<unknown>;
          Object.assign(session, {
            send: (method: string, ...rest: unknown[]) => {
              if (method === "Browser.setPermission") grants++;
              return send(method, ...rest);
            },
          });
          return session;
        };
        const broker = yield* Broker.PreviewAutomationBroker;
        const open = () =>
          broker.invoke<PreviewAutomationStatus>({
            scope,
            operation: "open",
            input: { reuseExistingTab: false, show: false, profileId: "default" },
          });
        const state = (tabId: PreviewTabId) =>
          broker.invoke({
            scope,
            operation: "evaluate",
            input: {
              expression:
                "navigator.permissions.query({ name: 'clipboard-write' }).then((s) => s.state)",
            },
            tabId,
          });
        expect(yield* Effect.exit(open())).toMatchObject({ _tag: "Failure" });
        const [first, second] = yield* Effect.all([open(), open()], { concurrency: 2 });
        expect(sessions).toBe(2);
        expect(grants, "tabs share one clipboard and one loopback grant").toBe(2);
        expect(yield* state(PreviewTabId.make(first.tabId!))).toMatchObject({ value: "granted" });
        expect(yield* state(PreviewTabId.make(second.tabId!))).toMatchObject({ value: "granted" });
      }),
    ).pipe(Effect.provide(layer)),
);

it.live(
  "an anti-bot check holds its site until a human passes it, and a navigation never clears it",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const chromiumBrowser = yield* Effect.acquireRelease(
          Effect.promise(() => chromium.launch({ headless: true })),
          (launched) => Effect.promise(() => launched.close()),
        );
        const context = yield* Effect.promise(() => chromiumBrowser.newContext());
        const requests: Array<string> = [];
        let challenged = true;
        yield* Effect.promise(() =>
          context.route("https://*.shop.test/**", (route) => {
            requests.push(route.request().url());
            return route.fulfill(
              challenged
                ? {
                    status: 403,
                    contentType: "text/html",
                    body: `<title>shop.test</title><script>var dd={'rt':'c','cid':'x','t':'fe'}</script>
                    <iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`,
                  }
                : {
                    status: 200,
                    contentType: "text/html",
                    body: "<title>Results</title><p>ok</p>",
                  },
            );
          }),
        );
        realContextOverride = context;
        const { browser, broker, tabId } = yield* ready;
        const manager = yield* Manager.PreviewManager;
        const invoke = (operation: string, input: unknown) =>
          broker.invoke<PreviewAutomationStatus>({
            scope,
            operation: operation as never,
            input,
            tabId,
          });

        const met = yield* Effect.flip(
          invoke("navigate", { url: "https://www.shop.test/search?q=cat+food" }),
        );
        expect(met, "the triggering call reports the check").toMatchObject({
          _tag: "PreviewAutomationControlInterruptedError",
          reason: "antiBotChallenge",
        });
        expect(met.message).toContain("Do not retry");
        expect(challengeAttempts, "the solver tried the slider before the hold").toBe(3);
        const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
        expect(session?.siteHold).toMatchObject({ site: "shop.test", vendor: "datadome" });
        expect(session?.revealRequest?.force, "the tab is shown to the user").toBe(true);
        expect((yield* invoke("status", {})).siteHold?.kind).toBe("challenge");

        const sent = requests.length;
        for (const [operation, input] of [
          ["navigate", { url: "https://api.shop.test/other" }],
          ["scroll", { direction: "down" }],
          ["evaluate", { expression: "1" }],
        ] as const)
          expect(yield* Effect.flip(invoke(operation, input))).toMatchObject({
            reason: "antiBotChallenge",
          });
        expect(
          yield* Effect.flip(invoke("close", {})),
          "the agent cannot end the hold by closing its tab",
        ).toMatchObject({ reason: "antiBotChallenge" });
        expect(
          yield* Effect.flip(
            broker.invoke<PreviewAutomationStatus>({
              scope,
              operation: "open",
              input: { url: "https://shop.test/", reuseExistingTab: false, show: false },
            }),
          ),
          "a fresh isolated tab cannot retry the held site",
        ).toMatchObject({ reason: "antiBotChallenge" });
        expect(requests.length, "a held site gets no request").toBe(sent);

        // A persistent-profile tab, so closing it leaves the shared test context open.
        const spare = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { reuseExistingTab: false, show: false, profileId: "default" },
        });
        const events = yield* manager.subscribeEvents;
        yield* settleThread(scope.thread.threadId);
        let closedEvent = yield* PubSub.take(events);
        while (closedEvent.type !== "closed") closedEvent = yield* PubSub.take(events);
        expect(closedEvent.tabId, "settlement closes the spare tab").toBe(spare.tabId);
        expect(
          (yield* manager.list({ threadId: scope.thread.threadId })).sessions.map(
            (each) => each.tabId,
          ),
          "and keeps the tab that holds its site for the person",
        ).toContain(tabId);

        yield* Effect.promise(() =>
          context.route("https://elsewhere.test/**", (route) =>
            route.fulfill({
              status: 200,
              contentType: "text/html",
              body: "<title>Elsewhere</title>",
            }),
          ),
        );
        const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
        const page = context.pages()[0]!;
        yield* viewer.input({ type: "takeControl" });
        yield* Effect.promise(() => page.goto("https://elsewhere.test/"));
        yield* viewer.input({ type: "releaseControl" });
        expect(
          (yield* manager.list({ threadId: scope.thread.threadId })).sessions[0]?.siteHold,
          "a release on another site proves nothing about the held one",
        ).toBeDefined();
        yield* viewer.input({ type: "takeControl" });
        challenged = false;
        yield* Effect.promise(() => page.goto("https://www.shop.test/search?q=cat+food"));
        expect(
          (yield* invoke("status", {})).siteHold,
          "a clean navigation alone does not clear the hold",
        ).toBeDefined();
        yield* viewer.input({ type: "releaseControl" });
        // The banner goes once the release verified the clean page.
        let update = yield* PubSub.take(events);
        while (update.type !== "navigated" || update.snapshot.siteHold !== undefined)
          update = yield* PubSub.take(events);
        expect((yield* invoke("status", {})).siteHold).toBeUndefined();
        yield* invoke("navigate", { url: "https://api.shop.test/other" });
      }),
    ).pipe(Effect.provide(layer)),
);

it.live("a release trusts only a committed document, whatever its fragment", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      let answer: "challenge" | "noContent" | "clean" = "challenge";
      yield* Effect.promise(() =>
        context.route("https://shop.test/**", (route) =>
          route.fulfill(
            answer === "challenge"
              ? {
                  status: 403,
                  contentType: "text/html",
                  body: `<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`,
                }
              : answer === "noContent"
                ? { status: 204 }
                : { status: 200, contentType: "text/html", body: "<p>ok</p>" },
          ),
        ),
      );
      realContextOverride = context;
      const { browser, broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const held = () =>
        manager
          .list({ threadId: scope.thread.threadId })
          .pipe(Effect.map(({ sessions }) => sessions[0]?.siteHold));
      yield* Effect.flip(
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "navigate",
          input: { url: "https://shop.test/a" },
          tabId,
        }),
      );
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      const page = context.pages()[0]!;
      yield* viewer.input({ type: "takeControl" });
      // A 204 commits nothing, and a history change is no new document: the check stays on screen.
      answer = "noContent";
      yield* Effect.promise(() => page.goto("https://shop.test/a").catch(() => undefined));
      yield* Effect.promise(() => page.evaluate(`history.pushState(null, "", "/a")`));
      yield* viewer.input({ type: "releaseControl" });
      expect(yield* held(), "the check is still on screen").toBeDefined();
      yield* viewer.input({ type: "takeControl" });
      answer = "clean";
      yield* Effect.promise(() => page.goto("https://shop.test/clean#results"));
      // A release answers once it verified or kept its hold.
      yield* viewer.input({ type: "releaseControl" });
      expect(yield* held()).toBeUndefined();
    }),
  ).pipe(Effect.provide(layer)),
);

/** Two profile tabs on one public site; `/api` answers only when the test lets it. */
const queuedSiteActions = (apiAnswer: "challenge" | "ok") =>
  Effect.gen(function* () {
    const chromiumBrowser = yield* Effect.acquireRelease(
      Effect.promise(() => chromium.launch({ headless: true })),
      (launched) => Effect.promise(() => launched.close()),
    );
    const context = yield* Effect.promise(() => chromiumBrowser.newContext());
    const apiHit = Promise.withResolvers<void>();
    const answer = Promise.withResolvers<void>();
    yield* Effect.promise(() =>
      context.route("https://shop.example.com/**", async (route) => {
        if (!route.request().url().endsWith("/api"))
          return route.fulfill({
            status: 200,
            contentType: "text/html",
            body: '<div style="height:4000px">shop</div>',
          });
        apiHit.resolve();
        await answer.promise;
        return route.fulfill(
          apiAnswer === "challenge"
            ? {
                status: 403,
                headers: { "x-datadome": "protected" },
                contentType: "text/html",
                body: `<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`,
              }
            : { status: 200, contentType: "application/json", body: "{}" },
        );
      }),
    );
    realContextOverride = context;
    const browser = yield* ServerBrowser.ServerBrowser;
    const broker = yield* Broker.PreviewAutomationBroker;
    const open = () =>
      broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "open",
        input: {
          url: "https://shop.example.com/",
          reuseExistingTab: false,
          show: false,
          profileId: "default",
        },
      });
    const first = PreviewTabId.make((yield* open()).tabId!);
    const second = PreviewTabId.make((yield* open()).tabId!);
    // The first tab's action holds the site until `/api` answers.
    const running = yield* broker
      .invoke<unknown>({
        scope,
        operation: "evaluate",
        input: { expression: "fetch('/api').then((response) => response.status)" },
        tabId: first,
      })
      .pipe(Effect.exit, Effect.forkScoped);
    yield* Effect.promise(() => apiHit.promise);
    const queued = yield* broker
      .invoke<PreviewAutomationStatus>({
        scope,
        operation: "scroll",
        input: { deltaY: 300 },
        tabId: second,
      })
      .pipe(Effect.flip, Effect.forkScoped);
    const scrolled = () =>
      Effect.promise(() => context.pages()[1]!.evaluate("scrollY") as Promise<number>);
    return { browser, second, running, queued, answer, scrolled };
  });

it.live("a person who takes a fresh tab during its open keeps it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      const requested = Promise.withResolvers<void>();
      const answer = Promise.withResolvers<void>();
      yield* Effect.addFinalizer(() => Effect.sync(() => answer.resolve()));
      yield* Effect.promise(() =>
        context.route("https://shop.example.com/**", async (route) => {
          requested.resolve();
          await answer.promise;
          return route.fulfill({ status: 200, contentType: "text/html", body: "<p>ok</p>" });
        }),
      );
      realContextOverride = context;
      const browser = yield* ServerBrowser.ServerBrowser;
      const broker = yield* Broker.PreviewAutomationBroker;
      const manager = yield* Manager.PreviewManager;
      const opening = yield* broker
        .invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: {
            url: "https://shop.example.com/",
            reuseExistingTab: false,
            show: false,
            profileId: "default",
          },
        })
        .pipe(Effect.exit, Effect.forkScoped);
      // The tab exists and its page is loading while the open holds the site's turn.
      yield* Effect.promise(() => requested.promise);
      const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
      const viewer = yield* browser.attachViewer(viewerInput(session!.tabId, true));
      yield* viewer.input({ type: "takeControl" });
      answer.resolve();
      yield* Fiber.join(opening);
      const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
      expect(
        sessions.map((each) => each.tabId),
        "the person's tab stays",
      ).toContain(session!.tabId);
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a fresh public open that meets a challenge keeps its tab and hold for the person", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // A Cloudflare challenge whose body never finishes, under a public name.
      const server = NodeHttp.createServer((_, response) => {
        response.writeHead(403, { "content-type": "text/html", "cf-mitigated": "challenge" });
        response.write("<title>Just a moment...</title>");
      });
      yield* Effect.acquireRelease(
        Effect.promise(() => new Promise<void>((done) => server.listen(0, "127.0.0.1", done))),
        () =>
          Effect.sync(() => {
            server.closeAllConnections();
            server.close();
          }),
      );
      const port = (server.address() as { port: number }).port;
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() =>
          chromium.launch({
            headless: true,
            args: [`--host-resolver-rules=MAP shop.example.com 127.0.0.1:${port}`],
          }),
        ),
        (launched) => Effect.promise(() => launched.close()),
      );
      realContextOverride = yield* Effect.promise(() => chromiumBrowser.newContext());
      const broker = yield* Broker.PreviewAutomationBroker;
      const manager = yield* Manager.PreviewManager;
      yield* Effect.flip(
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: {
            url: "http://shop.example.com/",
            reuseExistingTab: false,
            show: false,
            profileId: "default",
            timeoutMs: 3_000,
          },
        }),
      );
      const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
      expect(
        sessions.map((each) => each.siteHold?.site),
        "the tab stays, holding the site",
      ).toEqual(["example.com"]);
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a check another tab meets stops a same-site action queued behind it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { queued, answer, scrolled } = yield* queuedSiteActions("challenge");
      answer.resolve();
      expect(yield* Fiber.join(queued)).toMatchObject({ reason: "antiBotChallenge" });
      expect(yield* scrolled(), "the queued scroll never reached the page").toBe(0);
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a person taking the tab stops an action queued for its site", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, second, running, queued, answer, scrolled } = yield* queuedSiteActions("ok");
      const viewer = yield* browser.attachViewer(viewerInput(second, true));
      yield* viewer.input({ type: "takeControl" });
      answer.resolve();
      yield* Fiber.join(running);
      expect(yield* Fiber.join(queued)).toMatchObject({ reason: "humanControl" });
      expect(yield* scrolled(), "the queued scroll never reached the page").toBe(0);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect.each([
  ["fetch", "ct.captcha-delivery.com/i.js", "short"],
  ["xhr", "geo.captcha-delivery.com/c.js", "none"],
  ["fetch", "captcha-delivery.com 't':'bv'", undefined],
] as const)("DataDome API %s response with %s", ([resourceType, body, selfResolve]) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const page = contexts[0]!.page;
      page.commit("https://shop.test/");
      const settle = vi.spyOn(SiteHolds.prototype, "passChallenge").mockResolvedValue("clean");
      yield* Effect.addFinalizer(() => Effect.sync(() => settle.mockRestore()));
      const { response } = pendingDocument(page, "https://shop.test/api");
      page.emit("response", {
        ...response,
        headers: () => ({ "x-dd-b": "1" }),
        request: () => ({
          ...response.request(),
          resourceType: () => resourceType,
          isNavigationRequest: () => false,
        }),
        text: async () => body,
      });
      const action = broker.invoke<number>({
        scope,
        tabId,
        operation: "evaluate",
        input: { expression: "1" },
      });
      if (selfResolve === undefined) {
        expect(yield* Effect.flip(action)).toMatchObject({ reason: "antiBotBlocked" });
        expect(settle, "a ban is nothing to solve").not.toHaveBeenCalled();
      } else {
        yield* action;
        expect(settle).toHaveBeenCalledWith(tabId, "shop.test", selfResolve, expect.any(Function));
      }
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a check that a same-site API call answers holds the site without a navigation", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      yield* Effect.promise(() =>
        context.route("https://shop.test/**", (route) =>
          route.request().url().endsWith("/api/search")
            ? route.fulfill({
                status: 403,
                contentType: "application/json",
                headers: { "x-dd-b": "1" },
                body: JSON.stringify({
                  url: "https://geo.captcha-delivery.com/captcha/?initialCid=x",
                }),
              })
            : route.fulfill({
                status: 200,
                contentType: "text/html",
                body: "<title>Shop</title><button onclick=\"fetch('/api/search')\">Search</button>",
              }),
        ),
      );
      realContextOverride = context;
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const invoke = (operation: string, input: unknown) =>
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: operation as never,
          input,
          tabId,
        });
      yield* invoke("navigate", { url: "https://shop.test/" });
      const events = yield* manager.subscribeEvents;
      yield* Effect.ignore(invoke("click", { locator: "button" }));
      let update = yield* PubSub.take(events);
      while (update.type !== "navigated" || update.snapshot.siteHold === undefined)
        update = yield* PubSub.take(events);
      expect(update.snapshot.siteHold).toMatchObject({ site: "shop.test", vendor: "datadome" });
      expect(yield* Effect.flip(invoke("evaluate", { expression: "1" }))).toMatchObject({
        reason: "antiBotChallenge",
      });
      const viewer = yield* (yield* ServerBrowser.ServerBrowser).attachViewer(
        viewerInput(tabId, true),
      );
      yield* viewer.input({ type: "takeControl" });
      yield* viewer.input({ type: "releaseControl" });
      expect(
        (yield* invoke("status", {})).siteHold,
        "releasing on the page that loaded before the check keeps the hold",
      ).toBeDefined();
      // A newer page that meets the check again keeps the hold too.
      const page = context.pages()[0]!;
      yield* viewer.input({ type: "takeControl" });
      yield* Effect.promise(() => page.reload());
      yield* Effect.promise(() =>
        Promise.all([page.waitForResponse(/\/api\/search$/), page.click("button")]),
      );
      yield* viewer.input({ type: "releaseControl" });
      expect(
        (yield* invoke("status", {})).siteHold,
        "the check met again after the reload keeps the hold",
      ).toBeDefined();
      yield* viewer.input({ type: "takeControl" });
      yield* Effect.promise(() => page.reload());
      yield* viewer.input({ type: "releaseControl" });
      expect((yield* invoke("status", {})).siteHold, "a clean reload clears it").toBeUndefined();
    }),
  ).pipe(Effect.provide(layer)),
);

it.live.each([
  {
    name: "a check another tab of the profile meets again",
    secondBody: `<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`,
  },
] as const)("$name keeps the hold", ({ secondBody }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      let challenged = false;
      let secondAnswer: string | undefined;
      yield* Effect.promise(() =>
        context.route("https://shop.test/**", (route) =>
          route.fulfill(
            secondAnswer !== undefined
              ? { status: 403, contentType: "text/html", body: secondAnswer }
              : challenged
                ? {
                    status: 403,
                    contentType: "text/html",
                    body: `<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`,
                  }
                : { status: 200, contentType: "text/html", body: "<p>ok</p>" },
          ),
        ),
      );
      realContextOverride = context;
      const browser = yield* ServerBrowser.ServerBrowser;
      const broker = yield* Broker.PreviewAutomationBroker;
      const open = () =>
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: {
            url: "https://shop.test/",
            reuseExistingTab: false,
            show: false,
            profileId: "default",
          },
        });
      const first = PreviewTabId.make((yield* open()).tabId!);
      yield* open();
      const [firstPage, secondPage] = context.pages();
      challenged = true;
      yield* Effect.flip(
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "navigate",
          input: { url: "https://shop.test/a" },
          tabId: first,
        }),
      );
      const viewer = yield* browser.attachViewer(viewerInput(first, true));
      yield* viewer.input({ type: "takeControl" });
      challenged = false;
      yield* Effect.promise(() => firstPage!.goto("https://shop.test/clean"));
      // The person's other tab meets the check again after that clean load.
      secondAnswer = secondBody;
      yield* Effect.promise(() => secondPage!.reload());
      yield* viewer.input({ type: "releaseControl" });
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "status",
        input: {},
        tabId: first,
      });
      expect(status.siteHold, "the site still shows its check in the profile").toBeDefined();
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a challenge its header decides holds the site while its body never finishes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const server = NodeHttp.createServer((_, response) => {
        response.writeHead(403, { "content-type": "text/html", "cf-mitigated": "challenge" });
        response.write("<title>Just a moment...</title>");
      });
      yield* Effect.acquireRelease(
        Effect.promise(() => new Promise<void>((done) => server.listen(0, "127.0.0.1", done))),
        () =>
          Effect.sync(() => {
            server.closeAllConnections();
            server.close();
          }),
      );
      const port = (server.address() as { port: number }).port;
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() =>
          chromium.launch({
            headless: true,
            args: [`--host-resolver-rules=MAP shop.test 127.0.0.1:${port}`],
          }),
        ),
        (launched) => Effect.promise(() => launched.close()),
      );
      realContextOverride = yield* Effect.promise(() => chromiumBrowser.newContext());
      const { broker, tabId } = yield* ready;
      const met = yield* Effect.flip(
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "navigate",
          input: { url: "http://shop.test/", readiness: "domContentLoaded", timeoutMs: 8_000 },
          tabId,
          timeoutMs: 30_000,
        }),
      );
      expect(met).toMatchObject({ reason: "antiBotChallenge" });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a challenge whose body arrives late still holds the site", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const server = NodeHttp.createServer((_, response) => {
        response.writeHead(403, { "content-type": "text/html" });
        response.write("<html>");
        // oxlint-disable-next-line effecttsgo/global-timers -- The fixture server sends its body late.
        const late = setTimeout(
          () =>
            response.end(
              `<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`,
            ),
          6_000,
        );
        response.on("close", () => clearTimeout(late));
      });
      yield* Effect.acquireRelease(
        Effect.promise(() => new Promise<void>((done) => server.listen(0, "127.0.0.1", done))),
        () =>
          Effect.sync(() => {
            server.closeAllConnections();
            server.close();
          }),
      );
      const port = (server.address() as { port: number }).port;
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() =>
          chromium.launch({
            headless: true,
            args: [`--host-resolver-rules=MAP shop.test 127.0.0.1:${port}`],
          }),
        ),
        (launched) => Effect.promise(() => launched.close()),
      );
      realContextOverride = yield* Effect.promise(() => chromiumBrowser.newContext());
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const events = yield* manager.subscribeEvents;
      // The request ends before the body does; it does not report the page as clean.
      yield* Effect.flip(
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "navigate",
          input: { url: "http://shop.test/", readiness: "domContentLoaded", timeoutMs: 3_000 },
          tabId,
        }),
      );
      const held = () =>
        manager
          .list({ threadId: scope.thread.threadId })
          .pipe(Effect.map(({ sessions }) => sessions[0]?.siteHold));
      while ((yield* held()) === undefined) yield* PubSub.take(events);
      expect(yield* held()).toMatchObject({ site: "shop.test", vendor: "datadome" });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("releasing one site keeps the banner of another site the tab still holds", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      let shopChallenged = true;
      const challenge = {
        status: 403,
        contentType: "text/html",
        body: `<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`,
      };
      yield* Effect.promise(() =>
        context.route("https://*/**", (route) => {
          const url = route.request().url();
          if (url.startsWith("https://other.test/") || shopChallenged)
            return route.fulfill(challenge);
          return route.fulfill({ status: 200, contentType: "text/html", body: "<p>ok</p>" });
        }),
      );
      realContextOverride = context;
      const { browser, broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      yield* Effect.flip(
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "navigate",
          input: { url: "https://shop.test/" },
          tabId,
        }),
      );
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      const page = context.pages()[0]!;
      yield* viewer.input({ type: "takeControl" });
      yield* Effect.promise(() => page.goto("https://other.test/"));
      shopChallenged = false;
      yield* Effect.promise(() => page.goto("https://shop.test/"));
      const events = yield* manager.subscribeEvents;
      yield* viewer.input({ type: "releaseControl" });
      let update = yield* PubSub.take(events);
      while (update.type !== "navigated" || update.snapshot.siteHold?.site !== "other.test")
        update = yield* PubSub.take(events);
      expect(update.snapshot.siteHold).toMatchObject({ site: "other.test" });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("clearing a hold on a page still showing its check clears it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      yield* Effect.promise(() =>
        context.route("https://shop.test/**", (route) =>
          route.fulfill({
            status: 403,
            contentType: "text/html",
            headers: { "cf-mitigated": "challenge" },
            body: "<title>Just a moment...</title>",
          }),
        ),
      );
      realContextOverride = context;
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      yield* Effect.flip(
        broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "navigate",
          input: { url: "https://shop.test/" },
          tabId,
          timeoutMs: 30_000,
        }),
      );
      // A page stuck in a dialog cannot answer; the person's override needs nothing from it.
      const page = context.pages()[0]!;
      yield* Effect.promise(() =>
        Promise.all([
          page.waitForEvent("dialog"),
          page.evaluate("setTimeout(() => alert('stuck'))"),
        ]),
      );
      yield* manager.adjust({ threadId: scope.thread.threadId, tabId, clear: "siteHold" });
      // The dialog is answered; the agent acts again.
      yield* broker.invoke({ scope, operation: "dialog", input: { accept: true }, tabId });
      expect(
        yield* broker.invoke({ scope, operation: "evaluate", input: { expression: "1" }, tabId }),
        "an omitted world stays the main world, even on a public page",
      ).toEqual({ value: 1, evaluatedIn: "main" });
      const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
      expect(session?.siteHold).toBeUndefined();
    }),
  ).pipe(Effect.provide(layer)),
);

it.live(
  "a self-resolving Cloudflare JS challenge returns the clean page with no hold, while blocks still hold",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const chromiumBrowser = yield* Effect.acquireRelease(
          Effect.promise(() => chromium.launch({ headless: true })),
          (launched) => Effect.promise(() => launched.close()),
        );
        const context = yield* Effect.promise(() => chromiumBrowser.newContext());
        let attempts = 0;
        yield* Effect.promise(() =>
          context.route("https://auto.test/**", (route) => {
            attempts += 1;
            if (attempts === 1) {
              return route.fulfill({
                status: 403,
                contentType: "text/html",
                headers: { "cf-mitigated": "challenge", server: "cloudflare" },
                body: "<title>Just a moment...</title><script>location.reload()</script>",
              });
            }
            return route.fulfill({
              status: 200,
              contentType: "text/html",
              headers: { server: "cloudflare" },
              body: "<title>Home | Clean</title><main>Latest Posts</main>",
            });
          }),
        );
        yield* Effect.promise(() =>
          context.route("https://blocked.test/**", (route) =>
            route.fulfill({
              status: 403,
              contentType: "text/html",
              headers: { server: "cloudflare" },
              body: `<div id="cf-error-details">Sorry, you have been blocked</div>`,
            }),
          ),
        );
        realContextOverride = context;
        const { broker, tabId } = yield* ready;
        const manager = yield* Manager.PreviewManager;

        const clean = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "navigate",
          input: { url: "https://auto.test/" },
          tabId,
        });
        expect(clean.title).toBe("Home | Clean");
        expect(clean.siteHold).toBeUndefined();
        const status = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "status",
          input: {},
          tabId,
        });
        expect(status.siteHold).toBeUndefined();
        const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
        expect(session?.siteHold).toBeUndefined();

        const blocked = yield* Effect.flip(
          broker.invoke<PreviewAutomationStatus>({
            scope,
            operation: "navigate",
            input: { url: "https://blocked.test/" },
            tabId,
          }),
        );
        expect(blocked).toMatchObject({ reason: "antiBotBlocked" });
        expect(challengeAttempts, "a block is nothing to solve").toBe(0);

        // Also prove the fresh preview_open path with a self-resolving Cloudflare JS challenge.
        let openAttempts = 0;
        yield* Effect.promise(() =>
          context.route("https://auto-open.test/**", (route) => {
            openAttempts += 1;
            if (openAttempts === 1) {
              return route.fulfill({
                status: 403,
                contentType: "text/html",
                headers: { "cf-mitigated": "challenge", server: "cloudflare" },
                body: "<title>Just a moment...</title><script>location.reload()</script>",
              });
            }
            return route.fulfill({
              status: 200,
              contentType: "text/html",
              headers: { server: "cloudflare" },
              body: "<title>Opened | Clean</title><main>Ready</main>",
            });
          }),
        );
        const opened = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { url: "https://auto-open.test/", reuseExistingTab: false, show: false },
        });
        expect(opened.title).toBe("Opened | Clean");
        expect(opened.siteHold).toBeUndefined();

        // An agent cannot close a tab during the settle window to evade an interactive challenge.
        const sawChallenge = Promise.withResolvers<void>();
        yield* Effect.promise(() =>
          context.route("https://interactive.test/**", (route) => {
            sawChallenge.resolve();
            return route.fulfill({
              status: 403,
              contentType: "text/html",
              headers: { "cf-mitigated": "challenge", server: "cloudflare" },
              body: "<title>Just a moment...</title>",
            });
          }),
        );
        const interactiveTab = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { reuseExistingTab: false, show: false },
        });
        const interactivePage = context.pages().at(-1)!;
        yield* Effect.promise(() => interactivePage.goto("https://interactive.test/"));
        yield* Effect.promise(() => sawChallenge.promise);
        const interactiveTabId = PreviewTabId.make(interactiveTab.tabId!);
        // Hold is not raised yet (still settling); close must wait and reject with antiBotChallenge.
        const closedRefused = yield* Effect.flip(
          broker.invoke<Record<string, never>>({
            scope,
            operation: "close",
            input: {},
            tabId: interactiveTabId,
            timeoutMs: 30_000,
          }),
        );
        expect(closedRefused).toMatchObject({ reason: "antiBotChallenge" });
        expect(challengeAttempts, "the hold follows the last failed attempt").toBe(3);
        expect(
          (yield* manager.list({ threadId: scope.thread.threadId })).sessions.find(
            (each) => each.tabId === interactiveTabId,
          )?.siteHold?.site,
        ).toBe("interactive.test");
      }),
    ).pipe(Effect.provide(layer)),
);

it.live("a Cloudflare challenge the solver passes on its second attempt raises no hold", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      yield* Effect.promise(() =>
        context.route("https://solve.test/**", (route) =>
          route.fulfill(
            route.request().url().endsWith("/passed")
              ? { status: 200, contentType: "text/html", body: "<title>Passed</title>" }
              : {
                  status: 403,
                  contentType: "text/html",
                  headers: { "cf-mitigated": "challenge", server: "cloudflare" },
                  body: `<title>Just a moment...</title><button onclick="location.href='/passed'">Verify</button>`,
                },
          ),
        ),
      );
      realContextOverride = context;
      challengeAttempt = (attempt, act) =>
        attempt === 1
          ? Effect.fail(
              new ServerBrowserOperationError({
                tag: "PreviewAutomationExecutionError",
                message: "the solver broke",
              }),
            )
          : act("click", { locator: "button" }).pipe(Effect.as(true));
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      // The navigation waits in the tab's queue while the attempts act on the page.
      const passed = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "navigate",
        input: { url: "https://solve.test/" },
        tabId,
        timeoutMs: 30_000,
      });
      expect(passed.title).toBe("Passed");
      expect(challengeAttempts).toBe(2);
      const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
      expect(session?.siteHold).toBeUndefined();
      yield* broker.invoke({ scope, operation: "evaluate", input: { expression: "1" }, tabId });
    }),
  ).pipe(Effect.provide(layer)),
);

// The fixtures stand in for the real widgets: a button that passes only while held down, and a
// slider that passes only for a pressed, many-step drag of uneven steps across its track.
const HOLD_BUTTON = `<button style="position:fixed;left:0;top:0;width:200px;height:80px"
  onmousedown="this.pass = setTimeout(() => (location.href = '/passed'), 1000)"
  onmouseup="clearTimeout(this.pass)">Press and hold</button>`;
const SLIDER = `<div id="track" style="position:fixed;left:0;top:0;width:320px;height:80px"></div>
  <script>
    const track = document.getElementById("track");
    let moves = null;
    track.onmousedown = (event) => (moves = [event.clientX]);
    onmousemove = (event) => moves?.push(event.clientX);
    onmouseup = () => {
      const steps = new Set(moves.slice(1).map((x, i) => Math.round(x - moves[i])));
      if (moves.length > 10 && steps.size > 3 && moves.at(-1) >= 250) location.href = "/passed";
      moves = null;
    };
  </script>`;

it.live.each([
  [
    // Walmart's /blocked route, where a challenged visitor lands, answers 200 with no ref to hold.
    "a 200 HUMAN press-and-hold page",
    200,
    `<title>Robot or human?</title><div id="px-captcha"></div>
     <script>var captchajs = "/px/PX1/captcha/captcha.js?a=c&m=0"</script>${HOLD_BUTTON}`,
    (act: ChallengeAction) => act("click", { x: 100, y: 40, holdMs: 10_000, timeoutMs: 15_000 }),
  ],
  [
    // leboncoin.fr serves the slider as a 403 `c.js` page whose handle is not in the page tree.
    "a DataDome slider",
    403,
    `<title>leboncoin</title><script>var dd={'rt':'c','cid':'x','t':'fe','host':'geo.captcha-delivery.com'}</script>${SLIDER}`,
    (act: ChallengeAction) =>
      act("drag", { from: { x: 20, y: 40 }, to: { x: 290, y: 42 }, timeoutMs: 6_000 }),
  ],
] as const)("%s gets the solver before any hold", ([_name, status, body, solve]) =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      yield* Effect.promise(() =>
        context.route("https://solve.test/**", (route) =>
          route.fulfill(
            route.request().url().endsWith("/passed")
              ? { status: 200, contentType: "text/html", body: "<title>Passed</title>" }
              : { status, contentType: "text/html", body },
          ),
        ),
      );
      realContextOverride = context;
      challengeAttempt = (_attempt, act) => solve(act).pipe(Effect.as(true));
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      yield* broker.invoke({
        scope,
        operation: "navigate",
        input: { url: "https://solve.test/" },
        tabId,
        timeoutMs: 30_000,
      });
      const status_ = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "status",
        input: {},
        tabId,
      });
      expect(status_.title).toBe("Passed");
      expect(challengeAttempts, "the first attempt passed it").toBe(1);
      const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
      expect(session?.siteHold).toBeUndefined();
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("an Akamai check that clears itself while the solver tries it ends with no hold", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() => chromium.launch({ headless: true })),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      const started = Promise.withResolvers<void>();
      yield* Effect.promise(() =>
        context.route("https://cpt.test/**", (route) =>
          route.request().url().endsWith("/passed")
            ? route.fulfill({
                status: 200,
                contentType: "text/html",
                body: "<title>Passed</title>",
              })
            : route.fulfill({
                status: 200,
                contentType: "text/html",
                // Akamai's sec-cpt page reloads itself once its timed check passes.
                body: `<div id="sec-if-cpt-container"></div><script>
                  addEventListener("message", () => (location.href = "/passed"));</script>`,
              }),
        ),
      );
      realContextOverride = context;
      let interrupted = false;
      challengeAttempt = () =>
        Effect.sync(() => started.resolve()).pipe(
          Effect.andThen(Effect.never),
          Effect.onInterrupt(() =>
            Effect.sync(() => {
              interrupted = true;
            }),
          ),
        );
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const navigation = yield* broker
        .invoke({
          scope,
          operation: "navigate",
          input: { url: "https://cpt.test/" },
          tabId,
          timeoutMs: 30_000,
        })
        .pipe(Effect.forkScoped);
      yield* Effect.promise(() => started.promise);
      // The check clears only once an attempt is running, so the clean page ends the tries.
      yield* Effect.promise(() => context.pages()[0]!.evaluate("postMessage('passed', '*')"));
      yield* Fiber.join(navigation);
      expect(challengeAttempts).toBe(1);
      expect(interrupted, "the running attempt stops with the clean page").toBe(true);
      const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
      expect(session?.siteHold).toBeUndefined();
      expect(
        (yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "status",
          input: {},
          tabId,
        })).title,
      ).toBe("Passed");
    }),
  ).pipe(Effect.provide(layer)),
);

it.live(
  "a Cloudflare challenge on a subresource does not raise a Site hold on a clean main page",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const chromiumBrowser = yield* Effect.acquireRelease(
          Effect.promise(() => chromium.launch({ headless: true })),
          (launched) => Effect.promise(() => launched.close()),
        );
        const context = yield* Effect.promise(() => chromiumBrowser.newContext());
        const challengedPaths = new Set<string>();
        yield* Effect.promise(() =>
          context.route("https://clean.test/**", (route) => {
            const pathname = new URL(route.request().url()).pathname;
            if (pathname === "/") {
              return route.fulfill({
                status: 200,
                contentType: "text/html",
                headers: { server: "cloudflare" },
                body: `<title>Home | Clean</title><link rel="manifest" href="/assets/site.webmanifest"><img src="/logo.png">`,
              });
            }
            challengedPaths.add(pathname);
            return route.fulfill({
              status: 403,
              contentType: "text/html",
              headers: { "cf-mitigated": "challenge", server: "cloudflare" },
              body: "<title>Just a moment...</title>",
            });
          }),
        );
        realContextOverride = context;
        const { broker, tabId } = yield* ready;
        const manager = yield* Manager.PreviewManager;

        const opened = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "navigate",
          input: { url: "https://clean.test/" },
          tabId,
        });
        expect(opened.title).toBe("Home | Clean");
        expect(opened.siteHold).toBeUndefined();
        expect(challengedPaths.has("/logo.png")).toBe(true);

        // A challenged same-site manifest or XHR/fetch on a clean page does not hold the site either.
        const subresourceStatuses = yield* broker.invoke<{ value: readonly number[] }>({
          scope,
          operation: "evaluate",
          input: {
            expression:
              "Promise.all([fetch('/assets/site.webmanifest'), fetch('/api/ping')]).then((rs) => rs.map((r) => r.status))",
          },
          tabId,
        });
        expect(subresourceStatuses.value).toEqual([403, 403]);
        expect(challengedPaths.has("/assets/site.webmanifest")).toBe(true);
        expect(challengedPaths.has("/api/ping")).toBe(true);

        const status = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "status",
          input: {},
          tabId,
        });
        expect(status.siteHold).toBeUndefined();
        const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
        expect(session?.siteHold).toBeUndefined();
      }),
    ).pipe(Effect.provide(layer)),
);

/** A main-document answer whose body the test finishes, so the server is still reading it. */
const pendingDocument = (page: { mainFrame(): unknown }, url: string) => {
  const body = Promise.withResolvers<string>();
  return {
    body,
    response: {
      url: () => url,
      status: () => 403,
      headers: () => ({ "content-type": "text/html" }),
      text: () => body.promise,
      request: () => ({
        method: () => "GET",
        url: () => url,
        isNavigationRequest: () => true,
        frame: () => page.mainFrame(),
      }),
    },
  };
};
const DATADOME_CHECK = `<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`;

it.live("an open whose page never finishes loading reports the tab, not an expired request", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const server = NodeHttp.createServer((_, response) => {
        response.writeHead(200, { "content-type": "text/html" });
        response.write("<title>Slow</title><p>still loading");
      });
      yield* Effect.acquireRelease(
        Effect.promise(() => new Promise<void>((done) => server.listen(0, "127.0.0.1", done))),
        () =>
          Effect.sync(() => {
            server.closeAllConnections();
            server.close();
          }),
      );
      const port = (server.address() as { port: number }).port;
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() =>
          chromium.launch({
            headless: true,
            args: [`--host-resolver-rules=MAP shop.test 127.0.0.1:${port}`],
          }),
        ),
        (launched) => Effect.promise(() => launched.close()),
      );
      realContextOverride = yield* Effect.promise(() => chromiumBrowser.newContext());
      yield* ServerBrowser.ServerBrowser;
      const broker = yield* Broker.PreviewAutomationBroker;
      yield* Effect.yieldNow;
      // `load` never fires, so the wait for it uses the whole budget; the open still happened.
      const opened = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "open",
        input: { url: "http://shop.test/", reuseExistingTab: false, show: false },
        timeoutMs: 2_000,
      });
      expect(opened.tabId).toBeDefined();
      expect(opened.url).toBe("http://shop.test/");
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("an action that finished stays a success while a check it started is still read", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const page = contexts[0]!.page;
      const session = contexts[0]!.sessions[0]!;
      const check = pendingDocument(page, "https://shop.test/next");
      yield* Effect.addFinalizer(() => Effect.sync(() => check.body.resolve("")));
      const realNow = performance.now.bind(performance);
      const clock = vi.spyOn(performance, "now");
      yield* Effect.addFinalizer(() => Effect.sync(() => clock.mockRestore()));
      const send = session.send.getMockImplementation()!;
      session.send.mockImplementation(async (method, input) => {
        if (
          method !== "Runtime.evaluate" ||
          (input as { expression?: string }).expression !== "submit()"
        )
          return send(method, input);
        // The submit starts a navigation whose answer is still being read when the request's
        // time runs out.
        page.emit("response", check.response);
        clock.mockImplementation(() => realNow() + 60_000);
        return { result: { value: "submitted" } };
      });
      expect(
        yield* broker.invoke({
          scope,
          tabId,
          operation: "evaluate",
          input: { expression: "submit()" },
        }),
      ).toMatchObject({ value: "submitted" });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a page watch keeps reading after its setup request's deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const source = new EventTarget();
      const realm = NodeVM.createContext({ TextEncoder, source });
      const events = new NodeEvents.EventEmitter();
      let dispose: (() => void) | undefined;
      const session = {
        ...makeSession(undefined, { width: 1280, height: 720 }),
        on: vi.fn((name: string, listener: () => void) => events.on(name, listener)),
        off: vi.fn((name: string, listener: () => void) => events.off(name, listener)),
        send: vi.fn(async (method: string, input?: unknown): Promise<Record<string, unknown>> => {
          const params = input as Record<string, unknown>;
          if (method === "Page.getFrameTree") return { frameTree: { frame: { id: "main" } } };
          if (method === "Runtime.enable")
            events.emit("Runtime.executionContextCreated", {
              context: { id: 17, auxData: { isDefault: true, frameId: "main" } },
            });
          if (method === "Runtime.addBinding") {
            const name = String(params.name);
            realm[name] = (payload: string) =>
              events.emit("Runtime.bindingCalled", { name, payload, executionContextId: 17 });
          }
          if (method === "Runtime.evaluate") {
            dispose = NodeVM.runInContext(String(params.expression), realm) as () => void;
            return { result: { type: "function", objectId: "cleanup-17" } };
          }
          if (method === "Runtime.callFunctionOn") dispose?.();
          return {};
        }),
      };
      vi.spyOn(contexts[0]!, "newCDPSession").mockResolvedValue(session);
      const started = yield* broker.invoke<{ watchId: string; epoch: string }>({
        scope,
        tabId,
        operation: "watchStart",
        input: {
          subscription: `(emit) => {
            const listener = () => emit(2);
            source.addEventListener('change', listener);
            emit(1);
            return () => source.removeEventListener('change', listener);
          }`,
        },
      });
      // The setup request's deadline passes; the watch outlives it.
      const realNow = performance.now.bind(performance);
      const clock = vi
        .spyOn(performance, "now")
        .mockImplementation(() => realNow() + 60 * 60 * 1000);
      yield* Effect.addFinalizer(() => Effect.sync(() => clock.mockRestore()));
      source.dispatchEvent(new Event("change"));
      const read = yield* browser.readWatch!(
        { ...started, threadId: scope.thread.threadId, after: 0, timeoutMs: 0 },
        Effect.void,
      );
      expect(read.events.map((event) => event.value)).toEqual([1, 2]);
    }).pipe(Effect.provide(layer)),
  ),
);

it.effect("navigate sends nothing once its budget ran out during the last hold check", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const page = contexts[0]!.page;
      const session = contexts[0]!.sessions[0]!;
      // The busy-page probe runs right before the last hold check. That check still finds
      // time left; every later read finds the budget spent.
      const realNow = performance.now.bind(performance);
      let readsSinceProbe = -1;
      const clock = vi.spyOn(performance, "now").mockImplementation(() => {
        if (readsSinceProbe < 0) return realNow();
        readsSinceProbe++;
        return realNow() + (readsSinceProbe > 1 ? 60 * 60 * 1000 : 0);
      });
      yield* Effect.addFinalizer(() => Effect.sync(() => clock.mockRestore()));
      const send = session.send.getMockImplementation()!;
      session.send.mockImplementation(async (method, input) => {
        if (method === "Runtime.evaluate" && (input as { expression?: string }).expression === "0")
          readsSinceProbe = 0;
        return send(method, input);
      });
      const sent = page.goto.mock.calls.length;
      const expired = yield* broker
        .invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "navigate",
          input: { url: "https://shop.test/" },
        })
        .pipe(Effect.flip);
      expect(expired).toMatchObject({ _tag: "PreviewAutomationTimeoutError" });
      expect(page.goto, "a spent budget sends no navigation").toHaveBeenCalledTimes(sent);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("sends nothing for a request whose authorization outlasted the broker's deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const page = contexts[0]!.page;
      const realNow = performance.now.bind(performance);
      let heldMs = 0;
      const clock = vi.spyOn(performance, "now").mockImplementation(() => realNow() + heldMs);
      const authorize = broker.requestAuthorization!;
      const authorization = vi
        .spyOn(broker as { requestAuthorization: typeof authorize }, "requestAuthorization")
        .mockImplementation((input) =>
          authorize(input).pipe(Effect.tap(() => Effect.sync(() => (heldMs += 15_000)))),
        );
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          clock.mockRestore();
          authorization.mockRestore();
        }),
      );
      const navigations = page.goto.mock.calls.length;
      for (const [operation, input] of [
        ["open", { reuseExistingTab: false, show: false }],
        ["navigate", { url: "http://localhost:1337/" }],
        ["close", {}],
      ] as const) {
        const expired = yield* broker
          .invoke<void>({ scope, tabId, operation, input, timeoutMs: 15_000 })
          .pipe(Effect.flip);
        expect(expired, operation).toMatchObject({ _tag: "PreviewAutomationTimeoutError" });
      }
      expect(contexts).toHaveLength(1);
      expect(page.goto).toHaveBeenCalledTimes(navigations);
      expect(page.close).not.toHaveBeenCalled();
      // A late stop still reaches the watches, which do not know this one.
      const stop = yield* broker
        .invoke<void>({
          scope,
          tabId,
          operation: "watchStop",
          input: { watchId: "gone", epoch: "gone" },
          timeoutMs: 15_000,
        })
        .pipe(Effect.flip);
      expect(stop).toMatchObject({ _tag: "PreviewWatchError" });
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("settlement keeps a tab whose check is still read after the action fence lapsed", () => {
  // The site-hold clock is read from `Date.now` when the browser starts.
  const clock = vi.spyOn(Date, "now");
  return Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const spare = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "open",
        input: { reuseExistingTab: false, show: false },
      });
      const check = pendingDocument(contexts[0]!.page, "https://shop.test/");
      yield* Effect.addFinalizer(() => Effect.sync(() => check.body.resolve("")));
      clock.mockReturnValue(1_000);
      contexts[0]!.page.emit("response", check.response);
      // The body is still unread after the 10 s fence that holds actions back.
      clock.mockReturnValue(12_000);
      const events = yield* manager.subscribeEvents;
      yield* settleThread(scope.thread.threadId);
      let closed = yield* PubSub.take(events);
      while (closed.type !== "closed") closed = yield* PubSub.take(events);
      expect(closed.tabId, "settlement closes the tab with nothing pending").toBe(spare.tabId);
      const kept = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(kept.tabId, "and keeps the tab whose verdict may still hold its site").toBe(tabId);
    }),
  ).pipe(Effect.provide(layer), Effect.ensuring(Effect.sync(() => clock.mockRestore())));
});

it.effect("a full server keeps an idle tab whose check is still being read", () => {
  // The site-hold clock is read from `Date.now` when the browser starts.
  const now = vi.spyOn(Date, "now");
  return Effect.scoped(
    Effect.gen(function* () {
      const broker = yield* Broker.PreviewAutomationBroker;
      yield* ServerBrowser.ServerBrowser;
      yield* Effect.yieldNow;
      const open = (providerSessionId: string) =>
        broker.invoke<PreviewAutomationStatus>({
          scope: asAgent(providerSessionId),
          operation: "open",
          input: { reuseExistingTab: false, show: false },
        });
      const opened: Array<string> = [];
      const releases = yield* Queue.unbounded<string>();
      for (let index = 0; index < 32; index++) {
        now.mockReturnValue(index);
        const { tabId } = yield* open(`agent-${Math.floor(index / 8)}`);
        opened.push(tabId!);
        contexts.at(-1)!.page.on("close", () => Queue.offerUnsafe(releases, tabId!));
      }
      // The longest idle tab met an answer whose body has not finished.
      const check = pendingDocument(contexts[0]!.page, "https://shop.test/");
      yield* Effect.addFinalizer(() => Effect.sync(() => check.body.resolve("")));
      contexts[0]!.page.emit("response", check.response);
      now.mockReturnValue(31 * 60 * 1000);
      expect((yield* open("agent-new")).tabId).toBeDefined();
      expect(yield* Queue.take(releases), "the next idle tab gives up its slot").toBe(opened[1]);
    }),
  ).pipe(Effect.provide(layer), Effect.ensuring(Effect.sync(() => now.mockRestore())));
});

it.effect("a check read before a person's clear still keeps the holds that cover it", () => {
  const now = vi.spyOn(Date, "now");
  return Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const events = yield* manager.subscribeEvents;
      const heldOn = function* (tab: string) {
        let update = yield* PubSub.take(events);
        while (
          update.type !== "navigated" ||
          update.tabId !== tab ||
          update.snapshot.siteHold === undefined
        )
          update = yield* PubSub.take(events);
        return Date.parse(update.snapshot.siteHold.since);
      };
      const isolatedPage = contexts[0]!.page;
      // The isolated tab meets the check and holds the site in its own cookie jar.
      const first = pendingDocument(isolatedPage, "https://shop.test/a");
      first.body.resolve(DATADOME_CHECK);
      isolatedPage.emit("response", first.response);
      yield* heldOn(tabId);
      // The thread's profile tab meets it too: a second hold, in the profile.
      const profileTab = PreviewTabId.make(
        (yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { reuseExistingTab: false, show: false, profileId: "default" },
        })).tabId!,
      );
      const profilePage = contexts[1]!.page;
      const second = pendingDocument(profilePage, "https://shop.test/b");
      second.body.resolve(DATADOME_CHECK);
      profilePage.emit("response", second.response);
      // Times below count from when that hold began.
      const base = yield* heldOn(profileTab);
      // The isolated tab meets the check again; its body is still being read when the person
      // clears that tab's hold, which dismisses the answer for the isolated jar.
      const late = pendingDocument(isolatedPage, "https://shop.test/c");
      isolatedPage.emit("response", late.response);
      yield* manager.adjust({ threadId: scope.thread.threadId, tabId, clear: "siteHold" });
      // The person loads a clean page in the profile tab, then the late check is classified.
      let shownAt = base + 60_000;
      profilePage.commit("https://shop.test/clean");
      profilePage.evaluate.mockImplementation((async (script: unknown) =>
        String(script).includes("getEntriesByType")
          ? { status: 200, startedAt: shownAt }
          : {
              url: profilePage.url(),
              title: "test page",
              loading: false,
              visibleText: "",
            }) as never);
      now.mockReturnValue(base + 120_000);
      late.body.resolve(DATADOME_CHECK);
      const viewer = yield* browser.attachViewer(viewerInput(profileTab, true));
      const status = () =>
        broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId: profileTab,
          operation: "status",
          input: {},
        });
      yield* viewer.input({ type: "takeControl" });
      yield* viewer.input({ type: "releaseControl" });
      expect(
        (yield* status()).siteHold,
        "the clean page loaded before the check covered tabs met again",
      ).toBeDefined();
      shownAt = base + 180_000;
      yield* viewer.input({ type: "takeControl" });
      yield* viewer.input({ type: "releaseControl" });
      expect((yield* status()).siteHold, "a newer clean page releases it").toBeUndefined();
    }),
  ).pipe(Effect.provide(layer), Effect.ensuring(Effect.sync(() => now.mockRestore())));
});

it.live(
  "a page watch's later reads are not bound by the deadline of the request that started it",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const chromiumBrowser = yield* Effect.acquireRelease(
          Effect.promise(() => chromium.launch({ headless: true })),
          (launched) => Effect.promise(() => launched.close()),
        );
        const context = yield* Effect.promise(() => chromiumBrowser.newContext());
        yield* Effect.promise(() =>
          context.route("https://shop.test/**", (route) =>
            route.fulfill({ status: 200, contentType: "text/html", body: "<p>shop</p>" }),
          ),
        );
        realContextOverride = context;
        const { browser, broker, tabId } = yield* ready;
        yield* broker.invoke({
          scope,
          tabId,
          operation: "navigate",
          input: { url: "https://shop.test/" },
        });
        const started = yield* broker.invoke<{ watchId: string; epoch: string }>({
          scope,
          tabId,
          operation: "watchStart",
          timeoutMs: 1_000,
          input: {
            subscription: "(emit) => { window.ping = () => emit('later'); return () => {}; }",
          },
        });
        // Waited page-side, so the setup request's deadline passes without a test clock.
        yield* Effect.promise(() =>
          context.pages()[0]!.evaluate("new Promise((done) => setTimeout(done, 1_500)).then(ping)"),
        );
        const read = yield* browser.readWatch!(
          { ...started, threadId: scope.thread.threadId, after: 0, timeoutMs: 5_000 },
          Effect.void,
        );
        expect(read.events.map((event) => event.value)).toEqual(["later"]);
      }).pipe(Effect.provide(layer)),
    ),
);

it.live.each([
  { name: "closes its unclaimed tab", answer: "clean", waitMs: 8_000, kept: false },
  { name: "keeps a tab holding the site's check", answer: "check", waitMs: 8_000, kept: true },
  // Refused after the classification fence lapsed, while the body still never finished.
  {
    name: "keeps a tab whose check is still being read",
    answer: "unread",
    waitMs: 12_000,
    kept: true,
  },
] as const)("a fresh open refused before it starts $name", ({ answer, waitMs, kept }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const requested = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      yield* Effect.addFinalizer(() => Effect.sync(() => release.resolve()));
      // The page commits at once; its image holds the load, and so the open's turn, until released.
      const server = NodeHttp.createServer(async (request, response) => {
        if (request.url === "/slow") {
          requested.resolve();
          await release.promise;
          return response.writeHead(404).end();
        }
        if (request.url !== "/") return response.writeHead(404).end();
        const body = `<p>shop</p><img src="/slow">`;
        if (answer === "clean") {
          response.writeHead(200, { "content-type": "text/html" });
          return response.end(body);
        }
        if (answer === "check") {
          response.writeHead(403, { "content-type": "text/html", "cf-mitigated": "challenge" });
          return response.end(`<title>Just a moment...</title>${body}`);
        }
        // A possible check whose body never finishes is never classified, and never loads.
        response.writeHead(403, { "content-type": "text/html" });
        response.write(body);
      });
      yield* Effect.acquireRelease(
        Effect.promise(() => new Promise<void>((done) => server.listen(0, "127.0.0.1", done))),
        () =>
          Effect.sync(() => {
            server.closeAllConnections();
            server.close();
          }),
      );
      const port = (server.address() as { port: number }).port;
      const chromiumBrowser = yield* Effect.acquireRelease(
        Effect.promise(() =>
          chromium.launch({
            headless: true,
            args: [`--host-resolver-rules=MAP shop.example.com 127.0.0.1:${port}`],
          }),
        ),
        (launched) => Effect.promise(() => launched.close()),
      );
      const context = yield* Effect.promise(() => chromiumBrowser.newContext());
      realContextOverride = context;
      const broker = yield* Broker.PreviewAutomationBroker;
      const manager = yield* Manager.PreviewManager;
      // The server answers the open last, after its tab was kept or closed.
      const answered = Promise.withResolvers<void>();
      const respond = broker.respond;
      const spy = vi.spyOn(broker, "respond").mockImplementation((input) => {
        if (!input.ok && /retired|before it could start/.test(input.error?.message ?? ""))
          answered.resolve();
        return respond(input);
      });
      yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()));
      const opening = yield* broker
        .invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          timeoutMs: 6_000,
          input: {
            url: "http://shop.example.com/",
            reuseExistingTab: false,
            show: false,
            profileId: "default",
          },
        })
        .pipe(Effect.exit, Effect.forkScoped);
      yield* Effect.promise(() => requested.promise);
      const [session] = (yield* manager.list({ threadId: scope.thread.threadId })).sessions;
      const tabId = PreviewTabId.make(session!.tabId);
      // A wait on the same tab holds its queue past the open's deadline; the page reports
      // when the wait first reads its text.
      const page = context.pages()[0]!;
      yield* Effect.promise(() =>
        page.waitForURL("http://shop.example.com/", { waitUntil: "commit" }),
      );
      yield* Effect.promise(() =>
        page.evaluate(
          `Object.defineProperty(document, "body", { get: () => ((window.read = true), null) })`,
        ),
      );
      const waiting = yield* broker
        .invoke({
          scope,
          tabId,
          operation: "waitFor",
          timeoutMs: waitMs + 5_000,
          input: { text: "never shown", timeoutMs: waitMs },
        })
        .pipe(Effect.exit, Effect.forkScoped);
      yield* Effect.promise(() => page.waitForFunction("window.read === true"));
      release.resolve();
      yield* Fiber.join(waiting);
      yield* Effect.promise(() => answered.promise);
      expect(Exit.isFailure(yield* Fiber.join(opening))).toBe(true);
      const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
      expect(sessions.map((each) => each.tabId).includes(tabId)).toBe(kept);
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("an agent's tab runs in the server browser without waiting for the desktop", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const manager = yield* Manager.PreviewManager;
      yield* ServerBrowser.ServerBrowser;
      yield* Effect.yieldNow;
      desktopRendersNext = true;
      const entered = Promise.withResolvers<void>();
      contextStarted = () => entered.resolve();
      yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
        automationOwner: "agent-desktop",
        reveal: false,
      });
      yield* Effect.promise(() => entered.promise);
      expect(desktopConnections).toEqual([]);
      // The desktop was never asked to attach, so its next tab is still pending.
      expect(desktopRendersNext).toBe(true);
    }),
  ).pipe(Effect.provide(layer)),
);
it.effect("manager-opened agent tabs retain authorization and capacity admission", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const manager = yield* Manager.PreviewManager;
      const browser = yield* ServerBrowser.ServerBrowser;
      const closed = yield* Queue.unbounded<string | undefined>();
      const realClose = manager.close;
      const close = vi
        .spyOn(manager, "close")
        .mockImplementation((input) =>
          realClose(input).pipe(Effect.tap(() => Queue.offer(closed, input.tabId))),
        );
      yield* Effect.addFinalizer(() => Effect.sync(() => close.mockRestore()));
      const refused = yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
        automationOwner: "manager-agent",
        authorize: async () => {
          throw new Error("grant retired");
        },
      });
      expect(yield* Queue.take(closed)).toBe(refused.tabId);
      expect(contexts).toEqual([]);
      const retained: Array<string> = [];
      for (let index = 0; index < 8; index++) {
        const snapshot = yield* manager.open({
          threadId: scope.thread.threadId,
          runtime: "server",
          automationOwner: "manager-agent",
        });
        yield* browser.attachViewer(viewerInput(snapshot.tabId, false));
        retained.push(snapshot.tabId);
      }
      const overflow = yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
        automationOwner: "manager-agent",
      });
      expect(yield* Queue.take(closed)).toBe(overflow.tabId);
      expect(contexts).toHaveLength(8);
      expect(
        (yield* manager.list({ threadId: scope.thread.threadId })).sessions.map((tab) => tab.tabId),
      ).toEqual(retained);
      expect(
        yield* browser.attachViewer(viewerInput(overflow.tabId, false)).pipe(Effect.flip),
      ).toMatchObject({
        _tag: "ServerBrowserTabNotFoundError",
      });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("settlement closes only the thread's unwatched agent tabs and permits reopening", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const open = (targetScope = scope) =>
        broker.invoke<PreviewAutomationStatus>({
          scope: targetScope,
          operation: "open",
          input: { reuseExistingTab: false, show: false },
        });
      const second = yield* open();
      desktopRendersNext = true;
      const native = yield* manager.open({ threadId: testThread.threadId, runtime: "server" });
      yield* broker.invoke({
        scope,
        tabId: PreviewTabId.make(native.tabId),
        operation: "open",
        input: { open: false },
      });
      const watched = yield* open();
      yield* browser.attachViewer(viewerInput(watched.tabId!, false));
      const controlled = yield* open();
      const controller = yield* browser.attachViewer(viewerInput(controlled.tabId!, true));
      yield* controller.input({ type: "takeControl" });
      const human = yield* manager.open({ threadId: testThread.threadId, runtime: "server" });
      yield* broker.invoke({ scope, tabId: human.tabId, operation: "status", input: {} });
      const otherScope = {
        ...scope,
        thread: { ...testThread, threadId: ThreadId.make("other-thread") },
      };
      const other = yield* open(otherScope);
      const events = yield* manager.subscribeEvents;
      yield* settleThread(testThread.threadId);
      const closed = new Set<string>();
      while (closed.size < 2) {
        const event = yield* PubSub.take(events);
        if (event.type === "closed") closed.add(event.tabId);
      }
      expect(closed).toEqual(new Set([tabId, second.tabId]));
      expect(desktopConnections[0]!.browser.close).not.toHaveBeenCalled();
      expect(contexts[0]!.page.close).toHaveBeenCalled();
      expect(contexts[1]!.page.close).toHaveBeenCalled();
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId: watched.tabId!,
        operation: "status",
        input: {},
      });
      expect(status.tabs?.map((tab) => tab.tabId).toSorted()).toEqual(
        [native.tabId, watched.tabId, controlled.tabId, human.tabId].toSorted(),
      );
      expect(
        (yield* manager.list({ threadId: otherScope.thread.threadId })).sessions.map(
          (tab) => tab.tabId,
        ),
      ).toEqual([other.tabId]);
      const reopened = yield* open();
      expect(reopened.tabId).not.toBe(tabId);
      expect(
        yield* broker.invoke({
          scope,
          tabId: reopened.tabId!,
          operation: "evaluate",
          input: { expression: "1" },
        }),
      ).toMatchObject({ value: "evaluated" });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live(
  "settlement also disposes agent tabs that were still opening, then allows a fresh open",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { broker, tabId } = yield* ready;
        const manager = yield* Manager.PreviewManager;
        const events = yield* manager.subscribeEvents;
        contextGate = Promise.withResolvers<void>();
        const entered = Promise.withResolvers<void>();
        contextStarted = () => entered.resolve();
        const open = broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { reuseExistingTab: false, show: false },
        });
        const opening = yield* open.pipe(Effect.exit, Effect.forkScoped);
        let event = yield* PubSub.take(events);
        while (event.type !== "opened") event = yield* PubSub.take(events);
        const pendingId = event.tabId;
        yield* Effect.promise(() => entered.promise);
        yield* settleThread(testThread.threadId);
        event = yield* PubSub.take(events);
        while (event.type !== "closed" || event.tabId !== tabId) event = yield* PubSub.take(events);
        contextGate.resolve();
        contextGate = null;
        expect((yield* Fiber.join(opening))._tag).toBe("Failure");
        event = yield* PubSub.take(events);
        while (event.type !== "closed" || event.tabId !== pendingId)
          event = yield* PubSub.take(events);
        expect(contexts[1]!.page.close).toHaveBeenCalled();
        expect((yield* manager.list({ threadId: testThread.threadId })).sessions).toEqual([]);
        expect((yield* open).available).toBe(true);
      }),
    ).pipe(Effect.provide(layer)),
);

it.live("an agent's tab stays human-controlled across viewer disconnects and passive reads", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const viewerScope = yield* Scope.make();
      const viewer = yield* browser
        .attachViewer(viewerInput(tabId, true))
        .pipe(Effect.provideService(Scope.Scope, viewerScope));
      yield* viewer.input({ type: "takeControl" });
      const status = () =>
        broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "status",
          input: {},
        });
      expect((yield* status()).control?.owner).toBe("human");
      yield* Scope.close(viewerScope, Exit.void);
      expect((yield* status()).control?.owner).toBe("human");
      const generation = (yield* status()).control?.generation;
      yield* broker.invoke({ scope, tabId, operation: "snapshot", input: {} });
      const refused = yield* broker
        .invoke<void>({
          scope,
          tabId,
          operation: "navigate",
          input: { url: "https://example.com" },
        })
        .pipe(Effect.flip);
      expect(refused).toMatchObject({ reason: "humanControl" });
      expect((yield* status()).control).toMatchObject({ owner: "human", generation });
      // Reopening the panel shows the human claim the agent is waiting on, so it can be released.
      const reconnected = yield* browser.attachViewer(viewerInput(tabId, true));
      expect((yield* status()).control).toMatchObject({ owner: "human", generation });
      expect(yield* Queue.clear(reconnected.output)).toContainEqual(
        expect.objectContaining({ _tag: "control", controller: "you", canOperate: true }),
      );
      yield* reconnected.input({ type: "text", text: "human input" });
      yield* reconnected.input({ type: "releaseControl" });
      expect((yield* status()).control?.owner).toBe("agent");
      yield* broker.invoke({
        scope,
        tabId,
        operation: "navigate",
        input: { url: "https://example.com" },
      });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a human claim moves to the human's other open panel when its panel closes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const status = () =>
        broker.invoke<PreviewAutomationStatus>({ scope, tabId, operation: "status", input: {} });
      // A thread switch can open the next panel before the previous one detaches.
      const watcher = yield* browser.attachViewer(viewerInput(tabId, false));
      const firstScope = yield* Scope.make();
      const first = yield* browser
        .attachViewer(viewerInput(tabId, true))
        .pipe(Effect.provideService(Scope.Scope, firstScope));
      yield* first.input({ type: "takeControl" });
      const second = yield* browser.attachViewer(viewerInput(tabId, true));
      expect(
        (yield* Queue.takeAll(second.output)).findLast((item) => item._tag === "control"),
      ).toMatchObject({ controller: "another-viewer" });
      yield* Queue.clear(watcher.output);
      yield* Scope.close(firstScope, Exit.void);
      expect((yield* status()).control?.owner).toBe("human");
      expect(
        (yield* Queue.takeAll(second.output)).findLast((item) => item._tag === "control"),
      ).toMatchObject({ controller: "you" });
      // A read-only viewer never holds the claim; it only sees another viewer drive.
      expect(
        (yield* Queue.takeAll(watcher.output)).findLast((item) => item._tag === "control"),
      ).toMatchObject({ controller: "another-viewer", canOperate: false });
      yield* second.input({ type: "releaseControl" });
      expect((yield* status()).control?.owner).toBe("agent");
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("an agent can snapshot its own tab while a human drives without changing control", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      const before = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      yield* broker.invoke({ scope, tabId, operation: "snapshot", input: {} });
      const after = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(after.control).toEqual(before.control);
      expect(after.control?.owner).toBe("human");
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("a session's own tab stays its default while the thread's other tabs are listed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const other = yield* broker.invoke<PreviewAutomationStatus>({
        scope: asSession("agent-b"),
        operation: "open",
        input: { reuseExistingTab: false, show: false },
      });
      const foreign = yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
        automationOwner: "other-agent-owner",
      });
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "status",
        input: {},
      });
      expect(status.tabId).toBe(tabId);
      expect(status.tabs).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ tabId, owner: "agent", ownedByCaller: true }),
          expect.objectContaining({ tabId: other.tabId, owner: "agent", ownedByCaller: true }),
          expect.objectContaining({ tabId: foreign.tabId, owner: "agent", ownedByCaller: false }),
        ]),
      );
    }),
  ).pipe(Effect.provide(layer)),
);

it.live(
  "session research reuses the selected controller and cannot read another profile or a human-controlled tab",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const browser = yield* ServerBrowser.ServerBrowser;
        const broker = yield* Broker.PreviewAutomationBroker;
        yield* Effect.yieldNow;
        const opened = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { reuseExistingTab: false, show: false, profileId: "default" },
        });
        const tabId = PreviewTabId.make(opened.tabId!);
        const page = contexts[0]!.page;
        page.goto.mockClear();
        const read = (profileId = "default") =>
          broker.invoke<object>({
            scope,
            tabId,
            operation: "readPage",
            input: { profileId, url: "https://account.example/reading" },
          });
        yield* read("incognito").pipe(Effect.flip);
        expect(page.goto).not.toHaveBeenCalled();
        expect(yield* read()).toMatchObject({
          profileId: "default",
          tabId,
          finalUrl: "https://account.example/reading",
          html: expect.stringContaining("Private reading fixture"),
        });
        expect(contextRequests).toEqual([{ profileId: "default", isolated: false }]);
        expect(page.goto).toHaveBeenCalledTimes(1);
        const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
        yield* viewer.input({ type: "takeControl" });
        expect(yield* read().pipe(Effect.flip)).toMatchObject({ reason: "humanControl" });
        expect(page.goto).toHaveBeenCalledTimes(1);
      }),
    ).pipe(Effect.provide(layer)),
);

it.live("session research discards HTML when a human takes control during extraction", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const browser = yield* ServerBrowser.ServerBrowser;
      const broker = yield* Broker.PreviewAutomationBroker;
      yield* Effect.yieldNow;
      const opened = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "open",
        input: { reuseExistingTab: false, show: false, profileId: "default" },
      });
      const tabId = PreviewTabId.make(opened.tabId!);
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      contexts[0]!.page.content.mockImplementationOnce(async () => {
        entered.resolve();
        await release.promise;
        return "private content after takeover";
      });
      yield* Effect.addFinalizer(() => Effect.sync(() => release.resolve()));
      const reading = yield* broker
        .invoke({
          scope,
          tabId,
          operation: "readPage",
          input: {
            profileId: "default",
            url: "https://account.example/reading",
          },
        })
        .pipe(Effect.exit, Effect.forkScoped);
      yield* Effect.promise(() => entered.promise);
      const taking = yield* viewer.input({ type: "takeControl" }).pipe(Effect.forkScoped);
      let control = yield* Queue.take(viewer.output);
      while (control._tag !== "control" || control.controller !== "you")
        control = yield* Queue.take(viewer.output);
      release.resolve();
      const exit = yield* Fiber.join(reading);
      expect(exit._tag).toBe("Failure");
      yield* Fiber.join(taking);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect.each(["desktop", "context", "cdp"] as const)(
  "authorization refusal after acquiring $0 cleans up unpublished tab resources",
  (stage) =>
    Effect.scoped(
      Effect.gen(function* () {
        const browser = yield* ServerBrowser.ServerBrowser;
        const manager = yield* Manager.PreviewManager;
        const refused = Promise.withResolvers<void>();
        desktopRendersNext = stage === "desktop";
        const snapshot = yield* manager.open({
          threadId: scope.thread.threadId,
          runtime: "server",
          ...(stage === "desktop" ? {} : { profileId: "incognito" }),
          authorize: async () => {
            const acquired =
              stage === "desktop"
                ? desktopConnections.length > 0
                : stage === "context"
                  ? contexts.length > 0
                  : (contexts.at(-1)?.sessions.length ?? 0) > 0;
            if (acquired) {
              refused.resolve();
              throw new Error("setup grant revoked");
            }
          },
        });
        yield* Effect.promise(() => refused.promise);
        expect(
          yield* browser.attachViewer(viewerInput(snapshot.tabId, false)).pipe(Effect.result),
        ).toMatchObject({
          _tag: "Failure",
          failure: { _tag: "ServerBrowserLaunchError" },
        });
        if (stage === "desktop") {
          expect(desktopConnections[0]!.browser.close).toHaveBeenCalledOnce();
          expect(releasedDesktopTabs).toContain(snapshot.tabId);
        } else {
          const context = contexts.at(-1)!;
          expect(context.close).toHaveBeenCalledOnce();
          expect(context.page.isClosed()).toBe(true);
          if (stage === "cdp") expect(context.sessions[0]!.detach).toHaveBeenCalledOnce();
        }
      }),
    ).pipe(Effect.provide(layer)),
);

const certificateError = {
  url: "https://device.local/",
  code: -202,
  description: "ERR_CERT_AUTHORITY_INVALID",
};

it.live("preview_open rejects a server page whose navigation failed, without leaking the URL", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const failure = {
        ...certificateError,
        url: "https://user:secret@device.local/?token=private#fragment",
      };
      initialNavigation = async () => {
        const page = contexts.at(-1)!.page;
        const request = {
          url: () => failure.url,
          method: () => "GET",
          isNavigationRequest: () => true,
          frame: () => page,
          failure: () => ({ errorText: "net::ERR_CERT_AUTHORITY_INVALID" }),
        };
        page.emit("request", request);
        page.emit("requestfailed", request);
        page.url = () => "chrome-error://chromewebdata/";
      };
      const error = yield* broker
        .invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { url: failure.url, reuseExistingTab: false, open: false },
        })
        .pipe(Effect.flip);
      expect(error).toMatchObject({
        _tag: "PreviewAutomationExecutionError",
        reason: `Navigation to ${certificateError.url} failed: ${certificateError.description}`,
      });
      expect(JSON.stringify(error)).not.toMatch(/secret|private|fragment/);
      const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
      expect(sessions.map((session) => session.tabId)).toEqual([tabId]);
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("opens mirrored profiles after a server restart with no desktop connected", () =>
  Effect.gen(function* () {
    yield* Effect.scoped(
      Effect.gen(function* () {
        const browser = yield* ServerBrowser.ServerBrowser;
        for (const profile of [
          { id: "default", name: "Chrome account", kind: "persistent" },
          { id: "chrome-work", name: "Work", kind: "persistent" },
        ] as const) {
          yield* browser.mirrorCookies({
            environmentId: scope.environmentId,
            sequence: 0,
            profile,
            mutations: [],
          });
        }
        expect(contextRequests).toEqual([]);
      }).pipe(Effect.provide(ServerBrowser.layer)),
    );
    yield* Effect.scoped(
      Effect.gen(function* () {
        yield* ServerBrowser.ServerBrowser;
        const broker = yield* Broker.PreviewAutomationBroker;
        yield* Effect.yieldNow;
        const work = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { profileId: "Work", reuseExistingTab: false, show: false },
        });
        const defaultProfile = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { reuseExistingTab: false, show: false },
        });
        expect(work.profiles).toContainEqual({ id: "chrome-work", name: "Work" });
        expect(defaultProfile.defaultProfileId).toBe("default");
        expect(contextRequests).toEqual([
          { profileId: "chrome-work", isolated: false },
          { profileId: "default", isolated: false },
        ]);
      }).pipe(Effect.provide(Layer.fresh(ServerBrowser.layer))),
    );
  }).pipe(Effect.scoped, Effect.provide(dependencies)),
);

const SENTINEL = "sentinel-Pass+&=#?% 42";
const expectNoSentinel = (value: unknown) => {
  const text = JSON.stringify(value);
  for (const form of [
    SENTINEL,
    encodeURIComponent(SENTINEL),
    JSON.stringify(SENTINEL).slice(1, -1),
  ])
    expect(text).not.toContain(form);
};

/** A fake login input that takes the vault value, and a locator that clicks and waits. */
const fakeLoginInput = (page: ReturnType<typeof makeContext>["page"]) => {
  let value = "";
  const frame = { url: () => "https://login.example.test/", isDetached: () => false };
  const handle = {
    evaluate: async () => ({ tag: "input", type: "password" }),
    isEditable: async () => true,
    ownerFrame: async () => frame,
    fill: async (next: string) => {
      value = next;
    },
    inputValue: async () => value,
    dispose: async () => {},
  };
  const locator = {
    elementHandle: async () => handle,
    scrollIntoViewIfNeeded: async () => {},
    boundingBox: async () => ({ x: 0, y: 0, width: 10, height: 10 }),
    click: vi.fn(async () => {}),
    count: async () => 1,
  };
  page.locator.mockImplementation(() => locator as never);
  Object.assign(page, { keyboard: { press: vi.fn(async () => {}) } });
  return { value: () => value, locator };
};

const openPopup = (opener: ReturnType<typeof makeContext>["page"], openerTabId: string) =>
  Effect.gen(function* () {
    const manager = yield* Manager.PreviewManager;
    const events = yield* manager.subscribeEvents;
    const popup = makeContext();
    popup.page.context = opener.context;
    opener.emit("popup", popup.page);
    let event = yield* PubSub.take(events);
    while (event.type !== "opened" || event.tabId === openerTabId)
      event = yield* PubSub.take(events);
    const tabId = PreviewTabId.make(event.tabId);
    // Looking the tab up waits until it exists and listens for its own popups.
    const broker = yield* Broker.PreviewAutomationBroker;
    yield* broker
      .invoke({ scope, tabId, operation: "evaluate", input: { expression: "1" } })
      .pipe(Effect.ignore);
    return { popup, tabId };
  });

const fillPassword = (broker: Broker.PreviewAutomationBroker["Service"], tabId: PreviewTabId) =>
  broker.invoke({
    scope,
    tabId,
    operation: "fillCredential",
    input: { item: "Example", field: "password", locator: "#pw" },
  });

it.effect("a fill leaves its tab and related tabs readable and returns no value", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      vaultValue = SENTINEL;
      const input = fakeLoginInput(contexts[0]!.page);
      const popup = yield* openPopup(contexts[0]!.page, tabId);
      const filled = yield* fillPassword(broker, tabId);
      expect(filled).toEqual({
        filled: true,
        item: "Example",
        field: "password",
        site: "example.test",
        tabId,
      });
      expectNoSentinel(filled);
      expect(input.value()).toBe(SENTINEL);
      for (const target of [tabId, popup.tabId]) {
        const status = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId: target,
          operation: "status",
          input: {},
        });
        expect(status.tabId).toBe(target);
        const snapshot = yield* broker.invoke<PreviewAutomationSnapshot>({
          scope,
          tabId: target,
          operation: "snapshot",
          input: {},
        });
        expect(snapshot.screenshot.data).toBe(PNG_HEADER);
        expect(
          yield* broker.invoke({
            scope,
            tabId: target,
            operation: "evaluate",
            input: { expression: "1" },
          }),
        ).toMatchObject({ value: "evaluated" });
      }
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("a tab whose renderer crashes stays open instead of vanishing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const url = `https://example.com/app?${"a".repeat(3000)}`;
      contexts[0]!.page.commit(url);
      yield* Effect.promise(() => contexts[0]!.page.emitAsync("crash"));
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(status.tabId).toBe(tabId);
      expect(status.url).toBe(url.slice(0, 2048));
      expect(status.tabs?.find((entry) => entry.tabId === tabId)?.url).toBe(url.slice(0, 2048));
      expect(status.loadError).toEqual({
        url: url.slice(0, 2048),
        code: -2,
        description: "Page crashed",
      });
      // The crashed page cannot load anything again, so Reload goes to the page that replaced it.
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      yield* viewer.input({ type: "reload" });
      expect(contexts[1]!.page.goto).toHaveBeenCalledWith(url, expect.anything());
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("only an explicit local open transfers an agent tab and human control wins", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const sibling = asAgent("sibling");
      const unrelated = asAgent("unrelated");
      const remote = { ...unrelated, environmentId: EnvironmentId.make("other-environment") };
      const discover = (caller: typeof scope) =>
        broker.invoke<PreviewAutomationStatus>({ scope: caller, operation: "status", input: {} });
      const take = (caller: typeof scope, open = false) =>
        broker.invoke<PreviewAutomationStatus>({
          scope: caller,
          operation: "open",
          tabId,
          input: { open },
        });
      const act = (caller: typeof scope) =>
        broker
          .invoke<void>({ scope: caller, tabId, operation: "click", input: { locator: "#go" } })
          .pipe(Effect.flip);
      for (const caller of [sibling, unrelated]) {
        expect((yield* discover(caller)).otherThreadTabs).toEqual([
          { threadId: testThread.threadId, threadTitle: "Checkout [URL]", tabId },
        ]);
        expect(yield* act(caller)).toMatchObject({ _tag: "PreviewAutomationTabNotFoundError" });
      }
      const linked = asAgent("linked");
      expect((yield* discover(linked)).otherThreadTabs).toBeUndefined();
      expect(yield* take(linked).pipe(Effect.flip)).toMatchObject({
        _tag: "PreviewAutomationTabNotFoundError",
      });
      expect(yield* take(remote).pipe(Effect.flip)).toMatchObject({
        _tag: "PreviewAutomationNoAvailableHostError",
      });
      expect(yield* discover(remote).pipe(Effect.flip)).toMatchObject({
        _tag: "PreviewAutomationNoAvailableHostError",
      });
      const viewerScope = yield* Scope.make();
      const original = yield* browser
        .attachViewer(viewerInput(tabId, true))
        .pipe(Effect.provideService(Scope.Scope, viewerScope));
      yield* original.input({ type: "takeControl" });
      expect(yield* take(sibling).pipe(Effect.flip)).toMatchObject({ reason: "humanControl" });
      yield* Scope.close(viewerScope, Exit.void);
      expect(yield* take(sibling, true).pipe(Effect.flip)).toMatchObject({
        reason: "humanControl",
      });
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "releaseControl" });
      expect((yield* take(sibling)).tabId).toBe(tabId);
      expect((yield* act(scope)).message).toContain("taken over by thread Sibling");
      expect((yield* take(unrelated)).tabId).toBe(tabId);
      expect((yield* act(sibling)).message).toContain("taken over by thread Other work");
      expect((yield* act(scope)).message).toContain("taken over by thread Other work");
      contexts[0]!.sessions[0]!.emit("Fetch.authRequired", basicChallenge);
      const pending = yield* discover(unrelated);
      expect(pending.dialog?.type).toBe("auth");
      const shown = yield* take(scope, true);
      expect(shown.dialog).toEqual(pending.dialog);
      expect(shown.tabId).toBe(tabId);
      expect(contexts).toHaveLength(1);
      expect((yield* manager.list({ threadId: unrelated.thread.threadId })).sessions).toEqual([]);
      expect((yield* manager.list({ threadId: testThread.threadId })).sessions).toMatchObject([
        { tabId, reveal: true, revealRequest: { force: true } },
      ]);
      yield* broker.invoke({ scope, tabId, operation: "close", input: {} });
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("a transferred popup outlives its isolated opener and releases the context last", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const context = contexts[0]!;
      const popup = yield* openPopup(context.page, tabId);
      const parent = asAgent("parent");
      yield* broker.invoke({
        scope: parent,
        tabId: popup.tabId,
        operation: "open",
        input: { open: false },
      });
      yield* broker.invoke({ scope, tabId, operation: "close", input: {} });
      expect(context.close).not.toHaveBeenCalled();
      yield* broker.invoke({ scope: parent, tabId: popup.tabId, operation: "close", input: {} });
      yield* Effect.promise(() => context.closing.promise);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("PreviewManager tracks active event subscribers across subscribeEvents scopes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const manager = yield* Manager.PreviewManager;
      expect(yield* manager.hasEventSubscribers!).toBe(false);
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* manager.subscribeEvents;
          expect(yield* manager.hasEventSubscribers!).toBe(true);
        }),
      );
      expect(yield* manager.hasEventSubscribers!).toBe(false);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect(
  "resumable local delegated child keeps preview tabs across auto-settle while parent is active",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const manager = yield* Manager.PreviewManager;
        yield* ServerBrowser.ServerBrowser;
        yield* Effect.yieldNow;
        const parentId = ThreadId.make("delegate-local-parent");
        const childId = ThreadId.make("delegate-local-child");
        const sentinelId = ThreadId.make("delegate-local-sentinel");
        setThreadShell(parentId, { title: "Parent task" });
        setThreadShell(childId, {
          title: "Child browser task",
          creationSource: "mcp",
          lineage: {
            parentThreadId: parentId,
            rootThreadId: parentId,
            relationshipToParent: "subagent",
          },
        });
        setThreadShell(sentinelId, { title: "Sentinel" });
        const scopeFor = (threadId: ThreadId) => ({
          ...scope,
          thread: { ...testThread, threadId, providerSessionId: `session-${threadId}` },
        });
        const parentScope = scopeFor(parentId);
        const childScope = scopeFor(childId);
        const sentinelScope = scopeFor(sentinelId);
        const openTab = (targetScope: typeof scope) =>
          broker.invoke<PreviewAutomationStatus>({
            scope: targetScope,
            operation: "open",
            input: { reuseExistingTab: false, show: false },
          });
        const tab1 = yield* openTab(childScope);
        const tab2 = yield* openTab(childScope);
        const sentinelTab = yield* openTab(sentinelScope);
        const events = yield* manager.subscribeEvents;
        yield* settleThread(childId);
        // Settling an unrelated top-level thread proves the stream processed childId's settlement first.
        yield* settleThread(sentinelId);
        let event = yield* PubSub.take(events);
        while (event.type !== "closed" || event.tabId !== sentinelTab.tabId)
          event = yield* PubSub.take(events);
        expect(
          (yield* manager.list({ threadId: childId })).sessions.map((s) => s.tabId).toSorted(),
        ).toEqual([tab1.tabId!, tab2.tabId!].toSorted());

        // Resumed child run (thread.unsettled) keeps using tab1.
        yield* unsettleThread(childId);
        expect(
          yield* broker.invoke({
            scope: childScope,
            tabId: PreviewTabId.make(tab1.tabId!),
            operation: "evaluate",
            input: { expression: "1" },
          }),
        ).toMatchObject({ value: "evaluated" });

        // Settle child again, then parent takes over tab2 via preview_open({ tabId }).
        yield* settleThread(childId);
        const taken = yield* broker.invoke<PreviewAutomationStatus>({
          scope: parentScope,
          tabId: PreviewTabId.make(tab2.tabId!),
          operation: "open",
          input: { open: false },
        });
        expect(taken.tabId).toBe(tab2.tabId);
        expect((yield* manager.list({ threadId: parentId })).sessions.map((s) => s.tabId)).toEqual([
          tab2.tabId,
        ]);
        expect((yield* manager.list({ threadId: childId })).sessions.map((s) => s.tabId)).toEqual([
          tab1.tabId,
        ]);
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("remote-linked delegate keeps preview tabs alive across auto-settle", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const broker = yield* Broker.PreviewAutomationBroker;
      const manager = yield* Manager.PreviewManager;
      yield* ServerBrowser.ServerBrowser;
      yield* Effect.yieldNow;
      const remoteChildId = ThreadId.make("delegate-remote-child");
      const sentinelId = ThreadId.make("delegate-remote-sentinel");
      setThreadShell(remoteChildId, {
        title: "Remote child",
        creationSource: "mcp",
        lineage: {
          parentThreadId: null,
          rootThreadId: remoteChildId,
          relationshipToParent: null,
        },
        delegatedFrom: {
          environmentId: EnvironmentId.make("remote-parent-env"),
          threadId: ThreadId.make("remote-parent-thread"),
          title: "Remote parent",
        },
      });
      setThreadShell(sentinelId, { title: "Sentinel" });
      const remoteScope = {
        ...scope,
        thread: { ...testThread, threadId: remoteChildId, providerSessionId: "remote-child" },
      };
      const sentinelScope = {
        ...scope,
        thread: { ...testThread, threadId: sentinelId, providerSessionId: "remote-sentinel" },
      };
      const remoteTab = yield* broker.invoke<PreviewAutomationStatus>({
        scope: remoteScope,
        operation: "open",
        input: { reuseExistingTab: false, show: false },
      });
      const sentinelTab = yield* broker.invoke<PreviewAutomationStatus>({
        scope: sentinelScope,
        operation: "open",
        input: { reuseExistingTab: false, show: false },
      });
      const events = yield* manager.subscribeEvents;
      yield* settleThread(remoteChildId);
      yield* settleThread(sentinelId);
      let event = yield* PubSub.take(events);
      while (event.type !== "closed" || event.tabId !== sentinelTab.tabId)
        event = yield* PubSub.take(events);
      expect(
        (yield* manager.list({ threadId: remoteChildId })).sessions.map((s) => s.tabId),
      ).toEqual([remoteTab.tabId]);
      yield* unsettleThread(remoteChildId);
      expect(
        yield* broker.invoke({
          scope: remoteScope,
          tabId: PreviewTabId.make(remoteTab.tabId!),
          operation: "evaluate",
          input: { expression: "1" },
        }),
      ).toMatchObject({ value: "evaluated" });
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect(
  "settling parent cascades to settled descendants while sparing running children until they settle",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const manager = yield* Manager.PreviewManager;
        yield* ServerBrowser.ServerBrowser;
        yield* Effect.yieldNow;
        const parentId = ThreadId.make("cascade-parent");
        const settledChildId = ThreadId.make("cascade-settled-child");
        const runningChildId = ThreadId.make("cascade-running-child");
        setThreadShell(parentId, { title: "Parent" });
        setThreadShell(settledChildId, {
          title: "Settled child",
          creationSource: "mcp",
          lineage: {
            parentThreadId: parentId,
            rootThreadId: parentId,
            relationshipToParent: "subagent",
          },
        });
        setThreadShell(runningChildId, {
          title: "Running child",
          creationSource: "mcp",
          lineage: {
            parentThreadId: parentId,
            rootThreadId: parentId,
            relationshipToParent: "subagent",
          },
        });
        const openFor = (threadId: ThreadId) =>
          broker.invoke<PreviewAutomationStatus>({
            scope: {
              ...scope,
              thread: { ...testThread, threadId, providerSessionId: `session-${threadId}` },
            },
            operation: "open",
            input: { reuseExistingTab: false, show: false },
          });
        const settledChildTab = yield* openFor(settledChildId);
        const runningChildTab = yield* openFor(runningChildId);
        const events = yield* manager.subscribeEvents;

        // First child settles while parent is active -> stays open.
        yield* settleThread(settledChildId);
        // Parent settles -> cascades to settledChildTab, spares runningChildTab.
        yield* settleThread(parentId);
        let event = yield* PubSub.take(events);
        while (event.type !== "closed" || event.tabId !== settledChildTab.tabId)
          event = yield* PubSub.take(events);
        yield* Effect.yieldNow;
        expect((yield* manager.list({ threadId: settledChildId })).sessions).toEqual([]);
        expect(
          (yield* manager.list({ threadId: runningChildId })).sessions.map((s) => s.tabId),
        ).toEqual([runningChildTab.tabId]);

        // Running child now settles -> parent is already settled, so its tab closes immediately.
        yield* settleThread(runningChildId);
        event = yield* PubSub.take(events);
        while (event.type !== "closed" || event.tabId !== runningChildTab.tabId)
          event = yield* PubSub.take(events);
        yield* Effect.yieldNow;
        expect((yield* manager.list({ threadId: runningChildId })).sessions).toEqual([]);
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect(
  "provider-native subagent closes reclaimable tabs on settlement even when parent is active",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const browser = yield* ServerBrowser.ServerBrowser;
        const broker = yield* Broker.PreviewAutomationBroker;
        const manager = yield* Manager.PreviewManager;
        yield* Effect.yieldNow;
        const parentId = ThreadId.make("provider-subagent-parent");
        const childId = ThreadId.make("provider-subagent-child");
        setThreadShell(parentId, { title: "Active parent" });
        setThreadShell(childId, {
          title: "Provider subagent",
          creationSource: "provider",
          lineage: {
            parentThreadId: parentId,
            rootThreadId: parentId,
            relationshipToParent: "subagent",
          },
        });
        const childScope = {
          ...scope,
          thread: { ...testThread, threadId: childId, providerSessionId: "provider-child" },
        };
        const reclaimable = yield* broker.invoke<PreviewAutomationStatus>({
          scope: childScope,
          operation: "open",
          input: { reuseExistingTab: false, show: false },
        });
        const watched = yield* broker.invoke<PreviewAutomationStatus>({
          scope: childScope,
          operation: "open",
          input: { reuseExistingTab: false, show: false },
        });
        yield* browser.attachViewer({
          threadId: childId,
          tabId: watched.tabId!,
          canOperate: false,
          maxWidth: 1280,
          maxHeight: 800,
          quality: 70,
        });
        const events = yield* manager.subscribeEvents;
        yield* settleThread(childId);
        let event = yield* PubSub.take(events);
        while (event.type !== "closed" || event.tabId !== reclaimable.tabId)
          event = yield* PubSub.take(events);
        yield* Effect.yieldNow;
        expect((yield* manager.list({ threadId: childId })).sessions.map((s) => s.tabId)).toEqual([
          watched.tabId,
        ]);
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect(
  "full server evicts idle tabs before settled delegate tabs and spares active or working tabs",
  () => {
    const now = vi.spyOn(Date, "now");
    return Effect.scoped(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const manager = yield* Manager.PreviewManager;
        yield* ServerBrowser.ServerBrowser;
        yield* Effect.yieldNow;
        const parentId = ThreadId.make("lru-parent");
        setThreadShell(parentId, { title: "LRU parent" });
        const delegateIds = Array.from({ length: 4 }, (_, index) => {
          const id = ThreadId.make(`lru-delegate-${index}`);
          setThreadShell(id, {
            title: `LRU delegate ${index}`,
            creationSource: "mcp",
            lineage: {
              parentThreadId: parentId,
              rootThreadId: parentId,
              relationshipToParent: "subagent",
            },
          });
          return id;
        });
        const openFor = (threadId: ThreadId, agentName: string) =>
          broker.invoke<PreviewAutomationStatus>({
            scope: {
              ...scope,
              thread: { ...testThread, threadId, providerSessionId: agentName },
            },
            operation: "open",
            input: { reuseExistingTab: false, show: false },
          });
        const opened: Array<string> = [];
        const releases = yield* Queue.unbounded<string>();
        const minute = 60 * 1000;
        const idleThreadId = ThreadId.make("lru-idle-thread");
        setThreadShell(idleThreadId, { title: "Idle thread" });
        // Tab 0 is >= 30m idle (Tier 1); delegates 1 and 2 settle (Tier 2); delegates 0 and 3 stay active.
        for (let index = 0; index < 32; index++) {
          const group = Math.floor(index / 8);
          const threadId = index === 0 ? idleThreadId : delegateIds[group]!;
          const agentName = index === 0 ? "lru-idle-agent" : `lru-agent-${group}`;
          const timestamp =
            index === 0 ? 0 : group === 1 ? 20 * minute : group === 2 ? 25 * minute : 28 * minute;
          now.mockReturnValue(timestamp);
          const { tabId } = yield* openFor(threadId, agentName);
          opened.push(tabId!);
          contexts.at(-1)!.page.on("close", () => Queue.offerUnsafe(releases, tabId!));
        }

        // Settle delegates 1 and 2 while parent stays active (their tabs stay open with delegateSettledAt).
        now.mockReturnValue(29 * minute);
        yield* settleThread(delegateIds[1]!);
        yield* settleThread(delegateIds[2]!);
        // Settle an unrelated sentinel to guarantee both delegate settlements have been processed.
        const sentinelId = ThreadId.make("lru-sentinel");
        setThreadShell(sentinelId, { title: "Sentinel" });
        const events = yield* manager.subscribeEvents;
        yield* settleThread(sentinelId);
        // Advance to 31m: only tab 0 is >= 30m idle (Tier 1); delegates 1 and 2 are Tier 2.
        now.mockReturnValue(31 * minute);

        // 1st open evicts Tier 1 (>= 30m idle): opened[0].
        expect((yield* openFor(ThreadId.make("lru-new-1"), "lru-new-1")).tabId).toBeDefined();
        expect(yield* Queue.take(releases), "evicts >= 30m idle tab first").toBe(opened[0]);

        // 2nd open evicts Tier 2 (oldest usedAt among delegateSettledAt tabs): opened[8].
        expect((yield* openFor(ThreadId.make("lru-new-2"), "lru-new-2")).tabId).toBeDefined();
        expect(yield* Queue.take(releases), "evicts oldest settled delegate tab next").toBe(
          opened[8],
        );

        // Unsettle delegates 1 and 2 -> clears delegateSettledAt, so no tabs remain evictable.
        yield* unsettleThread(delegateIds[1]!);
        yield* unsettleThread(delegateIds[2]!);
        yield* Effect.yieldNow;
        // Confirm an in-flight working tab on a top-level thread is spared by settlement.
        const busyId = ThreadId.make("lru-busy");
        setThreadShell(busyId, { title: "Busy" });
        const busyScope = {
          ...scope,
          thread: { ...testThread, threadId: busyId, providerSessionId: "lru-busy" },
        };
        // Server is full (32 tabs) with no evictable tabs -> fails with tabLimit.
        expect(yield* openFor(busyId, "lru-busy").pipe(Effect.flip)).toMatchObject({
          reason: "tabLimit",
        });
        // Close one active tab so busyId can open a tab and test working > 0 protection.
        yield* broker.invoke({
          scope: {
            ...scope,
            thread: { ...testThread, threadId: delegateIds[3]!, providerSessionId: "lru-agent-3" },
          },
          tabId: PreviewTabId.make(opened[31]!),
          operation: "close",
          input: {},
        });
        const busyTab = yield* openFor(busyId, "lru-busy");
        const workGate = Promise.withResolvers<void>();
        const workStarted = Promise.withResolvers<void>();
        const busyPage = contexts.at(-1)!.page;
        busyPage.goto.mockImplementationOnce(async () => {
          workStarted.resolve();
          await workGate.promise;
        });
        const navFiber = yield* broker
          .invoke({
            scope: busyScope,
            tabId: PreviewTabId.make(busyTab.tabId!),
            operation: "navigate",
            input: { url: "https://example.test/busy" },
          })
          .pipe(Effect.forkScoped);
        yield* Effect.promise(() => workStarted.promise);
        // Settle busyId while working > 0 -> must spare busyTab!
        yield* settleThread(busyId);
        // Close a sentinel tab via settlement to drain the event stream.
        yield* broker.invoke({
          scope: {
            ...scope,
            thread: { ...testThread, threadId: delegateIds[3]!, providerSessionId: "lru-agent-3" },
          },
          tabId: PreviewTabId.make(opened[30]!),
          operation: "close",
          input: {},
        });
        const sentinelTab = yield* openFor(sentinelId, "lru-sentinel");
        yield* settleThread(sentinelId);
        let event = yield* PubSub.take(events);
        while (event.type !== "closed" || event.tabId !== sentinelTab.tabId)
          event = yield* PubSub.take(events);
        expect((yield* manager.list({ threadId: busyId })).sessions.map((s) => s.tabId)).toEqual([
          busyTab.tabId,
        ]);
        workGate.resolve();
        yield* Fiber.join(navFiber);
      }),
    ).pipe(Effect.provide(layer), Effect.ensuring(Effect.sync(() => now.mockRestore())));
  },
);
