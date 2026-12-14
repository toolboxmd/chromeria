import * as NodeEvents from "node:events";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- A raw socket stalls a response body mid-read, which routed fixtures cannot.
import * as NodeHttp from "node:http";
import * as NodeVM from "node:vm";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Playwright download mocks perform real file operations outside the Effect runtime.
import * as NodeFSP from "node:fs/promises";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { it } from "@effect/vitest";
import {
  EnvironmentId,
  PreviewCredentialError,
  PreviewTabId,
  ProviderInstanceId,
  ThreadId,
  type PreviewAutomationLoadError,
  type PreviewAutomationResizeResult,
  type PreviewAutomationSnapshot,
  type PreviewAutomationStatus,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { chromium, type BrowserContext, type Page } from "playwright-core";
import { beforeEach, expect, vi } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as Broker from "../mcp/PreviewAutomationBroker.ts";
import * as PeerAuthority from "../peer/PeerAuthority.ts";
import * as CredentialVault from "./CredentialVault.ts";
import * as DesktopChannel from "./DesktopBrowserChannel.ts";
import * as Manager from "./Manager.ts";
import * as PreviewAgentActivity from "./PreviewAgentActivity.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import { SiteHolds } from "./SiteHold.ts";
import * as ServerBrowser from "./ServerBrowser.ts";
import * as ServerBrowserPage from "./ServerBrowserPage.ts";
import { previewViewportSize } from "./ServerBrowserContexts.ts";
import { settlementLayer, settleThread } from "./BrowserSettlement.testkit.ts";
import * as PreviewBrowser from "./PreviewBrowser.ts";
import { SessionControl } from "./SessionControl.ts";

vi.mock("./ServerBrowserContexts.ts", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./ServerBrowserContexts.ts")>()),
  presentAsChrome: async () => {},
  ServerBrowserContexts: class {
    private readonly onClose: ((context: BrowserContext) => void) | undefined;
    constructor(options: { onContextClose?: (context: BrowserContext) => void }) {
      this.onClose = options.onContextClose;
    }
    async contextFor(profileId: string, isolationKey?: string) {
      if (realContextOverride) return realContextOverride;
      contextRequests.push({ profileId, isolated: isolationKey !== undefined });
      if (contextFailure) throw contextFailure;
      contextStarted?.();
      await contextGate?.promise;
      const context = makeContext(this.onClose);
      const setupFailure = pageSetupFailure;
      if (setupFailure) {
        context.newCDPSession = async () => {
          throw setupFailure;
        };
      }
      contexts.push(context);
      return context as unknown as BrowserContext;
    }
    async scratchPage() {
      return encoderPageOverride ?? (makeEncoderPage() as unknown as Page);
    }
    async connectDesktopPage(endpoint: string) {
      const context = makeContext(undefined, desktopPageUrl);
      const browser = { close: vi.fn(async () => {}) };
      desktopConnections.push({ endpoint, context, browser });
      desktopConnectionStarted?.resolve();
      await desktopConnectionGate?.promise;
      return { browser, page: context.page as unknown as Page };
    }
    async close() {
      for (const context of contexts) await context.close();
    }
  },
}));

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

const makeJpeg = (width: number, height: number) => {
  const bytes = Buffer.alloc(17);
  bytes.writeUInt16BE(0xffd8, 0);
  bytes.writeUInt16BE(0xffc0, 2);
  bytes.writeUInt16BE(11, 4);
  bytes[6] = 8;
  bytes.writeUInt16BE(height, 7);
  bytes.writeUInt16BE(width, 9);
  bytes[11] = 1;
  bytes.writeUInt16BE(0xffd9, 15);
  return bytes.toString("base64");
};

function makeSession(
  frame: ReturnType<typeof makeFrame> | undefined,
  viewport: { width: number; height: number },
) {
  const events = new NodeEvents.EventEmitter();
  return {
    on: vi.fn((name: string, callback: (...args: unknown[]) => void) => events.on(name, callback)),
    emit: (name: string, ...args: unknown[]) => events.emit(name, ...args),
    emitAsync: (name: string, ...args: unknown[]) =>
      Promise.all(events.listeners(name).map((listener) => listener(...args))),
    detach: vi.fn(async () => {}),
    send: vi.fn(async (method: string, input?: unknown): Promise<Record<string, unknown>> => {
      if (method === "Fetch.enable" && initialAuthChallenge) {
        events.emit("Fetch.authRequired", initialAuthChallenge);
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
    content: vi.fn(async () => "<h1>Existing account page</h1><p>Private reading fixture</p>"),
    evaluate: vi.fn(async () => ({
      url,
      title: "test page",
      loading: false,
      visibleText: "delete",
    })),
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
        target === page ? undefined : (target as ReturnType<typeof makeFrame>),
        cssViewport,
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
  Layer.mock(SecretRequests.SecretRequests)({}),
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
const viewportSizes = (items: ReadonlyArray<ServerBrowser.ServerBrowserViewerOutput>) =>
  items.flatMap((item) => (item._tag === "viewport" ? [`${item.width}x${item.height}`] : []));
const openDesktopViewer = Effect.gen(function* () {
  const browser = yield* ServerBrowser.ServerBrowser;
  const manager = yield* Manager.PreviewManager;
  desktopRendersNext = true;
  const { tabId } = yield* manager.open({ threadId: scope.thread.threadId, runtime: "server" });
  const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
  const context = desktopConnections[0]!.context;
  const cdp = context.sessions[0]!;
  const resize = (width: number, height: number) => {
    Object.assign(context.cssViewport, { width, height });
    return Effect.promise(() => cdp.emitAsync("Page.frameResized"));
  };
  return { tabId, viewer, context, cdp, resize };
});

beforeEach(() => {
  contexts.length = 0;
  encoderPageOverride = undefined;
  realContextOverride = undefined;
  encoderStreams.length = 0;
  decodeGate = null;
  contextRequests.length = 0;
  contextGate = null;
  heldStill = null;
  contextStarted = null;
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
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(
            Layer.mock(PeerAuthority.PeerAuthority)({
              recheckInvocation: (invocation) => Effect.succeed(invocation),
              acquirePreviewWatchAuthority: () => Effect.succeed(Effect.void),
            }),
          ),
        ),
      ),
    ),
  ),
);

it.effect("preview_open reports its navigation timeout instead of the request budget", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      initialNavigation = async () => {
        throw Object.assign(new Error("page.goto: Timeout 15000ms exceeded."), {
          name: "TimeoutError",
        });
      };

      const error = yield* broker
        .invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: {
            url: "http://localhost:1337/",
            reuseExistingTab: false,
            show: false,
          },
        })
        .pipe(Effect.flip);

      expect(error).toMatchObject({
        _tag: "PreviewAutomationTimeoutError",
        timeoutMs: 15_000,
      });
      expect(error.message).toBe("Preview automation open timed out after 15000ms.");
      // The failed open returned no tabId, so its tab must not linger and block later opens.
      const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
      expect(sessions.map((session) => session.tabId)).toEqual([tabId]);
      expect(contexts[1]!.page.close).toHaveBeenCalled();
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect.each([{ renderer: "idle", title: "Heavy page" }])(
  "navigate returns the committed page while its load event is still pending ($renderer renderer)",
  ({ renderer, title }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { broker, tabId } = yield* ready;
        const page = contexts[0]!.page;
        const titleRequested = Promise.withResolvers<void>();
        // A busy main thread never answers title(); drive its native deadline explicitly.
        page.title.mockImplementation(() => {
          titleRequested.resolve();
          return renderer === "busy"
            ? new Promise<string>(() => {})
            : Promise.resolve("Heavy page");
        });
        const heavy = "http://localhost:5173/heavy";
        const timedOut = (method: string, timeout: number | undefined) =>
          Object.assign(new Error(`${method}: Timeout ${timeout}ms exceeded.`), {
            name: "TimeoutError",
          });
        // The document commits and parses, but a stalled subresource holds back `load`.
        page.goto.mockImplementation(async (next, options) => {
          page.commit(next);
          page.emit("request", {
            url: () => next,
            isNavigationRequest: () => true,
            frame: () => page,
          });
          if (options?.waitUntil === "load") throw timedOut("page.goto", options.timeout);
        });
        page.waitForLoadState.mockImplementation(async (state, options) => {
          if (state === undefined || state === "load") {
            throw timedOut("page.waitForLoadState", options?.timeout);
          }
        });

        vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
        const result = yield* broker
          .invoke<PreviewAutomationStatus>({
            scope,
            tabId,
            operation: "navigate",
            input: { url: heavy, timeoutMs: 4_000 },
          })
          .pipe(Effect.forkScoped);
        const titleRead = yield* Effect.raceFirst(
          Effect.promise(() => titleRequested.promise).pipe(Effect.as(true)),
          Fiber.await(result).pipe(Effect.as(false)),
        );
        if (titleRead && renderer === "busy") {
          yield* Effect.promise(() => vi.advanceTimersByTimeAsync(250));
        }
        const status = yield* Fiber.join(result);

        expect(status).toMatchObject({ url: heavy, title, loading: true });
      }),
    ).pipe(Effect.ensuring(Effect.sync(() => vi.useRealTimers())), Effect.provide(layer)),
);

it.effect.each([
  { name: "an agent navigate", message: null },
  { name: "a viewer Reload", message: { type: "reload" } },
])("$name stops a page script that never yields before it navigates", ({ message }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const viewer = message ? yield* browser.attachViewer(viewerInput(tabId, true)) : null;
      if (viewer) yield* viewer.input({ type: "takeControl" });
      const { page, sessions } = contexts[0]!;
      // As in Chrome: the hung renderer answers nothing, and a terminate reaches it only while
      // no navigation is pending.
      let stopped = false;
      const probed = Promise.withResolvers<void>();
      const navigatedAfterStop: Array<boolean> = [];
      for (const cdp of sessions) {
        const send = cdp.send.getMockImplementation()!;
        cdp.send.mockImplementation((method, input) => {
          if (
            method === "Runtime.evaluate" &&
            (input as { expression: string }).expression === "0"
          ) {
            probed.resolve();
            return new Promise(() => {});
          }
          if (method === "Runtime.terminateExecution") stopped = true;
          if (method === "Page.reload") navigatedAfterStop.push(stopped);
          return send(method, input);
        });
      }
      const goto = page.goto.getMockImplementation()!;
      page.goto.mockImplementation(async (next, options) => {
        navigatedAfterStop.push(stopped);
        return goto(next, options);
      });
      for (const method of ["goBack", "goForward", "reload"] as const) {
        page[method].mockImplementation(async () => {
          navigatedAfterStop.push(stopped);
        });
      }

      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
      const result = yield* (
        viewer
          ? viewer.input(message)
          : broker.invoke<PreviewAutomationStatus>({
              scope,
              tabId,
              operation: "navigate",
              input: { url: "http://localhost:5173/next", timeoutMs: 5_000 },
            })
      ).pipe(Effect.forkScoped);
      const probing = yield* Effect.raceFirst(
        Effect.promise(() => probed.promise).pipe(Effect.as(true)),
        Fiber.await(result).pipe(Effect.as(false)),
      );
      if (probing) yield* Effect.promise(() => vi.advanceTimersByTimeAsync(1_000));
      yield* Fiber.join(result);

      expect(navigatedAfterStop).toEqual([true]);
    }),
  ).pipe(Effect.ensuring(Effect.sync(() => vi.useRealTimers())), Effect.provide(layer)),
);

it.live("navigate fails when the page never commits within its timeout", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      contexts[0]!.page.goto.mockImplementation(async () => {
        throw Object.assign(new Error("page.goto: Timeout 4000ms exceeded."), {
          name: "TimeoutError",
        });
      });

      const error = yield* broker
        .invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "navigate",
          input: { url: "http://10.255.255.1/", timeoutMs: 4_000 },
        })
        .pipe(Effect.flip);

      expect(error).toMatchObject({ _tag: "PreviewAutomationTimeoutError", timeoutMs: 4_000 });
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("a tab the desktop does not draw is marked headless, so the desktop streams it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      desktopRendersNext = true;
      const desktopTab = yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
      });
      yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId: PreviewTabId.make(desktopTab.tabId),
        operation: "open",
        input: { open: false },
      });
      const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
      const headlessOf = (id: string | null) =>
        sessions.find((session) => session.tabId === id)?.headless;

      expect(headlessOf(tabId)).toBe(true);
      expect(headlessOf(desktopTab.tabId)).toBeUndefined();
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect(
  "a tab the connected desktop never attaches warns that it lacks the desktop profile",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { broker, tabId } = yield* ready;
        const manager = yield* Manager.PreviewManager;
        const status = (id: string) =>
          broker.invoke<PreviewAutomationStatus>({
            scope,
            tabId: PreviewTabId.make(id),
            operation: "status",
            input: {},
          });
        // Fork: an agent's server page never goes to the desktop, so it has nothing to miss.
        expect((yield* status(tabId)).profileWarning).toBeUndefined();

        const missed = yield* manager.open({ threadId: scope.thread.threadId, runtime: "server" });
        expect((yield* status(missed.tabId)).profileWarning).toContain("no T3 Code window");

        const events = yield* manager.subscribeEvents;
        contexts.at(-1)!.page.emit("popup", makeContext().page);
        let event = yield* PubSub.take(events);
        while (event.type !== "opened") event = yield* PubSub.take(events);
        expect(event.snapshot.openerTabId).toBe(missed.tabId);
        expect((yield* status(event.snapshot.tabId)).profileWarning).toContain("no T3 Code window");

        desktopRendersNext = true;
        const taken = yield* manager.open({ threadId: scope.thread.threadId, runtime: "server" });
        expect((yield* status(taken.tabId)).profileWarning).toBeUndefined();
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("a server started without the desktop browser channel marks its tabs headless", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });

      expect(sessions.find((session) => session.tabId === tabId)?.headless).toBe(true);
      expect(status.profileWarning).toBeUndefined();
    }),
  ).pipe(
    // A WSL-only desktop starts its backend without the browser fds.
    Effect.provide(
      ServerBrowser.layer.pipe(
        Layer.provide(DesktopChannel.layer),
        Layer.provideMerge(dependencies),
      ),
    ),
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

it.effect.each([
  {
    method: "goto" as const,
    message: { type: "navigate", url: "http://10.255.255.1/" },
    abortEvent: "before",
  },
])("viewer $method Stop settles ($abortEvent, blank=$blank)", (testCase) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { method, message, abortEvent } = testCase;
      const blank = "blank" in testCase;
      const { browser, broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const events = yield* manager.subscribeEvents;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      const started = Promise.withResolvers<void>();
      const committed = Promise.withResolvers<void>();
      const page = contexts[0]!.page;
      page[method].mockImplementationOnce(() => {
        started.resolve();
        return committed.promise;
      });
      const navigation = yield* viewer.input(message).pipe(Effect.forkScoped);
      yield* Effect.promise(() => started.promise);
      const cdp = contexts[0]!.sessions.at(-1)!;
      const send = cdp.send.getMockImplementation()!;
      const request = {
        url: () => "https://example.com/pending",
        method: () => "GET",
        isNavigationRequest: () => true,
        frame: () => page,
        failure: () => ({ errorText: "net::ERR_ABORTED" }),
      };
      const typed = Promise.withResolvers<void>();
      let cancelled = false;
      cdp.send.mockImplementation(async (operation, input) => {
        if (operation === "Input.insertText") typed.resolve();
        if (operation === "Page.stopLoading") {
          cancelled = true;
          committed.reject(new Error("net::ERR_ABORTED"));
          if (abortEvent === "before") page.emit("requestfailed", request);
        }
        return send(operation, input);
      });
      const correction = yield* Effect.gen(function* () {
        if (!blank) yield* viewer.input({ type: "navigate", url: "http://localhost:5173/fixed" });
        yield* viewer.input({ type: "text", text: "hello" });
      }).pipe(Effect.forkScoped);
      yield* Effect.addFinalizer(() => Effect.sync(() => committed.resolve()));
      // The text reaches the page while the first navigation is still uncommitted.
      yield* Effect.promise(() => typed.promise);
      expect(page.goto).toHaveBeenLastCalledWith(
        blank ? "http://10.255.255.1/" : "http://localhost:5173/fixed",
        expect.objectContaining({ waitUntil: "commit" }),
      );
      expect(contexts[0]!.sessions.at(-1)!.send).toHaveBeenCalledWith("Input.insertText", {
        text: "hello",
      });
      page.emit("request", request);
      let loadingEvent = yield* PubSub.take(events);
      while (
        loadingEvent.type !== "navigated" ||
        loadingEvent.snapshot.navStatus._tag !== "Loading"
      ) {
        loadingEvent = yield* PubSub.take(events);
      }
      const reader = yield* browser.attachViewer(viewerInput(tabId, false));
      yield* reader.input({ type: "stopLoading" });
      expect(cancelled).toBe(false);
      if (abortEvent === "none" && !blank) committed.resolve();
      yield* viewer.input({ type: "stopLoading" });
      expect(cancelled).toBe(true);
      using timeout = vi.spyOn(globalThis, "setTimeout");
      if (abortEvent === "after") page.emit("requestfailed", request);
      expect(timeout).not.toHaveBeenCalledWith(expect.any(Function), 5_000);
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(status.loading).toBe(false);
      const expectedStatus = blank ? "Idle" : "Success";
      let settled = yield* PubSub.take(events);
      while (settled.type !== "navigated" || settled.snapshot.navStatus._tag !== expectedStatus) {
        settled = yield* PubSub.take(events);
      }
      if (blank) {
        const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
        expect(sessions.find((session) => session.tabId === tabId)?.navStatus).toEqual({
          _tag: "Idle",
        });
      }
      if (settled.snapshot.navStatus._tag === "Success")
        expect(settled.snapshot.navStatus.url).toBe("http://localhost:5173/fixed");
      expect(page[method]).toHaveBeenCalledTimes(method === "goto" && !blank ? 2 : 1);
      yield* viewer.input({ type: "releaseControl" });
      yield* Fiber.join(navigation);
      yield* Fiber.join(correction);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect.each([{ truncated: false }])(
  "saves a large recording as a binary download and removes its staged file (truncated: $truncated)",
  ({ truncated }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { broker, tabId } = yield* ready;
        const fs = yield* FileSystem.FileSystem;
        const bytes = 8 * 1024 * 1024;
        const payload = Buffer.alloc(bytes, 0x5a);
        let stagedPath: string | undefined;
        const download = Promise.withResolvers<{ saveAs: (path: string) => Promise<void> }>();
        const sandbox = NodeVM.createContext({
          __t3Recorder: {
            frame: async () => true,
            stop: async () => ({ mimeType: "video/webm", count: 1, bytes }),
            chunk: async () => {
              throw new Error("Large recording used Base64 export");
            },
            download: () =>
              download.resolve({
                saveAs: async (path) => {
                  stagedPath = path;
                  await NodeFSP.writeFile(path, truncated ? payload.subarray(1) : payload);
                },
              }),
          },
        });
        encoderPageOverride = {
          ...makeContext().page,
          evaluate: async (script: string | ((arg: unknown) => unknown), arg?: unknown) =>
            typeof script === "function"
              ? NodeVM.runInContext(`(${script.toString()})`, sandbox)(arg)
              : undefined,
          waitForEvent: () => download.promise,
        } as unknown as Page;

        yield* broker.invoke({ scope, tabId, operation: "recordingStart", input: {} });
        const stop = broker.invoke<{ path: string; sizeBytes: number }>({
          scope,
          tabId,
          operation: "recordingStop",
          input: {},
        });
        if (truncated) {
          expect(yield* stop.pipe(Effect.flip)).toMatchObject({
            _tag: "PreviewAutomationExecutionError",
          });
        } else {
          const artifact = yield* stop;
          expect(artifact.sizeBytes).toBe(bytes);
          expect(Buffer.from(yield* fs.readFile(artifact.path)).equals(payload)).toBe(true);
        }
        expect(stagedPath).toBeDefined();
        expect(yield* fs.exists(stagedPath!)).toBe(false);
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect.each([{ refreshFails: false, expected: "final frame" }])(
  "saves the last page state when stopping a recording ($refreshFails)",
  ({ refreshFails, expected }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { broker, tabId } = yield* ready;
        const fs = yield* FileSystem.FileSystem;
        yield* broker.invoke({ scope, tabId, operation: "recordingStart", input: {} });

        const cdp = contexts[0]!.sessions[0]!;
        const send = cdp.send.getMockImplementation()!;
        cdp.send.mockImplementation((method, input) => {
          if (method !== "Page.captureScreenshot") return send(method, input);
          return refreshFails
            ? Promise.reject(new Error("Page cannot capture a frame"))
            : Promise.resolve({ data: Buffer.from("final frame").toString("base64") });
        });
        const artifact = yield* broker.invoke<{ path: string }>({
          scope,
          tabId,
          operation: "recordingStop",
          input: {},
        });
        expect(yield* fs.readFileString(artifact.path)).toBe(expected);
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

it.effect("enforces provider ownership and explicit targets when a session has multiple tabs", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const foreignThread = yield* broker
        .invoke<void>({
          scope: asAgent("agent-b"),
          tabId,
          operation: "navigate",
          input: { url: "http://localhost:5173/foreign" },
        })
        .pipe(Effect.flip);
      expect(foreignThread).toMatchObject({ _tag: "PreviewAutomationTabNotFoundError" });
      expect(contexts[0]!.page.goto).not.toHaveBeenCalledWith(
        "http://localhost:5173/foreign",
        expect.anything(),
      );
      yield* broker.invoke({
        scope,
        operation: "open",
        input: { reuseExistingTab: false, show: false },
      });
      const ambiguous = yield* broker
        .invoke<void>({ scope, operation: "evaluate", input: { expression: "ambiguous()" } })
        .pipe(Effect.flip);
      expect(ambiguous).toMatchObject({
        _tag: "PreviewAutomationControlInterruptedError",
        reason: "tabRequired",
      });
      const ambiguousStop = yield* broker
        .invoke<void>({ scope, operation: "recordingStop", input: {} })
        .pipe(Effect.flip);
      expect(ambiguousStop).toMatchObject({
        _tag: "PreviewAutomationControlInterruptedError",
        reason: "tabRequired",
      });
      const explicitStop = yield* broker
        .invoke<void>({ scope, tabId, operation: "recordingStop", input: {} })
        .pipe(Effect.flip);
      expect(explicitStop).toMatchObject({
        _tag: "PreviewAutomationExecutionError",
        cause: { _tag: "PreviewAutomationRecordingNotActiveError" },
      });
      const result = yield* broker.invoke({
        scope,
        tabId,
        operation: "evaluate",
        input: { expression: "owned()" },
      });
      expect(result).toMatchObject({ value: "evaluated" });
      expect(contexts).toHaveLength(2);

      const manager = yield* Manager.PreviewManager;
      // A tab on the same thread owned under another key (such as another peer or legacy owner)
      // stays readable but rejects mutations with agentMismatch and does not blame a human.
      const foreignOwned = yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
        automationOwner: "other-agent-owner",
      });
      const foreignTabId = PreviewTabId.make(foreignOwned.tabId);
      const foreignStatus = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId: foreignTabId,
        operation: "status",
        input: {},
      });
      expect(foreignStatus.control).toMatchObject({
        owner: "agent",
        ownedByCaller: false,
        generation: 0,
      });
      yield* broker.invoke<PreviewAutomationSnapshot>({
        scope,
        tabId: foreignTabId,
        operation: "snapshot",
        input: {},
      });
      const foreignNavigate = yield* broker
        .invoke<void>({
          scope,
          tabId: foreignTabId,
          operation: "navigate",
          input: { url: "http://localhost:5173/foreign-owner" },
        })
        .pipe(Effect.flip);
      expect(foreignNavigate).toMatchObject({
        _tag: "PreviewAutomationControlInterruptedError",
        reason: "agentMismatch",
      });
      expect(foreignNavigate.message).toBe(
        "This browser tab belongs to another agent session. Open your own tab.",
      );
      expect(foreignNavigate.message).not.toContain("human");
      const foreignEvaluate = yield* broker
        .invoke<void>({
          scope,
          tabId: foreignTabId,
          operation: "evaluate",
          input: { expression: "read()" },
        })
        .pipe(Effect.flip);
      expect(foreignEvaluate).toMatchObject({
        _tag: "PreviewAutomationControlInterruptedError",
        reason: "agentMismatch",
      });

      const unclaimed = yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
      });
      const closeUnclaimed = yield* broker
        .invoke<void>({
          scope,
          tabId: PreviewTabId.make(unclaimed.tabId),
          operation: "close",
          input: {},
        })
        .pipe(Effect.flip);
      expect(closeUnclaimed).toMatchObject({
        _tag: "PreviewAutomationControlInterruptedError",
        reason: "unclaimedTab",
      });
      expect(closeUnclaimed.message).toBe(
        "This tab has no agent owner. Ask the user to close it in the browser panel.",
      );
      expect((yield* manager.list({ threadId: scope.thread.threadId })).sessions).toContainEqual(
        expect.objectContaining({ tabId: unclaimed.tabId }),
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

it.effect("drops duplicate screencast frames while still acking Chromium", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, false));
      const session = contexts[0]!.sessions.at(-1)!;
      yield* Stream.fromQueue(viewer.output).pipe(
        Stream.filter((item) => item._tag === "frame"),
        Stream.runHead,
      );
      yield* Queue.clear(viewer.output);
      session.send.mockClear();
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
      yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

      const frameA = Buffer.from("frame-A").toString("base64");
      const frameB = Buffer.from("frame-B").toString("base64");
      session.emit("Page.screencastFrame", { data: frameA, sessionId: 1, metadata: {} });
      session.emit("Page.screencastFrame", { data: frameA, sessionId: 2, metadata: {} });
      session.emit("Page.screencastFrame", { data: frameB, sessionId: 3, metadata: {} });

      const delivered = (yield* Queue.takeAll(viewer.output)).filter(
        (item) => item._tag === "frame",
      );
      expect(delivered.map((item) => item.data.toString())).toEqual(["frame-A", "frame-B"]);
      for (const item of delivered) yield* Effect.forkScoped(item.ack);
      yield* Effect.promise(() => vi.advanceTimersByTimeAsync(100));
      const ackedIds = session.send.mock.calls
        .filter(([method]) => method === "Page.screencastFrameAck")
        .map(([, payload]) => (payload as { sessionId: number }).sessionId);
      expect(ackedIds.toSorted((a, b) => a - b)).toEqual([1, 2, 3]);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("sends a settle still when a duplicate frame overlaps an in-flight frame", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, false));
      const session = contexts[0]!.sessions.at(-1)!;
      yield* Stream.fromQueue(viewer.output).pipe(
        Stream.filter((item) => item._tag === "frame"),
        Stream.runHead,
      );
      yield* Queue.clear(viewer.output);
      session.send.mockClear();
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
      yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

      // Frame 1 stays unacked, so Chromium may drop the changed frame after the duplicate.
      const green = Buffer.from("green").toString("base64");
      session.emit("Page.screencastFrame", { data: green, sessionId: 1, metadata: {} });
      session.emit("Page.screencastFrame", { data: green, sessionId: 2, metadata: {} });
      yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));

      expect(session.send.mock.calls.some(([method]) => method === "Page.captureScreenshot")).toBe(
        true,
      );
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("caps oversized viewer stills to the viewer's negotiated bounds without clip scale", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const oversized = makeJpeg(2560, 1600);
      const shrunk = makeJpeg(1280, 800);
      const context = contexts[0]!;
      const originalNewCdp = context.newCDPSession.bind(context);
      let viewerCdp: ReturnType<typeof makeSession> | undefined;
      context.newCDPSession = async (target) => {
        const cdp = await originalNewCdp(target);
        viewerCdp = cdp;
        const baseSend = cdp.send.getMockImplementation()!;
        cdp.send.mockImplementation(async (method, input) => {
          if (
            method === "Page.captureScreenshot" &&
            (input as { format?: string })?.format === "jpeg"
          ) {
            return { data: oversized };
          }
          if (method === "Runtime.callFunctionOn") {
            return { result: { value: shrunk } };
          }
          return baseSend(method, input);
        });
        return cdp;
      };

      const viewer = yield* browser.attachViewer({
        ...viewerInput(tabId, false),
        maxWidth: 1280,
        maxHeight: 800,
        quality: 70,
      });
      const frame = yield* Stream.fromQueue(viewer.output).pipe(
        Stream.filter((item) => item._tag === "frame"),
        Stream.runHead,
      );
      expect(Option.isSome(frame)).toBe(true);
      if (Option.isSome(frame)) {
        expect(Buffer.from(frame.value.data).equals(Buffer.from(shrunk, "base64"))).toBe(true);
      }
      expect(viewerCdp).toBeDefined();
      const captureCall = viewerCdp!.send.mock.calls.find(
        ([method]) => method === "Page.captureScreenshot",
      );
      expect(captureCall?.[1]).not.toHaveProperty("clip");
      expect(viewerCdp!.send).toHaveBeenCalledWith(
        "Runtime.callFunctionOn",
        expect.objectContaining({
          arguments: [
            { value: oversized },
            { value: "image/jpeg" },
            { value: 1280 },
            { value: 800 },
            { value: 0.7 },
          ],
        }),
      );
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect(
  "downscales sustained non-scroll high-FPS motion and restores crisp quality on settle",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, tabId } = yield* ready;
        const viewer = yield* browser.attachViewer(viewerInput(tabId, false));
        const session = contexts[0]!.sessions.at(-1)!;
        yield* Stream.fromQueue(viewer.output).pipe(
          Stream.filter((item) => item._tag === "frame"),
          Stream.runHead,
        );
        session.send.mockClear();
        vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
        yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

        for (const sessionId of [1, 2, 3, 4]) {
          session.emit("Page.screencastFrame", {
            data: Buffer.from(`anim-${sessionId}`).toString("base64"),
            sessionId,
            metadata: {},
          });
          yield* Effect.promise(() => vi.advanceTimersByTimeAsync(33));
        }

        const screencastCalls = () =>
          session.send.mock.calls
            .filter(([method]) => method === "Page.startScreencast")
            .map(([, params]) => params);
        expect(screencastCalls()).toContainEqual({
          format: "jpeg",
          quality: 50,
          maxWidth: 640,
          maxHeight: 400,
        });

        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(1));
        expect(screencastCalls().at(-1)).toEqual({
          format: "jpeg",
          quality: 70,
          maxWidth: 1280,
          maxHeight: 800,
        });
        expect(
          session.send.mock.calls.some(([method]) => method === "Page.captureScreenshot"),
        ).toBe(true);
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("pushes a crisp still when motion exits on slowdown and the page goes idle", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, false));
      const session = contexts[0]!.sessions.at(-1)!;
      yield* Stream.fromQueue(viewer.output).pipe(
        Stream.filter((item) => item._tag === "frame"),
        Stream.runHead,
      );
      yield* Queue.clear(viewer.output);
      session.send.mockClear();
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
      yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

      const emitAndAck = Effect.fnUntraced(function* (sessionId: number, advanceMs: number) {
        session.emit("Page.screencastFrame", {
          data: Buffer.from(`slowdown-${sessionId}`).toString("base64"),
          sessionId,
          metadata: {},
        });
        const item = yield* Stream.fromQueue(viewer.output).pipe(
          Stream.filter((entry) => entry._tag === "frame"),
          Stream.runHead,
        );
        if (Option.isSome(item)) yield* Effect.forkScoped(item.value.ack);
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(advanceMs));
      });

      // Enter downscaled motion with zero frames in flight so mayHaveDropped stays false.
      yield* emitAndAck(1, 35);
      yield* emitAndAck(2, 35);
      yield* emitAndAck(3, 190);
      yield* emitAndAck(4, 190);
      const screencastCalls = () =>
        session.send.mock.calls
          .filter(([method]) => method === "Page.startScreencast")
          .map(([, params]) => params);
      expect(screencastCalls()).toContainEqual({
        format: "jpeg",
        quality: 50,
        maxWidth: 640,
        maxHeight: 400,
      });

      // Frame 5 arrives as motion slows (<= 2 frames in window), restoring scale=1 while still delivering a 0.5x frame.
      yield* emitAndAck(5, 1);
      expect(screencastCalls().at(-1)).toEqual({
        format: "jpeg",
        quality: 70,
        maxWidth: 1280,
        maxHeight: 800,
      });
      expect(session.send.mock.calls.some(([method]) => method === "Page.captureScreenshot")).toBe(
        false,
      );

      // Page goes idle after frame 5: settle must still capture a crisp still.
      yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));
      expect(session.send.mock.calls.some(([method]) => method === "Page.captureScreenshot")).toBe(
        true,
      );
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("falls back to the unshrunk still when isolated-world shrinking stalls", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const oversized = makeJpeg(2560, 1600);
      const context = contexts[0]!;
      const originalNewCdp = context.newCDPSession.bind(context);
      context.newCDPSession = async (target) => {
        const cdp = await originalNewCdp(target);
        const baseSend = cdp.send.getMockImplementation()!;
        cdp.send.mockImplementation(async (method, input) => {
          if (
            method === "Page.captureScreenshot" &&
            (input as { format?: string })?.format === "jpeg"
          ) {
            return { data: oversized };
          }
          if (method === "Runtime.callFunctionOn") {
            return await new Promise<never>(() => {});
          }
          return baseSend(method, input);
        });
        return cdp;
      };

      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
      yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

      const viewer = yield* browser.attachViewer({
        ...viewerInput(tabId, false),
        maxWidth: 1280,
        maxHeight: 800,
        quality: 70,
      });
      const frameFiber = yield* Stream.fromQueue(viewer.output).pipe(
        Stream.filter((item) => item._tag === "frame"),
        Stream.runHead,
        Effect.forkScoped,
      );
      yield* Effect.promise(() => vi.advanceTimersByTimeAsync(1));
      yield* Effect.promise(() => vi.advanceTimersByTimeAsync(505));
      const frame = yield* Fiber.join(frameFiber);
      expect(Option.isSome(frame)).toBe(true);
      if (Option.isSome(frame)) {
        expect(Buffer.from(frame.value.data).equals(Buffer.from(oversized, "base64"))).toBe(true);
      }
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("skips isolated-world still shrinking while a JavaScript dialog is open", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const oversized = makeJpeg(2560, 1600);
      const context = contexts[0]!;
      context.page.emit("dialog", {
        type: () => "alert",
        message: () => "blocked",
        defaultValue: () => "",
        accept: vi.fn(async () => {}),
        dismiss: vi.fn(async () => {}),
      });
      const originalNewCdp = context.newCDPSession.bind(context);
      let viewerCdp: ReturnType<typeof makeSession> | undefined;
      context.newCDPSession = async (target) => {
        const cdp = await originalNewCdp(target);
        viewerCdp = cdp;
        const baseSend = cdp.send.getMockImplementation()!;
        cdp.send.mockImplementation(async (method, input) => {
          if (
            method === "Page.captureScreenshot" &&
            (input as { format?: string })?.format === "jpeg"
          ) {
            return { data: oversized };
          }
          if (method === "Runtime.callFunctionOn") {
            return await new Promise<never>(() => {});
          }
          return baseSend(method, input);
        });
        return cdp;
      };

      const viewer = yield* browser.attachViewer({
        ...viewerInput(tabId, false),
        maxWidth: 1280,
        maxHeight: 800,
        quality: 70,
      });
      const frame = yield* Stream.fromQueue(viewer.output).pipe(
        Stream.filter((item) => item._tag === "frame"),
        Stream.runHead,
      );
      expect(Option.isSome(frame)).toBe(true);
      if (Option.isSome(frame)) {
        expect(Buffer.from(frame.value.data).equals(Buffer.from(oversized, "base64"))).toBe(true);
      }
      expect(
        viewerCdp?.send.mock.calls.some(([method]) => method === "Runtime.callFunctionOn"),
      ).toBe(false);
    }),
  ).pipe(Effect.provide(layer)),
);
it.effect(
  "bounds still shrink wait to the remaining viewer deadline so a slow capture is not dropped",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, tabId } = yield* ready;
        const oversized = makeJpeg(2560, 1600);
        const captureEntered = Promise.withResolvers<void>();
        const finishCapture = Promise.withResolvers<void>();
        yield* Effect.addFinalizer(() => Effect.sync(() => finishCapture.resolve()));
        const context = contexts[0]!;
        const originalNewCdp = context.newCDPSession.bind(context);
        context.newCDPSession = async (target) => {
          const cdp = await originalNewCdp(target);
          const baseSend = cdp.send.getMockImplementation()!;
          cdp.send.mockImplementation(async (method, input) => {
            if (
              method === "Page.captureScreenshot" &&
              (input as { format?: string })?.format === "jpeg"
            ) {
              captureEntered.resolve();
              await finishCapture.promise;
              return { data: oversized };
            }
            if (method === "Runtime.callFunctionOn") {
              return await new Promise<never>(() => {});
            }
            return baseSend(method, input);
          });
          return cdp;
        };

        vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date", "performance"] });
        vi.setSystemTime(100_000);
        yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

        const viewer = yield* browser.attachViewer({
          ...viewerInput(tabId, false),
          maxWidth: 1280,
          maxHeight: 800,
          quality: 70,
        });
        const frameFiber = yield* Stream.fromQueue(viewer.output).pipe(
          Stream.filter((item) => item._tag === "frame"),
          Stream.runHead,
          Effect.forkScoped,
        );
        yield* Effect.promise(() => captureEntered.promise);
        // Capture completes at 1700ms; only 300ms remain before the 2000ms viewer deadline.
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(1_700));
        // A backward wall-clock step must not inflate the remaining monotonic shrink budget.
        vi.setSystemTime(95_000);
        finishCapture.resolve();
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(299));
        expect(frameFiber.pollUnsafe()).toBeUndefined();
        // At 2000ms the shrink fallback resolves with the original JPEG instead of dropping the frame.
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(1));
        const frame = yield* Fiber.join(frameFiber);
        expect(Option.isSome(frame)).toBe(true);
        if (Option.isSome(frame)) {
          expect(Buffer.from(frame.value.data).equals(Buffer.from(oversized, "base64"))).toBe(true);
        }
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("discards a stale initial still that finishes after a newer live screencast frame", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, broker, tabId } = yield* ready;
      const oversized = makeJpeg(2560, 1600);
      const staleStill = makeJpeg(1280, 800);
      const liveFrame = Buffer.from("newer-live-frame").toString("base64");
      const shrinkEntered = Promise.withResolvers<void>();
      const finishShrink = Promise.withResolvers<{ result: { value: string } }>();
      const stillCaptureCompleted = yield* Deferred.make<void>();
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => finishShrink.resolve({ result: { value: staleStill } })),
      );
      const originalCaptureViewport = ServerBrowserPage.captureViewport;
      const captureSpy = vi
        .spyOn(ServerBrowserPage, "captureViewport")
        .mockImplementation((...args) => {
          const promise = originalCaptureViewport(...args);
          if (args[1].format === "jpeg") {
            return promise.finally(() => {
              Deferred.doneUnsafe(stillCaptureCompleted, Exit.void);
            });
          }
          return promise;
        });
      yield* Effect.addFinalizer(() => Effect.sync(() => captureSpy.mockRestore()));
      const context = contexts[0]!;
      const originalNewCdp = context.newCDPSession.bind(context);
      let viewerCdp: ReturnType<typeof makeSession> | undefined;
      context.newCDPSession = async (target) => {
        const cdp = await originalNewCdp(target);
        viewerCdp = cdp;
        const baseSend = cdp.send.getMockImplementation()!;
        cdp.send.mockImplementation(async (method, input) => {
          if (
            method === "Page.captureScreenshot" &&
            (input as { format?: string })?.format === "jpeg"
          ) {
            return { data: oversized };
          }
          if (method === "Runtime.callFunctionOn") {
            shrinkEntered.resolve();
            return await finishShrink.promise;
          }
          return baseSend(method, input);
        });
        return cdp;
      };

      const viewer = yield* browser.attachViewer({
        ...viewerInput(tabId, false),
        maxWidth: 1280,
        maxHeight: 800,
        quality: 70,
      });
      yield* Effect.promise(() => shrinkEntered.promise);

      viewerCdp!.emit("Page.screencastFrame", { data: liveFrame, sessionId: 1, metadata: {} });
      const firstFrame = yield* Stream.fromQueue(viewer.output).pipe(
        Stream.filter((item) => item._tag === "frame"),
        Stream.runHead,
      );
      expect(Option.isSome(firstFrame)).toBe(true);
      if (Option.isSome(firstFrame)) {
        expect(firstFrame.value.data.toString()).toBe("newer-live-frame");
      }

      // Let the older still finish shrinking, then wait for its capture path and the tab capture
      // lock to drain before inspecting the queue.
      finishShrink.resolve({ result: { value: staleStill } });
      yield* Deferred.await(stillCaptureCompleted);
      yield* broker.invoke({ scope, tabId, operation: "snapshot", input: {} });
      const extraFrames = (yield* Queue.clear(viewer.output)).filter(
        (item) => item._tag === "frame",
      );
      expect(extraFrames).toEqual([]);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect.each(["offer-failure", "compaction"] as const)(
  "recovers with a current still when the first live frame is dropped during initial still capture (%s)",
  (dropMode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, tabId } = yield* ready;
        const oversized = makeJpeg(2560, 1600);
        const staleStill = makeJpeg(1280, 800);
        const recoveredStill = makeJpeg(1278, 800);
        const liveFrame = Buffer.from("dropped-first-live-frame").toString("base64");
        const shrinkEntered = Promise.withResolvers<void>();
        const finishShrink = Promise.withResolvers<{ result: { value: string } }>();
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => finishShrink.resolve({ result: { value: staleStill } })),
        );
        let captures = 0;
        const context = contexts[0]!;
        const originalNewCdp = context.newCDPSession.bind(context);
        let viewerCdp: ReturnType<typeof makeSession> | undefined;
        context.newCDPSession = async (target) => {
          const cdp = await originalNewCdp(target);
          viewerCdp = cdp;
          const baseSend = cdp.send.getMockImplementation()!;
          cdp.send.mockImplementation(async (method, input) => {
            if (
              method === "Page.captureScreenshot" &&
              (input as { format?: string })?.format === "jpeg"
            ) {
              captures += 1;
              return { data: captures === 1 ? oversized : recoveredStill };
            }
            if (method === "Runtime.callFunctionOn") {
              shrinkEntered.resolve();
              return await finishShrink.promise;
            }
            return baseSend(method, input);
          });
          return cdp;
        };

        vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date", "performance"] });
        yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

        const viewer = yield* browser.attachViewer({
          ...viewerInput(tabId, true),
          maxWidth: 1280,
          maxHeight: 800,
          quality: 70,
        });
        yield* Effect.promise(() => shrinkEntered.promise);
        yield* Queue.clear(viewer.output);
        const output = viewer.output as Queue.Queue<ServerBrowser.ServerBrowserViewerOutput>;

        if (dropMode === "offer-failure") {
          let idx = 0;
          while (Queue.offerUnsafe(output, { _tag: "clipboard", text: `fill-${idx}` })) idx += 1;
          viewerCdp!.emit("Page.screencastFrame", { data: liveFrame, sessionId: 1, metadata: {} });
          const drained = (yield* Queue.clear(viewer.output)).filter(
            (item) => item._tag === "frame",
          );
          expect(drained).toEqual([]);
        } else {
          viewerCdp!.emit("Page.screencastFrame", { data: liveFrame, sessionId: 1, metadata: {} });
          let idx = 0;
          while (Queue.offerUnsafe(output, { _tag: "clipboard", text: `fill-${idx}` })) idx += 1;
          // Trigger synchronous queue compaction on the full backlog, dropping the queued live frame.
          yield* viewer.input({ type: "takeControl" });
          const drained = (yield* Queue.clear(viewer.output)).filter(
            (item) => item._tag === "frame",
          );
          expect(drained).toEqual([]);
        }

        // The stale initial still finishes and is discarded; settle must deliver a recovery still.
        finishShrink.resolve({ result: { value: staleStill } });
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));
        const recovered = yield* Stream.fromQueue(viewer.output).pipe(
          Stream.filter((item) => item._tag === "frame"),
          Stream.runHead,
        );
        expect(captures).toBe(2);
        expect(Option.isSome(recovered)).toBe(true);
        if (Option.isSome(recovered)) {
          expect(
            Buffer.from(recovered.value.data).equals(Buffer.from(recoveredStill, "base64")),
          ).toBe(true);
        }
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect(
  "pauses screencast frames while keeping an idle headless agent tab protected from idle sweep",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const now = vi.spyOn(Date, "now").mockReturnValue(1_000);
        yield* Effect.addFinalizer(() => Effect.sync(() => now.mockRestore()));
        const { browser, broker, tabId } = yield* ready;
        const viewerScope = yield* Scope.fork(yield* Effect.scope);
        const viewer = yield* browser
          .attachViewer({ ...viewerInput(tabId, false), paused: true })
          .pipe(Scope.provide(viewerScope));
        const viewerCdp = contexts[0]!.sessions.at(-1)!;
        expect(viewerCdp.send).not.toHaveBeenCalledWith("Page.startScreencast", expect.anything());
        expect((yield* Queue.clear(viewer.output)).filter((item) => item._tag === "frame")).toEqual(
          [],
        );

        // Late CDP screencast frames while paused are acked without queueing frames to the viewer.
        viewerCdp.emit("Page.screencastFrame", {
          data: Buffer.from("paused-frame").toString("base64"),
          sessionId: 1,
          metadata: {},
        });
        expect(viewerCdp.send).toHaveBeenCalledWith("Page.screencastFrameAck", { sessionId: 1 });
        expect((yield* Queue.clear(viewer.output)).filter((item) => item._tag === "frame")).toEqual(
          [],
        );

        // Snapshots must not resume screencast for a paused viewer.
        yield* broker.invoke({ scope, tabId, operation: "snapshot", input: {} });
        expect(viewerCdp.send).not.toHaveBeenCalledWith("Page.startScreencast", expect.anything());

        // Even well past the 30-minute idle cutoff, the paused viewer protects the headless tab.
        now.mockReturnValue(31 * 60 * 1000 + 1_000);
        yield* TestClock.adjust("2 minutes");
        const alive = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "status",
          input: {},
        });
        expect(alive.available).toBe(true);
        expect(alive.tabId).toBe(tabId);

        // Resuming restarts screencast and delivers a fresh still frame.
        yield* viewer.setPaused(false);
        expect(viewerCdp.send).toHaveBeenCalledWith("Page.startScreencast", expect.anything());
        const resumedFrame = yield* Stream.fromQueue(viewer.output).pipe(
          Stream.filter((item) => item._tag === "frame"),
          Stream.runHead,
        );
        expect(Option.isSome(resumedFrame)).toBe(true);

        // Pausing again stops screencast and suppresses subsequent frames.
        viewerCdp.send.mockClear();
        yield* viewer.setPaused(true);
        expect(viewerCdp.send).toHaveBeenCalledWith("Page.stopScreencast");
        viewerCdp.emit("Page.screencastFrame", {
          data: Buffer.from("paused-again").toString("base64"),
          sessionId: 2,
          metadata: {},
        });
        expect((yield* Queue.clear(viewer.output)).filter((item) => item._tag === "frame")).toEqual(
          [],
        );

        // Once the viewer actually detaches, the next idle sweep drops the idle headless tab.
        yield* Scope.close(viewerScope, Exit.void);
        now.mockReturnValue(62 * 60 * 1000 + 1_000);
        yield* TestClock.adjust("2 minutes");
        expect(
          yield* browser.attachViewer(viewerInput(tabId, false)).pipe(Effect.flip),
        ).toMatchObject({ _tag: "ServerBrowserTabNotFoundError" });
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("a new frame cap restarts the screencast for the same viewer, which keeps control", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      const viewerCdp = contexts[0]!.sessions.at(-1)!;
      yield* Queue.clear(viewer.output);
      viewerCdp.send.mockClear();

      yield* viewer.setFrameCap(1920, 1200);
      expect(viewerCdp.send).toHaveBeenCalledWith(
        "Page.startScreencast",
        expect.objectContaining({ maxWidth: 1920, maxHeight: 1200 }),
      );
      expect(
        (yield* Queue.clear(viewer.output)).filter(
          (item) => item._tag === "control" && item.controller !== "you",
        ),
      ).toEqual([]);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect(
  "pausing a controlling viewer releases held keys and mouse buttons in order while keeping control",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, broker, tabId } = yield* ready;
        const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
        yield* viewer.input({ type: "takeControl" });
        yield* viewer.input({ type: "resize", width: 1000, height: 700 });
        yield* Queue.clear(viewer.output);

        const session = contexts[0]!.sessions.at(-1)!;
        const send = session.send.getMockImplementation()!;
        const started = Promise.withResolvers<void>();
        const finish = Promise.withResolvers<void>();
        yield* Effect.addFinalizer(() => Effect.sync(() => finish.resolve()));
        session.send.mockClear();
        let holdFirstMove = true;
        session.send.mockImplementation(async (method, input) => {
          if (
            holdFirstMove &&
            method === "Input.dispatchMouseEvent" &&
            (input as { type?: string } | undefined)?.type === "mouseMoved"
          ) {
            holdFirstMove = false;
            started.resolve();
            await finish.promise;
          }
          return send(method, input);
        });

        const running = yield* viewer
          .input({ type: "mouse", action: "move", x: 10, y: 20, button: "none", buttons: 0 })
          .pipe(Effect.forkScoped({ startImmediately: true }));
        yield* Effect.promise(() => started.promise);

        const mouseDown = yield* viewer
          .input({ type: "mouse", action: "down", x: 40, y: 50, button: "left", buttons: 1 })
          .pipe(Effect.forkScoped({ startImmediately: true }));
        const keyDown = yield* viewer
          .input({ type: "key", action: "down", key: "Shift", code: "ShiftLeft" })
          .pipe(Effect.forkScoped({ startImmediately: true }));
        const pausing = yield* viewer
          .setPaused(true)
          .pipe(Effect.forkScoped({ startImmediately: true }));

        finish.resolve();
        yield* Effect.forEach([running, mouseDown, keyDown, pausing], Fiber.join);

        const dispatched = session.send.mock.calls.flatMap(([method, input]) =>
          method.startsWith("Input.") ? [input] : [],
        );
        expect(dispatched).toEqual([
          expect.objectContaining({ type: "mouseMoved", x: 10, y: 20 }),
          expect.objectContaining({
            type: "mousePressed",
            button: "left",
            x: 40,
            y: 50,
            buttons: 1,
          }),
          expect.objectContaining({ type: "rawKeyDown", key: "Shift", code: "ShiftLeft" }),
          // Fork releases keys with their virtual key code; the order is what this checks.
          expect.objectContaining({ type: "keyUp", key: "Shift", code: "ShiftLeft" }),
          expect.objectContaining({
            type: "mouseReleased",
            button: "left",
            x: 40,
            y: 50,
            buttons: 0,
            clickCount: 1,
          }),
        ]);
        expect(session.send).toHaveBeenCalledWith("Page.stopScreencast");

        // Pausing keeps the viewer attached and preserves its control ownership.
        const controlEvents = (yield* Queue.clear(viewer.output)).filter(
          (item) => item._tag === "control",
        );
        expect(controlEvents).toEqual([]);
        const blocked = yield* broker
          .invoke<void>({ scope, tabId, operation: "press", input: { key: "Enter" } })
          .pipe(Effect.flip);
        expect(blocked).toMatchObject({
          _tag: "PreviewAutomationControlInterruptedError",
          reason: "humanControl",
        });

        // Resuming keeps control and requested viewport size; pausing after explicit release is idempotent.
        yield* viewer.setPaused(false);
        yield* viewer.input({
          type: "viewport",
          setting: { _tag: "freeform", width: 390, height: 844 },
        });
        yield* viewer.input({ type: "viewport", setting: { _tag: "fill" } });
        expect(previewViewportSize(contexts[0]!.page as unknown as Page)).toEqual({
          width: 1000,
          height: 700,
        });

        yield* viewer.input({ type: "key", action: "down", key: "Control", code: "ControlLeft" });
        yield* viewer.input({ type: "key", action: "up", key: "Control", code: "ControlLeft" });
        yield* viewer.input({
          type: "mouse",
          action: "down",
          x: 60,
          y: 70,
          button: "right",
          buttons: 2,
        });
        yield* viewer.input({
          type: "mouse",
          action: "up",
          x: 60,
          y: 70,
          button: "right",
          buttons: 0,
        });

        session.send.mockClear();
        yield* viewer.setPaused(true);
        expect(session.send.mock.calls.filter(([method]) => method.startsWith("Input."))).toEqual(
          [],
        );

        // Releasing control later must not re-emit already released keys or buttons.
        yield* viewer.input({ type: "releaseControl" });
        expect(session.send.mock.calls.filter(([method]) => method.startsWith("Input."))).toEqual(
          [],
        );
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect.each(["before-settle", "after-settle"] as const)(
  "discards a stale settle still after a newer live frame and requests a fresh crisp still (%s)",
  (completionTiming) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, tabId } = yield* ready;
        const oversized1 = makeJpeg(2560, 1600);
        const oversized2 = makeJpeg(2560, 1602);
        const staleCrisp = makeJpeg(1280, 800);
        const freshCrisp = makeJpeg(1280, 801);
        const firstShrinkEntered = Promise.withResolvers<void>();
        const finishFirstShrink = Promise.withResolvers<{ result: { value: string } }>();
        const firstCaptureCompleted = yield* Deferred.make<void>();
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => finishFirstShrink.resolve({ result: { value: staleCrisp } })),
        );
        let settleCaptures = 0;
        let interceptSettle = false;
        const originalCaptureViewport = ServerBrowserPage.captureViewport;
        const captureSpy = vi
          .spyOn(ServerBrowserPage, "captureViewport")
          .mockImplementation((...args) => {
            const promise = originalCaptureViewport(...args);
            if (interceptSettle && settleCaptures === 1) {
              return promise.finally(() => {
                Deferred.doneUnsafe(firstCaptureCompleted, Exit.void);
              });
            }
            return promise;
          });
        yield* Effect.addFinalizer(() => Effect.sync(() => captureSpy.mockRestore()));
        const context = contexts[0]!;
        const originalNewCdp = context.newCDPSession.bind(context);
        let viewerCdp: ReturnType<typeof makeSession> | undefined;
        context.newCDPSession = async (target) => {
          const cdp = await originalNewCdp(target);
          viewerCdp = cdp;
          const baseSend = cdp.send.getMockImplementation()!;
          cdp.send.mockImplementation(async (method, input) => {
            if (
              interceptSettle &&
              method === "Page.captureScreenshot" &&
              (input as { format?: string })?.format === "jpeg"
            ) {
              settleCaptures += 1;
              return { data: settleCaptures === 1 ? oversized1 : oversized2 };
            }
            if (interceptSettle && method === "Runtime.callFunctionOn") {
              if (settleCaptures === 1) {
                firstShrinkEntered.resolve();
                return await finishFirstShrink.promise;
              }
              return { result: { value: freshCrisp } };
            }
            return baseSend(method, input);
          });
          return cdp;
        };

        const viewer = yield* browser.attachViewer({
          ...viewerInput(tabId, false),
          maxWidth: 1280,
          maxHeight: 800,
          quality: 70,
        });
        yield* Stream.fromQueue(viewer.output).pipe(
          Stream.filter((item) => item._tag === "frame"),
          Stream.runHead,
        );
        yield* Queue.clear(viewer.output);
        interceptSettle = true;

        vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date", "performance"] });
        yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

        const emitAndAck = Effect.fnUntraced(function* (id: number, label: string) {
          viewerCdp!.emit("Page.screencastFrame", {
            data: Buffer.from(label).toString("base64"),
            sessionId: id,
            metadata: {},
          });
          const item = yield* Stream.fromQueue(viewer.output).pipe(
            Stream.filter((entry) => entry._tag === "frame"),
            Stream.runHead,
          );
          if (Option.isSome(item)) yield* Effect.forkScoped(item.value.ack);
          yield* Effect.promise(() => vi.advanceTimersByTimeAsync(40));
          return item;
        });

        // 4 rapid frames enter motion mode so settle will capture a crisp still.
        for (let id = 1; id <= 4; id += 1) {
          yield* emitAndAck(id, `motion-${id}`);
        }
        // Settle timer fires and begins the first crisp-recovery capture (blocked in shrink).
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));
        yield* Effect.promise(() => firstShrinkEntered.promise);
        expect(settleCaptures).toBe(1);

        // A newer live frame arrives while the settle still is still shrinking.
        const newerLive = yield* emitAndAck(5, "newer-live-after-settle");
        expect(Option.isSome(newerLive)).toBe(true);

        if (completionTiming === "after-settle") {
          // Settle timer after newerLive fires early while the stale capture is still running.
          yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));
          expect(settleCaptures).toBe(1);
        }

        // The older settle still completes now and must be discarded (not overwrite newerLive).
        finishFirstShrink.resolve({ result: { value: staleCrisp } });
        yield* Deferred.await(firstCaptureCompleted);

        if (completionTiming === "before-settle") {
          expect(settleCaptures).toBe(1);
          // Once the settle window after newerLive elapses, a fresh crisp still is captured and pushed.
          yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));
        }

        const recovered = yield* Stream.fromQueue(viewer.output).pipe(
          Stream.filter((item) => item._tag === "frame"),
          Stream.runHead,
        );
        expect(settleCaptures).toBe(2);
        expect(Option.isSome(recovered)).toBe(true);
        if (Option.isSome(recovered)) {
          expect(Buffer.from(recovered.value.data).equals(Buffer.from(freshCrisp, "base64"))).toBe(
            true,
          );
        }
      }),
    ).pipe(Effect.provide(layer)),
);
it.effect(
  "discards an in-flight settle still when a duplicate live frame arrives before capture finishes",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, broker, tabId } = yield* ready;
        const firstLive = makeJpeg(1276, 800);
        const queuedLive = makeJpeg(1280, 800);
        const staleStill = makeJpeg(1278, 800);
        const firstCaptureEntered = Promise.withResolvers<void>();
        const finishFirstCapture = Promise.withResolvers<{ data: string }>();
        const firstCaptureCompleted = yield* Deferred.make<void>();
        const secondCaptureCompleted = yield* Deferred.make<void>();
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => finishFirstCapture.resolve({ data: staleStill })),
        );
        let settleCaptures = 0;
        let interceptSettle = false;
        let viewerCdp: ReturnType<typeof makeSession> | undefined;
        const originalCaptureViewport = ServerBrowserPage.captureViewport;
        const captureSpy = vi
          .spyOn(ServerBrowserPage, "captureViewport")
          .mockImplementation((...args) => {
            const previousCaptures = settleCaptures;
            const promise = originalCaptureViewport(...args);
            if (interceptSettle && settleCaptures > previousCaptures) {
              const captureNumber = settleCaptures;
              return promise.finally(() => {
                if (captureNumber === 1) {
                  Deferred.doneUnsafe(firstCaptureCompleted, Exit.void);
                } else if (captureNumber === 2) {
                  Deferred.doneUnsafe(secondCaptureCompleted, Exit.void);
                }
              });
            }
            return promise;
          });
        yield* Effect.addFinalizer(() => Effect.sync(() => captureSpy.mockRestore()));
        const context = contexts[0]!;
        const originalNewCdp = context.newCDPSession.bind(context);
        context.newCDPSession = async (target) => {
          const cdp = await originalNewCdp(target);
          viewerCdp = cdp;
          const baseSend = cdp.send.getMockImplementation()!;
          cdp.send.mockImplementation(async (method, input) => {
            if (
              interceptSettle &&
              method === "Page.captureScreenshot" &&
              (input as { format?: string })?.format === "jpeg"
            ) {
              settleCaptures += 1;
              if (settleCaptures === 1) {
                firstCaptureEntered.resolve();
                return await finishFirstCapture.promise;
              }
              return { data: queuedLive };
            }
            return baseSend(method, input);
          });
          return cdp;
        };

        const viewer = yield* browser.attachViewer({
          ...viewerInput(tabId, false),
          maxWidth: 1280,
          maxHeight: 800,
          quality: 70,
        });
        yield* Stream.fromQueue(viewer.output).pipe(
          Stream.filter((item) => item._tag === "frame"),
          Stream.runHead,
        );
        yield* Queue.clear(viewer.output);
        interceptSettle = true;

        vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date", "performance"] });
        yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));

        // Overlapping frames set mayHaveDropped so settle runs a recovery still after queuedLive.
        viewerCdp!.emit("Page.screencastFrame", { data: firstLive, sessionId: 1, metadata: {} });
        viewerCdp!.emit("Page.screencastFrame", { data: queuedLive, sessionId: 2, metadata: {} });
        const delivered = (yield* Queue.takeAll(viewer.output)).filter(
          (item) => item._tag === "frame",
        );
        expect(delivered).toHaveLength(2);
        for (const item of delivered) yield* Effect.forkScoped(item.ack);

        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));
        yield* Effect.promise(() => firstCaptureEntered.promise);
        expect(settleCaptures).toBe(1);

        // The page returns to queuedLive while the older settle capture is still in flight.
        viewerCdp!.emit("Page.screencastFrame", { data: queuedLive, sessionId: 3, metadata: {} });
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(40));
        expect(viewerCdp!.send).toHaveBeenCalledWith("Page.screencastFrameAck", { sessionId: 3 });

        finishFirstCapture.resolve({ data: staleStill });
        yield* Deferred.await(firstCaptureCompleted);
        yield* broker.invoke({ scope, tabId, operation: "snapshot", input: {} });
        const framesAfterFirst = (yield* Queue.clear(viewer.output)).filter(
          (item) => item._tag === "frame",
        );
        expect(framesAfterFirst).toEqual([]);
        expect(settleCaptures).toBe(1);

        // Additional duplicate frames stay debounced behind the settle timer instead of spinning capture retries.
        for (let sessionId = 4; sessionId <= 13; sessionId += 1) {
          viewerCdp!.emit("Page.screencastFrame", {
            data: queuedLive,
            sessionId,
            metadata: {},
          });
          yield* Effect.promise(() => vi.advanceTimersByTimeAsync(50));
        }
        expect(settleCaptures).toBe(1);

        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(205));
        yield* Deferred.await(secondCaptureCompleted);
        yield* broker.invoke({ scope, tabId, operation: "snapshot", input: {} });
        expect(settleCaptures).toBe(2);
        const framesAfterSecond = (yield* Queue.clear(viewer.output)).filter(
          (item) => item._tag === "frame",
        );
        expect(framesAfterSecond).toEqual([]);
      }),
    ).pipe(Effect.provide(layer)),
);
it.effect(
  "streams to a read-only viewer without allowing takeover, input, or viewport changes",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, tabId } = yield* ready;
        const viewer = yield* browser.attachViewer(viewerInput(tabId, false));
        const pageSession = contexts[0]!.sessions[0]!;
        pageSession.send.mockClear();
        const session = contexts[0]!.sessions.at(-1)!;
        session.send.mockClear();
        for (const message of [
          { type: "takeControl" },
          { type: "key", action: "down", key: "a", text: "a" },
          { type: "resize", width: 390, height: 844 },
          { type: "viewport", setting: { _tag: "freeform", width: 390, height: 844 } },
        ])
          yield* viewer.input(message);
        expect(pageSession.send).not.toHaveBeenCalledWith(
          "Emulation.setVisibleSize",
          expect.anything(),
        );
        expect(session.send.mock.calls.some(([method]) => method.startsWith("Input."))).toBe(false);
        const outputs = yield* Stream.fromQueue(viewer.output).pipe(
          Stream.takeUntil((output) => output._tag === "frame"),
          Stream.runCollect,
        );
        expect(outputs).toContainEqual(
          expect.objectContaining({ _tag: "frame", data: Buffer.from("frame") }),
        );
        expect(outputs).toContainEqual(expect.objectContaining({ _tag: "viewport" }));
        expect(outputs).toContainEqual(
          expect.objectContaining({ _tag: "control", canOperate: false, controller: "agent" }),
        );
        const operator = yield* browser.attachViewer(viewerInput(tabId, true));
        yield* operator.input({ type: "takeControl" });
        yield* operator.input({ type: "text", text: "typed" });
        yield* operator.input({ type: "resize", width: 390, height: 844 });
        expect(contexts[0]!.sessions.at(-1)!.send).toHaveBeenCalledWith("Input.insertText", {
          text: "typed",
        });
        expect(pageSession.send).toHaveBeenCalledWith("Emulation.setVisibleSize", {
          width: 390,
          height: 844,
        });
        yield* operator.input({ type: "releaseControl" });
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect.each([
  { kind: "viewer", lateAnswer: false },
  { kind: "viewer", lateAnswer: true },
  { kind: "recording", lateAnswer: true },
  { kind: "recording", lateAnswer: false },
] as const)(
  "a $kind does not block snapshots after a stalled stop, with late answer: $lateAnswer",
  ({ kind, lateAnswer }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, broker, tabId } = yield* ready;
        vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
        yield* Effect.addFinalizer(() => Effect.sync(() => vi.useRealTimers()));
        const viewerScope = yield* Scope.fork(yield* Effect.scope);
        const encoder = makeEncoderPage();
        if (kind === "viewer") {
          yield* browser.attachViewer(viewerInput(tabId, false)).pipe(Scope.provide(viewerScope));
        } else {
          encoderPageOverride = encoder as unknown as Page;
          yield* broker.invoke({ scope, tabId, operation: "recordingStart", input: {} });
          encoderPageOverride = undefined;
        }
        const session = contexts[0]!.sessions.at(-1)!;
        // Keep the stop unanswered through both handoff deadlines. It either
        // answers while still attached or stays stalled until after detach.
        const stalled = Promise.withResolvers<Record<string, unknown>>();
        yield* Effect.addFinalizer(() => Effect.sync(() => stalled.resolve({})));
        const stops = yield* Queue.unbounded<void>();
        const resumes = yield* Queue.unbounded<void>();
        const send = session.send.getMockImplementation()!;
        let stalling = true;
        let stopPending = false;
        let startsBeforeStop = 0;
        session.send.mockImplementation((method, input) => {
          if (method === "Page.stopScreencast" && stalling) {
            stalling = false;
            stopPending = true;
            Queue.offerUnsafe(stops, undefined);
            return stalled.promise.finally(() => {
              stopPending = false;
            });
          }
          if (method === "Page.startScreencast") {
            if (stopPending) startsBeforeStop++;
            Queue.offerUnsafe(resumes, undefined);
          }
          return send(method, input);
        });
        const captures = () =>
          contexts[0]!.sessions.flatMap((item) =>
            item.send.mock.calls.filter(
              ([method, input]) =>
                method === "Page.captureScreenshot" &&
                (input as { format: string }).format === "png",
            ),
          ).length;
        const snapshot = broker.invoke<PreviewAutomationSnapshot>({
          scope,
          tabId,
          operation: "snapshot",
          input: {},
        });
        const first = yield* snapshot.pipe(Effect.forkScoped);
        yield* Queue.take(stops);
        expect(captures()).toBe(0);
        // The pause gives up on the stalled session and the snapshot captures without it.
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(2_000));
        expect(captures()).toBe(1);
        // Its resume waits behind the stalled stop and gives up too, releasing the tab.
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(2_000));
        expect((yield* Fiber.join(first)).accessibilityTree).toEqual(expect.any(String));
        expect(startsBeforeStop).toBe(0);
        expect(yield* Queue.size(resumes)).toBe(0);
        if (lateAnswer) {
          stalled.resolve({});
          yield* Queue.take(resumes);
          // Recovery needs no additional clock advance, and the next snapshot
          // leaves the same session streaming again.
          expect((yield* snapshot).accessibilityTree).toEqual(expect.any(String));
          expect(
            session.send.mock.calls
              .filter(
                ([method]) => method === "Page.stopScreencast" || method === "Page.startScreencast",
              )
              .at(-1)?.[0],
          ).toBe("Page.startScreencast");
          expect(startsBeforeStop).toBe(0);
        } else if (kind === "recording") {
          // Even cleanup acknowledgements may stall. Retiring the recording
          // must release the capture lock before any of these promises answer.
          // Let the pre-fix path finish cleanly if a failed assertion releases the stop.
          encoder.evaluate.mockResolvedValue({ mimeType: null, count: 0, bytes: 0 });
          session.detach.mockImplementation(() => stalled.promise.then(() => {}));
          encoder.close.mockImplementation(() => stalled.promise.then(() => {}));
          const started = yield* Queue.unbounded<void>();
          const agent = SessionControl.prototype.agent;
          using _started = vi.spyOn(SessionControl.prototype, "agent").mockImplementation(function <
            A,
          >(this: SessionControl, agentId: string, run: () => Promise<A>, deadlineMs?: number) {
            const invoke = agent.bind(this);
            return invoke(
              agentId,
              () => {
                const result = run();
                Queue.offerUnsafe(started, undefined);
                return result;
              },
              deadlineMs,
            );
          });
          const stopping = yield* broker
            .invoke<void>({
              scope,
              tabId,
              operation: "recordingStop",
              input: {},
            })
            .pipe(Effect.flip, Effect.forkScoped);
          yield* Queue.take(started);
          yield* Effect.promise(() => vi.advanceTimersByTimeAsync(2_000));
          expect(session.detach).toHaveBeenCalledTimes(1);
          expect(encoder.close).toHaveBeenCalledTimes(1);
          const queued = yield* snapshot.pipe(Effect.forkScoped);
          yield* Effect.promise(() => vi.advanceTimersByTimeAsync(2_000));
          expect(yield* Fiber.join(stopping)).toMatchObject({
            _tag: "PreviewAutomationExecutionError",
            cause: {
              _tag: "PreviewAutomationExecutionError",
              message: "The recording's screencast stop timed out; the recording was discarded.",
            },
          });
          expect((yield* Fiber.join(queued)).accessibilityTree).toEqual(expect.any(String));
          expect(captures()).toBe(2);
          const retry = yield* broker
            .invoke<void>({
              scope,
              tabId,
              operation: "recordingStop",
              input: {},
            })
            .pipe(Effect.flip);
          expect(retry).toMatchObject({
            _tag: "PreviewAutomationExecutionError",
            cause: { _tag: "PreviewAutomationRecordingNotActiveError" },
          });
          stalled.resolve({});
          yield* broker.invoke({ scope, tabId, operation: "recordingStart", input: {} });
          // Late answers from the retired recording cannot restart its session.
          expect(yield* Queue.size(resumes)).toBe(0);
          return;
        }
        yield* Scope.close(viewerScope, Exit.void);
        expect((yield* snapshot).accessibilityTree).toEqual(expect.any(String));
        expect(captures()).toBe(lateAnswer ? 3 : 2);
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect(
  "takeover waits for the running agent and revokes snapshot refs before returning control",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, broker, tabId } = yield* ready;
        const snapshot = yield* broker.invoke<PreviewAutomationSnapshot>({
          scope,
          tabId,
          operation: "snapshot",
          input: {},
        });
        const ref = /\[ref=([^\]]+)\]/.exec(String(snapshot.accessibilityTree))![1]!;
        const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
        const started = Promise.withResolvers<void>();
        const finish = Promise.withResolvers<Record<string, unknown>>();
        const session = contexts[0]!.sessions[0]!;
        session.send.mockImplementationOnce(async () => {
          started.resolve();
          return finish.promise;
        });
        const running = yield* broker
          .invoke({ scope, tabId, operation: "evaluate", input: { expression: "pending()" } })
          .pipe(Effect.forkScoped);
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => finish.resolve({ result: { value: "finished" } })),
        );
        yield* Effect.promise(() => started.promise);
        const takeover = yield* viewer.input({ type: "takeControl" }).pipe(Effect.forkScoped);
        let control = yield* Queue.take(viewer.output);
        while (control._tag !== "control" || control.controller !== "you") {
          control = yield* Queue.take(viewer.output);
        }
        const rejected = yield* broker
          .invoke<void>({ scope, tabId, operation: "evaluate", input: { expression: "racing()" } })
          .pipe(Effect.flip);
        expect(rejected).toMatchObject({
          _tag: "PreviewAutomationControlInterruptedError",
          reason: "humanControl",
        });
        finish.resolve({ result: { value: "finished" } });
        expect(yield* Fiber.join(running)).toMatchObject({ value: "finished" });
        yield* Fiber.join(takeover);
        const status = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "status",
          input: {},
        });
        expect(status.control).toMatchObject({ owner: "human", ownedByCaller: true });
        const observed = yield* broker.invoke<PreviewAutomationSnapshot>({
          scope,
          tabId,
          operation: "snapshot",
          input: {},
        });
        const observedRef = /\[ref=([^\]]+)\]/.exec(String(observed.accessibilityTree))![1]!;
        yield* viewer.input({ type: "releaseControl" });
        for (const staleRef of [ref, observedRef]) {
          const stale = yield* broker
            .invoke<void>({
              scope,
              tabId,
              operation: "click",
              input: { locator: `aria-ref=${staleRef}` },
            })
            .pipe(Effect.flip);
          expect(stale._tag).toBe("PreviewAutomationInvalidSelectorError");
        }
        expect(contexts[0]!.page.locator).not.toHaveBeenCalled();
        expect(
          yield* broker.invoke({
            scope,
            tabId,
            operation: "evaluate",
            input: { expression: "resumed()" },
          }),
        ).toMatchObject({ value: "evaluated" });
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("reports a pending dialog without evaluating the page and resolves it explicitly", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const page = contexts[0]!.page;
      yield* broker.invoke({
        scope,
        tabId,
        operation: "navigate",
        input: { url: "http://localhost:5173" },
      });
      const started = Promise.withResolvers<void>();
      const resolvedEvaluation = Promise.withResolvers<Record<string, unknown>>();
      const session = contexts[0]!.sessions[0]!;
      const send = session.send.getMockImplementation()!;
      session.send.mockImplementation(async (method, input) => {
        if (method !== "Runtime.evaluate") return send(method, input);
        started.resolve();
        return resolvedEvaluation.promise;
      });
      const blockedAction = yield* broker
        .invoke({
          scope,
          tabId,
          operation: "evaluate",
          input: { expression: 'confirm("Delete row?")' },
        })
        .pipe(Effect.forkScoped);
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => resolvedEvaluation.resolve({ result: { value: true } })),
      );
      yield* Effect.promise(() => started.promise);
      // The 4,000-character cap falls between the halves of the emoji, and of the flag.
      const message = `Delete row?${" ".repeat(3_988)}😀`;
      const defaultValue = `Delete row?${" ".repeat(3_987)}🇺🇸`;
      const dialog = {
        type: () => "confirm",
        message: () => message,
        defaultValue: () => defaultValue,
        accept: vi.fn(async () => {
          resolvedEvaluation.resolve({ result: { value: true } });
        }),
        dismiss: vi.fn(async () => {}),
      };
      page.emit("dialog", dialog);
      page.title.mockClear();
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(status.dialog).toMatchObject({
        type: "confirm",
        message: message.slice(0, 3_999),
        defaultValue: defaultValue.slice(0, 3_998),
      });
      expect(page.title).not.toHaveBeenCalled();
      expect(dialog.dismiss).not.toHaveBeenCalled();
      const reuse = yield* broker
        .invoke<void>({
          scope,
          tabId,
          operation: "open",
          input: { url: "http://localhost:5173/other" },
        })
        .pipe(Effect.flip);
      expect(reuse).toMatchObject({
        _tag: "PreviewAutomationControlInterruptedError",
        reason: "dialogPending",
      });
      expect(page.goto).toHaveBeenCalledTimes(1);
      yield* broker.invoke({ scope, tabId, operation: "dialog", input: { accept: true } });
      expect(yield* Fiber.join(blockedAction)).toMatchObject({ value: true });
      expect(dialog.accept).toHaveBeenCalledTimes(1);
      const resolved = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(resolved.dialog).toBeNull();
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect(
  "assigns a stable dialogId across reconnects for a pending JS prompt and a new dialogId for the next prompt",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, broker, tabId } = yield* ready;
        const page = contexts[0]!.page;
        const openPrompt = () => ({
          type: () => "prompt",
          message: () => "Enter token",
          defaultValue: () => "initial",
          accept: vi.fn(async () => {}),
          dismiss: vi.fn(async () => {}),
        });
        const firstDialog = openPrompt();
        page.emit("dialog", firstDialog);

        const readControlDialogId = Effect.fnUntraced(function* () {
          const viewerScope = yield* Scope.fork(yield* Effect.scope);
          const viewer = yield* browser
            .attachViewer(viewerInput(tabId, false))
            .pipe(Scope.provide(viewerScope));
          const control = yield* Stream.fromQueue(viewer.output).pipe(
            Stream.filter((item) => item._tag === "control"),
            Stream.runHead,
          );
          yield* Scope.close(viewerScope, Exit.void);
          expect(Option.isSome(control)).toBe(true);
          return Option.isSome(control) ? control.value.dialog?.dialogId : undefined;
        });

        const firstId = yield* readControlDialogId();
        const reconnectedId = yield* readControlDialogId();
        expect(firstId).toBeTypeOf("string");
        expect(reconnectedId).toBe(firstId);

        yield* broker.invoke({ scope, tabId, operation: "dialog", input: { accept: false } });
        page.emit("dialog", openPrompt());

        const secondId = yield* readControlDialogId();
        expect(secondId).toBeTypeOf("string");
        expect(secondId).not.toBe(firstId);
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

it.effect("an HTTP Basic challenge asks for credentials and sends them to Chromium", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, browser, tabId } = yield* ready;
      const page = contexts[0]!.page;
      const session = contexts[0]!.sessions[0]!;
      // Without handleAuthRequests, Chromium renders the 401 body and never asks.
      expect(session.send).toHaveBeenCalledWith(
        "Fetch.enable",
        expect.objectContaining({ handleAuthRequests: true }),
      );
      const signedIn = Promise.withResolvers<void>();
      yield* Effect.addFinalizer(() => Effect.sync(() => signedIn.resolve()));
      // Chromium holds the navigation until the challenge is answered.
      page.goto.mockImplementationOnce(async () => {
        session.emit("Fetch.authRequired", basicChallenge);
        await signedIn.promise;
      });
      yield* broker.invoke({
        scope,
        tabId,
        operation: "navigate",
        input: { url: "http://localhost:18914/" },
      });
      const pending = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(pending.dialog).toMatchObject({
        type: "auth",
        message: "http://localhost:18914 asks you to sign in. It says: test",
      });
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      expect(pending.dialog?.authChallengeId).toBeTypeOf("string");
      yield* viewer.input({ type: "dialog", accept: false, authChallengeId: "stale" });
      expect(session.send).not.toHaveBeenCalledWith("Fetch.continueWithAuth", expect.anything());
      yield* viewer.input({
        type: "dialog",
        accept: true,
        authChallengeId: pending.dialog?.authChallengeId,
        username: "tester",
        password: "hunter2",
      });
      expect(session.send).toHaveBeenCalledWith("Fetch.continueWithAuth", {
        requestId: "auth-1",
        authChallengeResponse: {
          response: "ProvideCredentials",
          username: "tester",
          password: "hunter2",
        },
      });
      expect(yield* Queue.clear(viewer.output)).toContainEqual(
        expect.objectContaining({ _tag: "control", dialog: null }),
      );
    }),
  ).pipe(Effect.provide(layer)),
);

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

it.effect("closing a tab with an unsaved-changes guard still closes it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const browser = yield* ServerBrowser.ServerBrowser;
      const broker = yield* Broker.PreviewAutomationBroker;
      yield* Effect.yieldNow;
      // A profile context is shared, so closing the tab cannot fall back to closing its context.
      const reportProfiles = yield* browser.profileReporter;
      yield* reportProfiles({
        profiles: [{ id: "profile-work", name: "Work", kind: "persistent" }],
        defaultProfileId: "profile-work",
      });
      const opened = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "open",
        input: { reuseExistingTab: false, show: false, profileId: "profile-work" },
      });
      const tabId = PreviewTabId.make(opened.tabId!);
      expect(contextRequests).toEqual([{ profileId: "profile-work", isolated: false }]);
      const page = contexts[0]!.page;
      page.beforeUnload = "guard";
      yield* broker.invoke({ scope, tabId, operation: "close", input: {} });
      // The mock raises the dialog inside `close`, so an unanswered guard leaves the page open here.
      expect(page.beforeUnloadDialog).not.toBeNull();
      expect(page.beforeUnloadDialog!.accept).toHaveBeenCalledTimes(1);
      expect(page.isClosed()).toBe(true);
      expect(page.unloadEvents).toEqual(["beforeunload", "pagehide", "visibilitychange"]);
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

it.effect("a request whose frame is not available yet is not a main navigation", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const page = contexts[0]!.page;
      const frameless = {
        url: () => "https://example.com/early",
        method: () => "GET",
        isNavigationRequest: () => true,
        frame: () => {
          throw new Error("Frame for this navigation request is not available");
        },
        failure: () => ({ errorText: "net::ERR_CONNECTION_REFUSED" }),
      };
      expect(() => page.emit("request", frameless)).not.toThrow();
      const statusAfterRequest = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(statusAfterRequest.loading).toBe(false);
      expect(() => page.emit("requestfailed", frameless)).not.toThrow();
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(status.loading).toBe(false);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect.each([
  {
    name: "hover burst before a click",
    inputs: [
      ...Array.from({ length: 40 }, (_, x) => ({
        type: "mouse",
        action: "move",
        x,
        buttons: 0,
        button: "none",
      })),
      { type: "mouse", action: "down", x: 39, buttons: 1, button: "left" },
      { type: "mouse", action: "up", x: 39, buttons: 0, button: "left" },
    ],
    expected: [
      { type: "mouseMoved", x: -1 },
      { type: "mouseMoved", x: 39 },
      { type: "mousePressed", x: 39 },
      { type: "mouseReleased", x: 39 },
    ],
  },
  {
    name: "wheel burst before a click",
    inputs: [
      ...Array.from({ length: 40 }, () => ({
        type: "wheel",
        x: 100,
        y: 200,
        deltaX: 0,
        deltaY: 12,
      })),
      { type: "mouse", action: "down", x: 100, buttons: 1, button: "left" },
      { type: "mouse", action: "up", x: 100, buttons: 0, button: "left" },
    ],
    expected: [
      { type: "mouseMoved", x: -1 },
      { type: "mouseWheel", x: 100, y: 200, deltaX: 0, deltaY: 480 },
      { type: "mousePressed", x: 100 },
      { type: "mouseReleased", x: 100 },
    ],
  },
  {
    name: "modifier changes and drag points",
    inputs: [
      { type: "mouse", action: "move", x: 1, buttons: 0, button: "none" },
      { type: "mouse", action: "move", x: 2, buttons: 0, button: "none", modifiers: 2 },
      { type: "mouse", action: "move", x: 3, buttons: 0, button: "none", modifiers: 2 },
      { type: "mouse", action: "down", x: 3, buttons: 1, button: "left" },
      { type: "mouse", action: "move", x: 4, buttons: 1, button: "left" },
      { type: "mouse", action: "move", x: 5, buttons: 1, button: "left" },
      { type: "mouse", action: "up", x: 5, buttons: 0, button: "left" },
    ],
    expected: [
      { type: "mouseMoved", x: -1 },
      { type: "mouseMoved", x: 1, modifiers: 0 },
      { type: "mouseMoved", x: 3, modifiers: 2 },
      { type: "mousePressed", x: 3 },
      { type: "mouseMoved", x: 4 },
      { type: "mouseMoved", x: 5 },
      { type: "mouseReleased", x: 5 },
    ],
  },
])("orders streamed input correctly for $name", (testCase) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      const session = contexts[0]!.sessions.at(-1)!;
      const send = session.send.getMockImplementation()!;
      const started = Promise.withResolvers<void>();
      const finish = Promise.withResolvers<void>();
      yield* Effect.addFinalizer(() => Effect.sync(() => finish.resolve()));
      session.send.mockClear();
      session.send.mockImplementationOnce(async (method, input) => {
        started.resolve();
        await finish.promise;
        return send(method, input);
      });
      const running = yield* viewer
        .input({ type: "mouse", action: "move", x: -1, button: "none", buttons: 0 })
        .pipe(Effect.forkScoped({ startImmediately: true }));
      yield* Effect.promise(() => started.promise);
      const waiting = yield* Effect.forEach(testCase.inputs, (input) =>
        viewer.input(input).pipe(Effect.forkScoped({ startImmediately: true })),
      );
      finish.resolve();
      yield* Effect.forEach([running, ...waiting], Fiber.join);
      const dispatched = session.send.mock.calls.flatMap(([method, input]) =>
        method.startsWith("Input.") ? [input] : [],
      );
      expect(dispatched).toHaveLength(testCase.expected.length);
      expect(dispatched).toMatchObject(testCase.expected);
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

it.effect("only the controlling viewer's copy and cut keys reach its clipboard", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const watcher = yield* browser.attachViewer(viewerInput(tabId, false));
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      const clipboard = (queue: typeof viewer.output) =>
        Queue.clear(queue).pipe(
          Effect.map((items) => items.filter((item) => item._tag === "clipboard")),
        );
      pageCopy = "unprompted";
      yield* viewer.input({ type: "mouse", action: "move", x: 10, y: 10 });
      yield* viewer.input({ type: "wheel", x: 10, y: 10, deltaY: 40 });
      yield* viewer.input({ type: "key", action: "down", key: "v", code: "KeyV", modifiers: 4 });
      yield* viewer.input({ type: "unknown" });
      expect(yield* clipboard(viewer.output)).toEqual([]);
      keyCopy = "copied";
      yield* viewer.input({ type: "key", action: "down", key: "c", code: "KeyC", modifiers: 4 });
      const cdp = contexts[0]!.sessions.at(-1)!;
      expect(cdp.send).toHaveBeenCalledWith(
        "Input.dispatchKeyEvent",
        expect.objectContaining({ key: "c", commands: ["copy"] }),
      );
      expect(yield* clipboard(viewer.output)).toEqual([{ _tag: "clipboard", text: "copied" }]);
      keyCopy = "cut";
      yield* viewer.input({ type: "key", action: "down", key: "x", code: "KeyX", modifiers: 2 });
      expect(yield* clipboard(viewer.output)).toEqual([{ _tag: "clipboard", text: "cut" }]);
      pageCopy = "left over";
      keyCopy = "";
      yield* viewer.input({ type: "key", action: "down", key: "c", code: "KeyC", modifiers: 4 });
      expect(yield* clipboard(viewer.output)).toEqual([]);
      expect(yield* clipboard(watcher.output)).toEqual([]);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect.each([false])(
  "a page download is saved, offered to the controller, and listed for the agent (delete fails: %s)",
  (deleteFails) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { browser, broker, tabId } = yield* ready;
        const page = contexts[0]!.page;
        const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
        yield* viewer.input({ type: "takeControl" });
        yield* Queue.clear(viewer.output);
        const fs = yield* FileSystem.FileSystem;
        const original = `${yield* fs.makeTempDirectoryScoped()}/chromium-download`;
        yield* fs.writeFileString(original, "a,b");
        const released = Promise.withResolvers<void>();
        page.emit("download", {
          failure: async () => null,
          delete: async () => {
            try {
              if (deleteFails) throw new Error("context closed");
              await NodeFSP.rm(original);
            } finally {
              released.resolve();
            }
          },
          saveAs: (path: string) => NodeFSP.copyFile(original, path),
          suggestedFilename: () => "report.csv",
          url: () => 'data:text/csv;charset="a,b",a b\'c',
        });
        let offered = yield* Queue.take(viewer.output);
        while (offered._tag !== "download") offered = yield* Queue.take(viewer.output);
        expect(offered).toMatchObject({ _tag: "download", fileName: "report.csv", sizeBytes: 3 });
        yield* Effect.promise(() => released.promise);
        expect(yield* fs.exists(original)).toBe(deleteFails);
        const file = yield* browser.openDownload({
          threadId: scope.thread.threadId,
          tabId,
          downloadId: offered.id,
        });
        expect(Option.isSome(file) && file.value.fileName).toBe("report.csv");
        expect(yield* fs.readFileString(Option.getOrThrow(file).path)).toBe("a,b");
        if ((yield* HostProcess.Platform) !== "win32") {
          expect((yield* fs.stat(Option.getOrThrow(file).path)).mode & 0o777).toBe(0o600);
        }
        const status = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "status",
          input: {},
        });
        expect(status.downloads).toEqual([
          expect.objectContaining({
            fileName: "report.csv",
            sizeBytes: 3,
            url: "data:text/csv,…",
          }),
        ]);
        expect(
          Option.isNone(
            yield* browser.openDownload({
              threadId: scope.thread.threadId,
              tabId,
              downloadId: "guess",
            }),
          ),
        ).toBe(true);
        if ((yield* HostProcess.Platform) !== "win32") {
          const folder = (yield* Path.Path).dirname(Option.getOrThrow(file).path);
          yield* fs.chmod(folder, 0o755);
          page.emit("download", {
            failure: async () => null,
            delete: async () => {},
            saveAs: (path: string) => NodeFSP.writeFile(path, "c"),
            suggestedFilename: () => "again.csv",
            url: () => "https://example.test/again.csv",
          });
          let again = yield* Queue.take(viewer.output);
          while (again._tag !== "download") again = yield* Queue.take(viewer.output);
          expect((yield* fs.stat(folder)).mode & 0o777).toBe(0o700);
        }
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("a tab showing a data: page reports its URL without the content", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const sibling = yield* broker.invoke<PreviewAutomationStatus>({
        scope: asSession("agent-b"),
        operation: "open",
        input: { reuseExistingTab: false, show: false },
      });
      yield* Effect.promise(() => contexts[1]!.page.goto("data:text/html,<p>SIBLING-SECRET</p>"));
      const manager = yield* Manager.PreviewManager;
      const events = yield* manager.subscribeEvents;
      yield* Effect.promise(() => contexts[0]!.page.goto("data:text/html,<p>SECRET-KEY</p>"));
      let event = yield* PubSub.take(events);
      while (
        event.type !== "navigated" ||
        event.tabId !== tabId ||
        event.snapshot.navStatus._tag !== "Success"
      ) {
        event = yield* PubSub.take(events);
      }
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      expect(event.snapshot.navStatus).toMatchObject({ url: "data:text/html,…" });
      expect(status.url).toBe("data:text/html,…");
      expect(status.tabs?.find((entry) => entry.tabId === tabId)?.url).toBe("data:text/html,…");
      expect(status.tabs?.find((entry) => entry.tabId === sibling.tabId)?.url).toBe(
        "data:text/html,…",
      );
      expect(JSON.stringify([event, status])).not.toContain("SECRET-KEY");
      expect(JSON.stringify([event, status])).not.toContain("SIBLING-SECRET");
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("a restarted server removes the previous run's downloads and keeps its profiles", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { stateDir } = yield* ServerConfig.ServerConfig;
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const previousTab = path.join(stateDir, "server-browser", "downloads", "previous-tab");
      const profile = path.join(stateDir, "server-browser", "profiles", "default");
      yield* fs.makeDirectory(previousTab, { recursive: true });
      yield* fs.makeDirectory(profile, { recursive: true });
      yield* fs.writeFileString(path.join(previousTab, "report.csv"), "a,b");
      yield* fs.writeFileString(path.join(profile, "Preferences"), "{}");

      yield* Layer.build(ServerBrowser.layer);

      expect(yield* fs.exists(previousTab)).toBe(false);
      expect(yield* fs.readFileString(path.join(profile, "Preferences"))).toBe("{}");
    }),
  ).pipe(Effect.provide(dependencies)),
);

it.effect("a page's file picker goes to the controller and takes its uploaded files", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { browser, tabId } = yield* ready;
      const page = contexts[0]!.page;
      const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
      yield* viewer.input({ type: "takeControl" });
      const setFiles = vi.fn(async (_files: unknown) => {});
      page.emit("filechooser", {
        isMultiple: () => false,
        element: () => fileChooserElement(".csv"),
        setFiles,
      });
      let offered = yield* Queue.take(viewer.output);
      while (offered._tag !== "fileChooser") offered = yield* Queue.take(viewer.output);
      expect(offered).toMatchObject({ multiple: false, accept: ".csv" });
      const file = (name: string) => ({ name, mimeType: "text/csv", buffer: Buffer.from(name) });
      const answer = (chooserId: string) =>
        browser.answerFileChooser({
          threadId: scope.thread.threadId,
          tabId,
          chooserId,
          files: [file("a.csv"), file("b.csv")],
        });
      expect(yield* answer("other")).toBe(false);
      expect(yield* answer(offered.id)).toBe(true);
      expect(setFiles).toHaveBeenCalledExactlyOnceWith([file("a.csv")]);
      let closed = yield* Queue.take(viewer.output);
      while (closed._tag !== "fileChooserClosed") closed = yield* Queue.take(viewer.output);
      expect(closed.id).toBe(offered.id);
      expect(yield* answer(offered.id)).toBe(false);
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

it.live("a click on a native select offers its options to the viewer and takes its choice", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // Chromium draws the select popup outside the page, so the screencast never shows it.
      const { viewer, click, output, evaluate } = yield* realSelectPage(
        `<select style="position: absolute; left: 40px; top: 60px; width: 200px; height: 30px">
          <option>One</option><option disabled>Two</option><option selected>Three</option>
          <option>${"a".repeat(149)}😀</option>
        </select>
        <script>
          for (const type of ["input", "change"])
            document.querySelector("select").addEventListener(type, () => {
              document.body.dataset.events = (document.body.dataset.events ?? "") + type + " ";
            });
        </script>`,
      );
      yield* click(140, 75);
      const offers = yield* output("selectMenu");
      expect(offers, "the viewer is offered the select's options").toEqual([
        {
          _tag: "selectMenu",
          id: expect.any(String),
          options: [
            { label: "One", disabled: false },
            { label: "Two", disabled: true },
            { label: "Three", disabled: false },
            { label: "a".repeat(149), disabled: false },
          ],
          selectedIndex: 2,
          x: 40,
          y: 60,
          width: 200,
          height: 30,
        },
      ]);
      expect(
        yield* evaluate(`document.querySelector("select").matches(":open")`),
        "the native picker stays closed",
      ).toBe(false);
      const chosen = () =>
        evaluate(
          `({ value: document.querySelector("select").value, events: document.body.dataset.events ?? "" })`,
        );
      yield* viewer.input({ type: "selectMenu", id: "unknown", index: 0 });
      expect(yield* chosen()).toEqual({ value: "Three", events: "" });
      yield* viewer.input({ type: "selectMenu", id: offers[0]!.id, index: 0 });
      expect(yield* chosen()).toEqual({ value: "One", events: "input change " });
    }),
  ).pipe(Effect.provide(layer)),
);

it.live("a viewer's input looks like a person's, and only clipboard-write is granted", () =>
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
        expect(grants, "tabs opening together share one grant").toBe(1);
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
  ["fetch", "ct.captcha-delivery.com/i.js", undefined],
  ["xhr", "geo.captcha-delivery.com/c.js", "antiBotChallenge"],
  ["fetch", "captcha-delivery.com 't':'bv'", "antiBotBlocked"],
] as const)("DataDome API %s response with %s", ([resourceType, body, reason]) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const page = contexts[0]!.page;
      page.commit("https://shop.test/");
      const settle = vi
        .spyOn(SiteHolds.prototype, "waitForChallengeSettle")
        .mockResolvedValue("clean");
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
      if (reason) {
        expect(yield* Effect.flip(action)).toMatchObject({ reason });
        expect(settle).not.toHaveBeenCalled();
      } else {
        yield* action;
        expect(settle).toHaveBeenCalledWith(tabId, "shop.test");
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
          }),
        );
        expect(closedRefused).toMatchObject({ reason: "antiBotChallenge" });
        expect(
          (yield* manager.list({ threadId: scope.thread.threadId })).sessions.find(
            (each) => each.tabId === interactiveTabId,
          )?.siteHold?.site,
        ).toBe("interactive.test");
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
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(
            Layer.mock(PeerAuthority.PeerAuthority)({
              recheckInvocation: (invocation) => Effect.succeed(invocation),
              acquirePreviewWatchAuthority: () => Effect.succeed(Effect.void),
            }),
          ),
        ),
      ),
    ),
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
      }).pipe(
        Effect.provide(
          layer.pipe(
            Layer.provide(
              Layer.mock(PeerAuthority.PeerAuthority)({
                recheckInvocation: (invocation) => Effect.succeed(invocation),
                acquirePreviewWatchAuthority: () => Effect.succeed(Effect.void),
              }),
            ),
          ),
        ),
      ),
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

it.effect("a desktop tab reports the size the desktop draws after a resize", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const failReads = () => Promise.reject(new Error("Cannot find context with specified id"));
      desktopSizeAnswer = failReads;
      desktopRendersNext = true;
      // Agent-opened tabs run in the server browser, so a human tab is the desktop one.
      const opened = yield* manager.open({ threadId: scope.thread.threadId, runtime: "server" });
      const tabId = PreviewTabId.make(opened.tabId);
      yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId,
        operation: "status",
        input: {},
      });
      const { context } = desktopConnections.at(-1)!;
      const cdp = context.sessions[0]!;
      const events = yield* manager.subscribeEvents;
      const status = broker
        .invoke<PreviewAutomationStatus>({ scope, tabId, operation: "status", input: {} })
        .pipe(Effect.map((result) => result.viewport));
      // The desktop draws the new size once the session update reaches it.
      const resize = (input: Record<string, unknown>, width: number, height: number) =>
        Effect.gen(function* () {
          const result = yield* broker
            .invoke<PreviewAutomationResizeResult>({ scope, tabId, operation: "resize", input })
            .pipe(Effect.forkScoped);
          let event = yield* PubSub.take(events);
          while (event.type !== "resized" || event.tabId !== tabId) {
            event = yield* PubSub.take(events);
          }
          Object.assign(context.cssViewport, { width, height });
          yield* Effect.promise(() => cdp.emitAsync("Page.frameResized"));
          return (yield* Fiber.join(result)).viewport;
        });

      // A size no read measured after the resize is unknown, never a default or the last one.
      expect(
        yield* resize({ mode: "freeform", width: 900, height: 600 }, 900, 600),
      ).toBeUndefined();
      // A hidden guest takes the new size only while the desktop paints it, which a capture asks for.
      expect(cdp.send).toHaveBeenCalledWith(
        "Page.captureScreenshot",
        expect.objectContaining({ clip: expect.anything() }),
      );
      desktopSizeAnswer = null;
      expect(yield* resize({ mode: "freeform", width: 1280, height: 760 }, 1280, 760)).toEqual({
        width: 1280,
        height: 760,
      });
      desktopSizeAnswer = failReads;
      expect(yield* status).toEqual({ width: 1280, height: 760 });
      expect(
        yield* resize({ mode: "freeform", width: 1000, height: 700 }, 1000, 700),
      ).toBeUndefined();
      desktopSizeAnswer = null;
      // A page can keep another size than the fixed one asked for; both report the page's.
      expect(yield* resize({ mode: "freeform", width: 844, height: 390 }, 560, 760)).toEqual({
        width: 560,
        height: 760,
      });
      expect(yield* status).toEqual({ width: 560, height: 760 });
      const unpainted = Promise.withResolvers<void>();
      heldStill = () => unpainted.promise;
      // Fill asks for no size, so a page that keeps its size without a resize is not undrawn.
      const kept = yield* broker
        .invoke<PreviewAutomationResizeResult>({
          scope,
          tabId,
          operation: "resize",
          input: { mode: "fill" },
        })
        .pipe(Effect.forkScoped);
      let keptEvent = yield* PubSub.take(events);
      while (keptEvent.type !== "resized" || keptEvent.tabId !== tabId) {
        keptEvent = yield* PubSub.take(events);
      }
      yield* TestClock.adjust("1 second");
      expect((yield* Fiber.join(kept)).viewport).toEqual({ width: 560, height: 760 });
      // A desktop that never draws the new size, such as a minimized window, fails the resize.
      const undrawn = yield* broker
        .invoke<PreviewAutomationResizeResult>({
          scope,
          tabId,
          operation: "resize",
          input: { mode: "freeform", width: 1440, height: 900 },
        })
        .pipe(Effect.exit, Effect.forkScoped);
      let undrawnEvent = yield* PubSub.take(events);
      while (undrawnEvent.type !== "resized" || undrawnEvent.tabId !== tabId) {
        undrawnEvent = yield* PubSub.take(events);
      }
      yield* TestClock.adjust("1 second");
      expect(Exit.isFailure(yield* Fiber.join(undrawn))).toBe(true);
      // The same size again still waits for a draw rather than reporting the old size.
      const retried = yield* broker
        .invoke<PreviewAutomationResizeResult>({
          scope,
          tabId,
          operation: "resize",
          input: { mode: "freeform", width: 1440, height: 900 },
        })
        .pipe(Effect.exit, Effect.forkScoped);
      let retriedEvent = yield* PubSub.take(events);
      while (retriedEvent.type !== "resized" || retriedEvent.tabId !== tabId) {
        retriedEvent = yield* PubSub.take(events);
      }
      yield* TestClock.adjust("1 second");
      expect(Exit.isFailure(yield* Fiber.join(retried))).toBe(true);
      heldStill = null;
      unpainted.resolve();
      expect(yield* resize({ mode: "fill" }, 1234, 700)).toEqual({ width: 1234, height: 700 });
      // No page resize or load since that read, so status answers without reading again.
      let reads = 0;
      desktopSizeAnswer = async () => {
        reads += 1;
        return { result: { value: { width: 1, height: 1 } } };
      };
      expect(yield* status).toEqual({ width: 1234, height: 700 });
      expect(reads).toBe(0);
      // A status during a read waits for it rather than answer the size before it.
      const pending = yield* Queue.unbounded<PromiseWithResolvers<Record<string, unknown>>>();
      const heldAnswer = () => {
        const read = Promise.withResolvers<Record<string, unknown>>();
        Queue.offerUnsafe(pending, read);
        return read.promise;
      };
      desktopSizeAnswer = heldAnswer;
      const answer = (width: number, height: number) => ({ result: { value: { width, height } } });
      const refill = broker
        .invoke<PreviewAutomationResizeResult>({
          scope,
          tabId,
          operation: "resize",
          input: { mode: "fill" },
        })
        .pipe(
          Effect.map((result) => result.viewport),
          Effect.forkScoped,
        );
      // Status reads the URL just before it picks the size.
      const url = context.page.url();
      using urlRead = vi.spyOn(context.page, "url");
      const startStatus = Effect.gen(function* () {
        const started = Promise.withResolvers<void>();
        urlRead.mockImplementationOnce(() => {
          started.resolve();
          return url;
        });
        const fiber = yield* Effect.forkScoped(status);
        yield* Effect.promise(() => started.promise);
        return fiber;
      });
      const filled = yield* refill;
      const read = yield* Queue.take(pending);
      const during = yield* startStatus;
      read.resolve(answer(1100, 650));
      expect(yield* Fiber.join(during)).toEqual({ width: 1100, height: 650 });
      expect(yield* Fiber.join(filled)).toEqual({ width: 1100, height: 650 });
      // A page resize during that read makes its answer old: status reads again, and the
      // resize result has no size.
      const outdated = yield* refill;
      const oldRead = yield* Queue.take(pending);
      const later = yield* startStatus;
      yield* Effect.promise(() => cdp.emitAsync("Page.frameResized"));
      desktopSizeAnswer = async () => answer(1000, 600);
      oldRead.resolve(answer(1100, 650));
      expect(yield* Fiber.join(later)).toEqual({ width: 1000, height: 600 });
      expect(yield* Fiber.join(outdated)).toBeUndefined();
      // So does a load during that read, which may have measured the page before it.
      desktopSizeAnswer = heldAnswer;
      const reloaded = yield* refill;
      const pageRead = yield* Queue.take(pending);
      const navigated = yield* startStatus;
      yield* Effect.promise(() => cdp.emitAsync("Page.loadEventFired"));
      desktopSizeAnswer = async () => answer(900, 560);
      pageRead.resolve(answer(1000, 600));
      expect(yield* Fiber.join(navigated)).toEqual({ width: 900, height: 560 });
      expect(yield* Fiber.join(reloaded)).toBeUndefined();
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("tells a desktop tab's viewers when the desktop closes a dialog", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { viewer, context, cdp } = yield* openDesktopViewer;
      context.page.emit("dialog", {
        type: () => "beforeunload",
        message: () => "",
        defaultValue: () => "",
        accept: async () => undefined,
        dismiss: async () => undefined,
      });
      expect(yield* Queue.clear(viewer.output)).toContainEqual(
        expect.objectContaining({
          _tag: "control",
          dialog: expect.objectContaining({ type: "beforeunload" }),
        }),
      );
      // The person at the desktop answered it there, so no viewer did.
      yield* Effect.promise(() => cdp.emitAsync("Page.javascriptDialogClosed"));
      expect(yield* Queue.clear(viewer.output)).toContainEqual(
        expect.objectContaining({ _tag: "control", dialog: null }),
      );
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("a stalled desktop viewer still gets its size, control and reconnect", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { tabId, viewer, context, resize } = yield* openDesktopViewer;
      const output =
        viewer.output as unknown as Queue.Queue<ServerBrowser.ServerBrowserViewerOutput>;
      // Ready once the sizes measured on attach and on a first resize both arrived.
      yield* resize(1920, 1080);
      expect(viewportSizes(yield* Queue.takeAll(viewer.output))).toEqual([
        "1920x1080",
        "1920x1080",
      ]);
      yield* Effect.promise(() => desktopDetachReady.promise);
      yield* viewer.input({ type: "takeControl" });
      context.page.emit("filechooser", {
        isMultiple: () => false,
        element: () => fileChooserElement(".csv"),
        setFiles: vi.fn(async () => {}),
      });
      let chooser = yield* Queue.take(viewer.output);
      while (chooser._tag !== "fileChooser") chooser = yield* Queue.take(viewer.output);
      yield* Queue.clear(viewer.output);
      // A resize compacts a full backlog but keeps control, the open picker and
      // one-time notifications in order.
      yield* viewer.input({ type: "takeControl" });
      const notifications: Array<ServerBrowser.ServerBrowserViewerOutput> = [
        { _tag: "fileChooserClosed", id: "chooser-0" },
        { _tag: "popup", tabId: "popup-1" },
        { _tag: "download", id: "download-1", fileName: "report.csv", sizeBytes: 3 },
        { _tag: "clipboard", text: "copied" },
      ];
      for (const item of notifications) Queue.offerUnsafe(output, item);
      let acked = stallViewer(viewer);
      yield* resize(1000, 600);
      expect(yield* Queue.takeAll(viewer.output)).toEqual([
        chooser,
        ...notifications,
        expect.objectContaining({ _tag: "control", controller: "you" }),
        { _tag: "viewport", width: 1000, height: 600 },
      ]);
      yield* acked;
      // A control change keeps only the newest size.
      yield* resize(900, 500);
      yield* resize(1200, 700);
      acked = stallViewer(viewer);
      yield* viewer.input({ type: "releaseControl" });
      expect(yield* Queue.takeAll(viewer.output)).toEqual([
        expect.objectContaining({ _tag: "control", controller: "unclaimed" }),
        { _tag: "viewport", width: 1200, height: 700 },
      ]);
      yield* acked;
      // Notifications that no longer fit go oldest first, never the size.
      let copies = 0;
      while (Queue.offerUnsafe(output, { _tag: "clipboard", text: `copy ${copies}` })) copies++;
      yield* resize(1000, 600);
      const compacted = yield* Queue.takeAll(viewer.output);
      expect(compacted.at(0)).toEqual({ _tag: "clipboard", text: "copy 1" });
      expect(compacted.at(-1)).toEqual({ _tag: "viewport", width: 1000, height: 600 });
      // The desktop takes the page back; a resize after it cannot bury the reconnect.
      acked = stallViewer(viewer);
      desktopDetaches.emit("detach", { threadId: scope.thread.threadId, tabId });
      yield* Effect.promise(() => desktopReleased.promise);
      yield* resize(1000, 600);
      expect(yield* Queue.takeAll(viewer.output)).toEqual([{ _tag: "reconnect" }]);
      yield* acked;
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("the tab the desktop shows is visible and picked for agents without a tab", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const broker = yield* Broker.PreviewAutomationBroker;
      const manager = yield* Manager.PreviewManager;
      yield* ServerBrowser.ServerBrowser;
      yield* Effect.yieldNow;
      const openDesktopTab = Effect.fn("openDesktopTab")(function* (url: string) {
        desktopRendersNext = true;
        const opened = yield* manager.open({
          threadId: scope.thread.threadId,
          url,
          runtime: "server",
        });
        const tabId = PreviewTabId.make(opened.tabId);
        yield* broker.invoke({ scope, tabId, operation: "status", input: {} });
        return tabId;
      });
      const recentTab = yield* openDesktopTab("http://localhost:5173/recent");
      const shownTab = yield* openDesktopTab("http://localhost:5173/shown");
      // Opened first and used last, so recency or insertion order alone picks it.
      yield* broker.invoke({ scope, tabId: recentTab, operation: "status", input: {} });

      shownDesktopTabs.add(shownTab);
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope: asSession("agent-b"),
        operation: "status",
        input: {},
      });
      expect(status).toMatchObject({
        tabId: shownTab,
        visible: true,
        tabs: [
          expect.objectContaining({ tabId: recentTab, visible: false }),
          expect.objectContaining({ tabId: shownTab, visible: true }),
        ],
      });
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

it.effect(
  "agents read a human's tab with no arguments and act on it only while nobody drives",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const browser = yield* ServerBrowser.ServerBrowser;
        const broker = yield* Broker.PreviewAutomationBroker;
        const manager = yield* Manager.PreviewManager;
        yield* Effect.yieldNow;
        const opened = yield* manager.open({
          threadId: scope.thread.threadId,
          url: "http://localhost:5173/mine",
          runtime: "server",
        });
        const tabId = PreviewTabId.make(opened.tabId);
        const viewer = yield* browser.attachViewer(viewerInput(tabId, true));
        const status = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "status",
          input: {},
        });
        expect(status).toMatchObject({
          tabId,
          control: { owner: "human", ownedByCaller: false },
        });
        expect(status.tabs).toEqual([
          expect.objectContaining({ tabId, owner: "human", ownedByCaller: false, visible: true }),
        ]);
        const evaluated = yield* broker
          .invoke<void>({ scope, operation: "evaluate", input: { expression: "read()" } })
          .pipe(Effect.flip);
        expect(evaluated).toMatchObject({
          _tag: "PreviewAutomationControlInterruptedError",
          reason: "humanControl",
        });
        yield* broker.invoke<PreviewAutomationSnapshot>({
          scope,
          tabId,
          operation: "snapshot",
          input: {},
        });
        const refused = yield* broker
          .invoke<void>({
            scope,
            tabId,
            operation: "navigate",
            input: { url: "http://localhost:5173/agent" },
          })
          .pipe(Effect.flip);
        expect(refused).toMatchObject({
          _tag: "PreviewAutomationControlInterruptedError",
          reason: "humanControl",
        });
        yield* viewer.input({ type: "releaseControl" });
        const released = yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "status",
          input: {},
        });
        expect(released.control).toMatchObject({ owner: "unclaimed", ownedByCaller: false });
        yield* broker.invoke({
          scope,
          tabId,
          operation: "navigate",
          input: { url: "http://localhost:5173/agent" },
        });
        expect(contexts[0]!.page.goto).toHaveBeenCalledWith(
          "http://localhost:5173/agent",
          expect.anything(),
        );
        yield* viewer.input({ type: "takeControl" });
        const retaken = yield* broker
          .invoke<void>({ scope, tabId, operation: "press", input: { key: "Enter" } })
          .pipe(Effect.flip);
        expect(retaken).toMatchObject({ reason: "humanControl" });
      }),
    ).pipe(Effect.provide(layer)),
);

it.effect("preview_open reports a tab it shows as visible once the client attaches", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const browser = yield* ServerBrowser.ServerBrowser;
      const broker = yield* Broker.PreviewAutomationBroker;
      const manager = yield* Manager.PreviewManager;
      const events = yield* manager.subscribeEvents;
      yield* Effect.yieldNow;
      // Like a real client, the stream attaches asynchronously after the reveal request arrives.
      yield* Effect.gen(function* () {
        let event;
        do event = yield* PubSub.take(events);
        while (event.type !== "navigated" || !event.snapshot.revealRequest);
        yield* browser.attachViewer(viewerInput(event.tabId, false)).pipe(Effect.forkScoped);
      }).pipe(Effect.forkScoped);

      const opened = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "open",
        input: { reuseExistingTab: false, open: true },
      });

      expect(opened.visible).toBe(true);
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
      expect(contexts[0]!.page.close).toHaveBeenCalled();
      expect(contexts[1]!.page.close).toHaveBeenCalled();
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        tabId: watched.tabId!,
        operation: "status",
        input: {},
      });
      expect(status.tabs?.map((tab) => tab.tabId).toSorted()).toEqual(
        [watched.tabId, controlled.tabId, human.tabId].toSorted(),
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

it.effect("browser automation stays available without an open tab", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const emptyScope = {
        ...scope,
        thread: { ...scope.thread, threadId: ThreadId.make("empty-browser-thread") },
      };
      const empty = yield* broker.invoke<PreviewAutomationStatus>({
        scope: emptyScope,
        operation: "status",
        input: {},
      });
      expect(empty).toMatchObject({ available: true, visible: false, tabId: null });
      yield* broker.invoke({ scope, tabId, operation: "close", input: {} });
      const closed = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "status",
        input: {},
      });
      expect(closed).toMatchObject({ available: true, visible: false, tabId: null });
      expect(contexts).toHaveLength(1);
      const reopened = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "open",
        input: { open: false },
      });
      expect(reopened.available).toBe(true);
      expect(reopened.tabId).not.toBeNull();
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

it.effect(
  "preview_open picks a reported profile by id or name and defaults to the reported one",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const browser = yield* ServerBrowser.ServerBrowser;
        const broker = yield* Broker.PreviewAutomationBroker;
        const manager = yield* Manager.PreviewManager;
        yield* Effect.yieldNow;
        const reportProfiles = yield* browser.profileReporter;
        yield* reportProfiles({
          profiles: [{ id: "profile-work", name: "Work", kind: "persistent" }],
          defaultProfileId: "profile-work",
        });
        const openWith = (profileId?: string) =>
          broker.invoke<PreviewAutomationStatus>({
            scope,
            operation: "open",
            input: {
              reuseExistingTab: false,
              show: false,
              ...(profileId === undefined ? {} : { profileId }),
            },
          });
        const byDefault = yield* openWith();
        const byName = yield* openWith("WORK");
        const byId = yield* openWith("incognito");
        const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
        const profileOf = (tabId: string | null) =>
          sessions.find((session) => session.tabId === tabId)?.profileId;
        expect(profileOf(byDefault.tabId)).toBe("profile-work");
        expect(profileOf(byName.tabId)).toBe("profile-work");
        expect(profileOf(byId.tabId)).toBe("incognito");
        expect(contextRequests).toEqual([
          { profileId: "profile-work", isolated: false },
          { profileId: "profile-work", isolated: false },
          { profileId: "incognito", isolated: true },
        ]);
        expect(byDefault).toMatchObject({
          defaultProfileId: "profile-work",
          profiles: [
            { id: "default", name: "Default" },
            { id: "incognito", name: "Incognito", incognito: true },
            { id: "profile-work", name: "Work" },
          ],
        });
        const unknown = yield* openWith("Personal").pipe(Effect.flip);
        expect(unknown).toMatchObject({
          _tag: "PreviewAutomationExecutionError",
          reason:
            'No browser profile is named "Personal". Use one of: Default (id default), Incognito (id incognito), Work (id profile-work).',
        });
      }),
    ).pipe(Effect.provide(layer)),
);

// Holds the next profile save at its temp-file cleanup, after the rename, until released.
const gateSaveCleanup = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const cleanupStarted = yield* Deferred.make<void>();
  const releaseCleanup = yield* Deferred.make<void>();
  let paused = false;
  return {
    cleanupStarted,
    releaseCleanup,
    pauseNext: () => {
      paused = true;
    },
    fs: FileSystem.FileSystem.of({
      ...fs,
      remove: (target, options) =>
        fs.remove(target, options).pipe(
          Effect.tap(() => {
            if (!paused) return Effect.void;
            paused = false;
            return Deferred.succeed(cleanupStarted, undefined).pipe(
              Effect.andThen(Deferred.await(releaseCleanup)),
            );
          }),
        ),
    }),
  };
});

it.effect(
  "an agent opens a reported profile after a restart, before any client reports again",
  () =>
    Effect.gen(function* () {
      const gate = yield* gateSaveCleanup;
      const persistent = (name: string) =>
        ({ id: `profile-${name.toLowerCase()}`, name, kind: "persistent" }) as const;
      // Together the two clients report more profiles than one report may hold.
      const fromA = [
        persistent("Work"),
        ...Array.from({ length: 12 }, (_, n) => persistent(`A${n}`)),
      ];
      const fromB = [
        persistent("Shared"),
        ...Array.from({ length: 12 }, (_, n) => persistent(`B${n}`)),
      ];
      yield* Effect.gen(function* () {
        const browser = yield* ServerBrowser.ServerBrowser;
        const clientA = yield* Scope.make();
        const reportFromA = yield* browser.profileReporter.pipe(
          Effect.provideService(Scope.Scope, clientA),
        );
        const reportFromB = yield* browser.profileReporter;
        const reportFromC = yield* browser.profileReporter;
        yield* reportFromA({ profiles: fromA, defaultProfileId: "profile-work" });
        gate.pauseNext();
        const savingB = yield* reportFromB({
          profiles: fromB,
          defaultProfileId: "profile-shared",
        }).pipe(Effect.forkScoped({ startImmediately: true }));
        // A save that ends without reaching the gate fails the test instead of hanging it.
        yield* Effect.raceFirst(
          Deferred.await(gate.cleanupStarted),
          Fiber.join(savingB).pipe(
            Effect.andThen(Effect.die("save finished before the cleanup gate")),
          ),
        );
        // C's save waits behind B's while the client that reported Work disconnects, as at shutdown.
        const savingC = yield* reportFromC({
          profiles: [],
          defaultProfileId: "profile-shared",
        }).pipe(Effect.forkScoped({ startImmediately: true }));
        yield* Scope.close(clientA, Exit.void);
        yield* Deferred.succeed(gate.releaseCleanup, undefined);
        yield* Fiber.join(savingB);
        yield* Fiber.join(savingC);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.fresh(ServerBrowser.layer).pipe(
            Layer.provide(Layer.succeed(FileSystem.FileSystem, gate.fs)),
          ),
        ),
      );

      const restarted = yield* Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        yield* ServerBrowser.ServerBrowser;
        yield* Effect.yieldNow;
        return yield* broker.invoke<PreviewAutomationStatus>({
          scope,
          operation: "open",
          input: { reuseExistingTab: false, show: false, profileId: "Work" },
        });
      }).pipe(Effect.provide(Layer.fresh(ServerBrowser.layer)));

      expect(contextRequests).toEqual([{ profileId: "profile-work", isolated: false }]);
      expect(restarted.tabs).toMatchObject([{ profileId: "profile-work" }]);
      expect(restarted).toMatchObject({
        defaultProfileId: "profile-shared",
        profiles: [
          { id: "default", name: "Default" },
          { id: "incognito", name: "Incognito", incognito: true },
          ...[...fromA, ...fromB].map(({ id, name }) => ({ id, name })),
        ],
      });
    }).pipe(Effect.provide(dependencies)),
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

it.effect("failed session and browser launches release capacity, as does closing a tab", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const manager = yield* Manager.PreviewManager;
      const open = broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "open",
        input: { reuseExistingTab: false, show: false },
      });
      for (let count = 1; count < 7; count++) yield* open;
      const failSession = vi
        .spyOn(manager, "open")
        .mockImplementationOnce(() => Effect.die(new Error("session creation failed")));
      yield* Effect.addFinalizer(() => Effect.sync(() => failSession.mockRestore()));
      expect(yield* open.pipe(Effect.result)).toMatchObject({ _tag: "Failure" });
      failSession.mockRestore();
      const events = yield* manager.subscribeEvents;
      contextFailure = new Error("Chromium launch failed");
      expect(yield* open.pipe(Effect.result)).toMatchObject({ _tag: "Failure" });
      let failedSession = yield* PubSub.take(events);
      while (failedSession.type !== "opened") failedSession = yield* PubSub.take(events);
      // A failed launch must not leave a session a viewer can relaunch past the budget.
      expect((yield* manager.list({ threadId: scope.thread.threadId })).sessions).toHaveLength(7);
      contextFailure = null;
      pageSetupFailure = new Error("Target page, context or browser has been closed");
      expect(yield* open.pipe(Effect.result)).toMatchObject({ _tag: "Failure" });
      pageSetupFailure = null;
      // Setup that fails after the page exists must not leave the page or its context open.
      expect(contexts.at(-1)!.close).toHaveBeenCalled();
      expect(contexts.at(-1)!.page.isClosed()).toBe(true);
      expect((yield* manager.list({ threadId: scope.thread.threadId })).sessions).toHaveLength(7);
      expect((yield* open).available).toBe(true);
      expect(yield* open.pipe(Effect.flip)).toMatchObject({ reason: "tabLimit" });
      expect(
        yield* broker
          .invoke<PreviewAutomationStatus>({
            scope,
            tabId: PreviewTabId.make(failedSession.tabId),
            operation: "open",
            input: { show: false },
          })
          .pipe(Effect.flip),
      ).toMatchObject({ _tag: "PreviewAutomationTabNotFoundError" });
      const browser = yield* ServerBrowser.ServerBrowser;
      expect(
        yield* browser.attachViewer(viewerInput(failedSession.tabId, false)).pipe(Effect.flip),
      ).toMatchObject({ _tag: "ServerBrowserTabNotFoundError" });
      yield* broker.invoke({ scope, tabId, operation: "close", input: {} });
      expect((yield* open).available).toBe(true);
      const status = yield* broker.invoke<PreviewAutomationStatus>({
        scope,
        operation: "status",
        input: {},
      });
      expect(status.tabs).toHaveLength(8);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("a full server takes back the slot of the longest idle agent tab nobody views", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const broker = yield* Broker.PreviewAutomationBroker;
      const manager = yield* Manager.PreviewManager;
      yield* ServerBrowser.ServerBrowser;
      yield* Effect.yieldNow;
      const now = vi.spyOn(Date, "now").mockReturnValue(0);
      yield* Effect.addFinalizer(() => Effect.sync(() => now.mockRestore()));
      const threadIds = new Set<ThreadId>();
      const listAll = Effect.forEach(threadIds, (threadId) => manager.list({ threadId })).pipe(
        Effect.map((lists) => lists.flatMap((list) => list.sessions)),
      );
      const open = (providerSessionId: string) => {
        const agentScope = asAgent(providerSessionId);
        threadIds.add(agentScope.thread.threadId);
        return broker.invoke<PreviewAutomationStatus>({
          scope: agentScope,
          operation: "open",
          input: { reuseExistingTab: false, show: false },
        });
      };
      const opened: Array<string> = [];
      const closedTabs: Array<string> = [];
      const releases = yield* Queue.unbounded<string>();
      for (let index = 0; index < 32; index++) {
        now.mockReturnValue(index);
        // The first tab is alone in its thread so a read marks just that tab as used.
        const agent = index === 0 ? "agent-first" : `agent-${Math.floor(index / 8)}`;
        const { tabId } = yield* open(agent);
        opened.push(tabId!);
        contexts.at(-1)!.page.on("close", () => {
          closedTabs.push(tabId!);
          Queue.offerUnsafe(releases, tabId!);
        });
      }

      now.mockReturnValue(100);
      yield* broker.invoke<PreviewAutomationStatus>({
        scope: asAgent("agent-first"),
        operation: "status",
        tabId: PreviewTabId.make(opened[0]!),
        input: {},
      });

      // Inside the idle window every server tab keeps its slot.
      now.mockReturnValue(29 * 60 * 1000);
      expect(yield* open("agent-new").pipe(Effect.flip)).toMatchObject({ reason: "tabLimit" });
      expect(closedTabs).toEqual([]);

      now.mockReturnValue(31 * 60 * 1000);
      // A session at its own limit couldn't use a freed slot, so nothing closes for it.
      expect(yield* open("agent-3").pipe(Effect.flip)).toMatchObject({ reason: "tabLimit" });
      expect(closedTabs).toEqual([]);
      // Tabs a desktop window shows keep their slots however long they sit idle.
      for (const tabId of opened) shownDesktopTabs.add(tabId);
      expect(yield* open("agent-new").pipe(Effect.flip)).toMatchObject({ reason: "tabLimit" });
      expect(closedTabs).toEqual([]);
      shownDesktopTabs.clear();
      shownDesktopTabs.add(opened[1]!);
      contexts[2]!.page.beforeUnload = "listen";
      const events = yield* manager.subscribeEvents;
      const fresh = yield* open("agent-new");
      expect(fresh.tabId).toBeDefined();
      expect(yield* Queue.take(releases)).toBe(opened[2]);
      expect(contexts[2]!.page.unloadEvents).toEqual([
        "beforeunload",
        "pagehide",
        "visibilitychange",
      ]);
      yield* Stream.fromSubscription(events).pipe(
        Stream.filter((event) => event.type === "closed" && event.tabId === opened[2]),
        Stream.runHead,
      );
      expect(closedTabs).toEqual([opened[2]]);
      const sessions = yield* listAll;
      expect(sessions.map((session) => session.tabId).toSorted()).toEqual(
        [...opened.filter((tabId) => tabId !== opened[2]), fresh.tabId!].toSorted(),
      );

      // A second open must reclaim a different tab while the first page is unloading.
      const closingPage = contexts[3]!.page;
      closingPage.beforeUnload = "listen";
      closingPage.unloadGate = Promise.withResolvers<void>();
      const closeRequests = yield* Queue.unbounded<void>();
      const close = manager.close;
      const closeSpy = vi
        .spyOn(manager, "close")
        .mockImplementation((input) =>
          Queue.offer(closeRequests, undefined).pipe(Effect.andThen(close(input))),
        );
      yield* Effect.addFinalizer(() => Effect.sync(() => closeSpy.mockRestore()));
      const firstOpen = yield* open("agent-concurrent").pipe(Effect.forkScoped);
      yield* Queue.take(closeRequests);
      const secondOpen = yield* open("agent-concurrent").pipe(Effect.forkScoped);
      yield* Queue.take(closeRequests);
      closingPage.unloadGate.resolve();
      const concurrent = yield* Effect.all([Fiber.join(firstOpen), Fiber.join(secondOpen)]);
      expect(concurrent.every((status) => status.available)).toBe(true);
      const remaining = yield* listAll;
      expect(remaining).toHaveLength(32);
      const closedBeforeReturn = yield* Deferred.make<void>();
      const finishClose = yield* Deferred.make<void>();
      let heldClose = false;
      closeSpy.mockImplementation((input) => {
        const hold = !heldClose;
        heldClose = true;
        return close(input).pipe(
          Effect.andThen(
            hold
              ? Deferred.succeed(closedBeforeReturn, undefined).pipe(
                  Effect.andThen(Deferred.await(finishClose)),
                )
              : Effect.void,
          ),
        );
      });
      const reclaimingOpen = yield* open("agent-reclaiming").pipe(Effect.forkScoped);
      yield* Deferred.await(closedBeforeReturn);
      const takingFreedSlot = yield* open("agent-taking-free-slot");
      expect(takingFreedSlot.available).toBe(true);
      yield* Deferred.succeed(finishClose, undefined);
      expect((yield* Fiber.join(reclaimingOpen)).available).toBe(true);
      expect(yield* listAll).toHaveLength(32);
      expect(remaining.some((session) => session.tabId === opened[3])).toBe(false);
      expect(remaining.some((session) => session.tabId === opened[4])).toBe(false);
    }),
  ).pipe(Effect.provide(layer)),
);

const certificateError = {
  url: "https://device.local/",
  code: -202,
  description: "ERR_CERT_AUTHORITY_INVALID",
};
const dataUrl = `data:text/html,${"PAYLOAD".repeat(300)}`;

it.effect("reports why a page failed to load while the tab shows the error page", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { broker, tabId } = yield* ready;
      const page = contexts[0]!.page;
      const request = {
        url: () => certificateError.url,
        method: () => "GET",
        isNavigationRequest: () => true,
        frame: () => page,
        failure: () => ({ errorText: "net::ERR_CERT_AUTHORITY_INVALID" }),
      };
      const status = () =>
        broker.invoke<PreviewAutomationStatus>({ scope, tabId, operation: "status", input: {} });
      const snapshot = () =>
        broker.invoke<PreviewAutomationSnapshot>({
          scope,
          tabId,
          operation: "snapshot",
          input: {},
        });
      expect(yield* status()).not.toHaveProperty("loadError");
      expect(yield* snapshot()).not.toHaveProperty("loadError");
      page.emit("request", request);
      page.emit("requestfailed", request);
      page.url = () => "chrome-error://chromewebdata/";
      expect(yield* status()).toMatchObject({
        url: certificateError.url,
        loadError: certificateError,
      });
      expect(yield* snapshot()).toMatchObject({
        url: certificateError.url,
        loadError: certificateError,
      });

      const subframeRequest = {
        ...request,
        url: () => "https://frame.local/",
        frame: () => ({}),
      };
      page.emit("request", subframeRequest);
      page.emit("requestfailed", subframeRequest);
      expect(yield* status()).toMatchObject({
        url: certificateError.url,
        loadError: certificateError,
      });

      // Clearing must happen before the next navigation replaces the error page.
      page.emit("request", { ...request, url: () => "https://device.local/login" });
      expect(yield* status()).not.toHaveProperty("loadError");
      expect(yield* snapshot()).not.toHaveProperty("loadError");

      const dataRequest = { ...request, url: () => dataUrl };
      page.emit("request", dataRequest);
      page.emit("requestfailed", dataRequest);
      expect((yield* status()).loadError?.url).toBe("data:text/html,…");
      initialNavigation = async () => {
        page.emit("request", request);
        page.emit("requestfailed", request);
      };
      const error = yield* broker
        .invoke<PreviewAutomationStatus>({
          scope,
          tabId,
          operation: "navigate",
          input: { url: certificateError.url },
        })
        .pipe(Effect.flip);
      expect(error).toMatchObject({
        _tag: "PreviewAutomationExecutionError",
        reason: `Navigation to ${certificateError.url} failed: ${certificateError.description}`,
      });
    }),
  ).pipe(Effect.provide(layer)),
);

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

it.effect("a popup opens in its opener's appearance and names its opener", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const browser = yield* ServerBrowser.ServerBrowser;
      const manager = yield* Manager.PreviewManager;
      yield* Effect.yieldNow;
      const opened = yield* manager.open({
        threadId: scope.thread.threadId,
        runtime: "server",
        colorScheme: "dark",
      });
      yield* browser.attachViewer(viewerInput(opened.tabId, true));
      const events = yield* manager.subscribeEvents;
      contexts[0]!.page.emit("popup", makeContext().page);
      let event = yield* PubSub.take(events);
      while (event.type !== "opened") event = yield* PubSub.take(events);
      expect(event.snapshot.colorScheme).toBe("dark");
      expect(event.snapshot.openerTabId).toBe(opened.tabId);
    }),
  ).pipe(Effect.provide(layer)),
);

it.effect("a popup that loaded before it was adopted reports success", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const browser = yield* ServerBrowser.ServerBrowser;
      const manager = yield* Manager.PreviewManager;
      yield* Effect.yieldNow;
      const opened = yield* manager.open({ threadId: scope.thread.threadId, runtime: "server" });
      yield* browser.attachViewer(viewerInput(opened.tabId, true));
      const events = yield* manager.subscribeEvents;
      const popup = makeContext().page;
      popup.commit("http://localhost:5173/popup");
      contexts[0]!.page.emit("popup", popup);
      let event = yield* PubSub.take(events);
      while (event.type !== "navigated" || event.snapshot.navStatus._tag !== "Success")
        event = yield* PubSub.take(events);
      expect(event.snapshot.openerTabId).toBe(opened.tabId);
      expect(event.snapshot.navStatus).toMatchObject({ url: "http://localhost:5173/popup" });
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
