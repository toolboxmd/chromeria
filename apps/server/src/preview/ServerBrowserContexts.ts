// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers -- Owns Playwright resources and their idle timer outside the Effect runtime.
import { INCOGNITO_BROWSER_PROFILE_ID } from "@t3tools/contracts/browserProfile";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { windowsSystem32Path } from "@t3tools/shared/windowsSystem";
import * as Function from "effect/Function";
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeModule from "node:module";
import * as NodePath from "node:path";
import type { Browser, BrowserContext, BrowserType, CDPSession, Page } from "playwright-core";

import { sandboxDisabled } from "./PreviewBrowserHost.ts";

// Playwright needs its files on disk. createRequire also resolves it from a Node SEA executable.
const requirePlaywright = NodeModule.createRequire(import.meta.url);
const loadPlaywright = () =>
  requirePlaywright("playwright-core") as typeof import("playwright-core");

export const RENDER_SCALE = 2;
type ViewportSize = { readonly width: number; readonly height: number };
const agentViewports = new WeakMap<
  Page,
  { readonly size: ViewportSize; readonly zoom: number; readonly emulated: boolean }
>();

export const previewViewportSize = (page: Page) =>
  agentViewports.get(page)?.size ?? page.viewportSize();

export const previewViewportZoom = (page: Page) => agentViewports.get(page)?.zoom ?? 1;

export const viewportAtZoom = ({ width, height }: ViewportSize, zoom: number) => ({
  width: Math.max(1, Math.round(width / zoom)),
  height: Math.max(1, Math.round(height / zoom)),
});

export const resizeAgentViewport = async (
  page: Page,
  cdp: CDPSession,
  size: ViewportSize,
  zoom: number,
) => {
  // Keep the override once zoom needs it. Clearing it would restore the window
  // viewport before a second command could reapply the requested size.
  const emulated = zoom !== 1 || agentViewports.get(page)?.emulated === true;
  if (emulated) {
    await cdp.send("Emulation.setDeviceMetricsOverride", {
      ...viewportAtZoom(size, zoom),
      deviceScaleFactor: RENDER_SCALE * zoom,
      mobile: false,
    });
  } else {
    await cdp.send("Emulation.setVisibleSize", size);
  }
  agentViewports.set(page, { size, zoom, emulated });
};

export const agentColorScheme = (localHour: number) =>
  localHour < 6 || localHour >= 20 ? "dark" : "light";

const BADGE_STUB = `if (typeof WorkerNavigator === "function") for (const name of ["setAppBadge", "clearAppBadge"]) WorkerNavigator.prototype[name] = () => Promise.resolve();`;

// Block all WebAuthn RP IDs in Chromium's FIDO filter so requests reject with NotAllowedError
// while page-visible JS APIs stay native; disabling WebAuthenticationUseNativeWinApi on Windows
// prevents Windows Hello from advertising UVPAA true.
const WEBAUTHN_BLOCK_FEATURE = `WebAuthenticationFilter:json/${encodeURIComponent(
  JSON.stringify({ filters: [{ rp_id: "*", action: "block" }] }),
)}`;
const WIN_WEBAUTHN_FEATURE = "WebAuthenticationUseNativeWinApi";
// Headless Chrome for Testing draws no native FedCM account chooser, so active
// navigator.credentials.get({ identity }) calls hang instead of falling back to a popup.
const FEDCM_FEATURE = "FedCm";

// Playwright appends options.args without merging feature flags, and Chromium keeps only the last
// switch value; append to Playwright's defaults so flags like CDPScreenshotNewSurface stay active.
const mergePlaywrightFeatureFlags = (
  chromium: unknown,
  additions: {
    readonly enable: ReadonlyArray<string>;
    readonly disable: ReadonlyArray<string>;
  },
): Array<string> => {
  const { _connection: connection } = chromium as {
    readonly _connection?: {
      readonly toImpl?: (client: unknown) => {
        readonly _innerDefaultArgs?: (options: { readonly headless: boolean }) => string[];
      };
    };
  };
  const defaults = connection?.toImpl?.(chromium)?._innerDefaultArgs?.({ headless: true }) ?? [];
  const merge = (flag: string, extra: ReadonlyArray<string>) => {
    if (extra.length === 0) return [];
    const prefix = `${flag}=`;
    const base = defaults
      .filter((arg) => arg.startsWith(prefix))
      .flatMap((arg) => arg.slice(prefix.length).split(","))
      .filter(Boolean);
    return [`${prefix}${[...new Set([...base, ...extra])].join(",")}`];
  };
  return [
    ...merge("--enable-features", additions.enable),
    ...merge("--disable-features", additions.disable),
  ];
};

interface CdpSession {
  send(method: string, params?: object): Promise<unknown>;
  createChildSession(...args: ReadonlyArray<unknown>): CdpSession;
}

type Launcher = Pick<BrowserType, "launch" | "launchPersistentContext">;

/** Playwright's in-process object behind a client one. A Playwright update may move what it holds. */
const implOf = <Impl>(client: Browser | BrowserContext | Page | Launcher) => {
  const { _connection: connection } = client as unknown as {
    readonly _connection?: { readonly toImpl?: (client: unknown) => Impl | undefined };
  };
  return connection?.toImpl?.(client);
};

// The headless shell binds no BadgeService for service workers and kills the renderer of a
// worker that calls navigator.setAppBadge. Playwright resumes each child target itself, so
// the stub and the identity can only go in ahead of that resume through its in-process session.
const prepareChildTargets = (client: Browser | BrowserContext, identity: ChromeIdentity) => {
  const impl = implOf<{
    readonly _session?: CdpSession;
    readonly _browser?: { readonly _session?: CdpSession };
  }>(client);
  const root = impl?._browser?._session ?? impl?._session;
  if (!root) return;
  // Frames in other processes are children of their page's session, so every level is patched.
  const patch = (parent: CdpSession) => {
    const createChildSession = parent.createChildSession.bind(parent);
    parent.createChildSession = (...args) => {
      const session = createChildSession(...args);
      const send = session.send.bind(session);
      let identified = false;
      const identify = () =>
        void send("Network.setUserAgentOverride", identity).catch(Function.constVoid);
      session.send = (method, params) => {
        // The launch flag gives these targets the user agent but clears its client hints.
        // Shared workers take the override only ahead of their first command, service
        // workers only once their Network domain is up, just before they resume.
        if (!identified) {
          identified = true;
          identify();
        }
        if (method === "Runtime.runIfWaitingForDebugger") {
          void send("Runtime.evaluate", { expression: BADGE_STUB }).catch(Function.constVoid);
          identify();
        }
        return send(method, params);
      };
      patch(session);
      return session;
    };
  };
  patch(root);
};

// On Linux the headless shell dies on any WebAssembly trap unless V8 checks bounds itself.
// Chromium keeps only the last --disable-features, so this replaces Playwright's list with a longer one.
const WASM_TRAP_FEATURE = "WebAssemblyTrapHandler";

interface Options {
  readonly profilesDir: string;
  readonly executable: () => Promise<string>;
  /**
   * A path that starts `executable`, such as one that moves Chrome out of the server's cgroup.
   * Released after the whole launch call, since Playwright retries the same path after a glibc race.
   */
  readonly launcher?: (
    executable: string,
  ) => Promise<{ readonly path: string; readonly release: () => Promise<void> } | undefined>;
  /** The pinned full version the executable must report, such as `154.0.8037.92`. */
  readonly version: string;
  readonly host: {
    readonly platform: NodeJS.Platform;
    readonly arch: string;
    readonly platformVersion?: string;
  };
  readonly diagnose?: (executable: string, cause: unknown) => Promise<unknown>;
  readonly env?: NodeJS.ProcessEnv;
  /** Closes the shared browser once it has held no context for this long. */
  readonly idleBrowserMs?: number;
  /**
   * Stops a persistent profile's service workers this long after its last tab
   * closes. The browser, its cookies and its reserved page stay up.
   */
  readonly idleProfileTrimMs?: number;
  /**
   * Closes an idle persistent profile context after this many ms with no
   * non-reserved tabs and `isProfileIdle` returning true. Cookies and profile
   * state remain on disk and reload on the next `contextFor`.
   */
  readonly idleProfileCloseMs?: number;
  readonly isProfileIdle?: (profileId: string, context: BrowserContext) => boolean;
  readonly onContextClose?: (context: BrowserContext) => void;
  /** Runs on each persistent profile launch, before `contextFor` hands the context to anyone. */
  readonly onProfileOpen?: (profileId: string, context: BrowserContext) => Promise<void>;
  readonly browserType?: Launcher;
  readonly fs?: Pick<typeof NodeFSP, "mkdir" | "rm">;
}

const UA_PLATFORMS: Partial<Record<NodeJS.Platform, string>> = {
  darwin: "macOS",
  linux: "Linux",
  win32: "Windows",
};

/** Chrome's reduced user agent freezes everything but the major version. */
const REDUCED_UA_PLATFORMS: Partial<Record<NodeJS.Platform, string>> = {
  darwin: "Macintosh; Intel Mac OS X 10_15_7",
  linux: "X11; Linux x86_64",
  win32: "Windows NT 10.0; Win64; x64",
};

/** The full version in a `Browser.getVersion` product or user agent, with or without Headless. */
const chromeVersion = (text: string) => /(?:Headless)?Chrome\/(\d+\.[\d.]+)/.exec(text)?.[1];

// oxlint-disable-next-line effecttsgo/extends-native-error -- Internal browser launch cause is wrapped by the public launch error.
class ChromeVersionMismatchError extends Error {
  readonly expected: string;
  readonly actual: string | undefined;
  constructor(expected: string, actual: string | undefined) {
    super(`The preview browser reports Chrome ${actual ?? "unknown"}, not the pinned ${expected}.`);
    this.expected = expected;
    this.actual = actual;
  }
}

const GREASE_CHARACTERS = [" ", "(", ":", "-", ".", "/", ")", ";", "=", "?", "_"];
const GREASE_VERSIONS = ["8", "99", "24"];
/** Positions of the GREASE brand, Chromium and Google Chrome, chosen by the major version. */
const BRAND_ORDERS = [
  [0, 1, 2],
  [0, 2, 1],
  [1, 0, 2],
  [1, 2, 0],
  [2, 0, 1],
  [2, 1, 0],
].map((positions) => positions.map((_, index) => positions.indexOf(index)));

/** Chrome's own GREASE brand for a major version (GetGreasedUserAgentBrandVersion). */
export const greaseBrand = (major: number) => ({
  brand: `Not${GREASE_CHARACTERS[major % 11]}A${GREASE_CHARACTERS[(major + 1) % 11]}Brand`,
  version: GREASE_VERSIONS[major % 3]!,
});

const MACOS_SYSTEM_VERSION_PLIST = "/System/Library/CoreServices/SystemVersion.plist";
const WINDOWS_UNIVERSAL_API_CONTRACT_KEY =
  "HKLM\\SOFTWARE\\Microsoft\\WindowsRuntime\\WellKnownContracts";
const WINDOWS_UNIVERSAL_API_CONTRACT_VALUE = "Windows.Foundation.UniversalApiContract";
// Matches `kHighestKnownUniversalApiContractVersion` in Chromium 158 `user_agent_utils.cc`.
const WINDOWS_HIGHEST_KNOWN_API_CONTRACT_MAJOR = 19;

const readWindowsUniversalApiContractDword = (
  env: NodeJS.ProcessEnv,
  execFileSync: (
    file: string,
    args: ReadonlyArray<string>,
    options: { readonly encoding: "utf8"; readonly windowsHide: true },
  ) => string = NodeChildProcess.execFileSync,
): number | null => {
  try {
    const output = execFileSync(
      windowsSystem32Path(env, "reg.exe"),
      [
        "query",
        WINDOWS_UNIVERSAL_API_CONTRACT_KEY,
        "/v",
        WINDOWS_UNIVERSAL_API_CONTRACT_VALUE,
        "/reg:64",
      ],
      { encoding: "utf8", windowsHide: true },
    );
    const match = /REG_DWORD\s+0x([0-9a-fA-F]+)/i.exec(output);
    return match?.[1] ? Number.parseInt(match[1], 16) : null;
  } catch {
    return null;
  }
};

/**
 * Formats a host OS version to match Chrome 158's `Sec-CH-UA-Platform-Version`
 * (`components/embedder_support/user_agent_utils.cc` `GetPlatformVersion`).
 */
export const hostPlatformVersion = (
  platform: NodeJS.Platform,
  source?: {
    readonly darwinPlist?: string;
    readonly kernelRelease?: string;
    readonly windowsUniversalApiContract?: number | null;
    readonly env?: NodeJS.ProcessEnv;
    readonly execFileSync?: (
      file: string,
      args: ReadonlyArray<string>,
      options: { readonly encoding: "utf8"; readonly windowsHide: true },
    ) => string;
  },
): string => {
  const localPlatform = HostProcess.Platform.defaultValue();
  if (platform === "darwin") {
    let plist = source?.darwinPlist;
    if (plist === undefined && localPlatform === "darwin") {
      try {
        plist = NodeFS.readFileSync(MACOS_SYSTEM_VERSION_PLIST, "utf8");
      } catch {
        return "";
      }
    }
    const match = plist?.match(/<key>ProductVersion<\/key>\s*<string>([^<]+)<\/string>/);
    const raw = match?.[1]?.trim();
    if (!raw) return "";
    const parts = raw.split(".");
    if (parts.length === 2 && parts.every((part) => /^\d+$/.test(part))) return `${raw}.0`;
    return /^\d+\.\d+\.\d+$/.test(raw) ? raw : "";
  }
  // Chromium 158 returns an empty platformVersion on Linux (user_agent_utils.cc).
  if (platform === "linux") return "";
  const release =
    source?.kernelRelease ??
    (platform === localPlatform ? HostProcess.KernelRelease.defaultValue() : undefined);
  if (!release) return "";
  if (platform === "win32") {
    const match = /^(\d+)\.(\d+)\.(\d+)/.exec(release);
    if (!match) return "";
    const major = Number(match[1]);
    const minor = Number(match[2]);
    const build = Number(match[3]);
    // Matches Chromium 158 `GetUniversalApiContractVersion` (user_agent_utils.cc).
    if (major > 10 || (major === 10 && build >= 17763)) {
      const contractDword =
        source?.windowsUniversalApiContract !== undefined
          ? source.windowsUniversalApiContract
          : source?.execFileSync !== undefined || localPlatform === "win32"
            ? readWindowsUniversalApiContractDword(source?.env ?? process.env, source?.execFileSync)
            : null;
      if (contractDword !== null) {
        const contractMajor = (contractDword >>> 16) & 0xffff;
        const contractMinor = contractDword & 0xffff;
        return `${contractMajor}.${contractMinor}.0`;
      }
      return `${WINDOWS_HIGHEST_KNOWN_API_CONTRACT_MAJOR}.0.0`;
    }
    if (major === 10) {
      if (build >= 17134) return "6.0.0";
      if (build >= 16299) return "5.0.0";
      if (build >= 15063) return "4.0.0";
      if (build >= 14393) return "3.0.0";
      if (build >= 10586) return "2.0.0";
      if (build >= 10240) return "1.0.0";
      return "0.0.0";
    }
    if (major === 6 && minor === 3) return "0.3.0";
    if (major === 6 && minor === 2) return "0.2.0";
    if (major === 6 && minor === 1) return "0.1.0";
    return "0.0.0";
  }
  return "";
};

/**
 * One identity for the `--user-agent` launch flag, which also reaches workers,
 * and the per-page override that adds matching `Sec-CH-UA`: sites block a user
 * agent that disagrees with its client hints.
 */
const chromeIdentity = (
  fullVersion: string,
  host: {
    readonly platform: NodeJS.Platform;
    readonly arch: string;
    readonly platformVersion?: string;
  },
  env?: NodeJS.ProcessEnv,
) => {
  const major = fullVersion.split(".", 1)[0]!;
  const grease = greaseBrand(Number(major));
  const brands = (names: (version: string) => string) => {
    const list = [
      { brand: grease.brand, version: names(grease.version) },
      { brand: "Chromium", version: names(major) },
      { brand: "Google Chrome", version: names(major) },
    ];
    // Chrome orders its brands by the major version, as in GenerateBrandVersionList.
    const order = BRAND_ORDERS[Number(major) % BRAND_ORDERS.length]!;
    return order.map((index) => list[index]!);
  };
  return {
    userAgent: `Mozilla/5.0 (${REDUCED_UA_PLATFORMS[host.platform] ?? REDUCED_UA_PLATFORMS.linux}) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/${major}.0.0.0 Safari/537.36`,
    userAgentMetadata: {
      brands: brands((value) => value),
      fullVersionList: brands((value) => (value === major ? fullVersion : `${value}.0.0.0`)),
      fullVersion,
      platform: UA_PLATFORMS[host.platform] ?? "Unknown",
      platformVersion:
        host.platformVersion ??
        hostPlatformVersion(host.platform, env !== undefined ? { env } : undefined),
      formFactors: ["Desktop"],
      architecture: host.arch.startsWith("arm") ? "arm" : "x86",
      bitness: host.arch.endsWith("64") ? "64" : "32",
      model: "",
      mobile: false,
      wow64: false,
    },
  };
};

export type ChromeIdentity = ReturnType<typeof chromeIdentity>;

export const presentAsChrome = async (cdp: CDPSession, identity: ChromeIdentity) => {
  await cdp.send("Emulation.setUserAgentOverride", identity);
};

const previewPermissions = new WeakMap<BrowserContext, Promise<void>>();

// Keep both grants on one context-long session. A blanket grant denies unrelated permissions.
export const grantPreviewPermissions = (context: BrowserContext, page: Page) => {
  let granted = previewPermissions.get(context);
  if (!granted) {
    granted = setPreviewPermissions(context, page);
    previewPermissions.set(context, granted);
    void granted.catch(() => previewPermissions.delete(context));
  }
  return granted;
};

const pageBrowserContextId = async (context: BrowserContext, page: Page) => {
  const pageSession = await context.newCDPSession(page);
  try {
    const { targetInfo } = await pageSession.send("Target.getTargetInfo");
    return targetInfo.browserContextId;
  } finally {
    await pageSession.detach().catch(Function.constVoid);
  }
};

const setPreviewPermissions = async (context: BrowserContext, page: Page) => {
  const browser = context.browser();
  if (!browser) throw new Error("The preview context has no browser.");
  const browserContextId = await pageBrowserContextId(context, page);
  // Registered before the session exists, so a close during its creation still detaches it.
  let session: CDPSession | undefined;
  let closed = false;
  context.once("close", () => {
    closed = true;
    void session?.detach().catch(Function.constVoid);
  });
  const created = await browser.newBrowserCDPSession();
  session = created;
  try {
    if (closed) throw new Error("The preview context closed.");
    for (const name of ["clipboard-write", "loopback-network"]) {
      await created.send("Browser.setPermission", {
        ...(browserContextId ? { browserContextId } : {}),
        permission: { name },
        setting: "granted",
      });
    }
  } catch (cause) {
    await created.detach().catch(Function.constVoid);
    throw cause;
  }
};

/**
 * Stops and starts the frames of a headless page by hiding it like a background tab, so its timers
 * and sockets go on. Chromium counts the focus emulation Playwright turns on for each page as
 * someone watching it, and only the session that turned it on can turn it off. Without that session
 * the page paints on.
 */
export const pagePainting = async (page: Page) => {
  const session = implOf<{
    readonly delegate?: { readonly _mainFrameSession?: { readonly _client?: CdpSession } };
  }>(page)?.delegate?._mainFrameSession?._client;
  const target = (await session?.send("Browser.getWindowForTarget").catch(Function.constVoid)) as
    | { readonly windowId: number }
    | undefined;
  if (!session || !target) return undefined;
  const { windowId } = target;
  const emulateFocus = (enabled: boolean) =>
    session.send("Emulation.setFocusEmulationEnabled", { enabled }).catch(Function.constVoid);
  const setWindow = (windowState: "normal" | "minimized") =>
    session
      .send("Browser.setWindowBounds", { windowId, bounds: { windowState } })
      .catch(Function.constVoid);
  let fullscreen = false;
  // The commands leave at once, so whatever the caller sends next finds the page as it asked.
  return (painting: boolean) => {
    if (painting) {
      if (!fullscreen) void setWindow("normal");
      void emulateFocus(true);
      return;
    }
    fullscreen = false;
    void emulateFocus(false);
    void setWindow("minimized");
    // Chromium does not minimize a page in fullscreen, and "normal" would take it out of that.
    void session.send("Browser.getWindowBounds", { windowId }).then((window) => {
      const { bounds } = window as { readonly bounds: { readonly windowState?: string } };
      fullscreen = bounds.windowState === "fullscreen";
    }, Function.constVoid);
  };
};

export class ServerBrowserContexts {
  /** Public research has no route to human profiles. Each render owns a fresh context. */
  static async publicBrowser(input: {
    readonly executable: string;
    readonly proxyPort: number;
    readonly env: NodeJS.ProcessEnv;
  }) {
    const { chromium } = loadPlaywright();
    return chromium.launch({
      executablePath: input.executable,
      env: input.env,
      headless: true,
      chromiumSandbox: !sandboxDisabled(input.env),
      timeout: 10_000,
      proxy: { server: `socks5://127.0.0.1:${input.proxyPort}`, bypass: "<-loopback>" },
      // Challenge pages refuse a browser that announces automation; the preview browser drops it too.
      ignoreDefaultArgs: [
        "--enable-automation",
        "--disable-component-update",
        ...(HostProcess.Platform.defaultValue() === "linux" ? ["--hide-scrollbars"] : []),
      ],
      args: [
        "--disable-blink-features=AutomationControlled",
        "--disable-gpu",
        "--disable-quic",
        "--block-new-web-contents",
        "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
        // All destination DNS belongs to the proxy, including speculation and worker traffic.
        "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1",
      ],
    });
  }

  static publicContext(browser: Browser) {
    return browser.newContext({
      viewport: { width: 1280, height: 800 },
      serviceWorkers: "block",
      acceptDownloads: false,
      userAgent: "ChromeriaResearch/1.0 (+https://github.com/toolboxmd/chromeria)",
    });
  }

  private readonly options: Options;
  readonly identity: ChromeIdentity;
  private readonly contexts = new Map<string, Promise<BrowserContext>>();
  private readonly clearing = new Map<string, Promise<void>>();
  private readonly retiring = new Map<string, Promise<void>>();
  /**
   * One page per persistent context that no tab or tool ever uses: a headed
   * persistent context ends with its last page (pingdotgg/t3code#20867), and
   * session cookies with it.
   */
  private readonly reserved = new WeakMap<BrowserContext, Promise<Page>>();
  private readonly endingContexts = new WeakSet<BrowserContext>();
  private readonly profileMeta = new WeakMap<
    BrowserContext,
    { readonly key: string; readonly profileId: string }
  >();
  private browser: Promise<Browser> | undefined;
  private closing: Promise<void> | undefined;
  private idleTimer: ReturnType<typeof setTimeout> | undefined;
  /** At most one unref'd timer per persistent context. */
  private readonly profileTrimTimers = new Map<BrowserContext, ReturnType<typeof setTimeout>>();
  private readonly profileCloseTimers = new Map<BrowserContext, ReturnType<typeof setTimeout>>();
  private pendingSharedContexts = 0;

  constructor(options: Options) {
    this.options = options;
    this.identity = chromeIdentity(options.version, options.host, options.env);
  }

  private chromium() {
    return this.options.browserType ?? loadPlaywright().chromium;
  }

  private fs() {
    return this.options.fs ?? NodeFSP;
  }

  private async launchOptions() {
    const executable = await this.options.executable();
    const env = this.options.env ?? process.env;
    const chromium = this.chromium();
    return {
      executable,
      env,
      args: [
        `--user-agent=${this.identity.userAgent}`,
        `--force-device-scale-factor=${RENDER_SCALE}`,
        "--window-size=1280,900",
        // Chrome divides screen geometry by the device scale, so use physical pixels.
        // macOS reserves the menu bar at the top; Linux and Windows reserve a taskbar at the bottom.
        `--screen-info={${1920 * RENDER_SCALE}x${1080 * RENDER_SCALE} ${
          this.options.host.platform === "darwin"
            ? `workAreaTop=${30 * RENDER_SCALE}`
            : `workAreaBottom=${48 * RENDER_SCALE}`
        }}`,
        "--disable-blink-features=AutomationControlled",
        ...mergePlaywrightFeatureFlags(chromium, {
          enable: [WEBAUTHN_BLOCK_FEATURE],
          disable: [
            FEDCM_FEATURE,
            ...(this.options.host.platform === "win32"
              ? [WIN_WEBAUTHN_FEATURE]
              : this.options.host.platform === "linux"
                ? [WASM_TRAP_FEATURE]
                : []),
          ],
        }),
        // New headless picks a hardware GL backend on its own on macOS; Linux needs Vulkan named.
        ...(this.options.host.platform === "linux" ? ["--use-angle=vulkan"] : []),
      ],
      ignoreDefaultArgs: [
        "--enable-automation",
        "--disable-component-update",
        ...(this.options.host.platform === "linux" ? ["--hide-scrollbars"] : []),
      ],
      headless: true,
      // Only an explicit operator opt-out disables sandboxing. Launch errors never do.
      chromiumSandbox: !sandboxDisabled(env),
    };
  }

  private async launch<A>(executable: string, start: (executablePath: string) => Promise<A>) {
    let release: (() => Promise<void>) | undefined;
    try {
      const launcher = await this.options.launcher?.(executable);
      release = launcher?.release;
      return await start(launcher?.path ?? executable);
    } catch (cause) {
      throw (await this.options.diagnose?.(executable, cause)) ?? cause;
    } finally {
      await release?.().catch(Function.constVoid);
    }
  }

  private checkVersion(product: string) {
    const actual = chromeVersion(product);
    if (actual !== this.options.version) {
      throw new ChromeVersionMismatchError(this.options.version, actual);
    }
  }

  private sharedBrowser() {
    if (!this.browser) {
      const launched = this.launchOptions().then(async ({ executable, ...options }) => {
        const chromium = this.chromium();
        const browser = await this.launch(executable, (executablePath) =>
          chromium.launch({ ...options, executablePath }),
        );
        prepareChildTargets(browser, this.identity);
        browser.on("disconnected", () => {
          if (this.browser === launched) this.browser = undefined;
        });
        try {
          this.checkVersion(`Chrome/${browser.version()}`);
        } catch (error) {
          await browser.close().catch(Function.constVoid);
          throw error;
        }
        return browser;
      });
      this.browser = launched;
      void launched.catch(() => {
        if (this.browser === launched) this.browser = undefined;
      });
    }
    return this.browser;
  }

  private async sharedContext(options?: Parameters<Browser["newContext"]>[0]) {
    clearTimeout(this.idleTimer);
    this.pendingSharedContexts++;
    const launched = this.sharedBrowser();
    try {
      const context = await (await launched).newContext(options);
      context.on("close", () => this.retireWhenIdle(launched));
      return context;
    } finally {
      this.pendingSharedContexts--;
      this.retireWhenIdle(launched);
    }
  }

  private retireWhenIdle(launched: Promise<Browser>) {
    const delay = this.options.idleBrowserMs;
    if (delay === undefined || this.closing || this.pendingSharedContexts > 0) return;
    clearTimeout(this.idleTimer);
    this.idleTimer = setTimeout(() => void this.retire(launched), delay);
    this.idleTimer.unref();
  }

  private async retire(launched: Promise<Browser>) {
    const browser = await launched.catch(() => undefined);
    if (!browser || this.browser !== launched || this.pendingSharedContexts > 0) return;
    if (browser.contexts().length > 0) return;
    // Cleared first, so a request during the close launches a fresh browser.
    this.browser = undefined;
    await browser.close().catch(Function.constVoid);
  }

  /** The profile's open or opening context. Never launches a browser or postpones its idle close. */
  openContextFor(profileId: string): Promise<BrowserContext> | undefined {
    return this.closing ? undefined : this.contexts.get(JSON.stringify([profileId, null]));
  }

  contextFor(profileId: string, isolationKey?: string): Promise<BrowserContext> {
    if (this.closing) return Promise.reject(new Error("The preview browser is closed."));
    const key = JSON.stringify([profileId, isolationKey ?? null]);
    const cached = this.contexts.get(key);
    if (cached) {
      if (isolationKey === undefined && profileId !== INCOGNITO_BROWSER_PROFILE_ID) {
        void cached.then((ctx) => this.scheduleProfileClose(ctx), Function.constVoid);
      }
      return cached;
    }
    const clearing = this.clearing.get(key);
    const retiring = this.retiring.get(key);
    const waitPrior =
      clearing !== undefined && retiring !== undefined
        ? Promise.allSettled([clearing, retiring])
        : (clearing ?? retiring ?? Promise.resolve());
    // A failed clear puts the live context back. Return that instead of launching another.
    const owned: { promise?: Promise<BrowserContext> } = {};
    const adoptLive = (): Promise<BrowserContext> | undefined => {
      const live = this.contexts.get(key);
      return live && live !== owned.promise ? live : undefined;
    };
    const pending = waitPrior
      .then(adoptLive, adoptLive)
      .then((restored) => {
        if (restored) return { context: restored, adopted: true };
        if (this.closing) throw new Error("The preview browser is closed.");
        return this.createContext(profileId, isolationKey).then((context) => ({
          context,
          adopted: false,
        }));
      })
      .then(async ({ context, adopted }) => {
        // A clear drops the cache while launch is in flight. The listener still has to
        // land on a context we created, or a failed close puts it back unwatched.
        if (!adopted) {
          context.on("close", () => {
            this.endingContexts.add(context);
            this.clearProfileTrim(context);
            this.clearProfileClose(context);
            if (this.contexts.get(key) === owned.promise) this.contexts.delete(key);
            this.options.onContextClose?.(context);
          });
        }
        if (adopted || this.contexts.get(key) !== owned.promise) return context;
        if (this.closing) {
          await context.close().catch(Function.constVoid);
          throw new Error("The preview browser is closed.");
        }
        return context;
      });
    owned.promise = pending;
    this.contexts.set(key, pending);
    void pending.catch(() => {
      if (this.contexts.get(key) === pending) this.contexts.delete(key);
    });
    return pending;
  }

  private async createContext(profileId: string, isolationKey?: string) {
    const contextOptions = { viewport: null };
    if (isolationKey !== undefined || profileId === INCOGNITO_BROWSER_PROFILE_ID) {
      return this.sharedContext(contextOptions);
    }
    const directory = this.profileDirectory(profileId);
    await this.fs().mkdir(directory, { recursive: true });
    const { executable, ...options } = await this.launchOptions();
    const chromium = this.chromium();
    // release() runs after this callback returns, so a Chrome exit during it is visible here.
    let closed = false;
    const context = await this.launch(executable, async (executablePath) => {
      const launched = await chromium.launchPersistentContext(directory, {
        ...options,
        ...contextOptions,
        executablePath,
      });
      launched.once("close", () => {
        closed = true;
      });
      return launched;
    });
    try {
      const [first, ...rest] = context.pages();
      for (const page of rest) await page.close().catch(Function.constVoid);
      const page = await this.keepReserved(context, first ?? (await context.newPage()));
      const cdp = await context.newCDPSession(page);
      try {
        this.checkVersion((await cdp.send("Browser.getVersion")).product);
      } finally {
        await cdp.detach().catch(Function.constVoid);
      }
      if (closed) throw new Error("The preview browser closed while it started.");
      prepareChildTargets(context, this.identity);
      this.profileMeta.set(context, { key: JSON.stringify([profileId, null]), profileId });
      this.armProfileTrim(context);
      this.armProfileClose(context);
      await this.options.onProfileOpen?.(profileId, context);
      return context;
    } catch (error) {
      this.endingContexts.add(context);
      try {
        await context.close();
      } catch (closeError) {
        if (closeError instanceof Error) closeError.cause ??= error;
        throw closeError;
      }
      throw error;
    }
  }

  private armProfileTrim(context: BrowserContext) {
    if (this.options.idleProfileTrimMs === undefined) return;
    const arm = (page: Page) => {
      page.once("close", () => {
        this.scheduleProfileTrim(context);
      });
    };
    context.on("page", arm);
    for (const page of context.pages()) arm(page);
  }

  private scheduleProfileTrim(context: BrowserContext) {
    const delay = this.options.idleProfileTrimMs;
    if (delay === undefined || this.closing || this.endingContexts.has(context)) return;
    this.clearProfileTrim(context);
    const timer = setTimeout(() => {
      if (this.profileTrimTimers.get(context) === timer) this.profileTrimTimers.delete(context);
      void this.stopProfileWorkers(context);
    }, delay);
    timer.unref();
    this.profileTrimTimers.set(context, timer);
  }

  private clearProfileTrim(context: BrowserContext) {
    const timer = this.profileTrimTimers.get(context);
    if (timer === undefined) return;
    clearTimeout(timer);
    this.profileTrimTimers.delete(context);
  }

  private armProfileClose(context: BrowserContext) {
    if (this.options.idleProfileCloseMs === undefined) return;
    const arm = (page: Page) => {
      this.clearProfileClose(context);
      page.once("close", () => {
        this.scheduleProfileClose(context);
      });
    };
    context.on("page", arm);
    for (const page of context.pages()) {
      page.once("close", () => {
        this.scheduleProfileClose(context);
      });
    }
    this.scheduleProfileClose(context);
  }

  private scheduleProfileClose(context: BrowserContext) {
    const delay = this.options.idleProfileCloseMs;
    if (delay === undefined || this.closing || this.endingContexts.has(context)) return;
    this.clearProfileClose(context);
    const timer = setTimeout(() => {
      if (this.profileCloseTimers.get(context) !== timer) return;
      this.profileCloseTimers.delete(context);
      void this.retireProfile(context);
    }, delay);
    timer.unref();
    this.profileCloseTimers.set(context, timer);
  }

  private clearProfileClose(context: BrowserContext) {
    const timer = this.profileCloseTimers.get(context);
    if (timer === undefined) return;
    clearTimeout(timer);
    this.profileCloseTimers.delete(context);
  }

  private async retireProfile(context: BrowserContext) {
    const meta = this.profileMeta.get(context);
    if (!meta || this.closing || this.endingContexts.has(context)) return;
    const pending = this.reserved.get(context);
    const page = pending ? await pending.catch(() => undefined) : undefined;
    if (
      this.closing ||
      this.endingContexts.has(context) ||
      context.pages().some((open) => open !== page)
    ) {
      return;
    }
    if (this.options.isProfileIdle?.(meta.profileId, context) === false) {
      this.scheduleProfileClose(context);
      return;
    }
    const cached = this.contexts.get(meta.key);
    if (!cached) return;
    const live = await cached.catch(() => undefined);
    if (live !== context || this.contexts.get(meta.key) !== cached) return;
    if (
      this.closing ||
      this.endingContexts.has(context) ||
      context.pages().some((open) => open !== page)
    )
      return;
    if (this.options.isProfileIdle?.(meta.profileId, context) === false) {
      this.scheduleProfileClose(context);
      return;
    }
    this.contexts.delete(meta.key);
    this.endingContexts.add(context);
    this.clearProfileTrim(context);
    this.clearProfileClose(context);
    const retiring = context.close().catch(Function.constVoid);
    this.retiring.set(meta.key, retiring);
    try {
      await retiring;
    } finally {
      if (this.retiring.get(meta.key) === retiring) this.retiring.delete(meta.key);
    }
  }

  /** Playwright leaves these workers running. A failed stop still detaches. */
  private async stopProfileWorkers(context: BrowserContext) {
    const pending = this.reserved.get(context);
    const page = pending ? await pending.catch(() => undefined) : undefined;
    if (
      !page ||
      this.closing ||
      this.endingContexts.has(context) ||
      context.pages().some((open) => open !== page)
    ) {
      return;
    }
    const session = await context.newCDPSession(page).catch(() => undefined);
    if (!session) return;
    try {
      await session.send("ServiceWorker.enable").catch(Function.constVoid);
      // A tab can open while enable is in flight. Stop only if it is still idle.
      if (
        this.closing ||
        this.endingContexts.has(context) ||
        context.pages().some((open) => open !== page)
      ) {
        return;
      }
      await session.send("ServiceWorker.stopAllWorkers").catch(Function.constVoid);
    } finally {
      await session.detach().catch(Function.constVoid);
    }
  }

  private keepReserved(context: BrowserContext, page: Page): Promise<Page> {
    const reserved = Promise.resolve(page);
    this.reserved.set(context, reserved);
    page.once("close", () => {
      if (this.reserved.get(context) !== reserved || this.endingContexts.has(context)) return;
      const replacement = context.newPage().then((next) => {
        this.scheduleProfileClose(context);
        return this.keepReserved(context, next);
      });
      this.reserved.set(context, replacement);
      void replacement.catch(Function.constVoid);
    });
    return reserved;
  }

  /**
   * The persistent context's reserved page, recreated if something closed it.
   * Borrowers may attach to it but never close it; isolated contexts have none.
   */
  async reservedPage(context: BrowserContext): Promise<Page> {
    const reserved = this.reserved.get(context);
    if (!reserved) throw new Error("This browser context has no reserved page.");
    return reserved;
  }

  private profileDirectory(profileId: string) {
    const encoded = encodeURIComponent(profileId);
    return NodePath.join(
      this.options.profilesDir,
      profileId === "." || profileId === ".." ? encoded.replaceAll(".", "%2E") : encoded,
    );
  }

  async scratchPage() {
    if (this.closing) throw new Error("The preview browser is closed.");
    const context = await this.sharedContext();
    try {
      const page = await context.newPage();
      page.once("close", () => void context.close().catch(Function.constVoid));
      return page;
    } catch (cause) {
      await context.close().catch(Function.constVoid);
      throw cause;
    }
  }

  async connectDesktopPage(endpoint: string) {
    const { chromium } = loadPlaywright();
    // Only a same-machine desktop backend gets the browser channel, so uploads can pass file paths.
    const browser = await chromium.connectOverCDP(endpoint, { isLocal: true, timeout: 15_000 });
    const page = browser.contexts().flatMap((context) => context.pages())[0];
    if (!page) {
      await browser.close().catch(Function.constVoid);
      throw new Error("The desktop tab has no page.");
    }
    return { browser, page };
  }

  async clearProfile(profileId: string) {
    if (profileId === INCOGNITO_BROWSER_PROFILE_ID) return;
    const key = JSON.stringify([profileId, null]);
    const existing = this.clearing.get(key);
    if (existing) return existing;
    const clearing = (async () => {
      const pending = this.contexts.get(key);
      if (pending) {
        this.contexts.delete(key);
        const context = await pending.catch(() => undefined);
        if (context) {
          this.endingContexts.add(context);
          try {
            await context.close();
          } catch (cause) {
            // Chrome is still alive. Keep the context so a retry closes it
            // instead of deleting the profile directory underneath it.
            this.endingContexts.delete(context);
            this.contexts.set(key, pending);
            throw cause;
          }
        }
      }
      await this.fs().rm(this.profileDirectory(profileId), { recursive: true, force: true });
    })();
    this.clearing.set(key, clearing);
    try {
      await clearing;
    } finally {
      if (this.clearing.get(key) === clearing) this.clearing.delete(key);
    }
  }

  close() {
    this.closing ??= this.dispose();
    return this.closing;
  }

  private async dispose() {
    clearTimeout(this.idleTimer);
    for (const timer of this.profileTrimTimers.values()) clearTimeout(timer);
    this.profileTrimTimers.clear();
    for (const timer of this.profileCloseTimers.values()) clearTimeout(timer);
    this.profileCloseTimers.clear();
    await Promise.allSettled([
      ...this.clearing.values(),
      ...this.retiring.values(),
      ...[...this.contexts.values()].map(async (pending) => {
        const context = await pending;
        this.endingContexts.add(context);
        await context.close();
      }),
    ]);
    const browser = await this.browser?.catch(() => undefined);
    await browser?.close().catch(Function.constVoid);
    this.contexts.clear();
  }
}
