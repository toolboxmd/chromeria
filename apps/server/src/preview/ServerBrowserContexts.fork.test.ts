import * as NodeEvents from "node:events";

import { chromium, type Browser, type BrowserContext, type BrowserType } from "playwright-core";
import { beforeEach, describe, expect, it, vi } from "vite-plus/test";

import { hostPlatformVersion, ServerBrowserContexts } from "./ServerBrowserContexts.ts";

const launches = {
  launch: vi.fn<BrowserType["launch"]>(),
  persistent: vi.fn<BrowserType["launchPersistentContext"]>(),
  mkdir: vi.fn().mockResolvedValue(undefined),
  rm: vi.fn().mockResolvedValue(undefined),
};
// The public context and Playwright's default feature flags come from the real `chromium`.
vi.spyOn(chromium, "launch").mockImplementation(launches.launch);

const makePage = (forget: () => void) => {
  const events = new NodeEvents.EventEmitter();
  let closed = false;
  return {
    once: vi.fn((event: string, listener: () => void) => events.once(event, listener)),
    isClosed: () => closed,
    close: vi.fn(async () => {
      if (closed) return;
      closed = true;
      forget();
      events.emit("close");
    }),
  };
};

const makeContext = (product = "HeadlessChrome/154.0.8037.92") => {
  const events = new NodeEvents.EventEmitter();
  const pages: Array<ReturnType<typeof makePage>> = [];
  const addPage = () => {
    let page!: ReturnType<typeof makePage>;
    page = makePage(() => {
      const index = pages.indexOf(page);
      if (index !== -1) pages.splice(index, 1);
    });
    pages.push(page);
    return page;
  };
  addPage();
  let closed = false;
  return {
    opened: pages,
    on: vi.fn((event: string, listener: () => void) => events.on(event, listener)),
    isClosed: () => closed,
    once: vi.fn((event: string, listener: () => void) => events.once(event, listener)),
    pages: vi.fn(() => [...pages]),
    newPage: vi.fn(async () => {
      const page = addPage();
      events.emit("page", page);
      return page;
    }),
    newCDPSession: vi.fn(async () => ({
      send: vi.fn(async () => ({ product })),
      detach: vi.fn(async () => {}),
    })),
    close: vi.fn(async () => {
      if (!closed) {
        closed = true;
        // Closing a reserved page can add its replacement while this runs.
        for (const page of pages.slice()) await page.close();
        events.emit("close");
      }
    }),
  };
};

const makeBrowser = () => {
  const events = new NodeEvents.EventEmitter();
  const contexts: ReturnType<typeof makeContext>[] = [];
  return {
    created: contexts,
    contexts: () => contexts.filter((context) => !context.isClosed()),
    version: () => "154.0.8037.92",
    on: vi.fn((event: string, listener: () => void) => events.on(event, listener)),
    newContext: vi.fn(async () => {
      const context = makeContext();
      contexts.push(context);
      return context as unknown as BrowserContext;
    }),
    close: vi.fn(async () => {
      for (const context of contexts) await context.close();
      events.emit("disconnected");
    }),
  };
};

const options = () => ({
  profilesDir: "/test/profiles",
  executable: vi.fn(async () => "/test/chromium"),
  version: "154.0.8037.92",
  host: { platform: "linux" as const, arch: "x64" },
  env: {},
  // Fork: Chrome for Testing pins full Chrome 158.
  chrome: { version: "158.0.8127.88", platform: "linux" as NodeJS.Platform },
  browserType: {
    launch: launches.launch,
    launchPersistentContext: launches.persistent,
  },
  fs: {
    mkdir: launches.mkdir,
    rm: launches.rm,
  },
});

const withLauncher = () => {
  const release = vi.fn(async () => {});
  return {
    release,
    configuration: {
      ...options(),
      launcher: vi.fn(async (executable: string) => ({ path: `${executable}-launcher`, release })),
    },
  };
};

beforeEach(() => {
  launches.launch.mockReset();
  launches.persistent.mockReset();
  launches.mkdir.mockClear();
  launches.rm.mockClear();
});

describe("ServerBrowserContexts", () => {
  it("stops a persistent profile's service workers after its last tab stays closed", async () => {
    vi.useFakeTimers();
    try {
      const human = makeContext();
      launches.persistent.mockResolvedValue(human as unknown as BrowserContext);
      const pool = new ServerBrowserContexts({ ...options(), idleProfileTrimMs: 60_000 });
      const context = await pool.contextFor("default");
      const tab = await human.newPage();
      const other = await human.newPage();
      await tab.close();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(human.newCDPSession).toHaveBeenCalledTimes(1);

      const detach = vi.fn(async () => {});
      const send = vi.fn(async (method?: string) => {
        if (method === "ServiceWorker.stopAllWorkers") throw new Error("worker stop failed");
        return { product: "HeadlessChrome/154.0.8037.92" };
      });
      human.newCDPSession.mockResolvedValue({ send, detach });
      await other.close();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(send.mock.calls.map(([method]) => method)).toEqual([
        "ServiceWorker.enable",
        "ServiceWorker.stopAllWorkers",
      ]);
      expect(detach).toHaveBeenCalledOnce();
      expect(human.close).not.toHaveBeenCalled();
      expect(await pool.contextFor("default")).toBe(context);
      await pool.close();
    } finally {
      vi.useRealTimers();
    }
  });

  it("looks a profile up without launching it, and prepares a launch before handing it out", async () => {
    const human = makeContext();
    launches.persistent.mockResolvedValue(human as unknown as BrowserContext);
    const prepared = Promise.withResolvers<void>();
    const onProfileOpen = vi.fn(() => prepared.promise);
    const pool = new ServerBrowserContexts({ ...options(), onProfileOpen });
    expect(pool.openContextFor("default")).toBe(undefined);
    expect(launches.persistent).not.toHaveBeenCalled();

    let handedOut = false;
    const opening = pool.contextFor("default").then((context) => {
      handedOut = true;
      return context;
    });
    await vi.waitFor(() => expect(onProfileOpen).toHaveBeenCalledWith("default", human));
    expect(handedOut).toBe(false);
    prepared.resolve();
    expect(await pool.openContextFor("default")).toBe(await opening);
    await human.close();
    expect(pool.openContextFor("default")).toBe(undefined);
    await pool.close();
  });

  it("leaves workers running when a tab opens before the stop is sent", async () => {
    vi.useFakeTimers();
    try {
      const human = makeContext();
      launches.persistent.mockResolvedValue(human as unknown as BrowserContext);
      const pool = new ServerBrowserContexts({ ...options(), idleProfileTrimMs: 60_000 });
      await pool.contextFor("default");
      const tab = await human.newPage();
      const detach = vi.fn(async () => {});
      const send = vi.fn(async (method?: string) => {
        if (method === "ServiceWorker.enable") await human.newPage();
        return { product: "HeadlessChrome/154.0.8037.92" };
      });
      human.newCDPSession.mockResolvedValue({ send, detach });
      await tab.close();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(send.mock.calls.map(([method]) => method)).toEqual(["ServiceWorker.enable"]);
      expect(detach).toHaveBeenCalledOnce();
      expect(human.close).not.toHaveBeenCalled();
      await pool.close();
    } finally {
      vi.useRealTimers();
    }
  });

  it("merges WebAuthn feature flags with Playwright defaults without dropping them", async () => {
    launches.launch.mockImplementation(async () => makeBrowser() as unknown as Browser);
    const macPool = new ServerBrowserContexts({
      ...options(),
      browserType: chromium,
      host: { platform: "darwin", arch: "arm64" },
    });
    await macPool.contextFor("default", "agent");
    const macArgs = launches.launch.mock.calls[0]?.[0]?.args ?? [];
    const macEnable = macArgs.find((arg) => arg.startsWith("--enable-features="));
    expect(macEnable).toContain("CDPScreenshotNewSurface");
    expect(macEnable).toContain("WebAuthenticationFilter:json/");
    const macDisable = macArgs.find((arg) => arg.startsWith("--disable-features="));
    expect(macDisable).toContain("FedCm");
    expect(macDisable).toContain("ThirdPartyStoragePartitioning");
    await macPool.close();

    const winPool = new ServerBrowserContexts({
      ...options(),
      browserType: chromium,
      host: { platform: "win32", arch: "x64" },
    });
    await winPool.contextFor("default", "agent");
    const winArgs = launches.launch.mock.calls[1]?.[0]?.args ?? [];
    const winDisable = winArgs.find((arg) => arg.startsWith("--disable-features="));
    expect(winDisable).toContain("FedCm");
    expect(winDisable).toContain("WebAuthenticationUseNativeWinApi");
    expect(winDisable).toContain("ThirdPartyStoragePartitioning");
    await winPool.close();
  });

  it("leaves the profile directory in place when close fails, and a retry does not delete a live profile", async () => {
    const human = makeContext();
    const replacement = makeContext();
    let overlapped: Promise<BrowserContext> | undefined;
    launches.persistent
      .mockResolvedValueOnce(human as unknown as BrowserContext)
      .mockResolvedValue(replacement as unknown as BrowserContext);
    const pool = new ServerBrowserContexts(options());
    human.close.mockImplementationOnce(() => {
      overlapped = pool.contextFor("work-team");
      return Promise.reject(new Error("close failed"));
    });
    human.close.mockRejectedValueOnce(new Error("close failed"));
    const context = await pool.contextFor("work-team");
    await expect(pool.clearProfile("work-team")).rejects.toThrow("close failed");
    expect(launches.rm).not.toHaveBeenCalled();
    expect(launches.persistent).toHaveBeenCalledOnce();
    await expect(overlapped).resolves.toBe(context);
    await expect(pool.clearProfile("work-team")).rejects.toThrow("close failed");
    expect(human.close).toHaveBeenCalledTimes(2);
    expect(replacement.close).not.toHaveBeenCalled();
    expect(launches.rm).not.toHaveBeenCalled();
    await pool.clearProfile("work-team");
    expect(human.close).toHaveBeenCalledTimes(3);
    expect(launches.rm).toHaveBeenCalledOnce();
    await pool.close();
  });

  it("observes a Chrome exit when a clear overlaps the launch and close fails", async () => {
    const human = makeContext();
    const replacement = makeContext();
    const started = Promise.withResolvers<void>();
    const releaseLaunch = Promise.withResolvers<BrowserContext>();
    launches.persistent.mockImplementationOnce(() => {
      started.resolve();
      return releaseLaunch.promise;
    });
    launches.persistent.mockResolvedValue(replacement as unknown as BrowserContext);
    const onContextClose = vi.fn();
    const pool = new ServerBrowserContexts({ ...options(), onContextClose });
    const opening = pool.contextFor("work-team");
    await started.promise;
    human.close.mockRejectedValueOnce(new Error("close failed"));
    const clearing = pool.clearProfile("work-team");
    releaseLaunch.resolve(human as unknown as BrowserContext);
    await expect(clearing).rejects.toThrow("close failed");
    await expect(opening).resolves.toBe(human);
    expect(launches.rm).not.toHaveBeenCalled();
    const closeListener = human.on.mock.calls.find(([event]) => event === "close")?.[1];
    expect(closeListener).toEqual(expect.any(Function));
    closeListener?.();
    expect(onContextClose).toHaveBeenCalledExactlyOnceWith(human);
    await expect(pool.contextFor("work-team")).resolves.toBe(replacement);
    expect(launches.persistent).toHaveBeenCalledTimes(2);
    await pool.close();
  });

  it("launches with the reduced Chrome user agent its pages present, and the GPU on", async () => {
    launches.persistent.mockResolvedValue(makeContext() as unknown as BrowserContext);
    const pool = new ServerBrowserContexts({
      ...options(),
      host: { platform: "linux", arch: "x64", platformVersion: "6.8.0" },
    });
    await pool.contextFor("default");
    const linuxLaunch = launches.persistent.mock.calls[0]?.[1];
    const args = linuxLaunch?.args ?? [];
    expect(pool.identity.userAgent).toBe(
      "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/154.0.0.0 Safari/537.36",
    );
    expect(pool.identity.userAgentMetadata.platformVersion).toBe("6.8.0");
    expect(args).toContain(`--user-agent=${pool.identity.userAgent}`);
    expect(args).toContain("--use-angle=vulkan");
    expect(args).toContain("--screen-info={3840x2160 workAreaBottom=96}");
    expect(args).not.toContain("--disable-gpu");
    expect(linuxLaunch?.ignoreDefaultArgs).toEqual([
      "--enable-automation",
      "--disable-component-update",
      "--hide-scrollbars",
    ]);
    expect(pool.identity.userAgentMetadata.fullVersionList).toContainEqual({
      brand: "Google Chrome",
      version: "154.0.8037.92",
    });
    await pool.close();
    const mac = new ServerBrowserContexts({
      ...options(),
      host: { platform: "darwin", arch: "arm64", platformVersion: "26.7.1" },
    });
    launches.persistent.mockResolvedValue(makeContext() as unknown as BrowserContext);
    await mac.contextFor("default");
    const macLaunch = launches.persistent.mock.calls[1]?.[1];
    expect(macLaunch?.args).not.toContain("--use-angle=vulkan");
    expect(macLaunch?.args).toContain("--screen-info={3840x2160 workAreaTop=60}");
    expect(macLaunch?.ignoreDefaultArgs).toEqual([
      "--enable-automation",
      "--disable-component-update",
    ]);
    expect(mac.identity.userAgent).toContain("(Macintosh; Intel Mac OS X 10_15_7)");
    expect(mac.identity.userAgentMetadata.platformVersion).toBe("26.7.1");
    await mac.close();
  });

  it("formats host platformVersion to match Chrome on macOS, Linux, and Windows", () => {
    expect(
      hostPlatformVersion("darwin", {
        darwinPlist: "<dict><key>ProductVersion</key><string>26.7.1</string></dict>",
      }),
    ).toBe("26.7.1");
    expect(
      hostPlatformVersion("darwin", {
        darwinPlist: "<dict><key>ProductVersion</key><string>15.4</string></dict>",
      }),
    ).toBe("15.4.0");
    expect(hostPlatformVersion("linux", { kernelRelease: "6.8.0-45-generic" })).toBe("");
    // Windows 10 RS5+ reads HIWORD.LOWORD.0 from UniversalApiContract DWORD, falling back to 19.0.0.
    expect(
      hostPlatformVersion("win32", {
        kernelRelease: "10.0.19045",
        windowsUniversalApiContract: 0x000a0000,
      }),
    ).toBe("10.0.0");
    expect(
      hostPlatformVersion("win32", {
        kernelRelease: "10.0.22631",
        windowsUniversalApiContract: 0x000f0001,
      }),
    ).toBe("15.1.0");
    expect(
      hostPlatformVersion("win32", {
        kernelRelease: "10.0.19045",
        windowsUniversalApiContract: null,
      }),
    ).toBe("19.0.0");
    // Registry lookup resolves reg.exe via windowsSystem32Path (never a bare name) and parses REG_DWORD.
    const execFileSync = vi.fn(
      () =>
        "\r\nHKEY_LOCAL_MACHINE\\SOFTWARE\\Microsoft\\WindowsRuntime\\WellKnownContracts\r\n" +
        "    Windows.Foundation.UniversalApiContract    REG_DWORD    0xf0001\r\n",
    );
    expect(
      hostPlatformVersion("win32", {
        kernelRelease: "10.0.22631",
        env: { SystemRoot: String.raw`D:\Windows` },
        execFileSync,
      }),
    ).toBe("15.1.0");
    expect(execFileSync).toHaveBeenCalledExactlyOnceWith(
      String.raw`D:\Windows\System32\reg.exe`,
      [
        "query",
        String.raw`HKLM\SOFTWARE\Microsoft\WindowsRuntime\WellKnownContracts`,
        "/v",
        "Windows.Foundation.UniversalApiContract",
        "/reg:64",
      ],
      { encoding: "utf8", windowsHide: true },
    );
    // Pre-RS5 Windows 10 uses the fixed build mapping.
    expect(hostPlatformVersion("win32", { kernelRelease: "10.0.17134" })).toBe("6.0.0");
    expect(hostPlatformVersion("win32", { kernelRelease: "10.0.10240" })).toBe("1.0.0");
    expect(hostPlatformVersion("win32", { kernelRelease: "6.3.9600" })).toBe("0.3.0");
  });

  it("drops --disable-component-update in publicBrowser while keeping --disable-gpu", async () => {
    const browser = makeBrowser();
    launches.launch.mockResolvedValueOnce(browser as unknown as Browser);
    const rendered = await ServerBrowserContexts.publicBrowser({
      executable: "/test/chromium",
      proxyPort: 9999,
      env: {},
    });
    const launchOptions = launches.launch.mock.calls[0]?.[0];
    expect(launchOptions?.ignoreDefaultArgs).toContain("--enable-automation");
    expect(launchOptions?.ignoreDefaultArgs).toContain("--disable-component-update");
    expect(launchOptions?.args).toContain("--disable-gpu");
    await rendered.close();
  });

  it("refuses a browser that is not the pinned version", async () => {
    const human = makeContext("HeadlessChrome/155.0.1.2");
    launches.persistent.mockResolvedValue(human as unknown as BrowserContext);
    const pool = new ServerBrowserContexts(options());
    await expect(pool.contextFor("default")).rejects.toMatchObject({
      name: "Error",
      expected: "154.0.8037.92",
      actual: "155.0.1.2",
    });
    expect(human.close).toHaveBeenCalled();
    const browser = { ...makeBrowser(), version: () => "153.0.1.1" };
    launches.launch.mockResolvedValue(browser as unknown as Browser);
    await expect(pool.contextFor("default", "agent")).rejects.toMatchObject({
      actual: "153.0.1.1",
    });
    expect(browser.close).toHaveBeenCalled();
    await pool.close();
  });

  it("reports the close error when a failed start cannot close the context", async () => {
    const locked = makeContext("HeadlessChrome/155.0.1.2");
    locked.close.mockRejectedValueOnce(new Error("profile lock held"));
    launches.persistent.mockResolvedValue(locked as unknown as BrowserContext);
    const pool = new ServerBrowserContexts(options());
    const closeFailure = await pool.contextFor("locked").then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(closeFailure).toMatchObject({ message: "profile lock held" });
    expect(closeFailure).toMatchObject({ cause: { actual: "155.0.1.2" } });
    await pool.close();
  });

  it("observes a Chrome exit while the launcher releases and does not cache that context", async () => {
    const human = makeContext();
    const { configuration, release } = withLauncher();
    release.mockImplementationOnce(async () => {
      await human.close();
    });
    launches.persistent
      .mockResolvedValueOnce(human as unknown as BrowserContext)
      .mockResolvedValue(makeContext() as unknown as BrowserContext);
    const pool = new ServerBrowserContexts(configuration);
    await expect(pool.contextFor("default")).rejects.toThrow("closed while it started");
    const reopened = await pool.contextFor("default");
    expect(reopened).not.toBe(human);
    expect(launches.persistent).toHaveBeenCalledTimes(2);
    await pool.close();
  });

  it("never caches a persistent context that closes while it starts", async () => {
    const crashing = makeContext();
    crashing.newCDPSession.mockImplementationOnce(async () => ({
      send: vi.fn(async () => ({ product: "HeadlessChrome/154.0.8037.92" })),
      // Chrome exits after answering, while the session detaches.
      detach: vi.fn(async () => {
        await crashing.close();
      }),
    }));
    launches.persistent
      .mockResolvedValueOnce(crashing as unknown as BrowserContext)
      .mockResolvedValue(makeContext() as unknown as BrowserContext);
    const pool = new ServerBrowserContexts(options());
    await expect(pool.contextFor("default")).rejects.toThrow("closed while it started");
    const reopened = await pool.contextFor("default");
    expect(reopened).not.toBe(crashing);
    expect(launches.persistent).toHaveBeenCalledTimes(2);
    await pool.close();
  });

  it("keeps a persistent context's first page as its reserved page and recreates it", async () => {
    const human = makeContext();
    launches.persistent.mockResolvedValue(human as unknown as BrowserContext);
    const pool = new ServerBrowserContexts(options());
    const context = await pool.contextFor("default");
    const first = human.opened[0]!;
    expect(await pool.reservedPage(context)).toBe(first);
    expect(first.close).not.toHaveBeenCalled();
    await first.close();
    const replacement = await pool.reservedPage(context);
    expect(replacement).not.toBe(first);
    expect(human.newPage).toHaveBeenCalledTimes(1);
    await pool.close();
    expect(human.newPage).toHaveBeenCalledTimes(1);
    const browser = makeBrowser();
    launches.launch.mockResolvedValue(browser as unknown as Browser);
    const isolated = new ServerBrowserContexts(options());
    await expect(
      isolated.reservedPage(await isolated.contextFor("default", "agent")),
    ).rejects.toThrow("no reserved page");
    await isolated.close();
  });
});
