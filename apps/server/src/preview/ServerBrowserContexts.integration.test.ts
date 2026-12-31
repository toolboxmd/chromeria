// oxlint-disable effecttsgo/node-builtin-import -- Drives real Chrome for Testing profiles and a local fixture server.
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { INCOGNITO_BROWSER_PROFILE_ID } from "@t3tools/contracts/browserProfile";
import { chromium, type BrowserContext } from "playwright-core";
import { afterAll, beforeAll, describe, expect, it } from "vite-plus/test";

import {
  expectFullChrome,
  testChromium,
  testChromiumVersion,
  testHeadlessShell,
  testHost,
} from "./ChromeForTesting.testkit.ts";
import {
  greaseBrand,
  presentAsChrome,
  resizeAgentViewport,
  ServerBrowserContexts,
} from "./ServerBrowserContexts.ts";
import { captureViewport } from "./ServerBrowserPage.ts";
import { ServerCookieMirror } from "./ServerCookieMirror.ts";

const PAGE = `<!doctype html><script src="/app.js"></script><script>
  window.results = (async () => {
    const reply = (port) => new Promise((resolve) => (port.onmessage = (event) => resolve(event.data)));
    // Listen before any await: a worker's first message is lost without a listener.
    const dedicated = reply(new Worker("/dedicated.js"));
    const framed = new Promise((resolve) => addEventListener("message", (event) => event.data?.frame && resolve(event.data.frame)));
    const frame = document.createElement("iframe");
    frame.src = location.href.replace("localhost", "127.0.0.1") + "frame";
    document.documentElement.append(frame);
    const shared = reply(new SharedWorker("/shared.js").port);
    const service = new Promise((resolve) => (navigator.serviceWorker.onmessage = (event) => resolve(event.data)));
    await navigator.serviceWorker.register("/service.js");
    (await navigator.serviceWorker.ready).active.postMessage("ua");
    const high = await navigator.userAgentData.getHighEntropyValues(["fullVersionList", "uaFullVersion", "formFactors", "platformVersion"]);
    return {
      webdriver: navigator.webdriver,
      page: navigator.userAgent,
      brands: navigator.userAgentData.brands.map((brand) => brand.brand),
      fullVersionList: high.fullVersionList,
      uaFullVersion: high.uaFullVersion,
      formFactors: high.formFactors,
      platformVersion: high.platformVersion,
      frameBrands: await framed,
      dedicated: await dedicated,
      shared: await shared,
      service: await service,
    };
  })();
</script>`;
const SCRIPTS: Record<string, string> = {
  "/app.js": "window.appLoaded = true;",
  "/dedicated.js":
    "(async () => { const high = await navigator.userAgentData.getHighEntropyValues(['platformVersion']); postMessage([navigator.userAgent, navigator.userAgentData.brands, high.platformVersion]); })();",
  "/shared.js":
    "onconnect = (event) => event.ports[0].postMessage([navigator.userAgent, navigator.userAgentData.brands]);",
  "/service.js":
    "self.addEventListener('message', (event) => event.source.postMessage([navigator.userAgent, navigator.userAgentData.brands]));",
};

let server: NodeHttp.Server;
let origin: string;
const requests: Array<{ readonly path: string; readonly headers: NodeHttp.IncomingHttpHeaders }> =
  [];
let root: string;

beforeAll(async () => {
  root = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "chromeria-cft-contexts-"));
  server = NodeHttp.createServer((request, response) => {
    const path = request.url ?? "/";
    requests.push({ path, headers: request.headers });
    if (path === "/sw.js") {
      response.setHeader("Content-Type", "text/javascript");
      response.end(
        "self.addEventListener('install', (event) => event.waitUntil(self.skipWaiting())); self.addEventListener('activate', (event) => event.waitUntil(self.clients.claim()));",
      );
      return;
    }
    if (path === "/sw.html") {
      response.setHeader("Content-Type", "text/html");
      response.end(
        "<!doctype html><script>window.ready = navigator.serviceWorker.register('/sw.js').then(() => navigator.serviceWorker.ready);</script>",
      );
      return;
    }
    const script = SCRIPTS[path];
    response.setHeader("Content-Type", script ? "text/javascript" : "text/html");
    response.end(
      script ??
        (path === "/frame"
          ? "<script>parent.postMessage({ frame: navigator.userAgentData.brands }, '*')</script>"
          : PAGE),
    );
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("The fixture did not bind.");
  // localhost is a secure context, so client hints and service workers are on.
  origin = `http://localhost:${address.port}`;
});

afterAll(async () => {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
  await NodeFSP.rm(root, { recursive: true, force: true });
});

const makePool = (profilesDir: string, idleProfileTrimMs?: number) =>
  new ServerBrowserContexts({
    profilesDir,
    executable: async () => testChromium!,
    version: testChromiumVersion,
    host: testHost,
    ...(idleProfileTrimMs === undefined ? {} : { idleProfileTrimMs }),
  });

const withPool = async (
  name: string,
  run: (pool: ServerBrowserContexts) => Promise<void>,
  idleProfileTrimMs?: number,
) => {
  const pool = makePool(NodePath.join(root, name), idleProfileTrimMs);
  try {
    await run(pool);
  } finally {
    await pool.close();
  }
};

const sessionCookies = async (context: BrowserContext) =>
  (await context.cookies(origin)).map((cookie) => `${cookie.name}=${cookie.value}`);

describe.skipIf(!testChromium)("ServerBrowserContexts on Chrome for Testing", () => {
  it.each(["default", INCOGNITO_BROWSER_PROFILE_ID])(
    "keeps the monitor work area while rendering the %s tab's viewport",
    async (profile) => {
      await withPool(`screen-${profile}`, async (pool) => {
        const context = await pool.contextFor(profile);
        const page = await context.newPage();
        const cdp = await context.newCDPSession(page);
        const metrics = () =>
          page.evaluate(`({
            screen: [screen.width, screen.height],
            availTop: screen.availTop,
            workArea: [screen.availWidth, screen.availHeight],
            viewport: [innerWidth, innerHeight],
            dpr: devicePixelRatio
          })`);
        const monitor =
          testHost.platform === "darwin"
            ? { screen: [1920, 1080], availTop: 30, workArea: [1920, 1050] }
            : { screen: [1920, 1080], availTop: 0, workArea: [1920, 1032] };
        await resizeAgentViewport(page, cdp, { width: 1280, height: 800 }, 1);
        expect(await metrics()).toEqual({ ...monitor, viewport: [1280, 800], dpr: 2 });
        await resizeAgentViewport(page, cdp, { width: 1400, height: 900 }, 1);
        await page.goto(origin);
        expect(await metrics()).toEqual({ ...monitor, viewport: [1400, 900], dpr: 2 });

        const pngDimensions = (data: string) => {
          const png = Buffer.from(data, "base64");
          return [png.readUInt32BE(16), png.readUInt32BE(20)];
        };
        expect(pngDimensions(await captureViewport(cdp, { format: "png" }))).toEqual([2800, 1800]);
        const frame = new Promise<string>((resolve) =>
          cdp.once("Page.screencastFrame", ({ data }) => resolve(data)),
        );
        await cdp.send("Page.startScreencast", { format: "png" });
        expect(pngDimensions(await frame)).toEqual([2800, 1800]);
        await cdp.send("Page.stopScreencast");

        await resizeAgentViewport(page, cdp, { width: 1200, height: 900 }, 1.5);
        expect(await metrics()).toMatchObject({
          screen: monitor.screen,
          viewport: [800, 600],
          dpr: 3,
        });
        await resizeAgentViewport(page, cdp, { width: 1200, height: 900 }, 1);
        expect(pngDimensions(await captureViewport(cdp, { format: "png" }))).toEqual([2400, 1800]);
        expect(await metrics()).toEqual({
          screen: monitor.screen,
          availTop: 0,
          workArea: monitor.screen,
          viewport: [1200, 900],
          dpr: 2,
        });
      });
    },
  );

  it.each([
    { name: "persistent", profile: "default" },
    { name: "incognito", profile: INCOGNITO_BROWSER_PROFILE_ID },
    { name: "isolated", profile: "default", isolation: "agent" },
  ])(
    "rejects WebAuthn in $name tabs on every navigation and in child frames",
    async ({ name, profile, isolation }) => {
      await withPool(`webauthn-${name}`, async (pool) => {
        const context = await pool.contextFor(profile, isolation);
        const document = `<!doctype html>
        <button id="create">create</button>
        <button id="create-platform">create-platform</button>
        <script>
        const result = (promise) => Promise.race([
          promise.then(() => "resolved", (error) => error instanceof DOMException ? error.name : "not a DOMException"),
          new Promise((resolve) => setTimeout(() => resolve("pending"), 2000)),
        ]);
        const makeCreateOptions = (authenticatorSelection) => ({
          publicKey: {
            challenge: new Uint8Array(32), rp: {name: "Test"},
            user: {id: new Uint8Array([1]), name: "test", displayName: "Test"},
            pubKeyCredParams: [{type: "public-key", alg: -7}],
            ...(authenticatorSelection ? {authenticatorSelection} : {}),
          },
        });
        window.createResult = (promise) => Promise.race([
          promise.then(
            () => ({name: "resolved", message: ""}),
            (error) => error instanceof DOMException
              ? {name: error.name, message: error.message}
              : {name: "not a DOMException", message: String(error)},
          ),
          new Promise((resolve) => setTimeout(() => resolve({name: "pending", message: ""}), 2000)),
        ]);
        window.document.getElementById("create").addEventListener("click", () => {
          window.created = window.createResult(navigator.credentials.create(makeCreateOptions()));
        });
        window.document.getElementById("create-platform").addEventListener("click", () => {
          window.createdPlatform = window.createResult(
            navigator.credentials.create(makeCreateOptions({authenticatorAttachment: "platform"})),
          );
        });
        window.results = (async () => {
          const get = await result(navigator.credentials.get({publicKey: {challenge: new Uint8Array(32)}}));
          const getInternal = await result(navigator.credentials.get({publicKey: {
            challenge: new Uint8Array(32),
            allowCredentials: [{type: "public-key", id: new Uint8Array([1, 2, 3, 4]), transports: ["internal"]}],
          }}));
          const getHybrid = await result(navigator.credentials.get({publicKey: {
            challenge: new Uint8Array(32),
            allowCredentials: [{type: "public-key", id: new Uint8Array([1, 2, 3, 4]), transports: ["hybrid"]}],
          }}));
          const conditional = await result(navigator.credentials.get({mediation: "conditional", publicKey: {challenge: new Uint8Array(32)}}));
          return {
            get, getInternal, getHybrid, conditional,
            uvpaa: await PublicKeyCredential.isUserVerifyingPlatformAuthenticatorAvailable(),
            unsupported: await result(navigator.credentials.create({})),
            getToString: navigator.credentials.get.toString(),
            createToString: navigator.credentials.create.toString(),
            uvpaaToString: PublicKeyCredential.isUserVerifyingPlatformAuthenticatorAvailable.toString(),
            fnToString: Function.prototype.toString.toString(),
          };
        })();
      </script>`;
        const { port } = new URL(origin);
        // *.localhost origins are trustworthy loopback contexts with no TLS errors,
        // so removing the WebAuthenticationFilter flag makes these checks hang instead of passing.
        await context.route(`http://*.localhost:${port}/webauthn*`, (route) =>
          route.fulfill({ contentType: "text/html", body: document }),
        );
        const page = await context.newPage();
        const expectFrameResults = async (
          frame: (typeof page)["mainFrame"] extends () => infer F ? F : never,
        ) => {
          await frame.waitForFunction("window.results !== undefined");
          const seen = await frame.evaluate("window.results");
          expect(seen).toEqual({
            get: "NotAllowedError",
            getInternal: "NotAllowedError",
            getHybrid: "NotAllowedError",
            conditional: "NotAllowedError",
            uvpaa: false,
            unsupported: "NotSupportedError",
            getToString: "function get() { [native code] }",
            createToString: "function create() { [native code] }",
            uvpaaToString:
              "function isUserVerifyingPlatformAuthenticatorAvailable() { [native code] }",
            fnToString: "function toString() { [native code] }",
          });
          // Cross-origin create() requires transient user activation; click separately for each
          // call so both hit the FIDO filter rather than failing early on missing activation.
          await frame.click("#create");
          const created = await frame.evaluate<{ name: string; message: string }>("window.created");
          expect(created.name).toBe("NotAllowedError");
          expect(created.message).not.toContain("user activation");
          await frame.click("#create-platform");
          const createdPlatform = await frame.evaluate<{ name: string; message: string }>(
            "window.createdPlatform",
          );
          expect(createdPlatform.name).toBe("NotAllowedError");
          expect(createdPlatform.message).not.toContain("user activation");
        };
        for (const host of ["main", "second"]) {
          await page.goto(`http://${host}.localhost:${port}/webauthn`);
          await expectFrameResults(page.mainFrame());
          // Attaching and detaching a viewer CDP session must not weaken WebAuthn rejection.
          const viewer = await context.newCDPSession(page);
          await viewer.send("Page.enable");
          await viewer.detach();
          for (const frameHost of [host, "child"]) {
            const frameUrl = `http://${frameHost}.localhost:${port}/webauthn-frame`;
            await page.evaluate(`new Promise((resolve, reject) => {
              const frame = document.createElement("iframe");
              frame.allow = "publickey-credentials-get *; publickey-credentials-create *";
              frame.onload = () => resolve();
              frame.onerror = () => reject(new Error("iframe failed to load: " + ${JSON.stringify(frameUrl)}));
              frame.src = ${JSON.stringify(frameUrl)};
              document.documentElement.append(frame);
            })`);
            const child = page.frames().find((frame) => frame.url() === frameUrl);
            expect(child).toBeDefined();
            await expectFrameResults(child!);
          }
          expect(page.frames()).toHaveLength(3);
          expect(
            await page.evaluate('navigator.credentials.get({password: true, mediation: "silent"})'),
          ).toBeNull();
        }
      });
    },
  );

  it("presents one Chrome identity, without the webdriver flag, to the page, its workers and every request", async () => {
    const nativeBrowser = await chromium.launch({ executablePath: testChromium!, headless: true });
    let nativePlatformVersion: string;
    try {
      const nativePage = await nativeBrowser.newPage();
      await nativePage.goto(origin);
      nativePlatformVersion = await nativePage.evaluate<string>(
        "(async () => (await navigator.userAgentData.getHighEntropyValues(['platformVersion'])).platformVersion)()",
      );
    } finally {
      await nativeBrowser.close();
    }
    if (testHost.platform !== "linux") {
      expect(nativePlatformVersion).not.toBe("");
    }

    await withPool("identity", async (pool) => {
      const context = await pool.contextFor("default");
      const page = await context.newPage();
      await presentAsChrome(await context.newCDPSession(page), pool.identity);
      requests.length = 0;
      await page.goto(origin);
      await expectFullChrome(page);
      type Brands = Array<{ brand: string; version: string }>;
      const seen = await page.evaluate<{
        webdriver: boolean;
        page: string;
        brands: string[];
        fullVersionList: Brands;
        uaFullVersion: string;
        formFactors: string[];
        platformVersion: string;
        frameBrands: Brands;
        dedicated: [string, Brands, string];
        shared: [string, Brands];
        service: [string, Brands];
      }>("window.results");
      const widevine = await page.evaluate<boolean>(
        `(async () => {
          try {
            await navigator.requestMediaKeySystemAccess("com.widevine.alpha", [{
              initDataTypes: ["cenc"],
              videoCapabilities: [{ contentType: 'video/mp4; codecs="avc1.42E01E"' }],
            }]);
            return true;
          } catch {
            return false;
          }
        })()`,
      );
      const userAgent = pool.identity.userAgent;
      expect(userAgent).toMatch(/ Chrome\/\d+\.0\.0\.0 Safari\/537\.36$/);
      expect(seen.webdriver).toBe(false);
      expect(widevine).toBe(true);
      expect(seen.page).toBe(userAgent);
      for (const [name, [workerAgent]] of Object.entries({
        dedicated: seen.dedicated,
        shared: seen.shared,
        service: seen.service,
      }))
        expect(workerAgent, name).toBe(userAgent);
      // Shared workers can start before Playwright reaches them, so their hints may stay native.
      for (const [name, [, workerBrands]] of Object.entries({
        dedicated: seen.dedicated,
        service: seen.service,
      }))
        expect(
          workerBrands.map((each) => each.brand),
          name,
        ).toEqual(seen.brands);
      expect(seen.dedicated[2]).toBe(nativePlatformVersion);
      expect(
        seen.frameBrands.map((each) => each.brand),
        "a cross-origin frame shows the page's brands",
      ).toEqual(seen.brands);
      expect(seen.brands).toContain("Google Chrome");
      expect(seen.brands).toContain(greaseBrand(Number(testChromiumVersion.split(".")[0])).brand);
      expect(seen).toMatchObject({
        uaFullVersion: testChromiumVersion,
        formFactors: ["Desktop"],
        platformVersion: nativePlatformVersion,
      });
      expect(seen.fullVersionList).toContainEqual({
        brand: "Google Chrome",
        version: testChromiumVersion,
      });
      expect(JSON.stringify(seen)).not.toContain("Headless");
      const paths = requests.map((request) => request.path);
      expect(paths).toEqual(expect.arrayContaining(["/", "/app.js", ...Object.keys(SCRIPTS)]));
      for (const request of requests) {
        expect(request.headers["user-agent"], request.path).toBe(userAgent);
      }
      const document = requests.find((request) => request.path === "/")!;
      expect(document.headers["sec-ch-ua"]).toContain(
        `"Google Chrome";v="${testChromiumVersion.split(".")[0]}"`,
      );
      expect(document.headers["sec-ch-ua"]).not.toContain("Headless");
    });
  });

  it("uses Chrome's own GREASE brand", async () => {
    const browser = await chromium.launch({ executablePath: testChromium!, headless: true });
    try {
      const page = await browser.newPage();
      await page.goto(origin);
      const native = await page.evaluate<Array<{ brand: string; version: string }>>(
        "navigator.userAgentData.brands",
      );
      expect(native).toContainEqual(greaseBrand(Number(testChromiumVersion.split(".")[0])));
    } finally {
      await browser.close();
    }
  });

  it("keeps a profile's session alive while its tabs close, and recreates the reserved page", async () => {
    // Production waits 60s. Zero makes this test wait on the worker stopping, not the clock.
    await withPool(
      "keep-alive",
      async (pool) => {
        const context = await pool.contextFor("default");
        const reserved = await pool.reservedPage(context);
        const tab = await context.newPage();
        await tab.goto(`${origin}/sw.html`);
        await tab.evaluate("document.cookie = 'session=kept; path=/'");
        await tab.evaluate("window.ready");
        const browser = context.browser();
        if (!browser) throw new Error("The profile browser is missing.");
        const cdp = await browser.newBrowserCDPSession();
        const pageSession = await context.newCDPSession(reserved);
        try {
          await cdp.send("Target.setDiscoverTargets", { discover: true });
          const { targetInfos } = await cdp.send("Target.getTargets");
          const targetId = targetInfos.find(
            (info) => info.type === "service_worker" && info.url.includes("/sw.js"),
          )?.targetId;
          if (!targetId) throw new Error("The service worker target never appeared.");
          const stopped = new Promise<void>((resolve) => {
            // Chrome 158 drops this target without Target.targetDestroyed. The stopped
            // version event is the one that never arrives on main.
            cdp.on("Target.targetDestroyed", (event) => {
              if (event.targetId === targetId) resolve();
            });
            pageSession.on("ServiceWorker.workerVersionUpdated", (event) => {
              const version = event.versions.find((item) => item.scriptURL.includes("/sw.js"));
              if (version?.runningStatus === "stopped") resolve();
            });
          });
          await pageSession.send("ServiceWorker.enable");
          await tab.close();
          await stopped;
          const after = await cdp.send("Target.getTargets");
          expect(
            after.targetInfos.some(
              (info) => info.type === "service_worker" && info.url.includes("/sw.js"),
            ),
          ).toBe(false);
        } finally {
          await pageSession.detach();
          await cdp.detach();
        }
        expect(context.pages()).toEqual([reserved]);
        expect(await pool.contextFor("default")).toBe(context);
        expect(await sessionCookies(context)).toContain("session=kept");

        const mirror = new ServerCookieMirror(pool);
        const batch = (sequence: number, value: string) => ({
          environmentId: EnvironmentId.make("synthetic-environment"),
          sequence,
          profile: { id: "default", name: "Default", kind: "persistent" as const },
          mutations: [
            {
              type: "set" as const,
              cookie: {
                name: "mirrored",
                value,
                domain: "localhost",
                path: "/",
                secure: false,
                httpOnly: false,
                sameSite: "lax" as const,
              },
            },
          ],
        });
        await mirror.apply(batch(0, "first"));
        // Closing the last page ends the session on Linux, which is why nothing but
        // this test ever closes it; the profile itself must still work afterwards.
        await reserved.close();
        const replacement = await pool.reservedPage(context);
        expect(replacement).not.toBe(reserved);
        expect(replacement.isClosed()).toBe(false);
        // The mirror's session went with the old page; it attaches to the new one.
        await mirror.apply(batch(1, "second"));
        expect(await sessionCookies(context)).toContain("mirrored=second");
        const reopened = await context.newPage();
        await reopened.goto(origin);
        expect(await reopened.evaluate<string>("document.cookie")).toContain("mirrored=second");
      },
      0,
    );
  });

  it.skipIf(!testHeadlessShell)(
    "opens a profile the headless shell wrote with its cookies intact",
    async () => {
      const profilesDir = NodePath.join(root, "upgrade");
      const legacy = await chromium.launchPersistentContext(NodePath.join(profilesDir, "default"), {
        executablePath: testHeadlessShell!,
        headless: true,
      });
      await legacy.addCookies([
        {
          name: "remembered",
          value: "from-the-shell",
          url: origin,
          // 2100-01-01: a persistent cookie, not a session one.
          expires: 4_102_444_800,
        },
      ]);
      await legacy.close();
      await withPool("upgrade", async (pool) => {
        const context = await pool.contextFor("default");
        expect(await sessionCookies(context)).toContain("remembered=from-the-shell");
      });
    },
  );

  it.skipIf(!testChromium)(
    "disables FedCM so identity credential requests reject instead of hanging",
    async () => {
      await withPool("fedcm", async (pool) => {
        const context = await pool.contextFor(INCOGNITO_BROWSER_PROFILE_ID);
        const page = await context.newPage();
        await page.goto(origin);
        const result = await page.evaluate<{
          readonly identityCredential: string;
          readonly identityProvider: string;
          readonly outcome: string;
        }>(`(async () => {
          const outcome = await navigator.credentials
            .get({
              identity: {
                providers: [
                  {
                    configURL: "https://accounts.google.com/gsi/fedcm.json",
                    clientId: "test",
                  },
                ],
              },
            })
            .then(
              () => "resolved",
              (error) => error.name + ":" + error.message,
            );
          return {
            identityCredential: typeof window.IdentityCredential,
            identityProvider: typeof window.IdentityProvider,
            outcome,
          };
        })()`);
        expect(result.identityCredential).toBe("undefined");
        expect(result.identityProvider).toBe("undefined");
        expect(result.outcome).toContain("NotSupportedError");
      });
    },
  );
});
