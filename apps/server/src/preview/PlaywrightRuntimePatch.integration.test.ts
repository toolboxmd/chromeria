// @effect-diagnostics nodeBuiltinImport:off - Drives real Chrome for Testing against a local fixture server.
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, beforeAll, describe, expect, it } from "vite-plus/test";

import { testChromium, testChromiumVersion, testHost } from "./ChromeForTesting.testkit.ts";
import { presentAsChrome, ServerBrowserContexts } from "./ServerBrowserContexts.ts";
import * as ServerBrowserPage from "./ServerBrowserPage.ts";

let server: NodeHttp.Server;
let localhostOrigin: string;
let loopbackOrigin: string;
let root: string;

const PROBE_SCRIPT = `
  window.addEventListener("load", () => {
    window.__initialWindowKeys = Object.getOwnPropertyNames(window);
  });
  window.pageExpando = "main-world-only";
  window.runRuntimeProbe = () => {
    let debugNameReads = 0;
    const debugError = new Error("probe-debug");
    Object.defineProperty(debugError, "name", {
      get() {
        debugNameReads += 1;
        return "Error";
      },
    });
    console.debug(debugError);

    let logNameReads = 0;
    const logError = new Error("probe-log");
    Object.defineProperty(logError, "name", {
      get() {
        logNameReads += 1;
        return "Error";
      },
    });
    console.log(logError);
    return { debugNameReads, logNameReads };
  };
  window.__probeAtLoad = window.runRuntimeProbe();
`;

beforeAll(async () => {
  root = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "chromeria-cft-runtime-patch-"));
  server = NodeHttp.createServer((request, response) => {
    const path = request.url ?? "/";
    if (path === "/missing") {
      response.statusCode = 404;
      response.end("not found");
      return;
    }
    if (path === "/worker.js") {
      response.setHeader("Content-Type", "text/javascript");
      response.end("self.workerTag = 'worker-ok'; postMessage(navigator.userAgent);");
      return;
    }
    if (path === "/frame") {
      response.setHeader("Content-Type", "text/html");
      response.end(
        `<!doctype html><title>Child frame</title><script>${PROBE_SCRIPT}parent.postMessage({ childProbe: window.__probeAtLoad }, "*");</script>`,
      );
      return;
    }
    if (path === "/console") {
      response.setHeader("Content-Type", "text/html");
      response.end(`<!doctype html><title>Console page</title><script>
        console.log("alpha", "beta");
        console.warn("warn-text");
        console.error("err-text");
        console.info("info-text");
        console.debug("debug-text");
        fetch("/missing").finally(() => console.log("console-done"));
      </script>`);
      return;
    }
    if (path === "/binding-1" || path === "/binding-2") {
      response.setHeader("Content-Type", "text/html");
      response.end(
        `<!doctype html><title>${path}</title><script>window.__bindingPromise = window.chromeriaEcho(${JSON.stringify(path)});</script>`,
      );
      return;
    }
    if (path === "/worker-page") {
      response.setHeader("Content-Type", "text/html");
      response.end(`<!doctype html><title>Worker page</title><script>
        window.__workerUa = new Promise((resolve) => {
          const worker = new Worker("/worker.js");
          worker.onmessage = (event) => resolve(event.data);
        });
      </script>`);
      return;
    }
    response.setHeader("Content-Type", "text/html");
    response.end(`<!doctype html><title>Probe page</title><script>
      ${PROBE_SCRIPT}
      window.__childProbe = new Promise((resolve) => {
        window.addEventListener("message", (event) => {
          if (event.data && event.data.childProbe) resolve(event.data.childProbe);
        });
      });
    </script><iframe src="${loopbackOrigin}/frame"></iframe>`);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("The fixture did not bind.");
  localhostOrigin = `http://localhost:${address.port}`;
  loopbackOrigin = `http://127.0.0.1:${address.port}`;
});

afterAll(async () => {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
  await NodeFSP.rm(root, { recursive: true, force: true });
});

const withPool = async (name: string, run: (pool: ServerBrowserContexts) => Promise<void>) => {
  const pool = new ServerBrowserContexts({
    profilesDir: NodePath.join(root, name),
    executable: async () => testChromium!,
    version: testChromiumVersion,
    host: testHost,
  });
  try {
    await run(pool);
  } finally {
    await pool.close();
  }
};

describe.skipIf(!testChromium)("Playwright Runtime.enable patch on Chrome for Testing", () => {
  it("reads the Error name getter once in main and cross-origin frames without adding main-world globals", async () => {
    await withPool("probe", async (pool) => {
      const context = await pool.contextFor("default");
      const page = await context.newPage();
      const cdp = await context.newCDPSession(page);
      await presentAsChrome(cdp, pool.identity);
      await page.goto(localhostOrigin);

      const mainProbe = await page.evaluate<{ debugNameReads: number; logNameReads: number }>(
        "window.__probeAtLoad",
      );
      expect(mainProbe).toEqual({ debugNameReads: 1, logNameReads: 1 });

      const childProbe = await page.evaluate<{ debugNameReads: number; logNameReads: number }>(
        "window.__childProbe",
      );
      expect(childProbe).toEqual({ debugNameReads: 1, logNameReads: 1 });

      // Evaluating in the main world must not leave bindings, Playwright globals, or UtilityScript in stacks.
      const afterEval = await page.evaluate<{
        readonly suspiciousInitialKeys: Array<string>;
        readonly addedKeys: Array<string>;
        readonly stack: string;
        readonly afterProbe: { debugNameReads: number; logNameReads: number };
      }>(`(() => {
        const initialKeys = window.__initialWindowKeys;
        const suspiciousInitialKeys = initialKeys.filter((key) =>
          /playwright|chromeria|rebrowser|__pw/i.test(key),
        );
        const before = new Set(initialKeys);
        const addedKeys = Object.getOwnPropertyNames(window).filter(
          (key) =>
            !before.has(key) &&
            ![
              "__initialWindowKeys",
              "pageExpando",
              "runRuntimeProbe",
              "__probeAtLoad",
              "__childProbe",
            ].includes(key),
        );
        return {
          suspiciousInitialKeys,
          addedKeys,
          stack: new Error("stack-check").stack ?? "",
          afterProbe: window.runRuntimeProbe(),
        };
      })()`);
      expect(afterEval.suspiciousInitialKeys).toEqual([]);
      expect(afterEval.addedKeys).toEqual([]);
      expect(afterEval.stack).not.toContain("UtilityScript");
      expect(afterEval.afterProbe).toEqual({ debugNameReads: 1, logNameReads: 1 });

      // Cross-origin frame evaluation works on demand and leaves no extra globals.
      const childFrame = page.frames().find((frame) => frame.url() === `${loopbackOrigin}/frame`);
      expect(childFrame).toBeDefined();
      const childTitle = await childFrame!.evaluate<string>("document.title");
      expect(childTitle).toBe("Child frame");
    });
  });

  it("preserves page console capture without duplicating network log entries", async () => {
    await withPool("console", async (pool) => {
      const context = await pool.contextFor("default");
      const page = await context.newPage();
      const entries: Array<{ readonly type: string; readonly text: string }> = [];
      const done = Promise.withResolvers<void>();
      page.on("console", (message) => {
        const entry = { type: message.type(), text: message.text() };
        entries.push(entry);
        if (entry.text === "console-done") done.resolve();
      });

      await page.goto(`${localhostOrigin}/console`);
      await done.promise;

      expect(entries).toContainEqual({ type: "log", text: "alpha beta" });
      expect(entries).toContainEqual({ type: "warning", text: "warn-text" });
      expect(entries).toContainEqual({ type: "error", text: "err-text" });
      expect(entries).toContainEqual({ type: "info", text: "info-text" });
      expect(entries).toContainEqual({ type: "debug", text: "debug-text" });
      const missingErrors = entries.filter((entry) => entry.text.includes("404"));
      expect(missingErrors).toHaveLength(1);
    });
  });

  it("keeps preview_evaluate worlds, setContent, exposeFunction across navigation, and workers working", async () => {
    await withPool("features", async (pool) => {
      const context = await pool.contextFor("default");
      await context.exposeFunction("chromeriaEcho", (value: string) => `echo:${value}`);
      const page = await context.newPage();
      const cdp = await context.newCDPSession(page);
      await presentAsChrome(cdp, pool.identity);

      await page.goto(localhostOrigin);
      expect(
        await ServerBrowserPage.evaluate(
          cdp,
          { expression: "window.pageExpando" },
          5_000,
          undefined,
          "main",
        ),
      ).toBe("main-world-only");
      expect(
        await ServerBrowserPage.evaluate(
          cdp,
          { expression: "({ expando: typeof window.pageExpando, title: document.title })" },
          5_000,
          undefined,
          "isolated",
        ),
      ).toEqual({ expando: "undefined", title: "Probe page" });

      // Binding exposed on the context must survive multiple full-document navigations.
      await page.goto(`${localhostOrigin}/binding-1`);
      expect(await page.evaluate("window.__bindingPromise")).toBe("echo:/binding-1");
      await page.goto(`${localhostOrigin}/binding-2`);
      expect(await page.evaluate("window.__bindingPromise")).toBe("echo:/binding-2");

      // Dedicated worker evaluation and presentAsChrome UA both work without Runtime.enable.
      const workerReady = page.waitForEvent("worker");
      await page.goto(`${localhostOrigin}/worker-page`);
      const worker = await workerReady;
      expect(await worker.evaluate("self.workerTag")).toBe("worker-ok");
      expect(await page.evaluate("window.__workerUa")).toBe(pool.identity.userAgent);

      // setContent works without Runtime.enable.
      await page.setContent("<!doctype html><title>Inline HTML</title><p>hello</p>");
      expect(await page.title()).toBe("Inline HTML");
    });
  });
});
