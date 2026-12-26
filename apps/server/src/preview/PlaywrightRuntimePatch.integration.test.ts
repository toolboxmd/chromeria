// oxlint-disable effecttsgo/node-builtin-import -- Drives real Chrome for Testing against a local fixture server.
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, beforeAll, describe, expect, it, vi } from "vite-plus/test";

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
      response.end(`
        let reads = 0;
        const err = new Error("worker-probe");
        Object.defineProperty(err, "name", { get() { reads += 1; return "Error"; } });
        console.debug(err);
        console.log("worker-console-line");
        self.workerTag = "worker-ok";
        postMessage({ ua: navigator.userAgent, reads });
      `);
      return;
    }
    if (path === "/sw.js") {
      response.setHeader("Content-Type", "text/javascript");
      response.end(`
        self.addEventListener("message", (event) => {
          let reads = 0;
          const err = new Error("sw-probe");
          Object.defineProperty(err, "name", { get() { reads += 1; return "Error"; } });
          console.debug(err);
          console.log("sw-console-line");
          event.source.postMessage({ reads });
        });
      `);
      return;
    }
    if (path === "/nested") {
      response.setHeader("Content-Type", "text/html");
      response.end(
        `<!doctype html><title>Nested child</title><script>${PROBE_SCRIPT}window.top.postMessage({ nestedProbe: window.__probeAtLoad }, "*");</script>`,
      );
      return;
    }
    if (path === "/frame") {
      response.setHeader("Content-Type", "text/html");
      response.end(
        `<!doctype html><title>Child frame</title><script>${PROBE_SCRIPT}parent.postMessage({ childProbe: window.__probeAtLoad }, "*");</script><iframe src="${loopbackOrigin}/nested"></iframe>`,
      );
      return;
    }
    if (path === "/same-origin-frame") {
      response.setHeader("Content-Type", "text/html");
      response.end("<!doctype html><title>Transient frame</title>");
      return;
    }
    if (path === "/console") {
      response.setHeader("Content-Type", "text/html");
      response.end(`<!doctype html>
        <meta http-equiv="Content-Security-Policy" content="img-src 'self'">
        <title>Console page</title>
        <script>
          console.log("alpha", "beta");
          console.log("Downloaded data:text/plain,example");
          console.warn("warn-text");
          console.error("err-text");
          console.info("info-text");
          console.debug("debug-text");
          fetch("/missing").finally(() => console.log("console-done"));
        </script>
        <img src="data:image/png;base64,S0VZ">`);
      return;
    }
    if (path === "/binding-1" || path === "/binding-2") {
      response.setHeader("Content-Type", "text/html");
      response.end(
        `<!doctype html><title>${path}</title><script>window.__bindingPromise = window.chromeriaEcho(${JSON.stringify(path)});</script>`,
      );
      return;
    }
    if (path === "/plain") {
      response.setHeader("Content-Type", "text/html");
      response.end("<!doctype html><title>Plain loaded page</title><p>ready</p>");
      return;
    }
    if (path === "/worker-page") {
      response.setHeader("Content-Type", "text/html");
      response.end(`<!doctype html><title>Worker page</title><script>
        window.__workerResult = new Promise((resolve) => {
          const worker = new Worker("/worker.js");
          worker.onmessage = (event) => resolve(event.data);
        });
        window.__swResult = (async () => {
          const reply = new Promise((resolve) => {
            navigator.serviceWorker.onmessage = (event) => resolve(event.data);
          });
          await navigator.serviceWorker.register("/sw.js");
          (await navigator.serviceWorker.ready).active.postMessage("go");
          return await reply;
        })();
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
      window.__nestedProbe = new Promise((resolve) => {
        window.addEventListener("message", (event) => {
          if (event.data && event.data.nestedProbe) resolve(event.data.nestedProbe);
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
  it("reacquires before waiting when a navigation invalidates a shared acquisition", async () => {
    await withPool("navigation", async (pool) => {
      const page = await (await pool.contextFor("default")).newPage();
      const frame = (
        page as unknown as {
          _connection: {
            toImpl(value: unknown): {
              _chromeriaDropContexts(): void;
              _chromeriaSession(): {
                __chromeriaEmitExecutionContext(input: unknown): Promise<void>;
              };
              existingContext(world: string): unknown;
              context(world: string, usePromise?: boolean, retried?: boolean): Promise<unknown>;
            };
          };
        }
      )._connection.toImpl(page.mainFrame());
      frame._chromeriaDropContexts();
      const stale = Promise.withResolvers<void>();
      using emit = vi
        .spyOn(frame._chromeriaSession(), "__chromeriaEmitExecutionContext")
        .mockReturnValueOnce(stale.promise);
      const acquire = frame.context.bind(frame);
      using _calls = vi.spyOn(frame, "context").mockImplementation((world, usePromise, retried) => {
        if (usePromise && !frame.existingContext(world))
          throw new Error("Waited on an empty context after navigation");
        return acquire(world, usePromise, retried);
      });
      const first = frame.context("main");
      frame._chromeriaDropContexts();
      const joined = frame.context("main");
      stale.resolve();
      const [a, b] = await Promise.all([first, joined]);
      expect(a).toBe(b);
      expect(emit).toHaveBeenCalledTimes(2);

      frame._chromeriaDropContexts();
      emit.mockResolvedValueOnce(undefined).mockResolvedValueOnce(undefined);
      await expect(frame.context("main")).rejects.toThrow("Execution context was destroyed");
      expect(emit).toHaveBeenCalledTimes(4);
    });
  });

  it("reads the Error name getter once across main, OOPIF, and nested OOPIF frames without adding globals or retaining detached contexts", async () => {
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

      const nestedProbe = await page.evaluate<{ debugNameReads: number; logNameReads: number }>(
        "window.__nestedProbe",
      );
      expect(nestedProbe).toEqual({ debugNameReads: 1, logNameReads: 1 });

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
              "__nestedProbe",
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

      // Both the OOPIF and its same-process nested descendant evaluate against the OOPIF renderer.
      const childFrame = page.frames().find((frame) => frame.url() === `${loopbackOrigin}/frame`);
      const nestedFrame = page.frames().find((frame) => frame.url() === `${loopbackOrigin}/nested`);
      expect(childFrame).toBeDefined();
      expect(nestedFrame).toBeDefined();
      expect(await childFrame!.evaluate<string>("document.title")).toBe("Child frame");
      expect(await nestedFrame!.evaluate<string>("document.title")).toBe("Nested child");

      // Removing an evaluated same-process iframe cleans its execution context from the session map.
      const mainSessionContexts = (
        page as unknown as {
          _connection: {
            toImpl: (value: unknown) => {
              delegate: { _mainFrameSession: { _contextIdToContext: Map<number, unknown> } };
            };
          };
        }
      )._connection.toImpl(page).delegate._mainFrameSession._contextIdToContext;
      const beforeDetachCount = mainSessionContexts.size;
      const detached = Promise.withResolvers<void>();
      page.once("framedetached", () => detached.resolve());
      await page.evaluate(`new Promise((resolve) => {
        const frame = document.createElement("iframe");
        frame.id = "transient";
        frame.onload = () => resolve();
        frame.src = ${JSON.stringify(`${localhostOrigin}/same-origin-frame`)};
        document.body.append(frame);
      })`);
      const transient = page
        .frames()
        .find((frame) => frame.url() === `${localhostOrigin}/same-origin-frame`);
      expect(transient).toBeDefined();
      expect(await transient!.evaluate<string>("document.title")).toBe("Transient frame");
      expect(mainSessionContexts.size).toBeGreaterThan(beforeDetachCount);
      await page.evaluate(`document.getElementById("transient").remove()`);
      await detached.promise;
      expect(mainSessionContexts.size).toBe(beforeDetachCount);
    });
  });

  it("preserves page console capture and consoleText data: handling without duplicating network logs", async () => {
    await withPool("console", async (pool) => {
      const context = await pool.contextFor("default");
      const page = await context.newPage();
      const entries: Array<{
        readonly type: string;
        readonly text: string;
        readonly formatted: string;
      }> = [];
      const done = Promise.withResolvers<void>();
      page.on("console", (message) => {
        const entry = {
          type: message.type(),
          text: message.text(),
          formatted: ServerBrowserPage.consoleText(message),
        };
        entries.push(entry);
        if (entry.text === "console-done") done.resolve();
      });

      await page.goto(`${localhostOrigin}/console`);
      await done.promise;

      expect(entries).toContainEqual({
        type: "log",
        text: "alpha beta",
        formatted: "alpha beta",
      });
      expect(entries).toContainEqual({
        type: "log",
        text: "Downloaded data:text/plain,example",
        formatted: "Downloaded data:text/plain,example",
      });
      expect(entries).toContainEqual({
        type: "warning",
        text: "warn-text",
        formatted: "warn-text",
      });
      expect(entries).toContainEqual({
        type: "error",
        text: "err-text",
        formatted: "err-text",
      });
      expect(entries).toContainEqual({
        type: "info",
        text: "info-text",
        formatted: "info-text",
      });
      expect(entries).toContainEqual({
        type: "debug",
        text: "debug-text",
        formatted: "debug-text",
      });
      // Chromium's own CSP Log.entryAdded diagnostic still strips the data: payload.
      expect(
        entries.some(
          (entry) =>
            entry.formatted.includes("data:image/png,…") && !entry.formatted.includes("S0VZ"),
        ),
      ).toBe(true);
      const missingErrors = entries.filter((entry) => entry.text.includes("404"));
      expect(missingErrors).toHaveLength(1);
    });
  });

  it("keeps preview_evaluate worlds, setContent, late page.exposeFunction, context.exposeFunction across navigation, and worker/SW console working", async () => {
    await withPool("features", async (pool) => {
      const context = await pool.contextFor("default");
      await context.exposeFunction("chromeriaEcho", (value: string) => `echo:${value}`);
      const page = await context.newPage();
      const cdp = await context.newCDPSession(page);
      await presentAsChrome(cdp, pool.identity);

      // Expose a page binding on an already-loaded page BEFORE any page.evaluate (like unloadDesktopPage).
      await page.goto(`${localhostOrigin}/plain`);
      await page.exposeFunction("chromeriaLateEcho", (value: string) => `late:${value}`);
      expect(await page.evaluate<string>(`window.chromeriaLateEcho("live")`)).toBe("late:live");

      await page.goto(localhostOrigin);
      expect(
        await ServerBrowserPage.evaluate(
          page,
          cdp,
          { expression: "window.pageExpando" },
          5_000,
          undefined,
          "main",
        ),
      ).toBe("main-world-only");
      expect(
        await ServerBrowserPage.evaluate(
          page,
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

      // Dedicated worker and service worker console logs and Error.name probes both work without Runtime.enable.
      const workerConsole = Promise.withResolvers<string>();
      const swConsole = Promise.withResolvers<string>();
      page.on("console", (message) => {
        if (message.text() === "worker-console-line") workerConsole.resolve(message.text());
      });
      context.on("console", (message) => {
        if (message.text() === "sw-console-line") swConsole.resolve(message.text());
      });
      const workerReady = page.waitForEvent("worker");
      await page.goto(`${localhostOrigin}/worker-page`);
      const worker = await workerReady;
      expect(await worker.evaluate("self.workerTag")).toBe("worker-ok");
      expect(
        await page.evaluate<{ readonly ua: string; readonly reads: number }>(
          "window.__workerResult",
        ),
      ).toEqual({ ua: pool.identity.userAgent, reads: 1 });
      expect(await page.evaluate<{ readonly reads: number }>("window.__swResult")).toEqual({
        reads: 1,
      });
      expect(await workerConsole.promise).toBe("worker-console-line");
      expect(await swConsole.promise).toBe("sw-console-line");

      // setContent works without Runtime.enable.
      await page.setContent("<!doctype html><title>Inline HTML</title><p>hello</p>");
      expect(await page.title()).toBe("Inline HTML");
    });
  });
});
