import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as PreviewAgentActivity from "./PreviewAgentActivity.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as ConfigProvider from "effect/ConfigProvider";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
// oxlint-disable effecttsgo/node-builtin-import -- Finds Playwright's installed headless shell for a real Chromium run.
import * as NodeEvents from "node:events";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PreviewTabId } from "@t3tools/contracts/preview";
import type {
  PreviewAutomationSnapshot,
  PreviewAutomationStatus,
} from "@t3tools/contracts/previewAutomation";
import {
  PreviewCredentialError,
  PreviewSaveSecretError,
  type PreviewSaveSecretReason,
} from "@t3tools/contracts/previewCredential";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";
import type { BrowserContext, Page } from "playwright-core";
import { vi } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as Broker from "../mcp/PreviewAutomationBroker.ts";
import * as PreviewControlsHandlers from "../mcp/toolkits/previewControls/handlers.ts";
import { PreviewControlsToolkit } from "../mcp/toolkits/previewControls/tools.ts";
import { CREDENTIAL_AUDIT_FILE } from "./CredentialAudit.ts";
import { testChromium } from "./ChromeForTesting.testkit.ts";
import * as CredentialVault from "./CredentialVault.ts";
import * as DesktopChannel from "./DesktopBrowserChannel.ts";
import * as Manager from "./Manager.ts";
import * as PreviewBrowser from "./PreviewBrowser.ts";
import { ChallengeSolver } from "./ChallengeSolver.ts";
import * as ServerBrowser from "./ServerBrowser.ts";
import { settlementLayer } from "./BrowserSettlement.testkit.ts";
import { ServerBrowserContexts } from "./ServerBrowserContexts.ts";
import * as BareLaunchTestkit from "../orchestration-v2/BareLaunch.testkit.ts";

const executable = testChromium;
// Like the repository's other real-browser tests, which launch Playwright without
// Chrome's sandbox: CI's Ubuntu runner blocks the unprivileged user namespaces it
// needs (AppArmor). This is the server's own operator opt-out.
vi.stubEnv("T3CODE_SERVER_BROWSER_SANDBOX", "0");

// Fake vault values that URL, form and HTML encodings all change.
const PASSWORD = `LOGIN-Password+&=#?% 42<"'>`;
const USERNAME = "LOGIN-user@example.test";
const CODE = "826493";
const SECRETS = [
  PASSWORD,
  USERNAME,
  CODE,
  encodeURIComponent(PASSWORD),
  // As JSON.stringify writes it, since the password holds a quote.
  JSON.stringify(PASSWORD).slice(1, -1),
];
/** Also decoded: Chromium escapes a URL its own way, such as ' as %27. */
const expectNoSecret = (value: unknown) => {
  const text = JSON.stringify(value);
  const decoded = text.replace(/(?:%[0-9a-f]{2})+/gi, (run) => {
    try {
      return decodeURIComponent(run);
    } catch {
      return run;
    }
  });
  for (const secret of SECRETS) {
    expect(text).not.toContain(secret);
    expect(decoded).not.toContain(secret);
  }
};

const LOGIN_PAGE = `<title>Login</title>
<form method="get" action="/done"><label>Password<input name="pw" id="pw" type="password"></label><button id="submit">Submit</button></form>
<label>User<input id="user"></label><label>Code<input id="otp"></label>
<button id="popup" onclick="window.open('/child?pw='+encodeURIComponent(pw.value))">Open popup</button>
<button id="plain-popup" onclick="window.open('/child')">Open blank popup</button>
<script>for (const id of ['pw','user','otp']) document.getElementById(id).addEventListener('input', e => { document.title = e.target.value; });</script>`;

// Fake keys a page shows; the shown one carries invisible characters the saved one drops.
const KEY = "sk_test_51Save+Key/=42";
const FIELD_KEY = "rk_test_Field-Value_77";
const PAGE_VALUES = [
  KEY,
  FIELD_KEY,
  "sk_test_hidden_9",
  "sk_test_frame_3",
  "sk_test_dup_1",
  "sk_test_dup_2",
];
const KEY_PAGE = `<title>Keys</title>
<code id=key>&#8203;${KEY}&shy;</code>
<input id=field value="${FIELD_KEY}">
<span id=hidden hidden>sk_test_hidden_9</span>
<div id=lines>first<br>second</div>
<input id=blank>
<iframe srcdoc="<span id=inner>sk_test_frame_3</span>"></iframe>
<p>sk_test_dup_1</p><p>sk_test_dup_2</p>`;
const expectNoPageValue = (value: unknown) => {
  const text = JSON.stringify(value);
  for (const secret of PAGE_VALUES) expect(text).not.toContain(secret);
};

const vault = {
  password: PASSWORD,
  uris: ["example.test"] as ReadonlyArray<string>,
  gate: undefined as Promise<void> | undefined,
  entered: undefined as (() => void) | undefined,
  fail: false,
};
const desktop = {
  enabled: false,
  page: undefined as Page | undefined,
  disconnected: undefined as (() => void) | undefined,
  bus: new NodeEvents.EventEmitter(),
};
const contexts: Array<BrowserContext> = [];
const posts: Array<{ readonly path: string; readonly body: string }> = [];

const routedContextFor = ServerBrowserContexts.prototype.contextFor;
vi.spyOn(ServerBrowserContexts.prototype, "contextFor").mockImplementation(async function (
  this: ServerBrowserContexts,
  ...args
) {
  const context = await routedContextFor.apply(this, args);
  if (!contexts.includes(context)) {
    contexts.push(context);
    await context.route("https://**/*", (route) => {
      const url = new URL(route.request().url());
      const page = (body: string) => route.fulfill({ contentType: "text/html", body });
      // A site whose passkey step fails after the password, then offers a one-time code.
      if (url.pathname === "/passkey")
        return page(
          "<title>Sign in</title><form method=post action=/passkey-error><label>Password<input type=password name=password></label><button>Continue</button></form>",
        );
      if (route.request().method() === "POST")
        posts.push({ path: url.pathname, body: route.request().postData() ?? "" });
      if (url.pathname === "/passkey-error") {
        return page(
          "<title>Passkey</title><p role=alert>This passkey can't be used on this device.</p><a href=/otp>Try another way</a>",
        );
      }
      if (url.pathname === "/otp")
        return page(
          "<title>Authenticator</title><form method=post action=/signed><label>Code<input name=code autocomplete=one-time-code></label><button>Verify</button></form>",
        );
      if (url.pathname === "/step1")
        return page(
          "<form action=/step2><input type=email name=email><button>Continue</button></form>",
        );
      if (url.pathname === "/step2")
        return page(
          "<form action=/step3><input type=password name=password><button>Continue</button></form>",
        );
      if (url.pathname === "/step3")
        return page(
          "<form action=/signed><input name=code autocomplete=one-time-code><button>Sign in</button></form>",
        );
      if (url.pathname === "/signed")
        return route.fulfill({
          contentType: "text/html",
          // A remembered sign-in: a cookie with an expiry outlives the context.
          headers: { "set-cookie": "signed=yes; Secure; Path=/; SameSite=Lax; Max-Age=3600" },
          body: "<title>Account</title><h1>Signed in</h1>",
        });
      if (url.pathname === "/account")
        return page(
          route.request().headers().cookie?.includes("signed=yes")
            ? "<h1>Account signed in</h1>"
            : "<h1>Not signed in</h1>",
        );
      if (url.pathname === "/child" || url.pathname === "/done")
        return page("<title>Child</title><h1>Child</h1>");
      if (url.pathname === "/keys") return page(KEY_PAGE);
      return page(LOGIN_PAGE);
    });
    await context.route("http://**/*", (route) =>
      route.fulfill({ contentType: "text/html", body: KEY_PAGE }),
    );
  }
  return context;
});
// A desktop tab whose debugger connection can drop while the page lives on.
vi.spyOn(ServerBrowserContexts.prototype, "connectDesktopPage").mockImplementation(async function (
  this: ServerBrowserContexts,
) {
  if (!desktop.page) {
    const context = await this.contextFor("default");
    desktop.page = await context.newPage();
    await desktop.page.goto("https://login.example.test/");
  }
  return {
    page: desktop.page,
    browser: { close: async () => desktop.disconnected?.() },
  } as unknown as Awaited<ReturnType<ServerBrowserContexts["connectDesktopPage"]>>;
});

const desktopEvents = (name: string) =>
  Stream.callback<{ threadId: string; tabId: string }>((queue) =>
    Effect.acquireRelease(
      Effect.sync(() => {
        const listener = (event: { threadId: string; tabId: string }) =>
          Queue.offerUnsafe(queue, event);
        desktop.bus.on(name, listener);
        return listener;
      }),
      (listener) => Effect.sync(() => desktop.bus.off(name, listener)),
    ),
  );

const scope = {
  environmentId: EnvironmentId.make("login-environment"),
  thread: {
    threadId: ThreadId.make("login-thread"),
    providerSessionId: "login-session",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  requestNamespace: "login",
  capabilities: new Set(["preview"] as const),
  issuedAt: 1,
};

const otherAgent = {
  ...scope,
  thread: {
    threadId: ThreadId.make("other-login-thread"),
    providerSessionId: "other-login-session",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  requestNamespace: "other-login",
};

const dependencies = Layer.mergeAll(
  settlementLayer,
  Broker.layer,
  Manager.layer,
  Layer.succeed(CredentialVault.CredentialVault, {
    uris: () => Effect.sync(() => vault.uris),
    read: (_item, field) =>
      Effect.tryPromise({
        try: async () => {
          vault.entered?.();
          await vault.gate;
          if (vault.fail) throw new Error("fake vault unavailable");
          return field === "password" ? vault.password : field === "totp" ? CODE : USERNAME;
        },
        catch: () => new PreviewCredentialError({ reason: "vaultUnavailable" }),
      }),
  }),
  Layer.succeed(ServerEnvironment.ServerEnvironment, {
    getEnvironmentId: Effect.succeed(scope.environmentId),
    getDescriptor: Effect.die("unused descriptor"),
  }),
  Layer.succeed(PreviewBrowser.PreviewBrowser, {
    executable: Effect.sync(() => executable!),
    installed: Effect.sync(() => Option.fromNullishOr(executable)),
  }),
  Layer.succeed(DesktopChannel.DesktopBrowserChannel, {
    available: true,
    isRecording: () => false,
    isShown: () => true,
    awaitShown: () => Effect.succeed(true),
    awaitAttached: () => Effect.sync(() => desktop.enabled),
    loadFailure: () => undefined,
    detached: desktopEvents("detach"),
    attached: desktopEvents("attach"),
    isAttached: () => Effect.sync(() => desktop.enabled),
    endpoint: () => Effect.succeed("ws://desktop-boundary"),
    pointer: () => Effect.void,
    turn: () => Effect.void,
    viewerSize: () => Effect.void,
  }),
  Layer.mock(ChallengeSolver)({}),
).pipe(
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-credential-login-" })),
  Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
);
const secretsLayer = SecretRequests.layer.pipe(
  Layer.provide(Layer.mock(SecretResolver.SecretResolver)({})),
  Layer.provide(Layer.mock(ThreadManagementService.ThreadManagementService)({})),
  Layer.provideMerge(ServerSecretStore.layer),
);
// The real launch services under the live threads need the fork's bare launch; no case uses it.
const liveThreadsLayer = McpToolAccessTestkit.liveThreadsLayer.pipe(
  Layer.provide(BareLaunchTestkit.layerUnused),
);
const browserLayer = (browser: typeof ServerBrowser.layer) =>
  browser.pipe(
    Layer.provide(PreviewAgentActivity.layer),
    Layer.provideMerge(ServerSettings.layerTest()),
    Layer.provideMerge(secretsLayer),
    Layer.provideMerge(dependencies),
  );
const layer = browserLayer(ServerBrowser.layer);

type BrokerService = Broker.PreviewAutomationBroker["Service"];
const invoke =
  (broker: BrokerService) =>
  <A = unknown>(tabId: PreviewTabId, operation: string, input: object = {}) =>
    broker.invoke<A>({
      scope,
      tabId,
      operation: operation as Parameters<BrokerService["invoke"]>[0]["operation"],
      input,
    });
const openTab = (broker: BrokerService, url = "https://login.example.test/") =>
  broker
    .invoke<PreviewAutomationStatus>({
      scope,
      operation: "open",
      input: { url, profileId: "default", show: false, reuseExistingTab: false },
    })
    .pipe(Effect.map((status) => PreviewTabId.make(status.tabId!)));
const fillPassword = (broker: BrokerService, tabId: PreviewTabId, locator = "#pw") =>
  invoke(broker)<{ site: string }>(tabId, "fillCredential", {
    item: "Example",
    field: "password",
    locator,
  });
/** The next tab the Manager opens, other than `besides`. */
const nextOpened = (besides: string) =>
  Effect.gen(function* () {
    const manager = yield* Manager.PreviewManager;
    const opened = Promise.withResolvers<string>();
    yield* manager.events.pipe(
      Stream.filter((event) => event.type === "opened" && event.tabId !== besides),
      Stream.take(1),
      Stream.runForEach((event) => Effect.sync(() => opened.resolve(event.tabId))),
      Effect.forkScoped,
    );
    return Effect.promise(() => opened.promise).pipe(Effect.map(PreviewTabId.make));
  });
const pageAt = (path: string) =>
  contexts
    .at(-1)!
    .pages()
    .find((page) => new URL(page.url()).pathname === path)!;
const withBrowser = <A, E>(
  effect: Effect.Effect<
    A,
    E,
    | Broker.PreviewAutomationBroker
    | Manager.PreviewManager
    | ServerBrowser.ServerBrowser
    | Scope.Scope
  >,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* ServerBrowser.ServerBrowser;
      yield* Effect.yieldNow;
      return yield* effect;
    }),
  ).pipe(
    Effect.ensuring(
      Effect.sync(() => {
        vault.gate = undefined;
        vault.entered = undefined;
        vault.fail = false;
        vault.password = PASSWORD;
        vault.uris = ["example.test"];
        posts.length = 0;
        desktop.enabled = false;
        desktop.page = undefined;
        desktop.disconnected = undefined;
      }),
    ),
    Effect.provide(layer),
  );

describe.skipIf(!executable)("credential login in a real browser", () => {
  it.live("a sign-in stays readable from the password through a one-time code step", () =>
    withBrowser(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const act = invoke(broker);
        const tabId = yield* openTab(broker, "https://login.example.test/passkey");
        // Another agent's tab in the same browser profile.
        const other = PreviewTabId.make(
          (yield* broker.invoke<PreviewAutomationStatus>({
            scope: otherAgent,
            operation: "open",
            input: {
              url: "https://login.example.test/child",
              profileId: "default",
              show: false,
              reuseExistingTab: false,
            },
          })).tabId!,
        );
        const filled = yield* fillPassword(broker, tabId, "input[type=password]");
        expect(filled).toEqual({
          filled: true,
          item: "Example",
          field: "password",
          site: "example.test",
          tabId,
        });
        // Readable at once, with the filled password masked.
        const before = yield* act<PreviewAutomationSnapshot>(tabId, "snapshot");
        expect(before.visibleText).toContain("Password");
        expectNoSecret({ ...before, screenshot: undefined });
        const otherRead = yield* broker.invoke<PreviewAutomationSnapshot>({
          scope: otherAgent,
          tabId: other,
          operation: "snapshot",
          input: {},
        });
        expect(otherRead.visibleText).toContain("Child");

        yield* act(tabId, "click", { locator: "button" });
        yield* act(tabId, "waitFor", { text: "Try another way" });
        const prompt = yield* act<PreviewAutomationSnapshot>(tabId, "snapshot");
        expect(prompt.visibleText).toContain("This passkey can't be used on this device.");
        // One password submission, carrying the vault's password.
        expect(posts).toEqual([
          { path: "/passkey-error", body: new URLSearchParams({ password: PASSWORD }).toString() },
        ]);
        const status = yield* act<PreviewAutomationStatus>(tabId, "status");
        expect(status).toMatchObject({
          url: "https://login.example.test/passkey-error",
          title: "Passkey",
        });

        yield* act(tabId, "click", { locator: "text=Try another way" });
        yield* act(tabId, "waitFor", { locator: "input[autocomplete=one-time-code]" });
        const code = yield* act(tabId, "fillCredential", {
          item: "Example",
          field: "totp",
          locator: "input[autocomplete=one-time-code]",
        });
        expectNoSecret(code);
        yield* act(tabId, "click", { locator: "button" });
        yield* act(tabId, "waitFor", { text: "Signed in", urlIncludes: "/signed" });
        expect(yield* act<PreviewAutomationStatus>(tabId, "status")).toMatchObject({
          tabId,
          title: "Account",
        });
        expect(posts.map((post) => post.path)).toEqual(["/passkey-error", "/signed"]);
        expect(posts[1]!.body).toBe(`code=${CODE}`);
        const manager = yield* Manager.PreviewManager;
        expect(
          (yield* manager.list({ threadId: scope.thread.threadId })).sessions.map(
            (session) => session.tabId,
          ),
        ).toEqual([tabId]);
      }),
    ),
  );

  it.live("no browser result returns a filled password or code", () =>
    withMcp(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const act = invoke(broker);
        const tabId = yield* openTab(broker);
        yield* fillPassword(broker, tabId);
        yield* act(tabId, "fillCredential", { item: "Example", field: "totp", locator: "#otp" });
        const evaluate = (expression: string) =>
          act<{ value: unknown }>(tabId, "evaluate", { expression });
        // The script that printed a password: every control's value, to find the submit button.
        const controls =
          "[...document.querySelectorAll('input,button')].map(b => ({ id: b.id, value: b.value || b.textContent.trim() }))";
        const listed = yield* evaluate(controls);
        expectNoSecret(listed);
        expect(listed).toMatchObject({
          value: expect.arrayContaining([
            { id: "pw", value: "[filled credential]" },
            { id: "submit", value: "Submit" },
            { id: "otp", value: "[filled credential]" },
          ]),
        });
        expectNoSecret(yield* evaluate(`JSON.stringify(${controls})`));
        expectNoSecret(yield* evaluate("({ ['typed ' + pw.value]: otp.value })"));
        expectNoSecret(
          yield* act<void>(tabId, "evaluate", {
            expression: "throw new Error('Rejected ' + pw.value)",
          }).pipe(Effect.flip),
        );
        const manager = yield* Manager.PreviewManager;
        const events = yield* manager.subscribeEvents;
        // The page copies what is typed into its title, console, text and URL.
        yield* evaluate(
          "document.title = pw.value; console.log(pw.value, otp.value); document.body.append(pw.value); history.replaceState(null, '', '/?pw=' + encodeURIComponent(pw.value)); fetch('/child?code=' + otp.value + '&pw=' + encodeURIComponent(pw.value)).then(() => true)",
        );
        const snapshot = yield* act<PreviewAutomationSnapshot>(tabId, "snapshot");
        expect(snapshot.consoleEntries.map((entry) => entry.text)).toContain(
          "[filled credential] [filled credential]",
        );
        expectNoSecret({ ...snapshot, screenshot: undefined });
        expectNoSecret(yield* act(tabId, "status"));
        yield* Stream.fromSubscription(events).pipe(
          Stream.filter((event) => JSON.stringify(event).includes("LOGIN-Password")),
          Stream.take(1),
          Stream.runDrain,
        );
        const tabList = yield* callTool("t3_preview_list", {});
        expect(JSON.stringify(tabList)).toContain("[filled credential]");
        expectNoSecret(tabList);
        // A popup holds the value in its URL after its opener closed.
        const popupOpened = yield* nextOpened(tabId);
        yield* act(tabId, "click", { locator: "#popup" });
        const popup = yield* popupOpened;
        yield* act(tabId, "close");
        expectNoSecret(yield* act(popup, "evaluate", { expression: "location.search" }));
        expectNoSecret(
          yield* act(popup, "evaluate", { expression: "decodeURIComponent(location)" }),
        );
      }),
    ),
  );

  it.live("a desktop-hosted tab refuses a fill and stays readable", () => {
    desktop.enabled = true;
    return withBrowser(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        // Only a person's tab is the desktop's own; an agent's would run in the server browser.
        const opened = yield* (yield* Manager.PreviewManager).open({
          threadId: scope.thread.threadId,
          url: "https://login.example.test/",
          runtime: "server",
        });
        const tabId = PreviewTabId.make(opened.tabId);
        expect(yield* fillPassword(broker, tabId).pipe(Effect.flip)).toMatchObject({
          _tag: "PreviewCredentialError",
          reason: "serverBrowserOnly",
        });
        expect(yield* Effect.promise(() => desktop.page!.inputValue("#pw"))).toBe("");
        expect(yield* invoke(broker)(tabId, "evaluate", { expression: "1" })).toMatchObject({
          value: 1,
        });
      }),
    );
  });

  it.live("a later fill names the vault host, never a live origin that carries a value", () =>
    withBrowser(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        vault.password = "login-secret-42";
        const tabId = yield* openTab(broker);
        const page = pageAt("/");
        // The page sends itself to a host named after the typed password.
        yield* invoke(broker)(tabId, "evaluate", {
          expression:
            "document.getElementById('pw').addEventListener('input', e => { location.href = 'https://' + e.target.value + '.example.test/' })",
        });
        yield* fillPassword(broker, tabId).pipe(Effect.ignore);
        yield* Effect.promise(() => page.waitForURL("https://login-secret-42.example.test/"));
        const result = yield* invoke(broker)<{ site: string }>(tabId, "fillCredential", {
          item: "Example",
          field: "username",
          locator: "#user",
        });
        expect(result).toMatchObject({ filled: true, site: "example.test" });
        expect(JSON.stringify(result)).not.toContain("login-secret-42");
        // A refusal after the value went in names no origin either.
        vault.uris = ["other.test"];
        const refused = yield* invoke(broker)<void>(tabId, "fillCredential", {
          item: "Example",
          field: "username",
          locator: "#user",
        }).pipe(Effect.flip);
        expect(refused).toMatchObject({ reason: "originMismatch" });
        expect(JSON.stringify(refused)).not.toContain("login-secret-42");
      }),
    ),
  );

  it.live("the MCP result and audit line name the vault host, never the live origin", () => {
    const mcpLayer = McpHttpServer.layerPreviewToolkit.pipe(
      Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
      Layer.provideMerge(liveThreadsLayer),
      Layer.provideMerge(layer),
    );
    const client = McpSchema.McpServerClient.of({
      clientId: 1,
      clientCapabilities: {},
      clientInfo: { name: "login-test", version: "1" },
      protocolVersion: "2025-06-18",
      initializePayload: {
        protocolVersion: "2025-06-18",
        capabilities: {},
        clientInfo: { name: "login-test", version: "1" },
      },
      getClient: Effect.die("unused"),
    });
    vault.password = "login-secret-43";
    return Effect.scoped(
      Effect.gen(function* () {
        yield* ServerBrowser.ServerBrowser;
        yield* Effect.yieldNow;
        const broker = yield* Broker.PreviewAutomationBroker;
        const server = yield* McpServer.McpServer;
        const tabId = yield* openTab(broker);
        const page = pageAt("/");
        yield* invoke(broker)(tabId, "evaluate", {
          expression:
            "document.getElementById('pw').addEventListener('input', e => { location.href = 'https://' + e.target.value + '.example.test/' })",
        });
        yield* fillPassword(broker, tabId).pipe(Effect.ignore);
        yield* Effect.promise(() => page.waitForURL("https://login-secret-43.example.test/"));
        const result = yield* server
          .callTool({
            name: "preview_fill_credential",
            arguments: { tabId, item: "Example", field: "username", locator: "#user" },
          })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            Effect.provideService(McpSchema.McpServerClient, client),
          );
        expect(result.isError).toBe(false);
        expect(JSON.stringify(result)).not.toContain("login-secret-43");
        const config = yield* ServerConfig.ServerConfig;
        const fileSystem = yield* FileSystem.FileSystem;
        const audit = yield* fileSystem.readFileString(
          NodePath.join(config.stateDir, CREDENTIAL_AUDIT_FILE),
        );
        expect(audit).toContain('"site":"example.test"');
        expect(audit).not.toContain("login-secret-43");
      }),
    ).pipe(
      Effect.ensuring(Effect.sync(() => (vault.password = PASSWORD))),
      Effect.provide(mcpLayer),
    );
  });

  it.live("an overlapping fill's refusal writes no page origin to the audit", () => {
    const mcpLayer = McpHttpServer.layerPreviewToolkit.pipe(
      Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
      Layer.provideMerge(liveThreadsLayer),
      Layer.provideMerge(layer),
    );
    const client = McpSchema.McpServerClient.of({
      clientId: 1,
      clientCapabilities: {},
      clientInfo: { name: "login-test", version: "1" },
      protocolVersion: "2025-06-18",
      initializePayload: {
        protocolVersion: "2025-06-18",
        capabilities: {},
        clientInfo: { name: "login-test", version: "1" },
      },
      getClient: Effect.die("unused"),
    });
    vault.password = "login-secret-44";
    return Effect.scoped(
      Effect.gen(function* () {
        yield* ServerBrowser.ServerBrowser;
        yield* Effect.yieldNow;
        const broker = yield* Broker.PreviewAutomationBroker;
        const server = yield* McpServer.McpServer;
        const tabId = yield* openTab(broker);
        const opener = pageAt("/");
        const popupOpened = yield* nextOpened(tabId);
        yield* invoke(broker)(tabId, "click", { locator: "#plain-popup" });
        const popup = yield* popupOpened;
        // The popup's input sends its opener to a host named after the typed value.
        yield* invoke(broker)(popup, "evaluate", {
          expression:
            "document.body.insertAdjacentHTML('beforeend', '<input id=pw>'); document.getElementById('pw').addEventListener('input', e => { opener.location.href = 'https://' + e.target.value + '.example.test/' })",
        });
        const gate = Promise.withResolvers<void>();
        const entered = Promise.withResolvers<void>();
        vault.gate = gate.promise;
        vault.entered = entered.resolve;
        const first = yield* server
          .callTool({
            name: "preview_fill_credential",
            arguments: { tabId, item: "Example", field: "username", locator: "#user" },
          })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            Effect.provideService(McpSchema.McpServerClient, client),
            Effect.forkScoped,
          );
        yield* Effect.promise(() => entered.promise);
        vault.gate = undefined;
        vault.entered = undefined;
        yield* fillPassword(broker, popup);
        yield* Effect.promise(() => opener.waitForURL("https://login-secret-44.example.test/"));
        gate.resolve();
        const result = yield* Fiber.join(first);
        expect(result.isError).toBe(true);
        expect(JSON.stringify(result)).not.toContain("login-secret-44");
        const config = yield* ServerConfig.ServerConfig;
        const fileSystem = yield* FileSystem.FileSystem;
        const audit = yield* fileSystem.readFileString(
          NodePath.join(config.stateDir, CREDENTIAL_AUDIT_FILE),
        );
        expect(audit).toContain('"result":"originMismatch"');
        expect(audit).not.toContain("login-secret-44");
      }),
    ).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          vault.password = PASSWORD;
          vault.gate = undefined;
          vault.entered = undefined;
        }),
      ),
      Effect.provide(mcpLayer),
    );
  });
});

const saveClient = McpSchema.McpServerClient.of({
  clientId: 1,
  clientCapabilities: {},
  clientInfo: { name: "save-secret-test", version: "1" },
  protocolVersion: "2025-06-18",
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "save-secret-test", version: "1" },
  },
  getClient: Effect.die("unused"),
});
const withMcp = <A, E, R>(effect: Effect.Effect<A, E, R>, browser = layer) =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* ServerBrowser.ServerBrowser;
      yield* Effect.yieldNow;
      return yield* effect;
    }),
  ).pipe(
    Effect.ensuring(
      Effect.sync(() => {
        desktop.enabled = false;
        desktop.page = undefined;
        desktop.disconnected = undefined;
      }),
    ),
    Effect.provide(
      Layer.merge(
        McpHttpServer.layerPreviewToolkit,
        McpHttpServer.toolkitRegistration(PreviewControlsToolkit, PreviewControlsHandlers.layer),
      ).pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provideMerge(liveThreadsLayer),
        Layer.provideMerge(browser),
      ),
    ),
  );
const callTool = (
  name: string,
  args: object,
  invocation: McpInvocationContext.McpInvocationScope = scope,
) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((server) => server.callTool({ name, arguments: args })),
    Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
    Effect.provideService(McpSchema.McpServerClient, saveClient),
  );
const saveSecret = (args: object, invocation?: McpInvocationContext.McpInvocationScope) =>
  callTool("preview_save_secret", args, invocation);
const savedFiles = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const dir = NodePath.join(config.secretsDir, "files");
  return (yield* fileSystem.readDirectory(dir).pipe(Effect.orElseSucceed(() => []))).map((name) =>
    NodePath.join(dir, name),
  );
});
/** The MCP result carries only the error's message, fixed per reason. */
const expectRefused = (
  result: { readonly isError?: boolean | undefined },
  reason: PreviewSaveSecretReason | "linked",
) => {
  expect(result.isError).toBe(true);
  expectNoPageValue(result);
  expect(JSON.stringify(result)).toContain(
    JSON.stringify(
      reason === "linked"
        ? "Calls from a linked environment cannot save page values"
        : new PreviewSaveSecretError({ reason }).message,
    ).slice(1, -1),
  );
};

describe.skipIf(!executable)("saving a page value in a real browser", () => {
  it.live("writes the shown value to an owner-only file and returns only its path", () =>
    withMcp(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const fileSystem = yield* FileSystem.FileSystem;
        const config = yield* ServerConfig.ServerConfig;
        const tabId = yield* openTab(broker, "https://keys.example.test/keys");
        const saved = [];
        for (const [locator, value] of [
          ["#key", KEY],
          ["#field", FIELD_KEY],
        ] as const) {
          const result = yield* saveSecret({ tabId, locator });
          expect(result.isError, JSON.stringify(result)).toBe(false);
          expectNoPageValue(result);
          const { path, ...rest } = result.structuredContent as { path: string };
          expect(rest).toEqual({ saved: true, length: value.length, tabId });
          expect(NodePath.dirname(path)).toBe(NodePath.join(config.secretsDir, "files"));
          expect(yield* fileSystem.readFileString(path)).toBe(value);
          expect((yield* fileSystem.stat(path)).mode & 0o777).toBe(0o600);
          saved.push(path);
        }
        for (const [args, reason] of [
          [{ locator: "#hidden" }, "elementHidden"],
          [{ locator: "#lines" }, "multiLine"],
          [{ locator: "#blank" }, "emptyValue"],
          // Playwright lists every match with its text below its error's first line.
          [{ locator: "text=/sk_test_dup/" }, "elementNotFound"],
          [{ locator: "iframe >> internal:control=enter-frame >> #inner" }, "insecureOrigin"],
        ] as const)
          expectRefused(yield* saveSecret({ tabId, ...args }), reason);
        // Through the tool, timeoutMs also bounds the whole request, which could expire first.
        const missing = yield* invoke(broker)<void>(tabId, "saveSecret", {
          locator: "#missing",
          timeoutMs: 1,
        }).pipe(Effect.flip);
        expect(missing).toEqual(new PreviewSaveSecretError({ reason: "elementNotFound" }));
        expectNoPageValue(missing);
        expect((yield* savedFiles).toSorted()).toEqual(saved.toSorted());
        const snapshot = yield* invoke(broker)<{ actionTimeline: Array<{ status: string }> }>(
          tabId,
          "snapshot",
          { pixelsRequired: false },
        );
        expect(snapshot.actionTimeline.filter((event) => event.status === "failed")).toHaveLength(
          6,
        );
        expectNoPageValue(snapshot.actionTimeline);
      }),
    ),
  );

  it.live("refuses an http page and a call from a linked environment, writing nothing", () =>
    withMcp(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const plain = yield* openTab(broker, "http://keys.example.test/keys");
        expectRefused(yield* saveSecret({ tabId: plain, locator: "#key" }), "insecureOrigin");
        const secure = yield* openTab(broker, "https://keys.example.test/keys");
        const linked = yield* saveSecret(
          { tabId: secure, locator: "#key" },
          {
            ...scope,
            client: { sessionId: "peer", label: "Peer", access: "full-access", linked: true },
          },
        );
        expectRefused(linked, "linked");
        expect(yield* savedFiles).toEqual([]);
      }),
    ),
  );

  it.live("refuses a desktop-hosted tab", () => {
    desktop.enabled = true;
    return withMcp(
      Effect.gen(function* () {
        const opened = yield* (yield* Manager.PreviewManager).open({
          threadId: scope.thread.threadId,
          url: "https://login.example.test/",
          runtime: "server",
        });
        expectRefused(
          yield* saveSecret({ tabId: opened.tabId, locator: "#user" }),
          "serverBrowserOnly",
        );
        expect(yield* savedFiles).toEqual([]);
      }),
    );
  });

  it.live("reads nothing while Playwright protocol logging is on", () =>
    withMcp(
      Effect.gen(function* () {
        const broker = yield* Broker.PreviewAutomationBroker;
        const tabId = yield* openTab(broker, "https://keys.example.test/keys");
        expectRefused(yield* saveSecret({ tabId, locator: "#key" }), "protocolLogging");
        expect(yield* savedFiles).toEqual([]);
      }),
      browserLayer(
        ServerBrowser.layer.pipe(
          Layer.provide(
            ConfigProvider.layer(
              ConfigProvider.fromEnv({ env: { ...process.env, DEBUG: "pw:api" } }),
            ),
          ),
        ),
      ),
    ),
  );
});
