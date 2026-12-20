import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { MirrorCookie } from "@t3tools/contracts/browserCookieMirror";
import type { PreviewLoginImportInput } from "@t3tools/contracts/previewLoginImport";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { selectLoginCookies } from "@t3tools/shared/browserLoginImport";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as LoginImportHandlers from "../mcp/toolkits/loginImport/handlers.ts";
import { LoginExportToolkit } from "../mcp/toolkits/loginImport/tools.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { descriptorOf, linkTo, servePeer } from "../peer/PeerLinks.testkit.ts";
import { layerLoopbackServerTest } from "../testUtils/loopbackHttpServer.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as Settings from "../serverSettings.ts";
import * as BrowserLoginImport from "./BrowserLoginImport.ts";
import { BrowserLoginImport as BrowserLoginImportService } from "./BrowserLoginImportService.ts";
import { registrableDomain } from "./CredentialFill.ts";
import { LOGIN_IMPORT_AUDIT_FILE } from "./LoginImportAudit.ts";
import * as ServerBrowser from "./ServerBrowser.ts";

// bestia imports from rocky, which holds the user's logins.
const bestia = descriptorOf("login-import-bestia", "bestia");
const rocky = descriptorOf("login-import-rocky", "rocky");
const threadId = ThreadId.make("bestia-agent");
const shell = liveThreadShell(threadId, { runtimeMode: "full-access" });
const linkBornShell = {
  ...shell,
  linkOrigin: { sessionId: "rocky-session", label: "rocky", access: "full-access" as const },
};
const SECRET = "synthetic-session-value";
const rockyJar: ReadonlyArray<MirrorCookie> = [
  {
    name: "session",
    value: SECRET,
    domain: "admin.shop.test",
    path: "/",
    secure: true,
    httpOnly: true,
    sameSite: "lax",
  },
  {
    name: "bank",
    value: "unrelated-site",
    domain: "bank.test",
    path: "/",
    secure: true,
    httpOnly: true,
    sameSite: "lax",
  },
];
const scope: McpInvocationScope = {
  environmentId: bestia.environmentId,
  requestNamespace: "bestia-credential",
  issuedAt: 0,
  thread: {
    threadId,
    providerSessionId: "bestia-credential",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["preview", "orchestration"]),
};
const request: PreviewLoginImportInput = {
  hosts: ["admin.shop.test"],
  profileId: "work",
  sourceEnvironmentId: rocky.environmentId,
};

const auditLines = (stateDir: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const file = path.join(stateDir, LOGIN_IMPORT_AUDIT_FILE);
    if (!(yield* fs.exists(file))) return [];
    return (yield* fs.readFileString(file)).trim().split("\n");
  });

const setup = (callerShell = shell, access: "auto" | "full-access" = "full-access") =>
  Effect.gen(function* () {
    // rocky: serves browser_login_export over its real MCP transport.
    const exportReads = yield* Ref.make(0);
    const rockyConfig = yield* ServerConfig.layerTest(process.cwd(), {
      prefix: "login-import-rocky-",
    }).pipe(Layer.build);
    const rockyBrowser = Layer.mock(ServerBrowser.ServerBrowser)({
      loginCookies: {
        check: () => Effect.void,
        import: () => Effect.die("rocky only exports"),
        export: ({ hosts }) =>
          Effect.gen(function* () {
            yield* Ref.update(exportReads, (n) => n + 1);
            const selected = selectLoginCookies({ cookies: rockyJar, hosts, registrableDomain });
            if (selected._tag === "refused") return yield* Effect.die(selected.reason);
            return { cookies: selected.cookies, skipped: selected.skipped };
          }),
      },
    });
    const threads = Layer.mock(Threads.ThreadManagementService)({
      getThreadShell: () => Effect.succeed(callerShell),
    });
    const tools = McpHttpServer.toolkitRegistration(
      LoginExportToolkit,
      LoginImportHandlers.layerExport,
    ).pipe(
      Layer.provide(BrowserLoginImport.layer),
      Layer.provide(rockyBrowser),
      Layer.provide(threads),
    );
    const serverContext = yield* layerLoopbackServerTest.pipe(Layer.fresh, Layer.build);
    const target = yield* servePeer(rocky, tools, {
      serverConfig: Context.get(rockyConfig, ServerConfig.ServerConfig),
    }).pipe(Effect.provide(Layer.succeedContext(serverContext)));

    // bestia: the importing agent's environment, with its real forwarding stack.
    const imports = yield* Ref.make<ReadonlyArray<ReadonlyArray<MirrorCookie>>>([]);
    const bestiaBrowser = Layer.mock(ServerBrowser.ServerBrowser)({
      loginCookies: {
        check: () => Effect.void,
        export: ({ profileId, hosts }) =>
          profileId === "mirror" && hosts.length === 1 && hosts[0] === "admin.shop.test"
            ? Effect.succeed({
                cookies: rockyJar.slice(0, 1),
                skipped: { deviceBound: 1, partitioned: 2 },
              })
            : Effect.die("unexpected local export"),
        import: ({ profileId, cookies, skipped }) =>
          Ref.update(imports, (seen) => [...seen, cookies]).pipe(
            Effect.as({
              profileId,
              imported: cookies.length,
              skipped: { ...skipped, sharedDomain: 0 },
            }),
          ),
      },
    });
    const bestiaConfig = yield* ServerConfig.layerTest(process.cwd(), {
      prefix: "login-import-bestia-",
    }).pipe(Layer.build);
    const services = yield* BrowserLoginImport.layer.pipe(
      Layer.provide(bestiaBrowser),
      Layer.provideMerge(PeerForwarding.layer),
      Layer.provideMerge(PeerMcpClient.layer),
      Layer.provideMerge(PeerLinks.layer),
      Layer.provide(Settings.layerTest()),
      Layer.provideMerge(Sqlite.layerMemory),
      Layer.provide(threads),
      Layer.provide(ServerSecretStore.layer),
      Layer.provide(FetchHttpClient.layer),
      Layer.provide(
        Layer.succeed(ServerEnvironment.ServerEnvironment, {
          getEnvironmentId: Effect.succeed(bestia.environmentId),
          getDescriptor: Effect.succeed(bestia),
        }),
      ),
      Layer.provide(Layer.succeedContext(bestiaConfig)),
      Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
      Layer.fresh,
      Layer.build,
    );
    const links = Context.get(services, PeerLinks.PeerLinks);
    yield* linkTo(links, target, access);
    return {
      service: Context.get(services, BrowserLoginImportService),
      target,
      exportReads,
      imports,
      rockyStateDir: Context.get(rockyConfig, ServerConfig.ServerConfig).stateDir,
      bestiaStateDir: Context.get(bestiaConfig, ServerConfig.ServerConfig).stateDir,
    };
  });

const provided = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.scoped(effect).pipe(Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)));

it.live("copies a local login between distinct profiles only and audits the import", () =>
  provided(
    Effect.gen(function* () {
      const env = yield* setup();
      const local = { ...request, sourceEnvironmentId: scope.environmentId };
      const refused = yield* env.service.importLogin(scope, local).pipe(Effect.flip);
      expect(refused.message).toMatch(/^source_is_here:/);
      const result = yield* env.service.importLogin(scope, { ...local, sourceProfileId: "mirror" });
      expect(result).toEqual({
        profileId: "work",
        imported: 1,
        skipped: { deviceBound: 1, partitioned: 2, sharedDomain: 0 },
      });
      expect(yield* Ref.get(env.imports)).toEqual([rockyJar.slice(0, 1)]);
      const lines = yield* auditLines(env.bestiaStateDir);
      expect(lines.map((line) => JSON.parse(line))).toMatchObject([
        { result: "source_is_here", peerEnvironmentId: null },
        {
          side: "import",
          peerEnvironmentId: null,
          sourceProfileId: "mirror",
          profileId: "work",
          cookies: 1,
          skipped: result.skipped,
          result: "imported",
        },
      ]);
      expect(lines.join("")).not.toContain(SECRET);

      const inferred = yield* env.service.importLogin(scope, {
        hosts: request.hosts,
        profileId: "work",
        sourceProfileId: "mirror",
      });
      expect(inferred).toEqual(result);
    }),
  ),
);

it.live("imports from the only full-access peer and audits both sides without values", () =>
  provided(
    Effect.gen(function* () {
      const env = yield* setup();
      const result = yield* env.service.importLogin(scope, {
        hosts: request.hosts,
        profileId: request.profileId,
      });
      expect(result).toEqual({
        profileId: "work",
        imported: 1,
        skipped: { deviceBound: 0, partitioned: 0, sharedDomain: 0 },
      });
      expect((yield* Ref.get(env.imports)).map((batch) => batch.map((c) => c.name))).toEqual([
        ["session"],
      ]);
      expect(JSON.stringify(result)).not.toContain(SECRET);

      const rockyLines = yield* auditLines(env.rockyStateDir);
      const bestiaLines = yield* auditLines(env.bestiaStateDir);
      // The source records the thread that asked, as its link reported it.
      expect(rockyLines.map((line) => JSON.parse(line).threadId)).toEqual(["bestia-agent"]);
      expect(rockyLines.map((line) => JSON.parse(line).result)).toEqual(["exported"]);
      expect(bestiaLines.map((line) => JSON.parse(line).result)).toEqual(["imported"]);
      for (const line of [...rockyLines, ...bestiaLines]) expect(line).not.toContain(SECRET);
    }),
  ),
);

it.live("refuses a narrow or revoked peer before reading cookies", () =>
  provided(
    Effect.gen(function* () {
      const narrow = yield* setup(shell, "auto");
      expect(yield* narrow.service.importLogin(scope, request).pipe(Effect.flip)).toMatchObject({
        code: "capability_denied",
      });
      expect(yield* Ref.get(narrow.exportReads)).toBe(0);
      const env = yield* setup();
      const [session] = yield* env.target.linkedSessions;
      yield* env.target.auth.revokeSession(session!.sessionId);
      yield* env.service.importLogin(scope, request).pipe(Effect.flip);
      expect(yield* Ref.get(env.exportReads)).toBe(0);
    }),
  ),
);

it.live(
  "refuses link-born callers, Google hosts and direct export calls before reading cookies",
  () =>
    provided(
      Effect.gen(function* () {
        const linkBorn = yield* setup(linkBornShell);
        const refused = yield* linkBorn.service.importLogin(scope, request).pipe(Effect.flip);
        expect(refused.message).toMatch(/^linked_caller:/);
        expect(yield* Ref.get(linkBorn.exportReads)).toBe(0);

        const adopted = yield* setup({
          ...shell,
          linkOrigin: { ...linkBornShell.linkOrigin, adopted: true },
        });
        yield* adopted.service.importLogin(scope, request);
        expect(yield* Ref.get(adopted.exportReads)).toBe(1);

        const env = yield* setup();
        const google = yield* env.service
          .importLogin(scope, { ...request, hosts: ["mail.google.com"] })
          .pipe(Effect.flip);
        expect(google.message).toMatch(/^device_bound:/);
        const noPreview = yield* env.service
          .importLogin({ ...scope, capabilities: new Set(["orchestration"]) }, request)
          .pipe(Effect.flip);
        expect(noPreview._tag).toBe("PreviewAutomationUnavailableError");
        expect(yield* Ref.get(env.exportReads)).toBe(0);
        // A local agent calling the peer-only export directly has no accepted peer action.
        const direct = yield* env.service
          .exportLogin(scope, { hosts: ["admin.shop.test"], profileId: "work" })
          .pipe(Effect.flip);
        expect(direct.code).toBe("capability_denied");
      }),
    ),
);
