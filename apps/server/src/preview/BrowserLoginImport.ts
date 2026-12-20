import {
  type EnvironmentId,
  OrchestratorMcpFailure,
  type PreviewLoginImportInput,
} from "@t3tools/contracts";
import { isGoogleHost } from "@t3tools/shared/browserLoginImport";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import { callerLinkOrigin } from "../mcp/linkOrigin.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { loadCaller } from "../mcp/threadAccess.ts";
import { BrowserLoginExportTool } from "../mcp/toolkits/loginImport/tools.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import { registrableDomain } from "./CredentialFill.ts";
import { auditReason, recordLoginImport } from "./LoginImportAudit.ts";
import { loginRefusal } from "./ServerLoginCookies.ts";
import * as ServerBrowser from "./ServerBrowser.ts";
import { BrowserLoginImport } from "./BrowserLoginImportService.ts";

const denied = (message: string) =>
  new OrchestratorMcpFailure({ code: "capability_denied", message });
const unavailable = () =>
  new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: "Browser login import is unavailable in this environment.",
  });

/** The peer-reported thread is only for the audit log. */
const initiatingThread = (scope: McpInvocationContext.McpInvocationScope) => {
  const sender = scope.client?.senderThread;
  const peer = scope.peer?.environmentId;
  return sender !== undefined && peer !== undefined && sender.environmentId === peer
    ? sender.threadId
    : null;
};

const make = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const browser = yield* Effect.serviceOption(ServerBrowser.ServerBrowser);
  const forwarding = yield* Effect.serviceOption(PeerForwarding.PeerForwarding);
  const auditServices = yield* Effect.context<
    ServerConfig.ServerConfig | FileSystem.FileSystem | Path.Path
  >();
  const audit = (entry: Parameters<typeof recordLoginImport>[0]) =>
    recordLoginImport(entry).pipe(Effect.provideContext(auditServices));
  const loginCookies = () =>
    Option.isSome(browser) && browser.value.loginCookies !== undefined
      ? Effect.succeed(browser.value.loginCookies)
      : Effect.fail(unavailable());

  const sourceIsHere = (profileId: string) =>
    new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `source_is_here: This environment holds the shared logins. Open profile "${profileId}" with preview_open instead.`,
    });

  /** A null peer means the source profile is on this environment. */
  const resolveSource = Effect.fn("BrowserLoginImport.resolveSource")(function* (
    scope: McpInvocationContext.McpInvocationScope,
    input: PreviewLoginImportInput,
    sourceProfileId: string,
    login: NonNullable<ServerBrowser.ServerBrowser["Service"]["loginCookies"]>,
  ) {
    if (input.sourceEnvironmentId === scope.environmentId) return null;
    if (input.sourceEnvironmentId !== undefined) return input.sourceEnvironmentId;
    const localProfileExists =
      sourceProfileId !== input.profileId
        ? yield* login.check(sourceProfileId).pipe(
            Effect.as(true),
            Effect.catchIf(
              (error) => error.message.startsWith("unknown_profile:"),
              () => Effect.succeed(false),
            ),
          )
        : false;
    if (localProfileExists) return null;
    if (Option.isNone(forwarding)) return yield* unavailable();
    const listed = yield* forwarding.value.links(scope);
    const sharing = listed.links.filter(
      (link) => link.status === "reachable" && link.access === "full-access",
    );
    const [only, ...rest] = sharing;
    if (only === undefined)
      return yield* denied(
        "grant_off: No reachable full-access link can supply this browser login.",
      );
    if (rest.length > 0)
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `source_ambiguous: Several linked environments share browser logins. Pass sourceEnvironmentId, one of: ${sharing
          .map((link) => `${link.label} (${link.environmentId})`)
          .join(", ")}.`,
      });
    return only.environmentId;
  });

  const importLogin: BrowserLoginImport["Service"]["importLogin"] = Effect.fn(
    "BrowserLoginImport.importLogin",
  )(function* (invocation, input) {
    const local = Effect.provideService(McpInvocationContext.McpInvocationContext, invocation);
    const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview").pipe(local);
    const caller = yield* loadCaller().pipe(
      Effect.provideService(ThreadManagement.ThreadManagementService, threads),
      local,
    );
    // Work a link started carries no consent to copy sessions.
    const origin = callerLinkOrigin(caller);
    if (scope.client?.linked || (origin !== undefined && !origin.adopted))
      return yield* denied(
        "linked_caller: Work a linked environment started cannot copy browser logins. Report to your parent, which can run its own computer-use child where the logins are.",
      );
    const login = yield* loginCookies();
    const hosts = [...new Set(input.hosts)];
    const sourceProfileId = input.sourceProfileId ?? input.profileId;
    let source: EnvironmentId | null = null;
    return yield* Effect.gen(function* () {
      if (hosts.some((host) => isGoogleHost(host, registrableDomain)))
        return yield* loginRefusal("device_bound");
      yield* login.check(input.profileId);
      source = yield* resolveSource(scope, input, sourceProfileId, login);
      if (source === null && sourceProfileId === input.profileId)
        return yield* sourceIsHere(sourceProfileId);
      const snapshot = { hosts, profileId: sourceProfileId };
      const exported =
        source === null
          ? yield* login.export(snapshot)
          : Option.isSome(forwarding)
            ? yield* forwarding.value.call(scope, BrowserLoginExportTool, source, snapshot)
            : yield* unavailable();
      return yield* login.import({
        profileId: input.profileId,
        hosts,
        cookies: exported.cookies,
        skipped: exported.skipped,
      });
    }).pipe(
      Effect.tap((result) =>
        audit({
          side: "import",
          environmentId: scope.environmentId,
          peerEnvironmentId: source,
          threadId: scope.thread.threadId,
          profileId: input.profileId,
          sourceProfileId,
          hosts,
          cookies: result.imported,
          skipped: result.skipped,
          result: "imported",
        }),
      ),
      Effect.tapError((error) =>
        audit({
          side: "import",
          environmentId: scope.environmentId,
          peerEnvironmentId: source,
          threadId: scope.thread.threadId,
          profileId: input.profileId,
          sourceProfileId,
          hosts,
          cookies: null,
          skipped: null,
          result: auditReason(error),
        }),
      ),
    );
  });

  const exportLogin: BrowserLoginImport["Service"]["exportLogin"] = Effect.fn(
    "BrowserLoginImport.exportLogin",
  )(function* (scope, input) {
    const entry = {
      side: "export" as const,
      environmentId: scope.environmentId,
      peerEnvironmentId: scope.peer?.environmentId ?? null,
      threadId: initiatingThread(scope),
      profileId: input.profileId,
      sourceProfileId: input.profileId,
      hosts: input.hosts,
    };
    return yield* Effect.gen(function* () {
      const limits = McpInvocationContext.clientModeCeiling(scope.client);
      if (
        scope.client?.linked !== true ||
        scope.peer === undefined ||
        scope.thread !== undefined ||
        limits.runtimeMode !== "full-access" ||
        limits.interactionMode !== "default"
      )
        return yield* denied("Exporting browser logins requires a direct full-access peer link.");
      const login = yield* loginCookies();
      return yield* login.export(input);
    }).pipe(
      Effect.tap((result) =>
        audit({
          ...entry,
          cookies: result.cookies.length,
          skipped: result.skipped,
          result: "exported",
        }),
      ),
      Effect.tapError((error) =>
        audit({ ...entry, cookies: null, skipped: null, result: auditReason(error) }),
      ),
    );
  });

  return BrowserLoginImport.of({ importLogin, exportLogin });
});

export const layer = Layer.effect(BrowserLoginImport, make);
