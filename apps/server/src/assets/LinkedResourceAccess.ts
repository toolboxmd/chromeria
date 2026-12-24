import type { DeviceViewerOpenInput } from "@t3tools/contracts/device";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { PreviewViewerOpenInput } from "@t3tools/contracts/preview";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { assertSameLink } from "../mcp/linkOrigin.ts";
import { clientModeCeiling, type McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { assertTargetWithinLimits } from "../mcp/threadAccess.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as Settings from "../serverSettings.ts";

const denied = () =>
  new OrchestratorMcpFailure({
    code: "capability_denied",
    message: "The linked viewer is no longer available to this caller.",
  });

export const viewerAccess = Effect.gen(function* () {
  const threads = yield* Effect.serviceOption(Threads.ThreadManagementService);
  const settings = yield* Effect.serviceOption(Settings.ServerSettingsService);
  const links = yield* Effect.serviceOption(PeerLinks.PeerLinks);
  const incoming = Effect.fn("LinkedResourceAccess.incoming")(function* (
    scope: McpInvocationScope,
    input: DeviceViewerOpenInput | PreviewViewerOpenInput,
  ) {
    if (scope.client?.linked !== true || Option.isNone(threads)) return yield* denied();
    const thread = yield* threads.value
      .getThreadShell(input.resource.threadId)
      .pipe(Effect.mapError(denied));
    if (thread === null || thread.archivedAt !== null || thread.deletedAt !== null)
      return yield* denied();
    yield* assertSameLink({ scope, caller: undefined }, thread);
    if (input.operation === "control") {
      if (scope.client.access === "read-only") return yield* denied();
      yield* assertTargetWithinLimits(clientModeCeiling(scope.client), thread);
    }
    if (Option.isSome(settings)) {
      const current = yield* settings.value.getSettings.pipe(Effect.mapError(denied));
      const project = resolveProjectSettings(current, thread.projectId).settings;
      if (
        !(input.resource.type === "preview"
          ? project.enableAgentBrowserAccess
          : project.enableAgentDeviceAccess)
      )
        return yield* denied();
    }
  });
  const outgoing = Effect.fn("LinkedResourceAccess.outgoing")(function* (
    input: DeviceViewerOpenInput | PreviewViewerOpenInput,
    generation: string,
  ) {
    if (Option.isNone(links)) return yield* denied();
    const link = yield* links.value.get(input.resource.environmentId).pipe(Effect.mapError(denied));
    if (
      Option.isNone(link) ||
      link.value.launchIdentity !== generation ||
      DateTime.isLessThanOrEqualTo(link.value.expiresAt, yield* DateTime.now)
    )
      return yield* denied();
  });
  return { incoming, outgoing };
});
