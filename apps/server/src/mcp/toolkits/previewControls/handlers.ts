import * as Effect from "effect/Effect";
import * as Preview from "../../../preview/Manager.ts";
import { ServerBrowser } from "../../../preview/ServerBrowser.ts";
import { requireThreadMcpCapability } from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { unavailable } from "../../threadAccess.ts";
import { PreviewControlsToolkit } from "./tools.ts";
import * as PreviewAutomationBroker from "../../PreviewAutomationBroker.ts";
import * as Option from "effect/Option";
import { externalDispatch, externalReplay } from "../../McpRequestReceipts.ts";

const access = Effect.gen(function* () {
  const scope = yield* requireThreadMcpCapability("preview");
  const recheck = McpToolAccess.checkPreviewAccess(scope, scope.thread.threadId);
  yield* recheck;
  return { scope, recheck, manager: yield* Preview.PreviewManager };
});
export const layer = McpToolAccess.toLayer(PreviewControlsToolkit, {
  t3_preview_list: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const { scope, recheck, manager } = yield* access;
      const result = yield* manager.list({ threadId: scope.thread.threadId });
      yield* recheck;
      const start = input.cursor ?? 0;
      const end = start + (input.limit ?? 20);
      const sessions = result.sessions.slice(start, end);
      const browser = Option.getOrUndefined(yield* Effect.serviceOption(ServerBrowser));
      return {
        ...result,
        sessions: browser?.maskFilled?.(scope.thread.threadId, sessions) ?? sessions,
        nextCursor: end < result.sessions.length ? end : null,
      };
    }),
  ),
  t3_preview_close: McpToolAccess.actsOnResource(
    "preview",
    (input) =>
      Effect.gen(function* () {
        const { scope, recheck, manager } = yield* access;
        const previous = yield* externalReplay();
        yield* recheck;
        if (Option.isSome(previous)) return {};
        const { sessions } = yield* manager.list({ threadId: scope.thread.threadId });
        if (
          sessions.some((session) => session.tabId === input.tabId && session.runtime === "server")
        ) {
          const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
          yield* broker
            .invoke({ scope, operation: "close", input: {}, tabId: input.tabId })
            .pipe(
              Effect.mapError((error) =>
                error._tag === "OrchestratorMcpFailure" ? error : unavailable(),
              ),
            );
          return {};
        }
        yield* externalDispatch(
          recheck.pipe(
            Effect.andThen(
              manager
                .close({ threadId: scope.thread.threadId, tabId: input.tabId })
                .pipe(Effect.mapError(unavailable)),
            ),
          ),
        );
        return {};
      }),
    "external-unknown",
  ),
});
