import type { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { PreviewAutomationOperation } from "@t3tools/contracts/previewAutomation";
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";

import type { ServerBrowserOperationError } from "./ServerBrowserPage.ts";

/** Runs one operation on the challenged tab, whose fence keeps every other agent action out. */
export type ChallengeAction = <A>(
  operation: PreviewAutomationOperation,
  input: Record<string, unknown>,
  timeoutMs?: number,
) => Effect.Effect<A, ServerBrowserOperationError>;

/** A port, because the solver behind `preview_solve_captcha` itself depends on ServerBrowser. */
export class ChallengeSolver extends Context.Service<
  ChallengeSolver,
  {
    /** One attempt. `solved` is the solver's own reading; only a clean document proves it. */
    readonly solve: (
      act: ChallengeAction,
    ) => Effect.Effect<
      { readonly solved: boolean; readonly detail?: string },
      OrchestratorMcpFailure | ServerBrowserOperationError
    >;
  }
>()("t3/preview/ChallengeSolver") {}
