import * as Effect from "effect/Effect";

import { buildSendToUserStatusLine } from "../../../promachos/statusLines.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { MessageToolkit } from "./tools.ts";

const handlers = {
  send_to_user: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      if (input.status !== undefined) {
        return yield* buildSendToUserStatusLine({ message: input.message, status: input.status });
      }
      return {
        sentMessage: input.message,
        message: "Shown to the user. Don't repeat it.",
      };
    }),
  ),
} satisfies McpToolAccess.Handlers<typeof MessageToolkit.tools>;

export const layer = McpToolAccess.toLayer(MessageToolkit, handlers);
