import { PROMACHOS_VOICE_WS_PATH } from "@t3tools/contracts/promachosVoice";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { requestUrl } from "../../requestUrl.ts";
import * as PromachosVoiceService from "./PromachosVoiceService.ts";

/**
 * WebSocket media/control endpoint for Promachos Gemini Live voice calls (`/ws/promachos-voice`).
 * Mounted under `/ws/` with `perMessageDeflate: false` in `ResourceWebSocketServer`.
 * Validates and atomically consumes the single-use call admission token and verifies the bound
 * auth session is still active before upgrading.
 */
export const promachosVoiceRouteLayer = Layer.unwrap(
  Effect.gen(function* () {
    const voice = yield* PromachosVoiceService.PromachosVoiceService;

    return HttpRouter.add(
      "GET",
      PROMACHOS_VOICE_WS_PATH,
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const url = requestUrl(request);
        if (Option.isNone(url)) {
          return HttpServerResponse.empty({ status: 400 });
        }
        const token = url.value.searchParams.get("token") ?? "";
        const callId = url.value.searchParams.get("callId") ?? undefined;
        const threadId = url.value.searchParams.get("threadId") ?? undefined;
        if (token.trim().length === 0) {
          return HttpServerResponse.empty({ status: 401 });
        }

        // Keep slot claim and cleanup registration atomic across fiber interruption so
        // cancelling admission or upgrade can never strand the single active voice slot.
        return yield* Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            const binding = yield* restore(
              voice.consumeAdmissionToken({ token, callId, threadId }),
            );
            if (binding === null) {
              return HttpServerResponse.empty({ status: 401 });
            }
            return yield* restore(
              Effect.gen(function* () {
                const socket = yield* request.upgrade;
                yield* voice.runVoiceSocket(socket, binding);
                return HttpServerResponse.empty();
              }),
            ).pipe(Effect.ensuring(voice.releaseSlot(binding.callId)));
          }),
        );
      }),
    );
  }),
);
