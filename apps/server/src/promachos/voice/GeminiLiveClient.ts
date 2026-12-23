import * as NodeWS from "@effect/platform-node/NodeWS";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";

const encodeUnknownJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));

import {
  DEFAULT_PROMACHOS_VOICE_THINKING_LEVEL,
  type GeminiLiveThinkingLevel,
} from "./PromachosVoiceConfig.ts";
import type { PromachosVoiceToolCall } from "./PromachosVoiceTools.ts";

export class GeminiLiveConnectionError extends Schema.TaggedError<GeminiLiveConnectionError>()(
  "GeminiLiveConnectionError",
  {
    code: Schema.Literals([
      "connect_failed",
      "setup_timeout",
      "setup_rejected",
      "send_failed",
      "closed",
    ]),
    detail: Schema.String,
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export type GeminiLiveInteractionStatus = "IN_PROGRESS" | "IDLE";

export type GeminiLiveEvent =
  | { readonly type: "audio"; readonly pcm24k: Uint8Array }
  | { readonly type: "input_transcription"; readonly text: string; readonly finished: boolean }
  | { readonly type: "output_transcription"; readonly text: string; readonly finished: boolean }
  | { readonly type: "interrupted" }
  | {
      readonly type: "turn_complete";
      readonly interactionStatus?: GeminiLiveInteractionStatus | undefined;
    }
  | { readonly type: "tool_call"; readonly functionCalls: ReadonlyArray<PromachosVoiceToolCall> }
  | { readonly type: "tool_call_cancellation"; readonly ids: ReadonlyArray<string> }
  | {
      readonly type: "session_resumption_update";
      readonly newHandle: string | null;
      readonly resumable: boolean;
    }
  | { readonly type: "go_away"; readonly timeLeft: string | null }
  | { readonly type: "closed"; readonly code: number };

export interface GeminiLiveSetupOptions {
  readonly endpointUrl: string;
  readonly apiKey: Redacted.Redacted<string>;
  readonly model: string;
  readonly voice: string;
  readonly language: string;
  readonly systemInstruction: string;
  readonly tools: ReadonlyArray<Readonly<Record<string, unknown>>>;
  readonly thinkingLevel?: GeminiLiveThinkingLevel | undefined;
  readonly resumptionHandle?: string | null | undefined;
  readonly setupTimeout: Duration.Duration;
}

export interface GeminiLiveConnection {
  readonly events: Queue.Dequeue<GeminiLiveEvent>;
  readonly sendAudioPcm16: (pcm16k: Uint8Array) => Effect.Effect<void, GeminiLiveConnectionError>;
  readonly sendClientText: (text: string) => Effect.Effect<void, GeminiLiveConnectionError>;
  readonly sendClientContentTurns: (
    turns: ReadonlyArray<{ readonly role: "user" | "model"; readonly text: string }>,
    options?: { readonly turnComplete?: boolean },
  ) => Effect.Effect<void, GeminiLiveConnectionError>;
  readonly sendToolResponses: (
    responses: ReadonlyArray<{
      readonly id: string;
      readonly name: string;
      readonly response: Readonly<Record<string, unknown>>;
    }>,
  ) => Effect.Effect<void, GeminiLiveConnectionError>;
  readonly close: Effect.Effect<void>;
}

function normalizeGeminiLiveModel(model: string): string {
  const trimmed = model.trim();
  return trimmed.startsWith("models/") ? trimmed : `models/${trimmed}`;
}

export function buildGeminiLiveSetupPayload(
  options: Pick<
    GeminiLiveSetupOptions,
    | "model"
    | "voice"
    | "language"
    | "systemInstruction"
    | "tools"
    | "thinkingLevel"
    | "resumptionHandle"
  >,
): Record<string, unknown> {
  const speechConfig: Record<string, unknown> = {
    voiceConfig: {
      prebuiltVoiceConfig: {
        voiceName: options.voice,
      },
    },
  };
  if (options.language !== "auto" && options.language.trim().length > 0) {
    speechConfig.languageCode = options.language.trim();
  }

  const normalizedModel = normalizeGeminiLiveModel(options.model);
  // Only Gemini 4 Live models support thinkingLevel in thinkingConfig.
  // Standard Gemini 3.8 Live rejects thinkingConfig and Gemini 3.8 Live Extended Thinking rejects MINIMAL.
  const isGemini4Live = /^models\/gemini-4(?:\.|[-/]|$)/i.test(normalizedModel);
  const effectiveThinkingLevel = isGemini4Live
    ? (options.thinkingLevel ?? DEFAULT_PROMACHOS_VOICE_THINKING_LEVEL)
    : undefined;
  const useNonBlockingTools =
    effectiveThinkingLevel !== undefined && effectiveThinkingLevel !== "MINIMAL";
  const functionDeclarations = useNonBlockingTools
    ? options.tools.map((declaration) => ({
        ...declaration,
        behavior: "NON_BLOCKING",
      }))
    : options.tools;

  const generationConfig: Record<string, unknown> = {
    responseModalities: ["AUDIO"],
    speechConfig,
    ...(effectiveThinkingLevel !== undefined
      ? { thinkingConfig: { thinkingLevel: effectiveThinkingLevel } }
      : {}),
  };

  return {
    setup: {
      model: normalizedModel,
      generationConfig,
      systemInstruction: {
        parts: [{ text: options.systemInstruction }],
      },
      tools: [
        {
          functionDeclarations,
        },
      ],
      contextWindowCompression: {
        slidingWindow: {},
      },
      sessionResumption:
        options.resumptionHandle && options.resumptionHandle.trim().length > 0
          ? { handle: options.resumptionHandle.trim() }
          : {},
      inputAudioTranscription: {},
      outputAudioTranscription: {},
    },
  };
}

function rawDataToUtf8(data: NodeWS.RawData): string {
  if (typeof data === "string") return data;
  if (Buffer.isBuffer(data)) return data.toString("utf8");
  if (Array.isArray(data)) return Buffer.concat(data).toString("utf8");
  return Buffer.from(data).toString("utf8");
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

export function parseGeminiLiveServerMessage(raw: unknown): ReadonlyArray<GeminiLiveEvent> {
  const msg = asRecord(raw);
  if (!msg) return [];
  const out: GeminiLiveEvent[] = [];

  const resumption = asRecord(msg.sessionResumptionUpdate);
  if (resumption) {
    const newHandle =
      typeof resumption.newHandle === "string" && resumption.newHandle.trim().length > 0
        ? resumption.newHandle.trim()
        : null;
    out.push({
      type: "session_resumption_update",
      newHandle,
      resumable: resumption.resumable !== false,
    });
  }

  const goAway = asRecord(msg.goAway);
  if (goAway) {
    out.push({
      type: "go_away",
      timeLeft: typeof goAway.timeLeft === "string" ? goAway.timeLeft : null,
    });
  }

  const toolCall = asRecord(msg.toolCall);
  if (toolCall && Array.isArray(toolCall.functionCalls)) {
    const calls: PromachosVoiceToolCall[] = [];
    for (const rawCall of toolCall.functionCalls) {
      const rec = asRecord(rawCall);
      if (!rec || typeof rec.id !== "string" || typeof rec.name !== "string") continue;
      calls.push({
        id: rec.id,
        name: rec.name,
        args: asRecord(rec.args) ?? undefined,
      });
    }
    if (calls.length > 0) {
      out.push({ type: "tool_call", functionCalls: calls });
    }
  }

  const toolCancel = asRecord(msg.toolCallCancellation);
  if (toolCancel && Array.isArray(toolCancel.ids)) {
    const ids = toolCancel.ids.filter(
      (id): id is string => typeof id === "string" && id.length > 0,
    );
    if (ids.length > 0) {
      out.push({ type: "tool_call_cancellation", ids });
    }
  }

  const serverContent = asRecord(msg.serverContent);
  if (serverContent) {
    const inputTrans = asRecord(serverContent.inputTranscription);
    if (inputTrans && (typeof inputTrans.text === "string" || inputTrans.finished === true)) {
      out.push({
        type: "input_transcription",
        text: typeof inputTrans.text === "string" ? inputTrans.text : "",
        finished: inputTrans.finished === true,
      });
    }

    if (serverContent.interrupted === true) {
      out.push({ type: "interrupted" });
    }

    const modelTurn = asRecord(serverContent.modelTurn);
    if (modelTurn && Array.isArray(modelTurn.parts)) {
      for (const rawPart of modelTurn.parts) {
        const part = asRecord(rawPart);
        const inlineData = asRecord(part?.inlineData);
        if (
          inlineData &&
          typeof inlineData.data === "string" &&
          inlineData.data.length > 0 &&
          typeof inlineData.mimeType === "string" &&
          inlineData.mimeType.toLowerCase().startsWith("audio/pcm")
        ) {
          const buf = Buffer.from(inlineData.data, "base64");
          if (buf.byteLength > 0) {
            out.push({
              type: "audio",
              pcm24k: new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength),
            });
          }
        }
      }
    }

    const outputTrans = asRecord(serverContent.outputTranscription);
    if (outputTrans && (typeof outputTrans.text === "string" || outputTrans.finished === true)) {
      out.push({
        type: "output_transcription",
        text: typeof outputTrans.text === "string" ? outputTrans.text : "",
        finished: outputTrans.finished === true,
      });
    }

    if (serverContent.turnComplete === true) {
      const rawStatus = serverContent.interactionStatus;
      const interactionStatus: GeminiLiveInteractionStatus | undefined =
        rawStatus === "IN_PROGRESS" || rawStatus === "IDLE" ? rawStatus : undefined;
      out.push({
        type: "turn_complete",
        ...(interactionStatus === undefined ? {} : { interactionStatus }),
      });
    }
  }

  return out;
}

/**
 * Opens a Gemini Live `v1beta` `BidiGenerateContent` WebSocket authenticating exclusively via
 * the `x-goog-api-key` header (never query params, never traced, never logged).
 */
export const connectGeminiLive = Effect.fn("GeminiLiveClient.connect")(
  function* (options: GeminiLiveSetupOptions) {
    const events = yield* Queue.unbounded<GeminiLiveEvent>();
    const setupReady = yield* Deferred.make<void, GeminiLiveConnectionError>();
    const setupPayloadJson = encodeUnknownJson(buildGeminiLiveSetupPayload(options));

    // Never place the API key in the URL query string and never forward trace headers.
    const ws = yield* Effect.acquireRelease(
      Effect.sync(
        () =>
          new NodeWS.WebSocket(options.endpointUrl, {
            headers: {
              "x-goog-api-key": Redacted.value(options.apiKey),
            },
            perMessageDeflate: false,
          }),
      ),
      (socket) =>
        Effect.sync(() => {
          try {
            if (
              socket.readyState === NodeWS.WebSocket.OPEN ||
              socket.readyState === NodeWS.WebSocket.CONNECTING
            ) {
              socket.close(1000);
            }
          } catch {
            socket.terminate();
          }
        }),
    );

    const failSetup = (error: GeminiLiveConnectionError) => {
      Deferred.doneUnsafe(setupReady, Exit.fail(error));
    };

    ws.on("open", () => {
      try {
        ws.send(setupPayloadJson);
      } catch {
        failSetup(
          new GeminiLiveConnectionError({
            code: "send_failed",
            detail: "Failed to send Gemini Live setup frame.",
          }),
        );
      }
    });

    ws.on("message", (data) => {
      let parsed: unknown;
      try {
        parsed = JSON.parse(rawDataToUtf8(data));
      } catch {
        return;
      }
      const record = asRecord(parsed);
      if (record && "setupComplete" in record) {
        Deferred.doneUnsafe(setupReady, Exit.void);
      }
      const incoming = parseGeminiLiveServerMessage(parsed);
      for (const event of incoming) {
        Queue.offerUnsafe(events, event);
      }
    });

    ws.on("error", () => {
      // Never include raw upstream error details that could carry headers or credentials.
      failSetup(
        new GeminiLiveConnectionError({
          code: "connect_failed",
          detail: "Gemini Live WebSocket connection failed.",
        }),
      );
    });

    ws.on("close", (code) => {
      // Never copy arbitrary upstream close reasons into errors or client frames.
      failSetup(
        new GeminiLiveConnectionError({
          code: "setup_rejected",
          detail: `Gemini Live closed during setup (code ${code}).`,
        }),
      );
      Queue.offerUnsafe(events, { type: "closed", code });
    });

    yield* Deferred.await(setupReady).pipe(
      Effect.timeoutOrElse({
        duration: options.setupTimeout,
        orElse: () =>
          Effect.fail(
            new GeminiLiveConnectionError({
              code: "setup_timeout",
              detail: "Timed out waiting for Gemini Live setupComplete.",
            }),
          ),
      }),
    );

    const sendJson = (payload: unknown): Effect.Effect<void, GeminiLiveConnectionError> =>
      Effect.callback<void, GeminiLiveConnectionError>((resume) => {
        const failSend = () =>
          resume(
            Effect.fail(
              new GeminiLiveConnectionError({
                code: "send_failed",
                detail: "Failed to send frame to Gemini Live.",
              }),
            ),
          );
        if (ws.readyState !== NodeWS.WebSocket.OPEN) {
          failSend();
          return;
        }
        let encoded: string;
        try {
          encoded = encodeUnknownJson(payload);
        } catch {
          failSend();
          return;
        }
        let settled = false;
        const done = (err?: Error) => {
          if (settled) return;
          settled = true;
          if (err) {
            failSend();
          } else {
            resume(Effect.void);
          }
        };
        try {
          ws.send(encoded, (err) => {
            done(err);
          });
        } catch (error) {
          done(error instanceof Error ? error : new Error(String(error)));
        }
      });

    const close = Effect.sync(() => {
      try {
        if (
          ws.readyState === NodeWS.WebSocket.OPEN ||
          ws.readyState === NodeWS.WebSocket.CONNECTING
        ) {
          ws.close(1000);
        }
      } catch {
        ws.terminate();
      }
    });

    return {
      events,
      sendAudioPcm16: (pcm16k) =>
        sendJson({
          realtimeInput: {
            audio: {
              mimeType: "audio/pcm;rate=16000",
              data: Buffer.from(pcm16k.buffer, pcm16k.byteOffset, pcm16k.byteLength).toString(
                "base64",
              ),
            },
          },
        }),
      sendClientText: (text) =>
        sendJson({
          clientContent: {
            turns: [
              {
                role: "user",
                parts: [{ text }],
              },
            ],
            turnComplete: true,
          },
        }),
      sendClientContentTurns: (turns, sendOptions) =>
        turns.length === 0
          ? Effect.void
          : sendJson({
              clientContent: {
                turns: turns.map((turn) => ({
                  role: turn.role,
                  parts: [{ text: turn.text }],
                })),
                turnComplete: sendOptions?.turnComplete ?? false,
              },
            }),
      sendToolResponses: (responses) =>
        sendJson({
          toolResponse: {
            functionResponses: responses.map((entry) => ({
              id: entry.id,
              name: entry.name,
              response: entry.response,
            })),
          },
        }),
      close,
    } satisfies GeminiLiveConnection;
  },
  (effect) => effect.pipe(Effect.provideService(HttpClient.TracerPropagationEnabled, false)),
);
