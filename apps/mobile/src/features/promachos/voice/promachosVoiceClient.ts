import { setBackgroundUse } from "@t3tools/client-runtime/connection";
import {
  createEnvironmentRpcCommand,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  PROMACHOS_VOICE_WS_METHODS,
  type PromachosGetVoiceCallTranscriptInput,
  type PromachosStartVoiceCallInput,
  type PromachosStartVoiceCallResult,
  type PromachosVoiceCallTranscript,
} from "@t3tools/contracts/promachosVoice";
import * as Option from "effect/Option";
import { requestRecordingPermissionsAsync } from "expo-audio";
import { useSyncExternalStore } from "react";

import { getT3VoiceLiveModule } from "../../../../modules/t3-voice-live/src";
import {
  acquireAudioSession,
  activateAudioSession,
  isAudioSessionOwner,
  releaseAudioSession,
} from "../../../lib/audioSession";
import { appAtomRegistry } from "../../../state/atom-registry";
import {
  PromachosVoiceCallController,
  type PromachosVoiceAudioSessionHandle,
} from "./promachosVoiceCallController";

type StartVoiceCallCommand = ReturnType<
  typeof createEnvironmentRpcCommand<never, never, typeof PROMACHOS_VOICE_WS_METHODS.startVoiceCall>
>;
type GetVoiceCallTranscriptCommand = ReturnType<
  typeof createEnvironmentRpcCommand<
    never,
    never,
    typeof PROMACHOS_VOICE_WS_METHODS.getVoiceCallTranscript
  >
>;

let cachedCommands: {
  readonly startVoiceCall: StartVoiceCallCommand;
  readonly getVoiceCallTranscript: GetVoiceCallTranscriptCommand;
} | null = null;

async function getVoiceCommands() {
  if (cachedCommands !== null) return cachedCommands;
  const { connectionAtomRuntime } = await import("../../../connection/runtime");
  cachedCommands = {
    startVoiceCall: createEnvironmentRpcCommand(connectionAtomRuntime, {
      label: "promachos.startVoiceCall",
      tag: PROMACHOS_VOICE_WS_METHODS.startVoiceCall,
    }) as unknown as StartVoiceCallCommand,
    getVoiceCallTranscript: createEnvironmentRpcCommand(connectionAtomRuntime, {
      label: "promachos.getVoiceCallTranscript",
      tag: PROMACHOS_VOICE_WS_METHODS.getVoiceCallTranscript,
    }) as unknown as GetVoiceCallTranscriptCommand,
  };
  return cachedCommands;
}

async function runStartVoiceCallRpc(
  environmentId: EnvironmentId,
  input: PromachosStartVoiceCallInput,
): Promise<PromachosStartVoiceCallResult> {
  const { startVoiceCall } = await getVoiceCommands();
  const result = await runAtomCommand(appAtomRegistry, startVoiceCall, {
    environmentId,
    input,
  });
  if (result._tag === "Failure") {
    throw squashAtomCommandFailure(result);
  }
  return result.value;
}

export async function fetchPromachosVoiceCallTranscript(
  environmentId: EnvironmentId,
  input: PromachosGetVoiceCallTranscriptInput,
): Promise<PromachosVoiceCallTranscript> {
  const { getVoiceCallTranscript } = await getVoiceCommands();
  const result = await runAtomCommand(appAtomRegistry, getVoiceCallTranscript, {
    environmentId,
    input,
  });
  if (result._tag === "Failure") {
    throw squashAtomCommandFailure(result);
  }
  return result.value;
}

let cachedSessionModule: typeof import("../../../state/session") | null = null;

function resolveEnvironmentWsBaseUrl(environmentId: EnvironmentId): string | null {
  if (cachedSessionModule === null) return null;
  const prepared = appAtomRegistry.get(
    cachedSessionModule.environmentSession.preparedConnectionValueAtom(environmentId),
  );
  if (Option.isNone(prepared)) return null;
  const { socketUrl, httpBaseUrl } = prepared.value;
  if (socketUrl) {
    try {
      const parsed = new URL(socketUrl);
      return `${parsed.protocol}//${parsed.host}`;
    } catch {}
  }
  if (httpBaseUrl) {
    try {
      const parsed = new URL(httpBaseUrl);
      const protocol = parsed.protocol === "https:" ? "wss:" : "ws:";
      return `${protocol}//${parsed.host}`;
    } catch {}
  }
  return null;
}

function createNativeDuplexAudioSessionHandle(): PromachosVoiceAudioSessionHandle {
  let token: ReturnType<typeof acquireAudioSession> | null = null;
  return {
    acquire() {
      token = acquireAudioSession("nativeDuplex");
      return isAudioSessionOwner(token);
    },
    async activate() {
      if (!token) return false;
      return activateAudioSession(token);
    },
    async release() {
      const current = token;
      token = null;
      if (current) {
        await releaseAudioSession(current);
      }
    },
  };
}

const VOICE_CALL_USE = Symbol("promachos-voice-call");

export const promachosVoiceCallController = new PromachosVoiceCallController({
  declareBackgroundUse: (environmentIds) => setBackgroundUse(VOICE_CALL_USE, environmentIds),
  requestMicrophonePermission: async () => {
    // Warm the lazy session module while requesting mic permission so resolveWsBaseUrl is synchronous.
    cachedSessionModule ??= await import("../../../state/session");
    const response = await requestRecordingPermissionsAsync();
    return response.granted;
  },
  acquireNativeDuplexSession: createNativeDuplexAudioSessionHandle,
  getNativeModule: getT3VoiceLiveModule,
  startVoiceCallRpc: runStartVoiceCallRpc,
  resolveWsBaseUrl: resolveEnvironmentWsBaseUrl,
});

export function usePromachosVoiceCall() {
  const snapshot = useSyncExternalStore(
    promachosVoiceCallController.subscribe,
    promachosVoiceCallController.getSnapshot,
  );
  return {
    snapshot,
    isActive: snapshot.phase !== "idle",
    controller: promachosVoiceCallController,
  };
}

const getIsVoiceCallActive = () => promachosVoiceCallController.getSnapshot().phase !== "idle";

/** Narrow boolean subscription so composers never re-render on 20 Hz call meter ticks. */
export function useIsPromachosVoiceCallActive(): boolean {
  return useSyncExternalStore(promachosVoiceCallController.subscribe, getIsVoiceCallActive);
}

/** Isolated 20 Hz meter subscription so only the waveform leaf re-renders during a call. */
export function usePromachosVoiceLevels() {
  return useSyncExternalStore(
    promachosVoiceCallController.subscribeLevels,
    promachosVoiceCallController.getLevels,
  );
}
