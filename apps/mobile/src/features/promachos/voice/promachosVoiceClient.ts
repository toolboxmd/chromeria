import {
  createEnvironmentRpcCommand,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import {
  PROMACHOS_VOICE_WS_METHODS,
  type EnvironmentId,
  type PromachosGetVoiceCallTranscriptInput,
  type PromachosStartVoiceCallInput,
  type PromachosStartVoiceCallResult,
  type PromachosVoiceCallTranscript,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import { requestRecordingPermissionsAsync } from "expo-audio";
import { useSyncExternalStore } from "react";

import { getT3VoiceLiveModule } from "../../../../modules/t3-voice-live/src";
import { connectionAtomRuntime } from "../../../connection/runtime";
import {
  acquireAudioSession,
  activateAudioSession,
  isAudioSessionOwner,
  releaseAudioSession,
} from "../../../lib/audioSession";
import { appAtomRegistry } from "../../../state/atom-registry";
import { environmentSession } from "../../../state/session";
import {
  PromachosVoiceCallController,
  type PromachosVoiceAudioSessionHandle,
} from "./promachosVoiceCallController";

const startVoiceCallCommand = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "promachos.startVoiceCall",
  tag: PROMACHOS_VOICE_WS_METHODS.startVoiceCall,
});

const getVoiceCallTranscriptCommand = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "promachos.getVoiceCallTranscript",
  tag: PROMACHOS_VOICE_WS_METHODS.getVoiceCallTranscript,
});

async function runStartVoiceCallRpc(
  environmentId: EnvironmentId,
  input: PromachosStartVoiceCallInput,
): Promise<PromachosStartVoiceCallResult> {
  const result = await runAtomCommand(appAtomRegistry, startVoiceCallCommand, {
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
  const result = await runAtomCommand(appAtomRegistry, getVoiceCallTranscriptCommand, {
    environmentId,
    input,
  });
  if (result._tag === "Failure") {
    throw squashAtomCommandFailure(result);
  }
  return result.value;
}

function resolveEnvironmentWsBaseUrl(environmentId: EnvironmentId): string | null {
  const prepared = appAtomRegistry.get(
    environmentSession.preparedConnectionValueAtom(environmentId),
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

export const promachosVoiceCallController = new PromachosVoiceCallController({
  requestMicrophonePermission: async () => {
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
