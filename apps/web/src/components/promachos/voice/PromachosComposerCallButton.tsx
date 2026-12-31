import { useAtomValue } from "@effect/atom-react";
import {
  CommandId,
  type EnvironmentId,
  type ProjectId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { DEFAULT_PROMACHOS_VOICE_SETTINGS } from "@t3tools/contracts/promachosVoice";
import type { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import { isSecretReference } from "@t3tools/contracts/settingsSecretValue";
import { useNavigate, useRouter } from "@tanstack/react-router";
import { AudioLinesIcon, PhoneCallIcon } from "lucide-react";
import { useGT, useMessages } from "gt-react";

import { useClientSettings } from "../../../hooks/useSettings";
import { serverEnvironment } from "../../../state/server";
import { toastManager } from "../../ui/toast";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../../ui/tooltip";
import { cn, randomUUID } from "~/lib/utils";
import {
  promachosVoiceController,
  usePromachosVoiceCall,
  type PromachosVoiceController,
} from "./promachosVoiceController";
import { activatePromachosVoiceOverlay } from "./promachosVoiceOverlayGate";

export interface PromachosComposerCallButtonProps {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId | null;
  readonly isLocalDraftThread: boolean;
  readonly threadTitle?: string | null | undefined;
  readonly projectId?: ProjectId | null | undefined;
  readonly modelSelection?: ModelSelection | undefined;
  readonly runtimeMode?: RuntimeMode | undefined;
  readonly interactionMode?: ProviderInteractionMode | undefined;
  readonly canOperateThread: boolean;
  readonly isEnvironmentUnavailable: boolean;
  readonly onOpenThread?: ((threadId: ThreadId, environmentId?: EnvironmentId) => void) | undefined;
  readonly controller?: PromachosVoiceController | undefined;
}

function readCurrentLocationHref(): string | null {
  if (typeof window === "undefined") return null;
  return `${window.location.pathname}${window.location.search}${window.location.hash}`;
}

export function PromachosComposerCallButton({
  environmentId,
  threadId,
  isLocalDraftThread,
  threadTitle,
  projectId,
  modelSelection,
  runtimeMode,
  interactionMode,
  canOperateThread,
  isEnvironmentUnavailable,
  onOpenThread,
  controller = promachosVoiceController,
}: PromachosComposerCallButtonProps) {
  const gt = useGT();
  const messages = useMessages();
  const navigate = useNavigate();
  const router = useRouter();
  const serverConfig = useAtomValue(serverEnvironment.configValueAtom(environmentId));
  const voiceMicrophones = useClientSettings((settings) => settings.voiceMicrophones);
  const voiceMicrophone = useClientSettings((settings) => settings.voiceMicrophone);
  const callState = usePromachosVoiceCall();

  const geminiCredential = serverConfig?.settings?.cloudSpeechCredentials?.gemini;
  const hasGeminiKey =
    isSecretReference(geminiCredential) ||
    (typeof geminiCredential === "string" && geminiCredential.length > 0);
  const voiceDefaults = serverConfig?.settings?.promachosVoice ?? DEFAULT_PROMACHOS_VOICE_SETTINGS;

  const isActiveCall = callState.phase !== "idle" && callState.phase !== "ended";
  const isThisThreadCall =
    isActiveCall &&
    threadId !== null &&
    callState.threadId === threadId &&
    callState.environmentId === environmentId;

  const disabledReason = isEnvironmentUnavailable
    ? gt`Connect to this environment to start a voice call.`
    : !canOperateThread
      ? gt`This connection is read-only and cannot start a voice call.`
      : !hasGeminiKey
        ? gt`Add a Gemini API key in Settings → Speech to start a Promachos voice call.`
        : null;

  const isDisabled = disabledReason !== null;

  const handleClick = () => {
    if (isDisabled) return;

    if (isActiveCall) {
      activatePromachosVoiceOverlay();
      if (isThisThreadCall) {
        controller.setExpanded(true);
      } else if (callState.threadId !== null) {
        onOpenThread?.(callState.threadId, callState.environmentId ?? environmentId);
        controller.setExpanded(true);
      }
      return;
    }

    activatePromachosVoiceOverlay();

    const preferredDevice = voiceMicrophones.find((entry) => entry.kind === "device");
    const deviceId =
      (preferredDevice?.kind === "device" ? preferredDevice.deviceId : voiceMicrophone) ||
      undefined;
    const originatingLocationHref = readCurrentLocationHref();
    const originatingRouterHref = router.state.location.href;

    void controller
      .startCall({
        resolve: messages,
        environmentId,
        threadId: isLocalDraftThread ? undefined : (threadId ?? undefined),
        threadTitle,
        ...(isLocalDraftThread
          ? {
              materializeDraft: {
                commandId: CommandId.make(randomUUID()),
                ...(projectId ? { projectId } : {}),
                ...(modelSelection ? { modelSelection } : {}),
                ...(runtimeMode ? { runtimeMode } : {}),
                ...(interactionMode ? { interactionMode } : {}),
              },
            }
          : {}),
        model: voiceDefaults.model,
        voice: voiceDefaults.voice,
        speed: voiceDefaults.speed,
        language: voiceDefaults.language,
        deviceId,
        shouldNavigateToMaterializedThread: () =>
          router.state.location.href === originatingRouterHref &&
          (originatingLocationHref === null ||
            readCurrentLocationHref() === originatingLocationHref),
        onMaterializedThread: (materializedThreadId) => {
          onOpenThread?.(materializedThreadId, environmentId);
        },
      })
      .then((started) => {
        if (started) return;
        const err = controller.getSnapshot().error;
        if (!err) return;
        if (err.code === "busy") {
          toastManager.add({
            type: "warning",
            title: gt`Voice call already active`,
            description: err.message,
            ...(err.activeThreadId && onOpenThread
              ? {
                  actionProps: {
                    children: gt`Open active call`,
                    onClick: () => {
                      onOpenThread(err.activeThreadId!, err.activeEnvironmentId ?? environmentId);
                    },
                  },
                }
              : {}),
          });
        } else if (err.code === "missing_api_key" || err.code === "unreadable_api_key") {
          toastManager.add({
            type: "error",
            title: gt`Gemini API key required`,
            description: err.message,
            actionProps: {
              children: gt`Open Speech settings`,
              onClick: () => {
                void navigate({ to: "/settings/voice" });
              },
            },
          });
        } else {
          toastManager.add({
            type: "error",
            title: gt`Could not start voice call`,
            description: err.message,
          });
        }
      });
  };

  const label = isThisThreadCall
    ? gt`Open active voice call`
    : isActiveCall
      ? gt`Jump to active voice call`
      : gt`Start voice call`;

  return (
    <Tooltip>
      <TooltipTrigger render={<span className="inline-flex" />}>
        <button
          type="button"
          data-promachos-voice-call-button="true"
          disabled={isDisabled}
          onClick={handleClick}
          aria-label={disabledReason ?? label}
          className={cn(
            "relative isolate flex h-9 w-9 items-center justify-center overflow-hidden rounded-full shadow-xs transition-all duration-150 enabled:cursor-pointer enabled:inset-shadow-control-highlight hover:scale-105 active:inset-shadow-control-pressed active:shadow-none disabled:pointer-events-none disabled:shadow-none disabled:hover:scale-100 sm:h-8 sm:w-8 [&_svg]:pointer-events-none",
            isActiveCall
              ? "bg-primary text-primary-foreground"
              : "bg-message-action text-message-action-foreground enabled:shadow-message-action/24 hover:bg-message-action-hover disabled:bg-foreground/12 disabled:text-muted-foreground",
          )}
        >
          {isActiveCall ? (
            <PhoneCallIcon className="size-4" aria-hidden="true" />
          ) : (
            <AudioLinesIcon className="size-4" aria-hidden="true" />
          )}
        </button>
      </TooltipTrigger>
      <TooltipPopup>
        <div className="flex flex-col gap-1">
          <span>{disabledReason ?? label}</span>
          {!hasGeminiKey && canOperateThread && !isEnvironmentUnavailable ? (
            <button
              type="button"
              className="w-fit text-left text-xs underline underline-offset-2 hover:text-foreground"
              onClick={() => void navigate({ to: "/settings/voice" })}
            >
              {gt`Open Settings → Speech`}
            </button>
          ) : null}
        </div>
      </TooltipPopup>
    </Tooltip>
  );
}
