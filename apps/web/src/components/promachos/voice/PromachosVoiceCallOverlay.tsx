import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { useNavigate } from "@tanstack/react-router";
import { T, useGT, useLocale } from "gt-react";
import {
  AudioLinesIcon,
  ChevronDownIcon,
  MicIcon,
  MicOffIcon,
  PhoneOffIcon,
  Settings2Icon,
  XIcon,
} from "lucide-react";
import { useEffect, useRef, useSyncExternalStore } from "react";

import { useShownThreadRouteTarget } from "../../../hooks/useShownThreadRouteTarget";
import { buildThreadRouteParams } from "../../../threadRoutes";
import { tickTextContent } from "~/lib/tickTextContent";
import { cn } from "~/lib/utils";
import { speechLanguageLabel as languageLabel } from "@t3tools/client-runtime/speech-model-search";
import { compareLanguageLabels } from "../../settings/SpeechLanguageSelect";
import { Button } from "../../ui/button";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../../ui/select";
import {
  promachosVoiceController,
  type PromachosVoiceCallPhase,
  type PromachosVoiceController,
} from "./promachosVoiceController";
import {
  formatVoiceSpeedLabel,
  PROMACHOS_VOICE_LANGUAGE_OPTIONS,
  PROMACHOS_VOICE_PRESET_VOICES,
  PROMACHOS_VOICE_SPEED_OPTIONS,
} from "./promachosVoiceOptions";
import { formatVoiceCallDuration } from "./promachosVoiceRpc";

const WAVEFORM_BARS = [
  { id: "w0", weight: 0.45 },
  { id: "w1", weight: 0.78 },
  { id: "w2", weight: 1.0 },
  { id: "w3", weight: 0.82 },
  { id: "w4", weight: 0.52 },
] as const;

const ROUND_ICON_BUTTON_CLASS =
  "inline-flex shrink-0 cursor-pointer items-center justify-center rounded-full transition-colors focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring";

function LiveWaveform({
  micLevel,
  assistantLevel,
  muted,
  size = "sm",
}: {
  readonly micLevel: number;
  readonly assistantLevel: number;
  readonly muted: boolean;
  readonly size?: "sm" | "lg";
}) {
  const level = Math.max(muted ? 0 : micLevel, assistantLevel);
  const maxHeight = size === "lg" ? 36 : 18;
  const minHeight = size === "lg" ? 6 : 4;
  return (
    <div
      className={cn(
        "flex items-center justify-center",
        size === "lg" ? "h-10 gap-1.5" : "h-5 gap-1",
      )}
      aria-hidden="true"
      data-promachos-voice-waveform="true"
    >
      {WAVEFORM_BARS.map(({ id, weight }) => {
        const height = Math.round(
          minHeight + (maxHeight - minHeight) * Math.min(1, level * weight + 0.08 * weight),
        );
        return (
          <span
            key={id}
            className={cn(
              "rounded-full transition-[height] duration-75",
              size === "lg" ? "w-1.5" : "w-1",
              assistantLevel > micLevel
                ? "bg-foreground"
                : muted
                  ? "bg-muted-foreground/40"
                  : "bg-foreground/75",
            )}
            style={{ height: `${height}px` }}
          />
        );
      })}
    </div>
  );
}

function PromachosAvatar({ size = "sm" }: { readonly size?: "sm" | "lg" }) {
  return (
    <div
      className={cn(
        "flex shrink-0 items-center justify-center rounded-full border border-border bg-muted text-foreground",
        size === "lg" ? "size-20 shadow-sm" : "size-8",
      )}
      aria-hidden="true"
    >
      <AudioLinesIcon className={size === "lg" ? "size-8" : "size-4"} />
    </div>
  );
}

function formatCallDurationNow(startedAt: string | null): string {
  if (!startedAt) return "00:00";
  const startMs = Date.parse(startedAt);
  if (Number.isNaN(startMs)) return "00:00";
  return formatVoiceCallDuration(Math.max(0, Math.floor((Date.now() - startMs) / 1000)));
}

function CallDurationTimer({
  startedAt,
  className,
}: {
  readonly startedAt: string | null;
  readonly className?: string;
}) {
  return (
    <span
      ref={tickTextContent(() => formatCallDurationNow(startedAt), startedAt !== null)}
      data-promachos-voice-timer="true"
      className={cn("font-mono tabular-nums", className)}
    />
  );
}

function phaseLabel(phase: PromachosVoiceCallPhase, gt: ReturnType<typeof useGT>): string {
  switch (phase) {
    case "starting":
    case "connecting":
      return gt`Connecting…`;
    case "listening":
      return gt`Listening`;
    case "speaking":
      return gt`Speaking`;
    case "reconnecting":
      return gt`Reconnecting…`;
    case "ending":
      return gt`Ending call…`;
    case "idle":
    case "ended":
      return "";
  }
}

export interface PromachosVoiceCallOverlayProps {
  readonly currentEnvironmentId?: EnvironmentId | null | undefined;
  readonly currentThreadId?: ThreadId | null | undefined;
  readonly onOpenThread?: ((threadId: ThreadId, environmentId?: EnvironmentId) => void) | undefined;
  readonly controller?: PromachosVoiceController | undefined;
  /** Mounts fixed at the top-level shell so Code mode and Settings never hide active calls. */
  readonly global?: boolean | undefined;
}

export function PromachosVoiceCallOverlay({
  currentEnvironmentId,
  currentThreadId,
  onOpenThread,
  controller = promachosVoiceController,
  global = false,
}: PromachosVoiceCallOverlayProps) {
  const gt = useGT();
  const locale = useLocale();
  const call = useSyncExternalStore(
    controller.subscribe,
    controller.getSnapshot,
    controller.getSnapshot,
  );
  const dragCleanupRef = useRef<(() => void) | null>(null);
  const active = call.phase !== "idle" && call.phase !== "ended";
  const dragSessionKey = active && !call.expanded ? call.sessionSeq : null;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- removes active window pointer drag listeners when the floating handle hides, the call changes, or the overlay unmounts
  useEffect(() => {
    if (dragSessionKey === null) {
      dragCleanupRef.current?.();
    }
    return () => {
      dragCleanupRef.current?.();
    };
  }, [dragSessionKey]);

  // Surface post-connect fatal errors (e.g. WS 1006 close, fatal server error frame) visibly
  // even after the controller returns to `idle`.
  if (!active) {
    if (call.error === null) return null;
    return (
      <div
        className={cn(
          "pointer-events-none inset-x-0 top-3 flex justify-center px-3",
          global ? "fixed z-50" : "absolute z-30",
        )}
      >
        <div
          role="alert"
          data-promachos-voice-call-error="true"
          className="pointer-events-auto flex w-full max-w-md items-center gap-2.5 rounded-2xl border border-destructive/40 bg-card/95 px-3.5 py-2.5 text-sm shadow-md backdrop-blur-md"
        >
          <span className="min-w-0 flex-1 text-xs text-destructive">{call.error.message}</span>
          {call.error.activeThreadId && onOpenThread ? (
            <Button
              type="button"
              size="xs"
              variant="outline"
              onClick={() => {
                onOpenThread(
                  call.error!.activeThreadId!,
                  call.error!.activeEnvironmentId ?? currentEnvironmentId ?? undefined,
                );
                controller.dismissError();
              }}
            >
              <T>Open active call</T>
            </Button>
          ) : null}
          <button
            type="button"
            aria-label={gt`Dismiss voice call error`}
            onClick={() => controller.dismissError()}
            className={cn(
              ROUND_ICON_BUTTON_CLASS,
              "size-7 text-muted-foreground hover:bg-accent hover:text-foreground",
            )}
          >
            <XIcon className="size-3.5" aria-hidden="true" />
          </button>
        </div>
      </div>
    );
  }

  const onOtherThread =
    call.threadId !== null &&
    (call.threadId !== currentThreadId ||
      (call.environmentId !== null &&
        currentEnvironmentId != null &&
        call.environmentId !== currentEnvironmentId));
  const statusText = phaseLabel(call.phase, gt);
  const languageCodes = PROMACHOS_VOICE_LANGUAGE_OPTIONS.filter((code) => code !== "auto");
  const sortedLanguages = languageCodes.toSorted((left, right) =>
    compareLanguageLabels(left, right, locale),
  );
  const currentLanguage = call.language || "auto";
  const currentLanguageLabel =
    currentLanguage === "auto"
      ? gt({ context: "automatic language detection" })`Auto`
      : languageLabel(currentLanguage, locale);

  if (call.expanded) {
    return (
      <div
        role="dialog"
        aria-modal="true"
        aria-label={gt`Promachos voice call settings`}
        data-promachos-voice-call-fullscreen="true"
        className={cn(
          "inset-0 flex flex-col justify-between bg-background/98 px-6 py-5 backdrop-blur-md",
          global ? "fixed z-50" : "absolute z-40",
        )}
      >
        {/* Top bar: collapse button top-left */}
        <div className="flex items-center justify-between">
          <button
            type="button"
            aria-label={gt`Collapse voice call view`}
            onClick={() => controller.setExpanded(false)}
            className={cn(
              ROUND_ICON_BUTTON_CLASS,
              "size-9 border border-border bg-card text-foreground hover:bg-accent",
            )}
          >
            <ChevronDownIcon className="size-4" aria-hidden="true" />
          </button>
          {onOtherThread && call.threadId && onOpenThread ? (
            <Button
              type="button"
              size="sm"
              variant="ghost"
              onClick={() => {
                onOpenThread(call.threadId!, call.environmentId ?? undefined);
                controller.setExpanded(false);
              }}
            >
              <T>Return to call thread</T>
            </Button>
          ) : (
            <span className="text-xs font-medium text-muted-foreground">{statusText}</span>
          )}
          <div className="w-9" aria-hidden="true" />
        </div>

        {/* Center: Avatar, name, timer, waveform, status/notice, Voice/Speed/Language pickers */}
        <div className="mx-auto flex w-full max-w-md flex-col items-center gap-5">
          <div className="flex flex-col items-center gap-2 text-center">
            <PromachosAvatar size="lg" />
            <h2 className="text-lg font-semibold text-foreground">
              {/* oxlint-disable-next-line t3code/no-untranslated-copy -- Promachos is a product name */}
              Promachos
            </h2>
            <CallDurationTimer
              startedAt={call.startedAt}
              className="text-sm text-muted-foreground"
            />
            <LiveWaveform
              micLevel={call.micLevel}
              assistantLevel={call.assistantLevel}
              muted={call.muted}
              size="lg"
            />
            {call.notice ? (
              <p
                role="status"
                className={cn(
                  "max-w-sm text-center text-xs",
                  call.notice.kind === "warning" ? "text-destructive" : "text-muted-foreground",
                )}
              >
                {call.notice.message}
              </p>
            ) : (
              <p role="status" className="text-xs text-muted-foreground">
                {statusText}
              </p>
            )}
          </div>

          <div className="grid w-full gap-3 rounded-2xl border border-border bg-card p-4 shadow-xs">
            <div className="flex items-center justify-between gap-3">
              <span className="text-sm font-medium text-foreground">
                <T>Voice</T>
              </span>
              <Select
                value={call.voice}
                onValueChange={(value) => {
                  if (value && value !== call.voice) {
                    controller.updateSettings({ voice: value });
                  }
                }}
              >
                <SelectTrigger size="sm" aria-label={gt`Call voice`} className="w-40">
                  <SelectValue>{call.voice}</SelectValue>
                </SelectTrigger>
                <SelectPopup align="end" alignItemWithTrigger={false}>
                  {PROMACHOS_VOICE_PRESET_VOICES.map((voice) => (
                    <SelectItem key={voice} value={voice}>
                      {voice}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
            </div>

            <div className="flex items-center justify-between gap-3">
              <span className="text-sm font-medium text-foreground">
                <T>Speed</T>
              </span>
              <Select
                value={String(call.speed)}
                onValueChange={(value) => {
                  const parsed = Number(value);
                  if (Number.isFinite(parsed) && parsed !== call.speed) {
                    controller.updateSettings({ speed: parsed });
                  }
                }}
              >
                <SelectTrigger size="sm" aria-label={gt`Call speed`} className="w-40">
                  <SelectValue>{formatVoiceSpeedLabel(call.speed)}</SelectValue>
                </SelectTrigger>
                <SelectPopup align="end" alignItemWithTrigger={false}>
                  {PROMACHOS_VOICE_SPEED_OPTIONS.map((speed) => (
                    <SelectItem key={speed} value={String(speed)}>
                      {formatVoiceSpeedLabel(speed)}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
            </div>

            <div className="flex items-center justify-between gap-3">
              <span className="text-sm font-medium text-foreground">
                <T>Language</T>
              </span>
              <Select
                value={currentLanguage}
                onValueChange={(value) => {
                  if (value && value !== currentLanguage) {
                    controller.updateSettings({ language: value });
                  }
                }}
              >
                <SelectTrigger size="sm" aria-label={gt`Call language`} className="w-40">
                  <SelectValue>{currentLanguageLabel}</SelectValue>
                </SelectTrigger>
                <SelectPopup align="end" alignItemWithTrigger={false}>
                  <SelectItem value="auto">
                    {gt({ context: "automatic language detection" })`Auto`}
                  </SelectItem>
                  {currentLanguage !== "auto" &&
                  !sortedLanguages.includes(currentLanguage as (typeof sortedLanguages)[number]) ? (
                    <SelectItem value={currentLanguage}>{currentLanguageLabel}</SelectItem>
                  ) : null}
                  {sortedLanguages.map((code) => (
                    <SelectItem key={code} value={code}>
                      {languageLabel(code, locale)}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
            </div>
          </div>
        </div>

        {/* Bottom controls: Mute / Settings (collapse) / Red End */}
        <div className="flex items-center justify-center gap-4 pb-2">
          <button
            type="button"
            aria-pressed={call.muted}
            aria-label={call.muted ? gt`Unmute microphone` : gt`Mute microphone`}
            onClick={() => controller.toggleMute()}
            className={cn(
              ROUND_ICON_BUTTON_CLASS,
              "size-12 border border-border",
              call.muted
                ? "bg-secondary text-secondary-foreground"
                : "bg-card text-foreground hover:bg-accent",
            )}
          >
            {call.muted ? (
              <MicOffIcon className="size-5" aria-hidden="true" />
            ) : (
              <MicIcon className="size-5" aria-hidden="true" />
            )}
          </button>
          <button
            type="button"
            aria-label={gt`Close call settings`}
            onClick={() => controller.setExpanded(false)}
            className={cn(
              ROUND_ICON_BUTTON_CLASS,
              "size-12 border border-border bg-secondary text-secondary-foreground hover:bg-accent",
            )}
          >
            <Settings2Icon className="size-5" aria-hidden="true" />
          </button>
          <button
            type="button"
            aria-label={gt`End voice call`}
            onClick={() => controller.hangup()}
            className={cn(
              ROUND_ICON_BUTTON_CLASS,
              "size-12 bg-destructive text-destructive-foreground hover:bg-destructive/90",
            )}
          >
            <PhoneOffIcon className="size-5" aria-hidden="true" />
          </button>
        </div>
      </div>
    );
  }

  // Floating top call bar (voice-call-island) — keeps chat scrollable & composer typeable underneath.
  return (
    <div
      className={cn(
        "pointer-events-none inset-x-0 top-3 flex justify-center px-3",
        global ? "fixed z-50" : "absolute z-30",
      )}
    >
      <div
        role="region"
        aria-label={gt`Active Promachos voice call`}
        data-promachos-voice-call-bar="true"
        className="pointer-events-auto flex w-full max-w-md flex-col items-center rounded-2xl border border-border bg-card/95 px-3 pt-2 pb-1.5 shadow-md backdrop-blur-md"
      >
        <div className="flex w-full items-center gap-2.5">
          {onOtherThread && call.threadId && onOpenThread ? (
            <button
              type="button"
              aria-label={gt`Return to active call thread`}
              onClick={() => onOpenThread(call.threadId!, call.environmentId ?? undefined)}
              className="shrink-0 cursor-pointer rounded-full focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
            >
              <PromachosAvatar size="sm" />
            </button>
          ) : (
            <PromachosAvatar size="sm" />
          )}
          <div className="flex min-w-0 flex-1 flex-col">
            <div className="flex items-center gap-2">
              <LiveWaveform
                micLevel={call.micLevel}
                assistantLevel={call.assistantLevel}
                muted={call.muted}
                size="sm"
              />
              <span className="truncate text-xs font-medium text-foreground">{statusText}</span>
              <CallDurationTimer
                startedAt={call.startedAt}
                className="text-2xs text-muted-foreground"
              />
            </div>
            {call.notice ? (
              <p
                role="status"
                className={cn(
                  "truncate text-2xs",
                  call.notice.kind === "warning" ? "text-destructive" : "text-muted-foreground",
                )}
              >
                {call.notice.message}
              </p>
            ) : onOtherThread && call.threadId && onOpenThread ? (
              <button
                type="button"
                className="w-fit truncate text-left text-2xs text-muted-foreground underline underline-offset-2 hover:text-foreground"
                onClick={() => onOpenThread(call.threadId!, call.environmentId ?? undefined)}
              >
                <T>Return to active call thread</T>
              </button>
            ) : null}
          </div>

          <div className="flex shrink-0 items-center gap-1.5">
            <button
              type="button"
              aria-label={gt`Voice call settings`}
              onClick={() => controller.setExpanded(true)}
              className={cn(ROUND_ICON_BUTTON_CLASS, "size-8 text-foreground hover:bg-accent")}
            >
              <Settings2Icon className="size-4" aria-hidden="true" />
            </button>
            <button
              type="button"
              aria-pressed={call.muted}
              aria-label={call.muted ? gt`Unmute microphone` : gt`Mute microphone`}
              onClick={() => controller.toggleMute()}
              className={cn(
                ROUND_ICON_BUTTON_CLASS,
                "size-8",
                call.muted
                  ? "bg-secondary text-secondary-foreground"
                  : "text-foreground hover:bg-accent",
              )}
            >
              {call.muted ? (
                <MicOffIcon className="size-4" aria-hidden="true" />
              ) : (
                <MicIcon className="size-4" aria-hidden="true" />
              )}
            </button>
            <button
              type="button"
              aria-label={gt`End voice call`}
              onClick={() => controller.hangup()}
              className={cn(
                ROUND_ICON_BUTTON_CLASS,
                "size-8 bg-destructive text-destructive-foreground hover:bg-destructive/90",
              )}
            >
              <PhoneOffIcon className="size-4" aria-hidden="true" />
            </button>
          </div>
        </div>

        {/* Bottom drag / expand handle */}
        <button
          type="button"
          aria-label={gt`Expand voice call view`}
          onClick={() => controller.setExpanded(true)}
          onPointerDown={(event) => {
            if (event.button !== 0) return;
            dragCleanupRef.current?.();
            const startY = event.clientY;
            const pointerId = event.pointerId;
            const startedSessionSeq = call.sessionSeq;
            const target = event.currentTarget;
            try {
              target.setPointerCapture?.(pointerId);
            } catch {
              // Synthetic PointerEvents may not have an active pointer id
            }
            const cleanup = () => {
              window.removeEventListener("pointermove", onMove);
              window.removeEventListener("pointerup", onEnd);
              window.removeEventListener("pointercancel", onCancel);
              if (dragCleanupRef.current === cleanup) {
                dragCleanupRef.current = null;
              }
              try {
                if (target.hasPointerCapture?.(pointerId)) {
                  target.releasePointerCapture?.(pointerId);
                }
              } catch {
                // ignore release errors
              }
            };
            const isSameActiveCall = () => {
              const current = controller.getSnapshot();
              return (
                current.phase !== "idle" &&
                current.phase !== "ended" &&
                current.sessionSeq === startedSessionSeq
              );
            };
            const onMove = (moveEvent: PointerEvent) => {
              if (moveEvent.pointerId !== pointerId) return;
              if (!isSameActiveCall()) {
                cleanup();
                return;
              }
              if (moveEvent.clientY - startY >= 24) {
                cleanup();
                controller.setExpanded(true);
              }
            };
            const onEnd = (endEvent: PointerEvent) => {
              if (endEvent.pointerId !== pointerId) return;
              if (isSameActiveCall() && endEvent.clientY - startY >= 24) {
                controller.setExpanded(true);
              }
              cleanup();
            };
            const onCancel = (cancelEvent: PointerEvent) => {
              if (cancelEvent.pointerId !== pointerId) return;
              cleanup();
            };
            dragCleanupRef.current = cleanup;
            window.addEventListener("pointermove", onMove);
            window.addEventListener("pointerup", onEnd);
            window.addEventListener("pointercancel", onCancel);
          }}
          className="mt-1 flex h-3 w-12 cursor-grab touch-none items-center justify-center rounded-full hover:bg-accent/60 active:cursor-grabbing focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
        >
          <span className="h-1 w-8 rounded-full bg-muted-foreground/40" aria-hidden="true" />
        </button>
      </div>
    </div>
  );
}

/** Persistent top-level shell overlay so Code mode and Settings never hide live voice calls. */
export function GlobalPromachosVoiceCallOverlay() {
  const navigate = useNavigate();
  const { shownTarget } = useShownThreadRouteTarget();
  const currentEnvironmentId =
    shownTarget?.kind === "server" ? shownTarget.threadRef.environmentId : null;
  const currentThreadId = shownTarget?.kind === "server" ? shownTarget.threadRef.threadId : null;

  return (
    <PromachosVoiceCallOverlay
      global
      currentEnvironmentId={currentEnvironmentId}
      currentThreadId={currentThreadId}
      onOpenThread={(threadId, environmentId) => {
        if (!environmentId) return;
        void navigate({
          to: "/$environmentId/$threadId",
          params: buildThreadRouteParams({ environmentId, threadId }),
        });
      }}
    />
  );
}
