import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  PromachosGetVoiceCallTranscriptInput,
  PromachosVoiceCallTranscript,
  VoiceCallReceipt,
} from "@t3tools/contracts/promachosVoice";
import { T, useGT } from "gt-react";
import { XIcon } from "lucide-react";
import { useEffect, useState } from "react";

import { cn } from "~/lib/utils";
import { Button } from "../../ui/button";
import { Dialog, DialogHeader, DialogPanel, DialogPopup, DialogTitle } from "../../ui/dialog";
import { Spinner } from "../../ui/spinner";
import { PROMACHOS_OUTBOUND_BUBBLE_CLASS_NAME } from "../PromachosChat";
import { formatVoiceCallDuration, getPromachosVoiceCallTranscript } from "./promachosVoiceRpc";

export interface PromachosVoiceTranscriptSheetProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly receipt: VoiceCallReceipt;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly loadTranscript?: (
    environmentId: EnvironmentId,
    input: PromachosGetVoiceCallTranscriptInput,
  ) => Promise<PromachosVoiceCallTranscript>;
}

type FetchResult =
  | {
      readonly key: string;
      readonly kind: "loaded";
      readonly transcript: PromachosVoiceCallTranscript;
    }
  | { readonly key: string; readonly kind: "error"; readonly message: string };

export function PromachosVoiceTranscriptSheet({
  open,
  onOpenChange,
  receipt,
  environmentId,
  threadId,
  loadTranscript = getPromachosVoiceCallTranscript,
}: PromachosVoiceTranscriptSheetProps) {
  const gt = useGT();
  const [attempt, setAttempt] = useState(0);
  const [result, setResult] = useState<FetchResult | null>(null);
  const requestKey = `${environmentId}:${threadId}:${receipt.callId}:${attempt}`;

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- fetches transcript from the environment when the receipt sheet opens
  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    void loadTranscript(environmentId, { threadId, callId: receipt.callId }).then(
      (transcript) => {
        if (!cancelled) {
          setResult({ key: requestKey, kind: "loaded", transcript });
        }
      },
      (error: unknown) => {
        if (!cancelled) {
          setResult({
            key: requestKey,
            kind: "error",
            message:
              error instanceof Error && error.message.trim().length > 0
                ? error.message
                : gt`Could not load the voice call transcript.`,
          });
        }
      },
    );
    return () => {
      cancelled = true;
    };
  }, [open, environmentId, threadId, receipt.callId, requestKey, loadTranscript, gt]);

  const activeResult = result?.key === requestKey ? result : null;
  const title =
    (activeResult?.kind === "loaded" ? activeResult.transcript.title : receipt.title).trim() ||
    gt`Voice chat`;
  const duration = formatVoiceCallDuration(
    activeResult?.kind === "loaded"
      ? activeResult.transcript.durationSeconds
      : receipt.durationSeconds,
  );
  const headerText = `${title} · ${duration}`;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogPopup
        className="max-w-lg"
        showCloseButton={false}
        data-promachos-voice-transcript-sheet="true"
      >
        <DialogHeader>
          <div className="flex items-center justify-between gap-3">
            <DialogTitle className="min-w-0">
              <span className="block truncate">{headerText}</span>
            </DialogTitle>
            <button
              type="button"
              aria-label={gt`Close transcript`}
              onClick={() => onOpenChange(false)}
              className="inline-flex size-8 shrink-0 cursor-pointer items-center justify-center rounded-full border border-border bg-card text-foreground transition-colors hover:bg-accent focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
            >
              <XIcon className="size-4" aria-hidden="true" />
            </button>
          </div>
        </DialogHeader>

        <DialogPanel className="max-h-[65dvh] overflow-y-auto">
          {activeResult === null ? (
            <div
              role="status"
              className="flex items-center justify-center gap-2 py-10 text-sm text-muted-foreground"
            >
              <Spinner size="sm" />
              <span>
                <T>Loading transcript…</T>
              </span>
            </div>
          ) : activeResult.kind === "error" ? (
            <div className="flex flex-col items-center gap-3 py-8 text-center">
              <p role="alert" className="text-sm text-destructive">
                {activeResult.message}
              </p>
              <Button
                type="button"
                size="sm"
                variant="outline"
                onClick={() => setAttempt((n) => n + 1)}
              >
                <T>Retry</T>
              </Button>
            </div>
          ) : activeResult.transcript.entries.length === 0 ? (
            <p className="py-8 text-center text-sm text-muted-foreground">
              <T>No spoken messages were recorded for this call.</T>
            </p>
          ) : (
            <div className="flex flex-col gap-2.5 py-2">
              {activeResult.transcript.entries.map((entry) => {
                const isUser = entry.speaker === "user";
                return (
                  <div
                    key={entry.id}
                    data-voice-transcript-speaker={entry.speaker}
                    className={cn("flex w-full", isUser ? "justify-end" : "justify-start")}
                  >
                    <div
                      className={cn(
                        "max-w-[82%] whitespace-pre-wrap break-words text-sm leading-relaxed",
                        isUser
                          ? cn(
                              PROMACHOS_OUTBOUND_BUBBLE_CLASS_NAME,
                              "bg-(--message-surface) text-(--message-foreground)",
                            )
                          : "rounded-2xl border border-border/60 bg-card px-3 py-1.5 text-foreground",
                      )}
                    >
                      {entry.text}
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </DialogPanel>
      </DialogPopup>
    </Dialog>
  );
}
