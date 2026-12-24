import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  clampPromachosVoiceSpeed,
  DEFAULT_PROMACHOS_VOICE_LANGUAGE,
  DEFAULT_PROMACHOS_VOICE_MODEL,
  DEFAULT_PROMACHOS_VOICE_NAME,
  DEFAULT_PROMACHOS_VOICE_SPEED,
  PromachosVoiceServerFrame,
  type PromachosStartVoiceCallInput,
  type PromachosStartVoiceCallResult,
  type PromachosVoiceCallErrorCode,
  type PromachosVoiceCallId,
  type PromachosVoiceClientFrame,
  type PromachosVoiceConnectionState,
} from "@t3tools/contracts/promachosVoice";
import * as Schema from "effect/Schema";
import { type M, mSource, msg } from "gt-react";
import { useSyncExternalStore } from "react";

import { readPreparedConnection } from "../../../state/session";
import {
  startPromachosDuplexAudio,
  type PromachosDuplexAudioSession,
  type StartPromachosDuplexAudioOptions,
} from "./duplexAudioEngine";
import { resolvePromachosVoiceWsUrl, startPromachosVoiceCall } from "./promachosVoiceRpc";

const decodeServerFrame = Schema.decodeUnknownOption(PromachosVoiceServerFrame);

export type PromachosVoiceCallPhase =
  | "idle"
  | "starting"
  | PromachosVoiceConnectionState
  | "ending";

export interface PromachosVoiceCallNotice {
  readonly kind: "info" | "warning";
  readonly message: string;
}

export interface PromachosVoiceCallErrorState {
  readonly code?: PromachosVoiceCallErrorCode | string | undefined;
  readonly message: string;
  readonly activeThreadId?: ThreadId | undefined;
  readonly activeEnvironmentId?: EnvironmentId | undefined;
}

export interface PromachosVoiceCallSnapshot {
  readonly sessionSeq: number;
  readonly phase: PromachosVoiceCallPhase;
  readonly callId: PromachosVoiceCallId | null;
  readonly environmentId: EnvironmentId | null;
  readonly threadId: ThreadId | null;
  readonly threadTitle: string | null;
  readonly model: string;
  readonly voice: string;
  readonly speed: number;
  readonly language: string;
  readonly startedAt: string | null;
  readonly muted: boolean;
  readonly expanded: boolean;
  readonly micLevel: number;
  readonly assistantLevel: number;
  readonly notice: PromachosVoiceCallNotice | null;
  readonly error: PromachosVoiceCallErrorState | null;
}

export interface PromachosVoiceSocketLike {
  readonly readyState: number;
  binaryType: BinaryType;
  onopen: ((event: Event) => void) | null;
  onmessage: ((event: MessageEvent) => void) | null;
  onerror: ((event: Event) => void) | null;
  onclose: ((event: CloseEvent) => void) | null;
  send(data: string | ArrayBuffer | ArrayBufferView | Blob): void;
  close(code?: number, reason?: string): void;
}

export interface PromachosVoiceControllerDeps {
  readonly startRpc: (
    environmentId: EnvironmentId,
    input: PromachosStartVoiceCallInput,
  ) => Promise<PromachosStartVoiceCallResult>;
  readonly resolveWsUrl: (
    environmentId: EnvironmentId,
    started: PromachosStartVoiceCallResult,
  ) => string;
  readonly createSocket: (url: string) => PromachosVoiceSocketLike;
  readonly startAudio: (
    options: StartPromachosDuplexAudioOptions,
  ) => Promise<PromachosDuplexAudioSession>;
}

interface PendingSettingsPatch {
  voice?: string | undefined;
  speed?: number | undefined;
  language?: string | undefined;
}

const WS_OPEN = 1;

function findLastDefined<T, R>(
  items: readonly T[],
  select: (item: T) => R | undefined,
): R | undefined {
  for (let i = items.length - 1; i >= 0; i -= 1) {
    const value = select(items[i]!);
    if (value !== undefined) return value;
  }
  return undefined;
}

const IDLE_SNAPSHOT: PromachosVoiceCallSnapshot = {
  sessionSeq: 0,
  phase: "idle",
  callId: null,
  environmentId: null,
  threadId: null,
  threadTitle: null,
  model: DEFAULT_PROMACHOS_VOICE_MODEL,
  voice: DEFAULT_PROMACHOS_VOICE_NAME,
  speed: DEFAULT_PROMACHOS_VOICE_SPEED,
  language: DEFAULT_PROMACHOS_VOICE_LANGUAGE,
  startedAt: null,
  muted: false,
  expanded: false,
  micLevel: 0,
  assistantLevel: 0,
  notice: null,
  error: null,
};

function extractCallError(
  error: unknown,
  m: M,
  environmentId?: EnvironmentId,
): PromachosVoiceCallErrorState {
  if (error && typeof error === "object") {
    const candidate = error as {
      readonly code?: unknown;
      readonly detail?: unknown;
      readonly message?: unknown;
      readonly activeThreadId?: unknown;
    };
    const code = typeof candidate.code === "string" ? candidate.code : undefined;
    const message =
      typeof candidate.detail === "string" && candidate.detail.trim().length > 0
        ? candidate.detail
        : typeof candidate.message === "string" && candidate.message.trim().length > 0
          ? candidate.message
          : m(msg("Could not start the voice call."));
    const activeThreadId =
      typeof candidate.activeThreadId === "string"
        ? (candidate.activeThreadId as ThreadId)
        : undefined;
    const activeEnvironmentId = activeThreadId !== undefined ? environmentId : undefined;
    return { code, message, activeThreadId, activeEnvironmentId };
  }
  return {
    message:
      typeof error === "string" && error.trim() ? error : m(msg("Could not start the voice call.")),
  };
}

export interface StartPromachosVoiceCallOptions {
  readonly environmentId: EnvironmentId;
  readonly threadId?: ThreadId | undefined;
  readonly threadTitle?: string | null | undefined;
  readonly materializeDraft?: PromachosStartVoiceCallInput["materializeDraft"] | undefined;
  readonly model?: string | undefined;
  readonly voice?: string | undefined;
  readonly speed?: number | undefined;
  readonly language?: string | undefined;
  readonly deviceId?: string | undefined;
  readonly onMaterializedThread?: ((threadId: ThreadId) => void) | undefined;
  /** Return false if the user already navigated away from the draft before materialization finished. */
  readonly shouldNavigateToMaterializedThread?: (() => boolean) | undefined;
  /** Resolves the call's messages in the language on screen; English when absent. */
  readonly resolve?: M | undefined;
}

export interface PromachosVoiceMeterLevels {
  readonly micLevel: number;
  readonly assistantLevel: number;
}

const ZERO_LEVELS: PromachosVoiceMeterLevels = { micLevel: 0, assistantLevel: 0 };

export class PromachosVoiceController {
  /** The active call's messages, in the language on screen when it started. */
  private messages: M = mSource;
  private snapshot: PromachosVoiceCallSnapshot = IDLE_SNAPSHOT;
  private levels: PromachosVoiceMeterLevels = ZERO_LEVELS;
  private readonly listeners = new Set<() => void>();
  private readonly levelListeners = new Set<() => void>();
  private readonly deps: PromachosVoiceControllerDeps;

  private socket: PromachosVoiceSocketLike | null = null;
  private audio: PromachosDuplexAudioSession | null = null;
  private startupAbort: AbortController | null = null;
  private sessionSeq = 0;

  private readyReceived = false;
  private pendingSettings: PendingSettingsPatch | null = null;
  private inFlightSettings: PendingSettingsPatch[] = [];
  private activeServerVoice: string | null = null;
  private activeServerLanguage: string | null = null;
  /** Deferred voice/language/speed changes promised for the next call (`appliedImmediately: false`). */
  private nextCallOverrides: PendingSettingsPatch = {};

  private readonly handlePageTeardown = () => {
    this.hangup();
  };

  constructor(deps?: Partial<PromachosVoiceControllerDeps>) {
    this.deps = {
      startRpc: deps?.startRpc ?? startPromachosVoiceCall,
      resolveWsUrl:
        deps?.resolveWsUrl ??
        ((environmentId, started) => {
          const prepared = readPreparedConnection(environmentId);
          if (!prepared) {
            throw new Error("Environment is disconnected.");
          }
          return resolvePromachosVoiceWsUrl(prepared, started);
        }),
      createSocket: deps?.createSocket ?? ((url) => new WebSocket(url)),
      startAudio: deps?.startAudio ?? startPromachosDuplexAudio,
    };
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  getSnapshot = (): PromachosVoiceCallSnapshot => this.snapshot;

  subscribeLevels = (listener: () => void): (() => void) => {
    this.levelListeners.add(listener);
    return () => {
      this.levelListeners.delete(listener);
    };
  };

  getLevels = (): PromachosVoiceMeterLevels => this.levels;

  private setLevels(next: PromachosVoiceMeterLevels): void {
    if (
      this.levels.micLevel === next.micLevel &&
      this.levels.assistantLevel === next.assistantLevel
    ) {
      return;
    }
    this.levels = next;
    for (const listener of this.levelListeners) {
      listener();
    }
  }

  private emit(patch: Partial<PromachosVoiceCallSnapshot>): void {
    this.snapshot = { ...this.snapshot, ...patch };
    for (const listener of this.listeners) {
      listener();
    }
  }

  private sendClientFrame(frame: PromachosVoiceClientFrame): boolean {
    if (!this.socket || this.socket.readyState !== WS_OPEN) return false;
    this.socket.send(JSON.stringify(frame));
    return true;
  }

  private attachPageListeners(): void {
    if (typeof window !== "undefined") {
      window.addEventListener("pagehide", this.handlePageTeardown);
      window.addEventListener("beforeunload", this.handlePageTeardown);
    }
  }

  private detachPageListeners(): void {
    if (typeof window !== "undefined") {
      window.removeEventListener("pagehide", this.handlePageTeardown);
      window.removeEventListener("beforeunload", this.handlePageTeardown);
    }
  }

  private teardownResources(): void {
    this.detachPageListeners();
    const abort = this.startupAbort;
    this.startupAbort = null;
    abort?.abort();

    const sock = this.socket;
    this.socket = null;
    if (sock) {
      sock.onopen = null;
      sock.onmessage = null;
      sock.onerror = null;
      sock.onclose = null;
      try {
        sock.close(1000, "Call ended");
      } catch {
        // ignore close errors
      }
    }
    const audioSession = this.audio;
    this.audio = null;
    audioSession?.dispose();
    // Preserve any unacknowledged voice/language intent queued before disconnect,
    // or clear it if the user explicitly cancelled back to the active server value.
    const unackedVoice =
      this.pendingSettings?.voice ?? findLastDefined(this.inFlightSettings, (e) => e.voice);
    if (unackedVoice !== undefined) {
      if (this.activeServerVoice !== null && unackedVoice === this.activeServerVoice) {
        delete this.nextCallOverrides.voice;
      } else {
        this.nextCallOverrides.voice = unackedVoice;
      }
    }
    const unackedLanguage =
      this.pendingSettings?.language ?? findLastDefined(this.inFlightSettings, (e) => e.language);
    if (unackedLanguage !== undefined) {
      if (this.activeServerLanguage !== null && unackedLanguage === this.activeServerLanguage) {
        delete this.nextCallOverrides.language;
      } else {
        this.nextCallOverrides.language = unackedLanguage;
      }
    }
    this.readyReceived = false;
    this.pendingSettings = null;
    this.inFlightSettings = [];
    this.activeServerVoice = null;
    this.activeServerLanguage = null;
  }

  private readPendingSettings(): PendingSettingsPatch | null {
    return this.pendingSettings;
  }

  private flushPendingSettings(): void {
    if (!this.readyReceived || !this.pendingSettings) return;
    if (!this.socket || this.socket.readyState !== WS_OPEN) return;
    const patch = this.pendingSettings;
    this.pendingSettings = null;
    if (
      this.sendClientFrame({
        type: "update_settings",
        ...(patch.voice !== undefined ? { voice: patch.voice } : {}),
        ...(patch.speed !== undefined ? { speed: patch.speed } : {}),
        ...(patch.language !== undefined ? { language: patch.language } : {}),
      })
    ) {
      this.inFlightSettings.push(patch);
    }
  }

  /** Acquires mic and AudioWorklet inside the user gesture before minting the 30s admission token. */
  async startCall(options: StartPromachosVoiceCallOptions): Promise<boolean> {
    if (this.snapshot.phase !== "idle" && this.snapshot.phase !== "ended") {
      return false;
    }

    const m = options.resolve ?? mSource;
    this.messages = m;
    const seq = ++this.sessionSeq;
    const abortController = new AbortController();
    this.startupAbort = abortController;
    this.readyReceived = false;
    this.pendingSettings = null;
    this.inFlightSettings = [];
    this.activeServerVoice = null;
    this.activeServerLanguage = null;
    this.attachPageListeners();

    const effectiveVoice =
      this.nextCallOverrides.voice ?? options.voice ?? DEFAULT_PROMACHOS_VOICE_NAME;
    const effectiveSpeed = clampPromachosVoiceSpeed(
      this.nextCallOverrides.speed ?? options.speed ?? DEFAULT_PROMACHOS_VOICE_SPEED,
    );
    const effectiveLanguage =
      this.nextCallOverrides.language ?? options.language ?? DEFAULT_PROMACHOS_VOICE_LANGUAGE;
    const initialModel = options.model ?? DEFAULT_PROMACHOS_VOICE_MODEL;

    this.setLevels(ZERO_LEVELS);
    this.emit({
      sessionSeq: seq,
      phase: "starting",
      callId: null,
      environmentId: options.environmentId,
      threadId: options.threadId ?? null,
      threadTitle: options.threadTitle ?? null,
      model: initialModel,
      voice: effectiveVoice,
      speed: effectiveSpeed,
      language: effectiveLanguage,
      startedAt: null,
      muted: false,
      expanded: false,
      micLevel: 0,
      assistantLevel: 0,
      notice: null,
      error: null,
    });

    let localAudio: PromachosDuplexAudioSession | null = null;
    try {
      // 1. Acquire dedicated output-capable AudioContext + mic + AudioWorklet FIRST.
      const audioSession = await this.deps.startAudio({
        resolve: m,
        speed: effectiveSpeed,
        deviceId: options.deviceId,
        signal: abortController.signal,
        callbacks: {
          onCapturePcm16: (pcm16) => {
            if (seq !== this.sessionSeq) return;
            if (this.snapshot.muted) return;
            if (this.socket && this.socket.readyState === WS_OPEN) {
              this.socket.send(pcm16);
            }
          },
          onLevels: ({ mic, assistant }) => {
            if (seq !== this.sessionSeq) return;
            if (
              Math.abs(mic - this.levels.micLevel) > 0.015 ||
              Math.abs(assistant - this.levels.assistantLevel) > 0.015
            ) {
              this.setLevels({ micLevel: mic, assistantLevel: assistant });
            }
          },
          onError: (message) => {
            if (seq !== this.sessionSeq) return;
            this.handleFatalFailure({ message });
          },
        },
      });
      localAudio = audioSession;

      if (seq !== this.sessionSeq || abortController.signal.aborted) {
        audioSession.dispose();
        return false;
      }
      this.audio = audioSession;
      if (this.snapshot.muted) {
        audioSession.setMuted(true);
      }

      // 2. Only AFTER mic & audio worklet are ready, mint the admission token via RPC.
      const rpcVoice = this.snapshot.voice;
      const rpcSpeed = this.snapshot.speed;
      const rpcLanguage = this.snapshot.language;
      const rpcInput: PromachosStartVoiceCallInput = {
        ...(options.threadId !== undefined ? { threadId: options.threadId } : {}),
        ...(options.materializeDraft !== undefined
          ? { materializeDraft: options.materializeDraft }
          : {}),
        ...(options.model !== undefined ? { model: options.model } : {}),
        voice: rpcVoice,
        speed: rpcSpeed,
        language: rpcLanguage,
      };

      const started = await this.deps.startRpc(options.environmentId, rpcInput);
      if (seq !== this.sessionSeq) {
        audioSession.dispose();
        return false;
      }
      if (abortController.signal.aborted) {
        this.teardownResources();
        return false;
      }

      if (
        options.materializeDraft !== undefined &&
        (options.shouldNavigateToMaterializedThread?.() ?? true)
      ) {
        options.onMaterializedThread?.(started.threadId);
      }

      const pending = this.readPendingSettings();
      const resolvedVoice = pending?.voice ?? started.voice;
      const resolvedSpeed = pending?.speed ?? started.speed;
      const resolvedLanguage = pending?.language ?? started.language;

      audioSession.setSpeed(resolvedSpeed);

      const wsUrl = this.deps.resolveWsUrl(options.environmentId, started);
      const sock = this.deps.createSocket(wsUrl);
      sock.binaryType = "arraybuffer";
      this.socket = sock;

      this.emit({
        phase: "connecting",
        callId: started.callId,
        threadId: started.threadId,
        model: started.model,
        voice: resolvedVoice,
        speed: resolvedSpeed,
        language: resolvedLanguage,
        startedAt: new Date().toISOString(),
      });

      sock.onopen = () => {
        if (seq !== this.sessionSeq) return;
        if (this.snapshot.muted) {
          this.sendClientFrame({ type: "mute", muted: true });
        }
        this.flushPendingSettings();
      };

      sock.onmessage = (event) => {
        if (seq !== this.sessionSeq) return;
        this.handleSocketMessage(event.data);
      };

      sock.onerror = () => {
        if (seq !== this.sessionSeq) return;
        // Let onclose handle teardown and visible error reporting.
      };

      sock.onclose = (event) => {
        if (seq !== this.sessionSeq) return;
        const wasNormal =
          this.snapshot.phase === "ending" ||
          this.snapshot.phase === "ended" ||
          this.snapshot.phase === "idle" ||
          event.code === 1000;
        this.teardownResources();
        if (wasNormal) {
          this.resetToIdle(null);
        } else {
          this.resetToIdle({
            code: event.code ? `ws_${event.code}` : "ws_closed",
            message: event.reason || m(msg("Voice call disconnected.")),
          });
        }
      };

      return true;
    } catch (error) {
      if (seq !== this.sessionSeq) {
        localAudio?.dispose();
        return false;
      }
      this.teardownResources();
      this.resetToIdle(extractCallError(error, m, options.environmentId));
      return false;
    }
  }

  private handleSocketMessage(data: unknown): void {
    if (data instanceof ArrayBuffer) {
      this.audio?.pushPlaybackPcm24k(data);
      return;
    }
    if (typeof Blob !== "undefined" && data instanceof Blob) {
      const seq = this.sessionSeq;
      void data.arrayBuffer().then((buf) => {
        if (seq === this.sessionSeq) {
          this.audio?.pushPlaybackPcm24k(buf);
        }
      });
      return;
    }
    if (typeof data !== "string") return;

    let parsed: unknown;
    try {
      parsed = JSON.parse(data);
    } catch {
      return;
    }
    const decoded = decodeServerFrame(parsed);
    if (decoded._tag === "None") return;
    const frame = decoded.value;

    switch (frame.type) {
      case "ready":
        this.readyReceived = true;
        this.activeServerVoice = frame.voice;
        this.activeServerLanguage = frame.language;
        // Consume deferred redial overrides only once the call actually reaches ready.
        this.nextCallOverrides = {};
        this.audio?.setSpeed(this.pendingSettings?.speed ?? frame.speed);
        this.emit({
          callId: frame.callId,
          threadId: frame.threadId,
          model: frame.model,
          voice: this.pendingSettings?.voice ?? frame.voice,
          speed: this.pendingSettings?.speed ?? frame.speed,
          language: this.pendingSettings?.language ?? frame.language,
          startedAt: frame.startedAt,
        });
        this.flushPendingSettings();
        break;
      case "state":
        if (frame.state === "listening") {
          this.audio?.drainPlayback();
        }
        this.emit({
          phase: frame.state,
          ...(frame.detail !== undefined
            ? {
                notice: {
                  kind: frame.state === "reconnecting" ? "warning" : "info",
                  message: frame.detail,
                },
              }
            : {}),
        });
        break;
      case "playback_flush":
        // Immediately drop queued playback audio (zero trailing bleed) without stopping agent runs.
        this.audio?.flushPlayback();
        this.setLevels({ micLevel: this.levels.micLevel, assistantLevel: 0 });
        break;
      case "settings_applied": {
        this.activeServerVoice = frame.voice;
        this.activeServerLanguage = frame.language;
        const req = this.inFlightSettings.shift();
        const latestQueuedVoice = findLastDefined(this.inFlightSettings, (e) => e.voice);
        const latestQueuedLanguage = findLastDefined(this.inFlightSettings, (e) => e.language);
        const latestQueuedSpeed = findLastDefined(this.inFlightSettings, (e) => e.speed);
        if (latestQueuedSpeed === undefined) {
          this.audio?.setSpeed(frame.speed);
        }
        if (req) {
          if (req.voice !== undefined) {
            if (!frame.appliedImmediately) {
              const desiredVoice = latestQueuedVoice ?? req.voice;
              if (desiredVoice !== frame.voice) {
                this.nextCallOverrides.voice = desiredVoice;
              } else {
                delete this.nextCallOverrides.voice;
              }
            } else if (latestQueuedVoice === undefined) {
              delete this.nextCallOverrides.voice;
            }
          }
          if (req.language !== undefined) {
            if (!frame.appliedImmediately) {
              const desiredLanguage = latestQueuedLanguage ?? req.language;
              if (desiredLanguage !== frame.language) {
                this.nextCallOverrides.language = desiredLanguage;
              } else {
                delete this.nextCallOverrides.language;
              }
            } else if (latestQueuedLanguage === undefined) {
              delete this.nextCallOverrides.language;
            }
          }
        }
        const hasDeferredOverride =
          this.nextCallOverrides.voice !== undefined ||
          this.nextCallOverrides.language !== undefined;
        this.emit({
          voice: latestQueuedVoice ?? this.nextCallOverrides.voice ?? frame.voice,
          speed: latestQueuedSpeed ?? frame.speed,
          language: latestQueuedLanguage ?? this.nextCallOverrides.language ?? frame.language,
          notice:
            !frame.appliedImmediately && hasDeferredOverride
              ? {
                  kind: "info",
                  message:
                    frame.note ??
                    this.messages(msg("Voice or language change will apply on the next call.")),
                }
              : frame.note
                ? { kind: "info", message: frame.note }
                : null,
        });
        break;
      }
      case "tool_event":
        if (frame.summary) {
          this.emit({
            notice: {
              kind: frame.status === "refused" ? "warning" : "info",
              message: frame.summary,
            },
          });
        }
        break;
      case "error":
        if (frame.fatal) {
          this.handleFatalFailure({ code: frame.code, message: frame.message });
        } else {
          this.emit({
            notice: {
              kind: "warning",
              message: frame.message,
            },
          });
        }
        break;
      case "ended":
        this.sessionSeq += 1;
        this.teardownResources();
        this.resetToIdle(null);
        break;
      case "transcript":
      case "pong":
        break;
    }
  }

  private handleFatalFailure(error: PromachosVoiceCallErrorState): void {
    this.sessionSeq += 1;
    this.teardownResources();
    this.resetToIdle(error);
  }

  private resetToIdle(error: PromachosVoiceCallErrorState | null): void {
    this.setLevels(ZERO_LEVELS);
    this.snapshot = {
      ...IDLE_SNAPSHOT,
      sessionSeq: this.sessionSeq,
      error,
    };
    for (const listener of this.listeners) {
      listener();
    }
  }

  toggleMute(): void {
    if (this.snapshot.phase === "idle" || this.snapshot.phase === "ended") return;
    const nextMuted = !this.snapshot.muted;
    this.audio?.setMuted(nextMuted);
    this.sendClientFrame({ type: "mute", muted: nextMuted });
    if (nextMuted) {
      this.setLevels({ micLevel: 0, assistantLevel: this.levels.assistantLevel });
    }
    this.emit({ muted: nextMuted, ...(nextMuted ? { micLevel: 0 } : {}) });
  }

  updateSettings(patch: {
    readonly voice?: string | undefined;
    readonly speed?: number | undefined;
    readonly language?: string | undefined;
  }): void {
    if (this.snapshot.phase === "idle" || this.snapshot.phase === "ended") return;
    const nextSpeed = patch.speed !== undefined ? clampPromachosVoiceSpeed(patch.speed) : undefined;
    if (nextSpeed !== undefined) {
      // Apply speed change immediately on the local WSOLA worklet for instant responsiveness.
      this.audio?.setSpeed(nextSpeed);
    }

    const normalizedPatch: PendingSettingsPatch = {
      ...(patch.voice !== undefined ? { voice: patch.voice } : {}),
      ...(nextSpeed !== undefined ? { speed: nextSpeed } : {}),
      ...(patch.language !== undefined ? { language: patch.language } : {}),
    };

    if (!this.readyReceived || !this.socket || this.socket.readyState !== WS_OPEN) {
      // Queue changes made during starting/connecting so they send as soon as `ready` arrives.
      this.pendingSettings = {
        ...this.pendingSettings,
        ...normalizedPatch,
      };
    } else if (
      this.sendClientFrame({
        type: "update_settings",
        ...normalizedPatch,
      })
    ) {
      this.inFlightSettings.push(normalizedPatch);
    }

    let cancelledDeferred = false;
    if (
      patch.voice !== undefined &&
      this.activeServerVoice !== null &&
      patch.voice === this.activeServerVoice &&
      this.nextCallOverrides.voice !== undefined
    ) {
      delete this.nextCallOverrides.voice;
      cancelledDeferred = true;
    }
    if (
      patch.language !== undefined &&
      this.activeServerLanguage !== null &&
      patch.language === this.activeServerLanguage &&
      this.nextCallOverrides.language !== undefined
    ) {
      delete this.nextCallOverrides.language;
      cancelledDeferred = true;
    }
    const shouldClearDeferredNotice =
      cancelledDeferred &&
      this.nextCallOverrides.voice === undefined &&
      this.nextCallOverrides.language === undefined;

    this.emit({
      ...(patch.voice !== undefined ? { voice: patch.voice } : {}),
      ...(nextSpeed !== undefined ? { speed: nextSpeed } : {}),
      ...(patch.language !== undefined ? { language: patch.language } : {}),
      ...(shouldClearDeferredNotice ? { notice: null } : {}),
    });
  }

  setExpanded(expanded: boolean): void {
    if (this.snapshot.expanded === expanded) return;
    this.emit({ expanded });
  }

  hangup(): void {
    if (this.snapshot.phase === "idle") return;
    this.emit({ phase: "ending" });
    this.sendClientFrame({ type: "hangup" });
    this.sessionSeq += 1;
    this.teardownResources();
    this.resetToIdle(null);
  }

  dismissError(): void {
    if (this.snapshot.error === null) return;
    this.emit({ error: null });
  }

  dispose(): void {
    this.sessionSeq += 1;
    this.teardownResources();
    this.resetToIdle(null);
  }
}

export const promachosVoiceController = new PromachosVoiceController();

export function usePromachosVoiceCall(): PromachosVoiceCallSnapshot {
  return useSyncExternalStore(
    promachosVoiceController.subscribe,
    promachosVoiceController.getSnapshot,
    promachosVoiceController.getSnapshot,
  );
}
