import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_PROMACHOS_VOICE_LANGUAGE,
  DEFAULT_PROMACHOS_VOICE_MODEL,
  DEFAULT_PROMACHOS_VOICE_NAME,
  DEFAULT_PROMACHOS_VOICE_SPEED,
  clampPromachosVoiceSpeed,
  type PromachosStartVoiceCallInput,
  type PromachosStartVoiceCallResult,
  type PromachosVoiceCallId,
  type PromachosVoiceClientFrame,
  type PromachosVoiceConnectionState,
  type PromachosVoiceServerFrame,
} from "@t3tools/contracts/promachosVoice";

import { type M, getMessages, mSource, msg } from "gt-react-native";

import type { T3VoiceLiveNativeModule } from "../../../../modules/t3-voice-live/src";
import { base64ToUint8Array, uint8ArrayToBase64 } from "./pcmBase64";

export type PromachosVoiceCallPhase =
  | "idle"
  | "connecting"
  | "listening"
  | "speaking"
  | "reconnecting";

export type PromachosVoiceViewMode = "island" | "fullscreen";

export interface PromachosVoiceErrorBanner {
  readonly code: string;
  readonly message: string;
}

export interface PromachosVoiceDeferredOverrides {
  readonly voice?: string;
  readonly language?: string;
}

export interface PromachosVoiceCallSnapshot {
  readonly sessionSeq: number;
  readonly phase: PromachosVoiceCallPhase;
  readonly viewMode: PromachosVoiceViewMode;
  readonly environmentId: EnvironmentId | null;
  readonly threadId: ThreadId | null;
  readonly callId: PromachosVoiceCallId | null;
  readonly model: string;
  readonly voice: string;
  readonly speed: number;
  readonly language: string;
  readonly activeServerVoice: string | null;
  readonly activeServerLanguage: string | null;
  readonly nextCallOverrides: PromachosVoiceDeferredOverrides;
  readonly deferredSettingsNotice: string | null;
  readonly muted: boolean;
  readonly aecEnabled: boolean | null;
  readonly inputLevel: number;
  readonly outputLevel: number;
  readonly startedAtMs: number | null;
  readonly errorBanner: PromachosVoiceErrorBanner | null;
}

export interface PromachosVoiceAudioSessionHandle {
  acquire(): boolean;
  activate(): Promise<boolean>;
  release(): Promise<void>;
}

export interface PromachosVoiceSocketLike {
  readonly readyState: number;
  binaryType: string;
  onopen: ((event: unknown) => void) | null;
  onmessage: ((event: { readonly data: unknown }) => void) | null;
  onerror: ((event: unknown) => void) | null;
  onclose: ((event: { readonly code?: number; readonly reason?: string }) => void) | null;
  send(data: string | ArrayBuffer | Uint8Array): void;
  close(code?: number, reason?: string): void;
}

export interface PromachosVoiceStartRequest {
  readonly environmentId: EnvironmentId;
  readonly threadId?: ThreadId | undefined;
  readonly materializeDraft?: PromachosStartVoiceCallInput["materializeDraft"];
  readonly originatingDraftKey?: string | undefined;
  readonly defaults?: {
    readonly model?: string;
    readonly voice?: string;
    readonly speed?: number;
    readonly language?: string;
  };
  readonly onMaterializedThread?: (threadId: ThreadId, originatingDraftKey: string) => void;
}

export interface PromachosVoiceControllerDeps {
  readonly requestMicrophonePermission: () => Promise<boolean>;
  readonly acquireNativeDuplexSession: () => PromachosVoiceAudioSessionHandle;
  readonly getNativeModule: () => T3VoiceLiveNativeModule | null;
  readonly startVoiceCallRpc: (
    environmentId: EnvironmentId,
    input: PromachosStartVoiceCallInput,
  ) => Promise<PromachosStartVoiceCallResult>;
  readonly resolveWsBaseUrl: (environmentId: EnvironmentId) => string | null;
  /** The environments whose lost connection must come back while the phone is locked. */
  readonly declareBackgroundUse: (environmentIds: ReadonlyArray<EnvironmentId>) => void;
  readonly createWebSocket?: (url: string) => PromachosVoiceSocketLike;
  readonly now?: () => number;
  readonly hangupGraceMs?: number;
}

interface InFlightSettingEntry {
  readonly voice?: string;
  readonly speed?: number;
  readonly language?: string;
  readonly speedRevision?: number;
}

const WS_OPEN = 1;
const DEFAULT_HANGUP_GRACE_MS = 1_500;
const DEFAULT_DEFERRED_NOTICE = msg("Applies on next call");

function createInitialSnapshot(): PromachosVoiceCallSnapshot {
  return {
    sessionSeq: 0,
    phase: "idle",
    viewMode: "island",
    environmentId: null,
    threadId: null,
    callId: null,
    model: DEFAULT_PROMACHOS_VOICE_MODEL,
    voice: DEFAULT_PROMACHOS_VOICE_NAME,
    speed: DEFAULT_PROMACHOS_VOICE_SPEED,
    language: DEFAULT_PROMACHOS_VOICE_LANGUAGE,
    activeServerVoice: null,
    activeServerLanguage: null,
    nextCallOverrides: {},
    deferredSettingsNotice: null,
    muted: false,
    aecEnabled: null,
    inputLevel: 0,
    outputLevel: 0,
    startedAtMs: null,
    errorBanner: null,
  };
}

const callEnvironment = (call: PromachosVoiceCallSnapshot) =>
  call.phase === "idle" ? null : call.environmentId;

function buildVoiceWsUrl(wsBaseUrl: string, started: PromachosStartVoiceCallResult): string {
  const base = wsBaseUrl.replace(/\/+$/u, "");
  const path = started.wsPath.startsWith("/") ? started.wsPath : `/${started.wsPath}`;
  const query = `token=${encodeURIComponent(started.token)}&callId=${encodeURIComponent(
    started.callId,
  )}&threadId=${encodeURIComponent(started.threadId)}`;
  return `${base}${path}?${query}`;
}

function errorMessageOf(error: unknown, fallback: string): { code: string; message: string } {
  if (error !== null && typeof error === "object") {
    const record = error as Record<string, unknown>;
    const code = typeof record.code === "string" ? record.code : "call_error";
    const detail =
      typeof record.detail === "string"
        ? record.detail
        : typeof record.message === "string"
          ? record.message
          : fallback;
    return { code, message: detail || fallback };
  }
  if (typeof error === "string" && error.trim().length > 0) {
    return { code: "call_error", message: error };
  }
  return { code: "call_error", message: fallback };
}

function toUint8Array(data: unknown): Uint8Array | null {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  return null;
}

export interface PromachosVoiceMeterLevels {
  readonly inputLevel: number;
  readonly outputLevel: number;
}

const ZERO_LEVELS: PromachosVoiceMeterLevels = { inputLevel: 0, outputLevel: 0 };

export class PromachosVoiceCallController {
  private readonly deps: PromachosVoiceControllerDeps;
  private readonly listeners = new Set<() => void>();
  private readonly levelListeners = new Set<() => void>();
  private snapshot: PromachosVoiceCallSnapshot = createInitialSnapshot();
  private levels: PromachosVoiceMeterLevels = ZERO_LEVELS;

  private sessionSeq = 0;
  private socket: PromachosVoiceSocketLike | null = null;
  private duplexLease: PromachosVoiceAudioSessionHandle | null = null;
  private duplexLeaseRefCount = 0;
  private activeCallHasLease = false;
  private nativeSubs: Array<{ remove(): void }> = [];
  private activeNativeOwnerSeq: number | null = null;
  private pendingNativeStartSeq: number | null = null;
  private nativeLifecycleTail: Promise<void> = Promise.resolve();

  private inFlightSettings: InFlightSettingEntry[] = [];
  private speedRevision = 0;
  private localSpeedSet = false;
  /** The active call's messages, in the language on screen when it started. */
  private messages: M = mSource;

  constructor(deps: PromachosVoiceControllerDeps) {
    this.deps = deps;
  }

  readonly subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  readonly getSnapshot = (): PromachosVoiceCallSnapshot => this.snapshot;

  readonly subscribeLevels = (listener: () => void): (() => void) => {
    this.levelListeners.add(listener);
    return () => {
      this.levelListeners.delete(listener);
    };
  };

  readonly getLevels = (): PromachosVoiceMeterLevels => this.levels;

  private setLevels(next: PromachosVoiceMeterLevels): void {
    if (
      this.levels.inputLevel === next.inputLevel &&
      this.levels.outputLevel === next.outputLevel
    ) {
      return;
    }
    this.levels = next;
    for (const listener of this.levelListeners) {
      listener();
    }
  }

  private emit(): void {
    for (const listener of this.listeners) {
      listener();
    }
  }

  private setSnapshot(patch: Partial<PromachosVoiceCallSnapshot>): void {
    const previous = callEnvironment(this.snapshot);
    this.snapshot = { ...this.snapshot, ...patch };
    const current = callEnvironment(this.snapshot);
    if (current !== previous) this.deps.declareBackgroundUse(current === null ? [] : [current]);
    this.emit();
  }

  setViewMode(mode: PromachosVoiceViewMode): void {
    if (this.snapshot.viewMode === mode) return;
    this.setSnapshot({ viewMode: mode });
  }

  dismissErrorBanner(): void {
    if (this.snapshot.errorBanner === null) return;
    this.setSnapshot({ errorBanner: null });
  }

  private async acquireDuplexLease(): Promise<
    { readonly ok: true } | { readonly ok: false; readonly code: string; readonly message: string }
  > {
    if (this.duplexLease !== null) {
      this.duplexLeaseRefCount += 1;
      return { ok: true };
    }
    const handle = this.deps.acquireNativeDuplexSession();
    if (!handle.acquire()) {
      return {
        ok: false,
        code: "audio_session_busy",
        message: this.messages(msg("Could not claim audio session for voice call.")),
      };
    }
    const activated = await handle.activate();
    if (!activated) {
      await handle.release().catch(() => {});
      return {
        ok: false,
        code: "audio_session_failed",
        message: this.messages(msg("Could not activate audio session for voice call.")),
      };
    }
    if (this.duplexLease === null) {
      this.duplexLease = handle;
    } else {
      await handle.release().catch(() => {});
    }
    this.duplexLeaseRefCount += 1;
    return { ok: true };
  }

  private async releaseDuplexLease(): Promise<void> {
    if (this.duplexLeaseRefCount <= 0) return;
    this.duplexLeaseRefCount -= 1;
    if (this.duplexLeaseRefCount === 0 && this.duplexLease !== null) {
      const lease = this.duplexLease;
      this.duplexLease = null;
      await lease.release().catch(() => {});
    }
  }

  private enqueueNativeLifecycle<T>(operation: () => Promise<T>): Promise<T> {
    const run = this.nativeLifecycleTail.then(operation, operation);
    this.nativeLifecycleTail = run.then(
      () => {},
      () => {},
    );
    return run;
  }

  async startCall(request: PromachosVoiceStartRequest): Promise<void> {
    // Not awaited: an extra tick here would reorder call hand-over; English until it resolves.
    const messages = getMessages();
    // End any previous active call cleanly first so sequence increments cleanly.
    if (this.snapshot.phase !== "idle") {
      await this.teardownSession({ preserveErrorBanner: false, preserveNextCallOverrides: true });
    }

    const seq = ++this.sessionSeq;
    this.messages = mSource;
    void messages.then(
      (resolved) => {
        if (seq === this.sessionSeq) this.messages = resolved;
      },
      () => undefined,
    );
    const startSpeedRevision = this.speedRevision;
    this.localSpeedSet = false;
    this.inFlightSettings = [];

    const initialModel = request.defaults?.model ?? this.snapshot.model;
    const initialVoice =
      this.snapshot.nextCallOverrides.voice ?? request.defaults?.voice ?? this.snapshot.voice;
    const initialLanguage =
      this.snapshot.nextCallOverrides.language ??
      request.defaults?.language ??
      this.snapshot.language;
    const initialSpeed = clampPromachosVoiceSpeed(request.defaults?.speed ?? this.snapshot.speed);

    this.setLevels(ZERO_LEVELS);
    this.setSnapshot({
      sessionSeq: seq,
      phase: "connecting",
      viewMode: "island",
      environmentId: request.environmentId,
      threadId: request.threadId ?? null,
      callId: null,
      model: initialModel,
      voice: initialVoice,
      speed: initialSpeed,
      language: initialLanguage,
      activeServerVoice: null,
      activeServerLanguage: null,
      muted: false,
      aecEnabled: null,
      inputLevel: 0,
      outputLevel: 0,
      startedAtMs: null,
      errorBanner: null,
    });

    // 1. Acquire microphone permission BEFORE startVoiceCall RPC so prompts never burn the 30s WS token.
    let granted = false;
    try {
      granted = await this.deps.requestMicrophonePermission();
    } catch (error) {
      if (seq !== this.sessionSeq) return;
      const err = errorMessageOf(
        error,
        this.messages(msg("Microphone permission request failed.")),
      );
      this.setSnapshot({
        phase: "idle",
        errorBanner: { code: "mic_permission", message: err.message },
      });
      return;
    }
    if (seq !== this.sessionSeq) return;
    if (!granted) {
      this.setSnapshot({
        phase: "idle",
        errorBanner: {
          code: "mic_permission_denied",
          message: this.messages(
            msg("Microphone permission is required for Promachos voice calls."),
          ),
        },
      });
      return;
    }

    // 2. Acquire controller-owned nativeDuplex lease BEFORE startVoiceCall RPC.
    // Activating the lease also awaits any preempted dictation recorder's async release.
    const leaseResult = await this.acquireDuplexLease();
    if (!leaseResult.ok) {
      if (seq !== this.sessionSeq) return;
      this.setSnapshot({
        phase: "idle",
        errorBanner: { code: leaseResult.code, message: leaseResult.message },
      });
      return;
    }
    if (seq !== this.sessionSeq) {
      await this.releaseDuplexLease();
      return;
    }
    this.activeCallHasLease = true;

    const wsBaseUrl = this.deps.resolveWsBaseUrl(request.environmentId);
    if (!wsBaseUrl) {
      this.activeCallHasLease = false;
      await this.releaseDuplexLease();
      this.setSnapshot({
        phase: "idle",
        errorBanner: {
          code: "disconnected",
          message: this.messages(msg("Environment is not connected.")),
        },
      });
      return;
    }

    const nativeModule = this.deps.getNativeModule();
    if (!nativeModule) {
      this.activeCallHasLease = false;
      await this.releaseDuplexLease();
      this.setSnapshot({
        phase: "idle",
        errorBanner: {
          code: "native_audio_unavailable",
          message: this.messages(msg("Native duplex voice module is not available in this build.")),
        },
      });
      return;
    }

    // 3. Call promachos.startVoiceCall RPC with any pending nextCallOverrides.
    const rpcInput: PromachosStartVoiceCallInput = {
      ...(request.threadId !== undefined ? { threadId: request.threadId } : {}),
      ...(request.materializeDraft !== undefined
        ? { materializeDraft: request.materializeDraft }
        : {}),
      model: initialModel,
      voice: initialVoice,
      speed: this.snapshot.speed,
      language: initialLanguage,
    };

    let started: PromachosStartVoiceCallResult;
    try {
      started = await this.deps.startVoiceCallRpc(request.environmentId, rpcInput);
    } catch (error) {
      if (seq !== this.sessionSeq) {
        return;
      }
      const err = errorMessageOf(error, this.messages(msg("Could not start voice call.")));
      await this.teardownSession({
        preserveErrorBanner: false,
        preserveNextCallOverrides: true,
        errorBanner: err,
      });
      return;
    }

    if (seq !== this.sessionSeq) {
      return;
    }

    // If a draft was materialized into a real thread, notify caller safely.
    if (request.originatingDraftKey !== undefined) {
      request.onMaterializedThread?.(started.threadId, request.originatingDraftKey);
    }

    // Never let a late startVoiceCall RPC response revert a newer local speed selection.
    const speedChangedLocally = this.localSpeedSet || this.speedRevision !== startSpeedRevision;
    const effectiveSpeed = speedChangedLocally
      ? this.snapshot.speed
      : clampPromachosVoiceSpeed(started.speed);

    this.setSnapshot({
      callId: started.callId,
      threadId: started.threadId,
      model: started.model,
      voice: this.snapshot.nextCallOverrides.voice ?? started.voice,
      language: this.snapshot.nextCallOverrides.language ?? started.language,
      speed: effectiveSpeed,
    });

    // 4. Serialize native listener attachment + start() after any prior call's native cleanup,
    // holding a native-lifecycle lease ref so failed redials never release duplex ownership early.
    this.pendingNativeStartSeq = seq;
    this.duplexLeaseRefCount += 1;
    let nativeStartResult: { aecEnabled: boolean } | null = null;
    try {
      nativeStartResult = await this.enqueueNativeLifecycle(async () => {
        try {
          if (seq !== this.sessionSeq) return null;
          this.attachNativeListeners(nativeModule, seq);
          const res = await nativeModule.start({
            inputSampleRate: started.inputSampleRate,
            outputSampleRate: started.outputSampleRate,
            playbackRate: effectiveSpeed,
            muted: this.snapshot.muted,
          });
          if (seq !== this.sessionSeq) {
            this.detachNativeListeners();
            // Stale start resolved after hangup/replacement: stop ONLY if no newer call owns the native engine.
            if (this.activeNativeOwnerSeq === null) {
              await nativeModule.stop().catch(() => {});
            }
            return null;
          }
          this.activeNativeOwnerSeq = seq;
          return res;
        } finally {
          if (this.pendingNativeStartSeq === seq) {
            this.pendingNativeStartSeq = null;
          }
          await this.releaseDuplexLease();
        }
      });
    } catch (error) {
      if (seq !== this.sessionSeq) {
        return;
      }
      const err = errorMessageOf(error, this.messages(msg("Could not start native audio engine.")));
      await this.teardownSession({
        preserveErrorBanner: false,
        preserveNextCallOverrides: true,
        errorBanner: { code: "native_audio_start_failed", message: err.message },
      });
      return;
    }

    if (seq !== this.sessionSeq || nativeStartResult === null) {
      return;
    }

    this.setSnapshot({ aecEnabled: nativeStartResult.aecEnabled });

    // 5. Connect WebSocket to /ws/promachos-voice.
    const wsUrl = buildVoiceWsUrl(wsBaseUrl, started);
    const createWs =
      this.deps.createWebSocket ??
      ((url: string) => new WebSocket(url) as unknown as PromachosVoiceSocketLike);

    let ws: PromachosVoiceSocketLike;
    try {
      ws = createWs(wsUrl);
      ws.binaryType = "arraybuffer";
    } catch (error) {
      const err = errorMessageOf(error, this.messages(msg("Could not open voice WebSocket.")));
      await this.teardownSession({
        preserveErrorBanner: false,
        preserveNextCallOverrides: true,
        errorBanner: { code: "ws_connect_failed", message: err.message },
      });
      return;
    }

    this.socket = ws;

    ws.onopen = () => {
      if (seq !== this.sessionSeq) return;
      if (this.snapshot.muted) {
        this.sendControlFrame({ type: "mute", muted: true });
      }
      // If user already changed speed before socket opened, sync it to server now.
      if (this.localSpeedSet || this.speedRevision !== startSpeedRevision) {
        this.enqueueSettingsFrame({
          speed: this.snapshot.speed,
          speedRevision: this.speedRevision,
        });
      }
    };

    ws.onmessage = (event) => {
      if (seq !== this.sessionSeq) return;
      if (typeof event.data === "string") {
        this.handleServerJsonFrame(event.data, nativeModule);
        return;
      }
      const binary = toUint8Array(event.data);
      if (binary && binary.byteLength >= 2) {
        nativeModule.enqueuePlayback(uint8ArrayToBase64(binary));
      }
    };

    ws.onerror = () => {
      if (seq !== this.sessionSeq) return;
      this.setSnapshot({
        errorBanner: this.snapshot.errorBanner ?? {
          code: "ws_error",
          message: this.messages(msg("Voice connection encountered an error.")),
        },
      });
    };

    ws.onclose = (event) => {
      if (seq !== this.sessionSeq) return;
      const unexpectedClose = this.snapshot.phase !== "idle" && event.code !== 1000;
      void this.teardownSession({
        preserveErrorBanner: true,
        preserveNextCallOverrides: true,
        ...(unexpectedClose && this.snapshot.errorBanner === null
          ? {
              errorBanner: {
                code: "ws_closed",
                message: event.reason || this.messages(msg("Voice call disconnected.")),
              },
            }
          : {}),
      });
    };
  }

  async endCall(): Promise<void> {
    if (this.snapshot.phase === "idle" && this.socket === null && !this.activeCallHasLease) {
      return;
    }
    const preserveTranscriptWarning =
      this.snapshot.errorBanner?.code === "transcript_persistence_failed";
    this.sendControlFrame({ type: "hangup" });
    await this.teardownSession({
      preserveErrorBanner: preserveTranscriptWarning,
      preserveNextCallOverrides: true,
      allowHangupGraceClose: true,
    });
  }

  toggleMute(): void {
    const nextMuted = !this.snapshot.muted;
    if (nextMuted) {
      this.setLevels({ inputLevel: 0, outputLevel: this.levels.outputLevel });
    }
    this.setSnapshot({
      muted: nextMuted,
      ...(nextMuted ? { inputLevel: 0 } : {}),
    });
    this.deps.getNativeModule()?.setMuted(nextMuted);
    this.sendControlFrame({ type: "mute", muted: nextMuted });
  }

  updateSettings(patch: {
    readonly voice?: string;
    readonly speed?: number;
    readonly language?: string;
  }): void {
    const nextPatch: {
      -readonly [K in keyof PromachosVoiceCallSnapshot]?: PromachosVoiceCallSnapshot[K];
    } = {};
    let nextOverrides: PromachosVoiceDeferredOverrides = { ...this.snapshot.nextCallOverrides };
    let overridesChanged = false;
    let sendVoice: string | undefined;
    let sendLanguage: string | undefined;
    let sendSpeed: number | undefined;
    let entrySpeedRevision: number | undefined;

    if (patch.speed !== undefined) {
      const clamped = clampPromachosVoiceSpeed(patch.speed);
      this.speedRevision += 1;
      this.localSpeedSet = true;
      entrySpeedRevision = this.speedRevision;
      nextPatch.speed = clamped;
      sendSpeed = clamped;
      this.deps.getNativeModule()?.setPlaybackRate(clamped);
    }

    if (patch.voice !== undefined) {
      nextPatch.voice = patch.voice;
      if (
        this.snapshot.activeServerVoice !== null &&
        patch.voice === this.snapshot.activeServerVoice
      ) {
        // Reselecting the active server voice cancels any deferred voice override.
        if (nextOverrides.voice !== undefined) {
          const { voice: _removed, ...rest } = nextOverrides;
          nextOverrides = rest;
          overridesChanged = true;
        }
        if (this.inFlightSettings.some((item) => item.voice !== undefined)) {
          sendVoice = patch.voice;
        }
      } else {
        sendVoice = patch.voice;
        if (this.snapshot.phase === "idle") {
          nextOverrides = { ...nextOverrides, voice: patch.voice };
          overridesChanged = true;
        }
      }
    }

    if (patch.language !== undefined) {
      nextPatch.language = patch.language;
      if (
        this.snapshot.activeServerLanguage !== null &&
        patch.language === this.snapshot.activeServerLanguage
      ) {
        // Reselecting the active server language cancels any deferred language override.
        if (nextOverrides.language !== undefined) {
          const { language: _removed, ...rest } = nextOverrides;
          nextOverrides = rest;
          overridesChanged = true;
        }
        if (this.inFlightSettings.some((item) => item.language !== undefined)) {
          sendLanguage = patch.language;
        }
      } else {
        sendLanguage = patch.language;
        if (this.snapshot.phase === "idle") {
          nextOverrides = { ...nextOverrides, language: patch.language };
          overridesChanged = true;
        }
      }
    }

    if (overridesChanged) {
      nextPatch.nextCallOverrides = nextOverrides;
      if (nextOverrides.voice === undefined && nextOverrides.language === undefined) {
        nextPatch.deferredSettingsNotice = null;
      }
    }

    this.setSnapshot(nextPatch);

    if (
      this.snapshot.phase !== "idle" &&
      (sendVoice !== undefined || sendLanguage !== undefined || sendSpeed !== undefined)
    ) {
      this.enqueueSettingsFrame({
        ...(sendVoice !== undefined ? { voice: sendVoice } : {}),
        ...(sendSpeed !== undefined ? { speed: sendSpeed, speedRevision: entrySpeedRevision } : {}),
        ...(sendLanguage !== undefined ? { language: sendLanguage } : {}),
      });
    }
  }

  private enqueueSettingsFrame(entry: InFlightSettingEntry): void {
    const frame: PromachosVoiceClientFrame = {
      type: "update_settings",
      ...(entry.voice !== undefined ? { voice: entry.voice } : {}),
      ...(entry.speed !== undefined ? { speed: entry.speed } : {}),
      ...(entry.language !== undefined ? { language: entry.language } : {}),
    };
    if (this.socket && this.socket.readyState === WS_OPEN) {
      this.inFlightSettings.push(entry);
      this.sendControlFrame(frame);
    } else if (entry.voice !== undefined || entry.language !== undefined) {
      // Socket not yet open: preserve desired voice/language for when call connects/redials.
      this.setSnapshot({
        nextCallOverrides: {
          ...this.snapshot.nextCallOverrides,
          ...(entry.voice !== undefined ? { voice: entry.voice } : {}),
          ...(entry.language !== undefined ? { language: entry.language } : {}),
        },
      });
    }
  }

  private sendControlFrame(frame: PromachosVoiceClientFrame): void {
    if (!this.socket || this.socket.readyState !== WS_OPEN) return;
    try {
      this.socket.send(JSON.stringify(frame));
    } catch {}
  }

  private attachNativeListeners(nativeModule: T3VoiceLiveNativeModule, seq: number): void {
    this.detachNativeListeners();
    this.nativeSubs = [
      nativeModule.addListener("onAudioChunk", (event) => {
        if (seq !== this.sessionSeq) return;
        if (this.snapshot.muted) return;
        if (!this.socket || this.socket.readyState !== WS_OPEN) return;
        const bytes = base64ToUint8Array(event.pcmBase64);
        if (bytes.byteLength >= 2) {
          try {
            this.socket.send(bytes);
          } catch {}
        }
      }),
      nativeModule.addListener("onMeter", (event) => {
        if (seq !== this.sessionSeq) return;
        this.setLevels({
          inputLevel: this.snapshot.muted ? 0 : event.inputLevel,
          outputLevel: event.outputLevel,
        });
      }),
      nativeModule.addListener("onError", (event) => {
        if (seq !== this.sessionSeq) return;
        const isTerminal =
          event.code === "route_recovery_failed" ||
          event.code === "capture_read_failed" ||
          event.code === "interruption_recovery_failed" ||
          event.code.endsWith("_failed");
        if (isTerminal) {
          this.sendControlFrame({ type: "hangup" });
          void this.teardownSession({
            preserveErrorBanner: false,
            preserveNextCallOverrides: true,
            errorBanner: { code: event.code, message: event.message },
          });
          return;
        }
        this.setSnapshot({
          errorBanner: { code: event.code, message: event.message },
        });
      }),
      nativeModule.addListener("onInterruption", (event) => {
        if (seq !== this.sessionSeq) return;
        if (event.kind === "began") {
          void this.teardownSession({
            preserveErrorBanner: false,
            preserveNextCallOverrides: true,
            errorBanner: {
              code: "audio_interrupted",
              message: this.messages(msg("Voice call ended because another app took audio focus.")),
            },
          });
        }
      }),
    ];
  }

  private detachNativeListeners(): void {
    for (const sub of this.nativeSubs) {
      try {
        sub.remove();
      } catch {}
    }
    this.nativeSubs = [];
  }

  private handleServerJsonFrame(raw: string, nativeModule: T3VoiceLiveNativeModule): void {
    let parsed: PromachosVoiceServerFrame;
    try {
      parsed = JSON.parse(raw) as PromachosVoiceServerFrame;
    } catch {
      return;
    }

    switch (parsed.type) {
      case "ready": {
        const startedAtMs = Date.parse(parsed.startedAt);
        const nowMs = (this.deps.now ?? Date.now)();
        // Clear nextCallOverrides ONLY once redial actually reaches ready with them.
        const currentOverrides = this.snapshot.nextCallOverrides;
        const remainingOverrides: PromachosVoiceDeferredOverrides = {
          ...(currentOverrides.voice !== undefined && currentOverrides.voice !== parsed.voice
            ? { voice: currentOverrides.voice }
            : {}),
          ...(currentOverrides.language !== undefined &&
          currentOverrides.language !== parsed.language
            ? { language: currentOverrides.language }
            : {}),
        };
        const hasRemainingOverrides =
          remainingOverrides.voice !== undefined || remainingOverrides.language !== undefined;

        const speed = this.localSpeedSet
          ? this.snapshot.speed
          : clampPromachosVoiceSpeed(parsed.speed);
        if (!this.localSpeedSet) {
          nativeModule.setPlaybackRate(speed);
        }

        this.setSnapshot({
          phase: "listening",
          callId: parsed.callId,
          threadId: parsed.threadId,
          model: parsed.model,
          activeServerVoice: parsed.voice,
          activeServerLanguage: parsed.language,
          voice: remainingOverrides.voice ?? parsed.voice,
          language: remainingOverrides.language ?? parsed.language,
          speed,
          nextCallOverrides: remainingOverrides,
          deferredSettingsNotice: hasRemainingOverrides
            ? (this.snapshot.deferredSettingsNotice ?? this.messages(DEFAULT_DEFERRED_NOTICE))
            : null,
          startedAtMs: Number.isNaN(startedAtMs) ? nowMs : startedAtMs,
        });
        break;
      }

      case "state": {
        this.applyConnectionState(parsed.state);
        break;
      }

      case "playback_flush": {
        nativeModule.flushPlayback();
        this.setLevels({ inputLevel: this.levels.inputLevel, outputLevel: 0 });
        break;
      }

      case "settings_applied": {
        const completed = this.inFlightSettings.shift();
        const hasNewerSpeedInFlight = this.inFlightSettings.some(
          (item) => item.speed !== undefined,
        );
        const isLatestSpeed =
          !hasNewerSpeedInFlight &&
          (completed?.speedRevision === undefined ||
            completed.speedRevision === this.speedRevision);

        const nextSpeed = isLatestSpeed
          ? clampPromachosVoiceSpeed(parsed.speed)
          : this.snapshot.speed;
        if (isLatestSpeed) {
          nativeModule.setPlaybackRate(nextSpeed);
        }

        let nextActiveVoice = this.snapshot.activeServerVoice;
        let nextActiveLanguage = this.snapshot.activeServerLanguage;
        let nextOverrides: PromachosVoiceDeferredOverrides = { ...this.snapshot.nextCallOverrides };
        let nextNotice = this.snapshot.deferredSettingsNotice;

        const hasNewerVoiceInFlight = this.inFlightSettings.some(
          (item) => item.voice !== undefined,
        );
        const hasNewerLanguageInFlight = this.inFlightSettings.some(
          (item) => item.language !== undefined,
        );

        if (parsed.appliedImmediately) {
          nextActiveVoice = parsed.voice;
          nextActiveLanguage = parsed.language;
          if (!hasNewerVoiceInFlight && completed?.voice !== undefined) {
            // An accepted update for the latest voice request supersedes any older deferred voice.
            const { voice: _v, ...rest } = nextOverrides;
            nextOverrides = rest;
          }
          if (!hasNewerLanguageInFlight && completed?.language !== undefined) {
            // An accepted update for the latest language request supersedes any older deferred language.
            const { language: _l, ...rest } = nextOverrides;
            nextOverrides = rest;
          }
          if (nextOverrides.voice === undefined && nextOverrides.language === undefined) {
            nextNotice = null;
          }
        } else {
          // Deferred to next call: keep user's selected voice/language in nextCallOverrides + show notice.
          if (
            !hasNewerVoiceInFlight &&
            completed?.voice !== undefined &&
            completed.voice !== (nextActiveVoice ?? parsed.voice)
          ) {
            nextOverrides = { ...nextOverrides, voice: completed.voice };
          }
          if (
            !hasNewerLanguageInFlight &&
            completed?.language !== undefined &&
            completed.language !== (nextActiveLanguage ?? parsed.language)
          ) {
            nextOverrides = { ...nextOverrides, language: completed.language };
          }
          if (nextOverrides.voice !== undefined || nextOverrides.language !== undefined) {
            nextNotice = parsed.note ?? this.messages(DEFAULT_DEFERRED_NOTICE);
          }
        }

        // Displayed voice/language always reflects the latest pending/deferred choice so the picker
        // stays on what the user chose and reselecting activeServerVoice/Language fires onChange.
        const pendingVoice = [...this.inFlightSettings]
          .reverse()
          .find((item) => item.voice !== undefined)?.voice;
        const pendingLanguage = [...this.inFlightSettings]
          .reverse()
          .find((item) => item.language !== undefined)?.language;

        const displayedVoice = pendingVoice ?? nextOverrides.voice ?? parsed.voice;
        const displayedLanguage = pendingLanguage ?? nextOverrides.language ?? parsed.language;

        this.setSnapshot({
          speed: nextSpeed,
          activeServerVoice: nextActiveVoice,
          activeServerLanguage: nextActiveLanguage,
          voice: displayedVoice,
          language: displayedLanguage,
          nextCallOverrides: nextOverrides,
          deferredSettingsNotice: nextNotice,
        });
        break;
      }

      case "error": {
        this.setSnapshot({
          errorBanner: {
            code: parsed.code,
            message: parsed.message,
          },
        });
        if (parsed.fatal) {
          void this.teardownSession({
            preserveErrorBanner: true,
            preserveNextCallOverrides: true,
          });
        }
        break;
      }

      case "ended": {
        nativeModule.flushPlayback();
        void this.teardownSession({
          preserveErrorBanner: true,
          preserveNextCallOverrides: true,
        });
        break;
      }

      case "transcript":
      case "tool_event":
      case "pong":
        break;
    }
  }

  private applyConnectionState(state: PromachosVoiceConnectionState): void {
    switch (state) {
      case "connecting":
      case "listening":
      case "speaking":
      case "reconnecting":
        this.setSnapshot({ phase: state });
        break;
      case "ended":
        void this.teardownSession({
          preserveErrorBanner: true,
          preserveNextCallOverrides: true,
        });
        break;
    }
  }

  private async teardownSession(options: {
    readonly preserveErrorBanner: boolean;
    readonly preserveNextCallOverrides: boolean;
    readonly errorBanner?: PromachosVoiceErrorBanner;
    readonly allowHangupGraceClose?: boolean;
  }): Promise<void> {
    const retiringSeq = this.sessionSeq;
    const nextSeq = ++this.sessionSeq;

    // Capture retiring call's ownership flags synchronously before any await so a replacement
    // call's lease or native engine is never released or stopped by this retiring teardown.
    const releaseCallLease = this.activeCallHasLease;
    this.activeCallHasLease = false;
    const retiringNativeOwner = this.activeNativeOwnerSeq === retiringSeq ? retiringSeq : null;
    if (retiringNativeOwner !== null) {
      this.activeNativeOwnerSeq = null;
    }
    const hadPendingNativeStart = this.pendingNativeStartSeq === retiringSeq;

    // Fold any unacknowledged in-flight voice/language settings into nextCallOverrides
    // so mid-queue disconnects never lose the user's chosen voice/language for the redial.
    const preservedOverrides: { voice?: string; language?: string } =
      options.preserveNextCallOverrides ? { ...this.snapshot.nextCallOverrides } : {};
    if (options.preserveNextCallOverrides) {
      for (const item of this.inFlightSettings) {
        if (item.voice !== undefined) {
          preservedOverrides.voice = item.voice;
        }
        if (item.language !== undefined) {
          preservedOverrides.language = item.language;
        }
      }
    }
    this.inFlightSettings = [];

    this.detachNativeListeners();

    const ws = this.socket;
    this.socket = null;
    if (ws) {
      if (options.allowHangupGraceClose && ws.readyState === WS_OPEN) {
        // Keep the retiring socket open briefly so server hangup flush can still deliver
        // a transcript_persistence_failed warning before closing.
        let graceTimer: ReturnType<typeof setTimeout> | null = null;
        const finishRetiringSocket = () => {
          if (graceTimer !== null) {
            clearTimeout(graceTimer);
            graceTimer = null;
          }
          ws.onopen = null;
          ws.onmessage = null;
          ws.onerror = null;
          ws.onclose = null;
          try {
            ws.close(1000, "client_hangup");
          } catch {}
        };
        ws.onopen = null;
        ws.onerror = null;
        ws.onclose = () => {
          if (graceTimer !== null) {
            clearTimeout(graceTimer);
            graceTimer = null;
          }
          ws.onmessage = null;
          ws.onclose = null;
        };
        ws.onmessage = (event) => {
          if (typeof event.data !== "string") return;
          try {
            const frame = JSON.parse(event.data) as PromachosVoiceServerFrame;
            if (frame.type === "error" && frame.code === "transcript_persistence_failed") {
              // Never overwrite a newer call's banner with a stale retiring call's warning.
              if (this.sessionSeq === nextSeq) {
                this.setSnapshot({
                  errorBanner: { code: frame.code, message: frame.message },
                });
              }
            } else if (frame.type === "ended") {
              finishRetiringSocket();
            }
          } catch {}
        };
        graceTimer = setTimeout(
          finishRetiringSocket,
          this.deps.hangupGraceMs ?? DEFAULT_HANGUP_GRACE_MS,
        );
      } else {
        ws.onopen = null;
        ws.onmessage = null;
        ws.onerror = null;
        ws.onclose = null;
        try {
          ws.close(1000, "client_hangup");
        } catch {}
      }
    }

    const nextErrorBanner =
      options.errorBanner !== undefined
        ? options.errorBanner
        : options.preserveErrorBanner
          ? this.snapshot.errorBanner
          : null;

    this.setLevels(ZERO_LEVELS);
    this.setSnapshot({
      sessionSeq: nextSeq,
      phase: "idle",
      viewMode: "island",
      callId: null,
      activeServerVoice: null,
      activeServerLanguage: null,
      nextCallOverrides: preservedOverrides,
      deferredSettingsNotice:
        preservedOverrides.voice !== undefined || preservedOverrides.language !== undefined
          ? this.snapshot.deferredSettingsNotice
          : null,
      muted: false,
      inputLevel: 0,
      outputLevel: 0,
      startedAtMs: null,
      errorBanner: nextErrorBanner,
    });

    const nativeModule = this.deps.getNativeModule();
    try {
      if (retiringNativeOwner !== null && nativeModule) {
        nativeModule.flushPlayback();
        await this.enqueueNativeLifecycle(async () => {
          if (this.activeNativeOwnerSeq === null) {
            try {
              await nativeModule.stop();
            } catch {}
          }
        });
      } else if (hadPendingNativeStart) {
        // Wait for the pending nativeModule.start() + stale stop() cleanup (which also holds its
        // own lease ref) before finishing teardown.
        await this.nativeLifecycleTail;
      }
    } finally {
      if (releaseCallLease) {
        await this.releaseDuplexLease();
      }
    }
  }
}
