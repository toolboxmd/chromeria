import * as Expo from "expo";

export interface T3VoiceLiveSubscription {
  remove(): void;
}

export interface T3VoiceLiveStartOptions {
  readonly inputSampleRate?: number;
  readonly outputSampleRate?: number;
  readonly playbackRate?: number;
  readonly muted?: boolean;
}

export interface T3VoiceLiveStartResult {
  readonly aecEnabled: boolean;
  readonly aecError?: string | null;
  readonly inputSampleRate: number;
  readonly outputSampleRate: number;
}

export interface T3VoiceLiveAudioChunkEvent {
  readonly pcmBase64: string;
  readonly rms: number;
}

export interface T3VoiceLiveMeterEvent {
  readonly inputLevel: number;
  readonly outputLevel: number;
}

export interface T3VoiceLiveRouteChangeEvent {
  readonly reason: string;
}

export interface T3VoiceLiveInterruptionEvent {
  readonly kind: "began" | "ended";
  readonly shouldResume: boolean;
}

export interface T3VoiceLiveErrorEvent {
  readonly code: string;
  readonly message: string;
}

export interface T3VoiceLiveEventMap {
  onAudioChunk: (event: T3VoiceLiveAudioChunkEvent) => void;
  onMeter: (event: T3VoiceLiveMeterEvent) => void;
  onRouteChange: (event: T3VoiceLiveRouteChangeEvent) => void;
  onInterruption: (event: T3VoiceLiveInterruptionEvent) => void;
  onError: (event: T3VoiceLiveErrorEvent) => void;
}

export interface T3VoiceLiveNativeModule {
  start(options?: T3VoiceLiveStartOptions): Promise<T3VoiceLiveStartResult>;
  stop(): Promise<void>;
  enqueuePlayback(pcmBase64: string): void;
  flushPlayback(): void;
  setPlaybackRate(rate: number): void;
  setMuted(muted: boolean): void;
  addListener<K extends keyof T3VoiceLiveEventMap>(
    eventName: K,
    listener: T3VoiceLiveEventMap[K],
  ): T3VoiceLiveSubscription;
}

let cachedModule: T3VoiceLiveNativeModule | null | undefined;

export function getT3VoiceLiveModule(): T3VoiceLiveNativeModule | null {
  if (cachedModule !== undefined) return cachedModule;
  const loader = (Expo as { requireOptionalNativeModule?: <T>(name: string) => T | null })
    .requireOptionalNativeModule;
  cachedModule =
    typeof loader === "function" ? loader<T3VoiceLiveNativeModule>("T3VoiceLive") : null;
  return cachedModule;
}

export function isT3VoiceLiveAvailable(): boolean {
  return getT3VoiceLiveModule() !== null;
}
