import { AudioModule, setAudioModeAsync, setIsAudioActiveAsync } from "expo-audio";

type AudioSessionToken = {
  readonly kind: "playback" | "recording" | "nativeDuplex";
  readonly onCancel?: () => void | Promise<void>;
  readonly onRelease?: () => void;
  released: boolean;
};

let owner: AudioSessionToken | null = null;
let pending = Promise.resolve();
const listeners = new Set<() => void>();

function notifyListeners(): void {
  for (const listener of listeners) {
    listener();
  }
}

export function subscribeAudioSessionOwner(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export function isNativeDuplexAudioActive(): boolean {
  return owner !== null && !owner.released && owner.kind === "nativeDuplex";
}

// Native session calls are async. Finish an old activation before releasing it
// or configuring its successor, so it cannot reactivate a released session.
function enqueue<T>(operation: () => Promise<T>): Promise<T> {
  const result = pending.then(operation);
  pending = result.then(
    () => {},
    () => {},
  );
  return result;
}

export function pauseAudioPlayer(player: { pause(deactivateSession?: boolean): void }): void {
  // Expo Audio otherwise deactivates iOS's shared session 100 ms after pause,
  // even when a video or recorder has already taken ownership.
  if (owner && !owner.released) player.pause(false);
  else player.pause();
}

export function disposeAudioPlayer(player: {
  pause(deactivateSession?: boolean): void;
  release(): void;
}): void {
  void enqueue(async () => {
    try {
      pauseAudioPlayer(player);
    } finally {
      player.release();
    }
  }).catch(() => {});
}

export function acquireAudioSession(
  kind: AudioSessionToken["kind"],
  onCancel?: () => void | Promise<void>,
  onRelease?: () => void,
) {
  const token: AudioSessionToken = { kind, onCancel, onRelease, released: false };
  if (owner && !owner.released) {
    // Active native duplex calls own hardware AEC; playback and dictation cannot displace them.
    if (owner.kind === "nativeDuplex" && kind !== "nativeDuplex") return token;
    if (kind === "playback" && owner.kind === "recording") return token;
  }
  const previous = owner;
  // Publish before cancelling the old player, including callbacks already queued by Expo.
  AudioModule.setAudioSessionOwner?.(true);
  owner = token;
  notifyListeners();
  if (previous && !previous.released) {
    const cancelResult = previous.onCancel?.();
    if (cancelResult !== undefined) {
      // Queue async preemption cleanup (e.g. dictation recorder stop) before the successor activates.
      void enqueue(() =>
        Promise.resolve(cancelResult).then(
          () => {},
          () => {},
        ),
      );
    }
  }
  return token;
}

export function isAudioSessionOwner(token: AudioSessionToken): boolean {
  return owner === token && !token.released;
}

export function activateAudioSession(
  token: AudioSessionToken,
  options: {
    readonly nativePlayback?: boolean;
    readonly allowBluetoothRecording?: boolean;
    readonly backgroundPlayback?: boolean;
    readonly mixWithOthers?: boolean;
  } = {},
): Promise<boolean> {
  if (!isAudioSessionOwner(token)) return Promise.resolve(false);
  return enqueue(async () => {
    if (!isAudioSessionOwner(token)) return false;
    // Video and native duplex voice calls configure and activate their own native audio session.
    if (options.nativePlayback || token.kind === "nativeDuplex") return true;
    await setAudioModeAsync({
      allowsRecording: token.kind === "recording",
      ...(token.kind === "recording" && options.allowBluetoothRecording === false
        ? { allowBluetoothRecording: false }
        : {}),
      interruptionMode: options.mixWithOthers ? "mixWithOthers" : "doNotMix",
      playsInSilentMode: true,
      shouldPlayInBackground: options.backgroundPlayback ?? false,
    });
    if (!isAudioSessionOwner(token)) return false;
    await setIsAudioActiveAsync(true);
    return isAudioSessionOwner(token);
  });
}

export function releaseAudioSession(token: AudioSessionToken): Promise<void> {
  token.released = true;
  if (owner !== token) {
    return Promise.resolve();
  }
  notifyListeners();
  return enqueue(async () => {
    if (owner !== token) return;
    try {
      if (token.kind === "recording") await setAudioModeAsync({ allowsRecording: false });
    } finally {
      if (owner === token) {
        if (token.kind === "recording") await setIsAudioActiveAsync(false);
        // Expo pause releases the native session without disabling its global playback gate.
        // Repeat it after any pending activation, even if playback never started.
        token.onRelease?.();
        if (owner === token) {
          AudioModule.setAudioSessionOwner?.(false);
          owner = null;
          notifyListeners();
        }
      }
    }
  });
}

export function createAudioPlaybackSession(
  player: { play(): void; pause(deactivateSession?: boolean): void },
  nativePlayback = false,
  onRequestedChange?: (requested: boolean, reason?: "pause" | "focus-loss" | "stop") => void,
  backgroundPlayback = false,
  retainSessionOnPause = false,
) {
  let token: AudioSessionToken | null = null;
  const stopPlayer = () => {
    // useAudioPlayer/useVideoPlayer may have disposed the native ref during unmount.
    try {
      if (nativePlayback) player.pause();
      else pauseAudioPlayer(player);
    } catch {}
  };
  const pause = (reason: "pause" | "focus-loss" | "stop" = "pause") => {
    const previous = token;
    const retain = reason === "pause" && retainSessionOnPause;
    if (!retain) token = null;
    onRequestedChange?.(false, reason);
    stopPlayer();
    if (previous && !retain) void releaseAudioSession(previous).catch(() => {});
  };
  const acquire = () => {
    const next = acquireAudioSession("playback", () => pause("focus-loss"), stopPlayer);
    if (!isAudioSessionOwner(next)) {
      stopPlayer();
      return null;
    }
    token = next;
    onRequestedChange?.(true);
    return next;
  };
  return {
    pause: () => pause(),
    stop: () => pause("stop"),
    get requested() {
      return token !== null;
    },
    /** False when another owner refused playback; losing focus later pauses instead. */
    async play(prepare?: () => Promise<void>) {
      const current = token ?? acquire();
      if (!current) return false;
      try {
        await prepare?.();
        if (!(await activateAudioSession(current, { nativePlayback, backgroundPlayback })))
          return true;
        if (token !== current || !isAudioSessionOwner(current)) return true;
        player.play();
        return true;
      } catch (error) {
        if (token === current) pause("stop");
        throw error;
      }
    },
    // A stopped clock is also reported during buffering and seeks. Native
    // pause intent must call pause() separately from playingChange.
    playingChanged(playing: boolean) {
      if (playing && token === null) acquire();
    },
  };
}

export function createAudioRecordingSession(onCancel: () => void) {
  let activeToken: AudioSessionToken | null = null;
  let configured = false;
  let releaseDone: Promise<void> = Promise.resolve();
  let resolveReleaseDone: (() => void) | null = null;

  const finishReleaseWait = () => {
    const resolve = resolveReleaseDone;
    resolveReleaseDone = null;
    resolve?.();
  };

  return {
    async configure(
      resolveOptions?: () => Promise<{
        readonly allowBluetoothRecording?: boolean;
        readonly mixWithOthers?: boolean;
      }>,
    ): Promise<void> {
      finishReleaseWait();
      configured = false;
      releaseDone = new Promise<void>((resolve) => {
        resolveReleaseDone = resolve;
      });
      const currentRelease = releaseDone;
      const token = acquireAudioSession("recording", () => {
        onCancel();
        // If configuration has not finished yet, no recorder has started; do not block
        // the successor's activation waiting for a recorder stop that will never happen.
        if (activeToken !== token || !configured) {
          if (activeToken === token) {
            finishReleaseWait();
          }
          return;
        }
        return currentRelease;
      });
      if (!isAudioSessionOwner(token)) {
        finishReleaseWait();
        throw new Error("Microphone is currently in use by an active voice call.");
      }
      activeToken = token;
      try {
        const options = resolveOptions ? await resolveOptions() : {};
        if (!isAudioSessionOwner(token)) {
          throw new Error("Microphone is currently in use by an active voice call.");
        }
        const activated = await activateAudioSession(token, options);
        if (!activated || !isAudioSessionOwner(token)) {
          throw new Error("Microphone is currently in use by an active voice call.");
        }
        configured = true;
      } catch (error) {
        if (activeToken === token) {
          activeToken = null;
          configured = false;
          finishReleaseWait();
        }
        await releaseAudioSession(token).catch(() => {});
        throw error;
      }
    },

    async release(): Promise<void> {
      const token = activeToken;
      activeToken = null;
      configured = false;
      // Resolve preemption waiters before releasing the token: the caller has already
      // stopped the recorder, and a preempted token must never block on the audioSession
      // queue while that queue is awaiting this release.
      finishReleaseWait();
      if (token) {
        await releaseAudioSession(token);
      }
    },
  };
}
