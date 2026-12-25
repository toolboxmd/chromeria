import { Connection } from "@t3tools/client-runtime/connection";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type {
  CookieMirrorConnectionInput,
  CookieMirrorConnectionStatus,
  CookieMirrorProfile,
} from "@t3tools/contracts/browserCookieMirror";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

import { recordCookieMirrorStatus } from "./cookieMirrorStatus.ts";

type ReadyHook = NonNullable<Parameters<typeof Connection.layerWithOptions>[0]["onReady"]>;

/** Keeps one environment's mirror connected until the scope closes. */
export const keepCookieMirrorConnected = Effect.fn(
  "cookieMirrorConnection.keepCookieMirrorConnected",
)(function* (
  environmentId: EnvironmentId,
  bridge: (
    input: CookieMirrorConnectionInput,
  ) => Effect.Effect<CookieMirrorConnectionStatus, undefined>,
  adoptProfiles: (profiles: ReadonlyArray<CookieMirrorProfile>) => Effect.Effect<void, undefined>,
) {
  let generation = -1;
  // In 5-second polls: each failed connect doubles the gap, up to 5 minutes. An
  // unauthorized destination otherwise hits its auth endpoint forever.
  let retryPolls = 1;
  let pollsToSkip = 0;
  const resetBackoff = () => {
    retryPolls = 1;
    pollsToSkip = 0;
  };
  yield* Effect.addFinalizer(() =>
    bridge({ action: "disconnect", environmentId, generation }).pipe(Effect.ignore),
  );
  const synchronize = Effect.gen(function* () {
    const status = yield* bridge({ action: "status", environmentId });
    generation = status.generation;
    recordCookieMirrorStatus(status);
    yield* adoptProfiles(status.profiles);
    if (status.connected) return resetBackoff();
    if (pollsToSkip > 0) {
      pollsToSkip -= 1;
      return;
    }
    // Count the attempt before it runs: a rejected connect skips the rest of this block.
    pollsToSkip = retryPolls - 1;
    retryPolls = Math.min(retryPolls * 2, 60);
    const connected = yield* bridge({ action: "connect", environmentId });
    generation = connected.generation;
    recordCookieMirrorStatus(connected);
    if (connected.connected) resetBackoff();
  }).pipe(Effect.ignoreCause);
  yield* synchronize.pipe(Effect.repeat(Schedule.spaced("5 seconds")));
});

/** Main obtains the write grant directly. No mirror grant or cookie enters this process. */
export const mirrorDesktopCookies: ReadyHook = Effect.fn(
  "cookieMirrorConnection.mirrorDesktopCookies",
)(function* (connection) {
  const bridge = window.desktopBridge?.cookieMirrorConnection;
  if (!bridge) return;
  const { adoptDesktopBrowserProfiles } = yield* Effect.promise(
    () => import("../hooks/useSettings.ts"),
  );
  yield* keepCookieMirrorConnected(
    connection.environmentId,
    (input) => Effect.tryPromise({ try: () => bridge(input), catch: () => undefined }),
    (profiles) =>
      Effect.tryPromise({
        try: () => adoptDesktopBrowserProfiles(profiles),
        catch: () => undefined,
      }),
  );
});
