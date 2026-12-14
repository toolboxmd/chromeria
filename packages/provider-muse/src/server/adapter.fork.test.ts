import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId, ProviderSessionId, ThreadId } from "@t3tools/contracts";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as Effect from "effect/Effect";

import { makeMuseAdapterV2 } from "./adapter.ts";
import { ENABLED_MUSE_SETTINGS, MUSE_TEST_LAYER, makeFakeMuse } from "./fakeMuseHost.ts";

const INSTANCE_ID = ProviderInstanceId.make("muse_work");
const THREAD_ID = ThreadId.make("thread-muse-test");
const MODEL = "muse-spark-1.3-contributor";
const MODEL_SELECTION = { instanceId: INSTANCE_ID, model: MODEL };
const RUNTIME_POLICY = {
  runtimeMode: "full-access" as const,
  interactionMode: "default" as const,
  cwd: null,
};

describe("MuseAdapterV2 (fork)", () => {
  it.effect("launches Muse with this thread's T3CODE_THREAD_ID on native start and resume", () =>
    Effect.gen(function* () {
      for (const nativeId of [undefined, "saved-native-session"]) {
        const fake = yield* makeFakeMuse({ defaultModelId: MODEL });
        let launchEnvironment: NodeJS.ProcessEnv | undefined;
        const adapter = yield* makeMuseAdapterV2({
          instanceId: INSTANCE_ID,
          settings: ENABLED_MUSE_SETTINGS,
          environment: { PATH: "/fake/bin", T3CODE_THREAD_ID: "stale-parent-thread" },
          createHost: async (options) => {
            launchEnvironment = options.environment;
            fake.observeProcessExit(options.onProcessExit);
            return fake.host;
          },
        });
        const harness = yield* AdapterHarness.open(adapter, {
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make(`session-${INSTANCE_ID}`),
          modelSelection: MODEL_SELECTION,
          runtimePolicy: RUNTIME_POLICY,
          ...(nativeId ? { initialNativeThreadId: nativeId } : {}),
        });
        yield* harness.ensureThread({
          threadId: THREAD_ID,
          modelSelection: MODEL_SELECTION,
          runtimePolicy: RUNTIME_POLICY,
        });
        yield* fake.takeCall(nativeId ? "session/resume" : "session/start");
        assert.equal(launchEnvironment?.T3CODE_THREAD_ID, THREAD_ID);
        assert.equal(launchEnvironment?.PATH, "/fake/bin");
      }
    }).pipe(Effect.scoped, Effect.provide(MUSE_TEST_LAYER)),
  );
});
