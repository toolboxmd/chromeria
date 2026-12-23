import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as HttpClient from "effect/http/HttpClient";
import * as TestClock from "effect/testing/TestClock";
import { vi } from "vite-plus/test";

const mocks = vi.hoisted(() => ({
  whenReady: (): Promise<void> => new Promise(() => {}),
  deviceBoundSites: [] as ReadonlyArray<string>,
  storeRead: vi.fn(async () => []),
}));

vi.mock("electron", () => ({
  app: { on: vi.fn(), off: vi.fn(), whenReady: () => mocks.whenReady() },
}));
vi.mock("./CookieMirrorGrant.ts", () => ({
  requestCookieMirrorGrant: async () => "wss://synthetic.test/mirror",
}));
vi.mock("./ElectronCookieMirror.ts", () => ({
  electronCookieMirrorStore: () => ({
    read: mocks.storeRead,
    apply: async () => {},
    close: () => {},
  }),
}));
vi.mock("./ChromeCookieSource.ts", async (original) => {
  const actual = await original<typeof import("./ChromeCookieSource.ts")>();
  return {
    ...actual,
    readChromeDeviceBoundSites: () => Effect.succeed(mocks.deviceBoundSites),
    readChromeProcessIdentity: () => Effect.undefined,
    readChromeCookieSnapshot: () => Effect.succeed({ cookies: [], identities: [], complete: true }),
  };
});
vi.mock("./ChromeCookieKey.ts", async (original) => {
  const actual = await original<typeof import("./ChromeCookieKey.ts")>();
  return {
    ...actual,
    makeChromeCookieKeyCache: () => () => Effect.succeed({ cbcV10: Buffer.alloc(16) }),
  };
});
vi.mock("./CookieMirrorSocket.ts", () => ({
  CookieMirrorSocket: class {
    connected = true;
    flush() {}
    close() {
      this.connected = false;
    }
  },
}));

import * as DesktopEnvironment from "../app/DesktopEnvironment.ts";
import * as DesktopConfig from "../app/DesktopConfig.ts";
import * as DesktopConnectionCatalogStore from "../app/DesktopConnectionCatalogStore.ts";
import * as DesktopBackendPool from "../backend/DesktopBackendPool.ts";
import * as DesktopSshEnvironment from "../ssh/DesktopSshEnvironment.ts";
import * as ElectronWindow from "../electron/ElectronWindow.ts";
import * as DesktopAppSettings from "../settings/DesktopAppSettings.ts";
import * as DesktopClientSettings from "../settings/DesktopClientSettings.ts";
import * as BrowserSession from "./BrowserSession.ts";
import * as DesktopCookieMirror from "./DesktopCookieMirror.ts";

it.effect(
  "reports the new connection and keeps a replacement alive when an old generation disconnects",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "chromeria-mirror-main-test-" });
      const dependencies = Layer.mergeAll(
        DesktopEnvironment.layer({
          dirname: `${stateDir}/app/dist`,
          homeDirectory: stateDir,
          platform: "linux",
          processArch: "x64",
          appVersion: "0.1.0",
          appPath: stateDir,
          isPackaged: true,
          resourcesPath: stateDir,
          runningUnderArm64Translation: false,
        }).pipe(Layer.provide(DesktopConfig.layerTest({ T3CODE_HOME: stateDir }))),
        Layer.mock(DesktopAppSettings.DesktopAppSettings, {
          load: Effect.succeed(DesktopAppSettings.DEFAULT_DESKTOP_SETTINGS),
        }),
        Layer.mock(DesktopClientSettings.DesktopClientSettings, { get: Effect.succeedNone }),
        Layer.mock(BrowserSession.BrowserSession, {
          isPartition: () => true,
          getPartition: () => Effect.succeed("synthetic-partition"),
          getSession: () =>
            Effect.succeed({
              cookies: { on: vi.fn(), off: vi.fn() },
            } as unknown as Electron.Session),
        }),
        Layer.mock(DesktopConnectionCatalogStore.DesktopConnectionCatalogStore, {
          get: Effect.succeedNone,
        }),
        Layer.mock(DesktopBackendPool.DesktopBackendPool, { list: Effect.succeed([]) }),
        Layer.mock(DesktopSshEnvironment.DesktopSshEnvironment, {}),
        Layer.mock(ElectronWindow.ElectronWindow, { main: Effect.succeedNone }),
        Layer.succeed(
          HttpClient.HttpClient,
          HttpClient.make(() => Effect.die("Unexpected authentication")),
        ),
      );
      yield* Effect.gen(function* () {
        const mirror = yield* DesktopCookieMirror.DesktopCookieMirror;
        const environmentId = EnvironmentId.make("synthetic-environment");
        const first = yield* mirror.connection({ action: "connect", environmentId });
        expect(first.connected).toBe(true);
        const replacement = yield* mirror.connection({ action: "connect", environmentId });
        expect(replacement.connected).toBe(true);
        expect(replacement.generation).toBeGreaterThan(first.generation);
        expect(
          (yield* mirror.connection({
            action: "disconnect",
            environmentId,
            generation: first.generation,
          })).connected,
        ).toBe(true);
        expect((yield* mirror.connection({ action: "status", environmentId })).connected).toBe(
          true,
        );
        expect(
          (yield* mirror.connection({
            action: "disconnect",
            environmentId,
            generation: replacement.generation,
          })).connected,
        ).toBe(false);
      }).pipe(
        Effect.provide(DesktopCookieMirror.layer.pipe(Layer.provide(dependencies))),
        Effect.provideService(HostProcess.Environment, { HOME: stateDir }),
        Effect.provideService(HostProcess.Platform, "darwin"),
      );
    }).pipe(Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)), Effect.scoped),
);

it.effect(
  "clears stale device-bound limitations when Chrome mirroring is disabled and wakes on cookie events without 4 Hz polling",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const stateDir = yield* fs.makeTempDirectoryScoped({
        prefix: "chromeria-mirror-limits-test-",
      });
      const chromeDefault = `${stateDir}/Library/Application Support/Google/Chrome/Default/Network`;
      yield* fs.makeDirectory(chromeDefault, { recursive: true });
      yield* fs.writeFileString(`${chromeDefault}/Cookies`, "synthetic");
      yield* fs.writeFileString(`${chromeDefault}/Device Bound Sessions`, "synthetic");

      let keyCommand: ReadonlyArray<string> | undefined = ["synthetic-key"];
      let cookieChangedListener: (() => void) | undefined;
      const observedAfterDirty = yield* Deferred.make<void>();
      const disabledScanStarted = yield* Deferred.make<void>();
      let watchDirtyRead = false;
      mocks.deviceBoundSites = ["accounts.example.test"];
      mocks.whenReady = () => Promise.resolve();
      mocks.storeRead.mockReset().mockImplementation(async () => {
        if (watchDirtyRead) {
          watchDirtyRead = false;
          Deferred.doneUnsafe(observedAfterDirty, Exit.void);
        }
        return [];
      });
      using _restore = {
        [Symbol.dispose]: () => {
          mocks.whenReady = () => new Promise(() => {});
          mocks.deviceBoundSites = [];
          mocks.storeRead.mockReset().mockImplementation(async () => []);
        },
      };

      const dependencies = Layer.mergeAll(
        DesktopEnvironment.layer({
          dirname: `${stateDir}/app/dist`,
          homeDirectory: stateDir,
          platform: "darwin",
          processArch: "arm64",
          appVersion: "0.1.0",
          appPath: stateDir,
          isPackaged: true,
          resourcesPath: stateDir,
          runningUnderArm64Translation: false,
        }).pipe(Layer.provide(DesktopConfig.layerTest({ T3CODE_HOME: stateDir }))),
        Layer.mock(DesktopAppSettings.DesktopAppSettings, {
          load: Effect.sync(() => {
            if (keyCommand === undefined) Deferred.doneUnsafe(disabledScanStarted, Exit.void);
            return {
              ...DesktopAppSettings.DEFAULT_DESKTOP_SETTINGS,
              ...(keyCommand === undefined ? {} : { chromeCookieKeyCommand: keyCommand }),
            };
          }),
        }),
        Layer.mock(DesktopClientSettings.DesktopClientSettings, { get: Effect.succeedNone }),
        Layer.mock(BrowserSession.BrowserSession, {
          isPartition: () => true,
          getPartition: () => Effect.succeed("synthetic-partition"),
          getSession: () =>
            Effect.succeed({
              cookies: {
                on: vi.fn((event: string, listener: () => void) => {
                  if (event === "changed") cookieChangedListener = listener;
                }),
                off: vi.fn(),
              },
            } as unknown as Electron.Session),
        }),
        Layer.mock(DesktopConnectionCatalogStore.DesktopConnectionCatalogStore, {
          get: Effect.succeedNone,
        }),
        Layer.mock(DesktopBackendPool.DesktopBackendPool, { list: Effect.succeed([]) }),
        Layer.mock(DesktopSshEnvironment.DesktopSshEnvironment, {}),
        Layer.mock(ElectronWindow.ElectronWindow, { main: Effect.succeedNone }),
        Layer.succeed(
          HttpClient.HttpClient,
          HttpClient.make(() => Effect.die("Unexpected authentication")),
        ),
      );

      yield* Effect.gen(function* () {
        const mirror = yield* DesktopCookieMirror.DesktopCookieMirror;
        const environmentId = EnvironmentId.make("synthetic-environment");
        const connected = yield* mirror.connection({ action: "connect", environmentId });
        expect(connected.limitations).toEqual([
          { host: "accounts.example.test", reason: "device-bound, not mirrored" },
        ]);

        // Idle wait below the 30s full-scan interval performs zero desktop cookie reads (no 4 Hz polling).
        mocks.storeRead.mockClear();
        yield* TestClock.adjust("25 seconds");
        yield* mirror.connection({ action: "status", environmentId });
        expect(mocks.storeRead).not.toHaveBeenCalled();

        // Cookie change event wakes observation within 250ms without waiting for the 30s full scan.
        expect(cookieChangedListener).toBeDefined();
        watchDirtyRead = true;
        cookieChangedListener!();
        yield* TestClock.adjust("250 millis");
        yield* Deferred.await(observedAfterDirty);
        expect(mocks.storeRead).toHaveBeenCalledTimes(1);

        // Disabling Chrome mirroring clears previously recorded limitations on the next scan.
        keyCommand = undefined;
        // Wait for the dirty-wake tick to release its lock before advancing past the 30s interval.
        yield* mirror.connection({ action: "status", environmentId });
        yield* TestClock.adjust("5 seconds");
        yield* Deferred.await(disabledScanStarted);
        const afterDisable = yield* mirror.connection({ action: "status", environmentId });
        expect(afterDisable.limitations).toEqual([]);
      }).pipe(
        Effect.provide(DesktopCookieMirror.layer.pipe(Layer.provide(dependencies))),
        Effect.provideService(HostProcess.Environment, { HOME: stateDir }),
        Effect.provideService(HostProcess.Platform, "darwin"),
      );
    }).pipe(Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)), Effect.scoped),
);
