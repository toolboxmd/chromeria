import { afterEach, expect, it } from "vite-plus/test";
import {
  AuthOrchestrationReadScope,
  AuthOrchestrationOperateScope,
  type AuthEnvironmentScope,
} from "@t3tools/contracts/auth";
import { AuthSessionId } from "@t3tools/contracts/baseSchemas";
import { LOCAL_DEVICE_HOST_ID } from "@t3tools/contracts/device";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as HttpRouter from "effect/http/HttpRouter";
import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import type * as DeviceHost from "./DeviceHost.ts";
import * as DeviceService from "./DeviceService.ts";
import * as DeviceHubProxy from "./DeviceHubProxy.ts";

const disposers: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const dispose of disposers.splice(0)) await dispose();
});

const fixture = (
  scopes: ReadonlyArray<AuthEnvironmentScope>,
  fail = false,
  authError?: EnvironmentAuth.ServerAuthCredentialError | EnvironmentAuth.ServerAuthInternalError,
  upstream?: DeviceHost.DeviceHostReady["upstream"],
  stream?: ReadableStream<Uint8Array>,
  invalidated?: Promise<void>,
  upstreamResponse?: Response,
) => {
  let finalized = 0;
  const requests: string[] = [];
  const screenshots: Array<Parameters<DeviceService.DeviceService["Service"]["screenshot"]>[0]> =
    [];
  const headers: Array<Readonly<Record<string, string>>> = [];
  const unexpectedOperation = Effect.die("Unexpected device operation");
  const client = HttpClient.make((request, _url, signal) =>
    Effect.gen(function* () {
      requests.push(request.url);
      headers.push(request.headers);
      signal.addEventListener("abort", () => {
        finalized++;
      });
      if (fail) return yield* Effect.die(new Error("upstream failed"));
      return HttpClientResponse.fromWeb(
        request,
        upstreamResponse ??
          new Response(stream ?? "frame", {
            headers: {
              "set-cookie": "upstream=1",
              "clear-site-data": '"*"',
              "content-type": "text/html",
              "content-security-policy": "script-src *",
            },
          }),
      );
    }),
  );
  const { handler, dispose } = HttpRouter.toWebHandler(
    DeviceHubProxy.layer.pipe(
      Layer.provideMerge(
        Layer.mock(EnvironmentAuth.EnvironmentAuth)({
          authenticateWebSocketUpgrade: () =>
            authError
              ? Effect.fail(authError)
              : Effect.succeed({
                  sessionId: AuthSessionId.make("test"),
                  subject: "test",
                  method: "bearer-access-token",
                  scopes,
                }),
        }),
      ),
      Layer.provideMerge(
        Layer.mock(DeviceService.DeviceService)({
          currentReadiness: (hostId) =>
            Effect.succeed({
              hostId: hostId ?? LOCAL_DEVICE_HOST_ID,
              nodePath: "node",
              hub: { origin: "http://hub.test", token: "hub-token" },
              devices: {
                list: unexpectedOperation,
                boot: () => unexpectedOperation,
                attach: () => unexpectedOperation,
                shutdown: () => unexpectedOperation,
                screenshot: () => unexpectedOperation,
              },
              run: () => unexpectedOperation,
              helpers: { serveSimAxSettings: null, serveSimCli: null },
              ...(upstream ? { upstream } : {}),
            }),
          screenshot: (input) =>
            Effect.sync(() => {
              screenshots.push(input);
              return {
                device: {
                  hostId: input.hostId ?? LOCAL_DEVICE_HOST_ID,
                  id: input.deviceId,
                  platform: "ios",
                  name: "Phone",
                  version: "27.0",
                  booted: true,
                  physical: false,
                },
                png: new Uint8Array([137, 80, 78, 71]),
              };
            }),
        }),
      ),
      Layer.provideMerge(Layer.succeed(HttpClient.HttpClient, client)),
      Layer.provideMerge(
        Layer.mock(SessionStore.SessionStore, {
          cookieName: "test",
          legacyCookieName: undefined,
          awaitInvalidation: () => (invalidated ? Effect.promise(() => invalidated) : Effect.never),
        }),
      ),
    ),
    { disableLogger: true },
  );
  disposers.push(dispose);
  return {
    handler,
    requests,
    screenshots,
    headers,
    upstreamHeaders: headers,
    finalized: () => finalized,
  };
};

it.each([
  "/vendor/serve-emu/api/screenshot?device=one&device=two",
  "/vendor/serve-emu/api/fold?device=one&serial=two",
  "/vendor/serve-sim/helper/one/stream.avcc?device=two",
  "/vendor/serve-sim/helper/one/stream.avcc?url=http://elsewhere.test",
  "/vendor/serve-emu/api/devices?token=private-daemon-token",
  "/api/devices?hostId=one&hostId=two",
  "/api/devices?wsTicket=one&wsTicket=two",
])("refuses ambiguous or undeclared hub query before upstream acquisition: %s", async (path) => {
  const { handler, requests } = fixture([AuthOrchestrationReadScope]);
  const response = await handler(new Request(`http://t3.test/api/device-hub${path}`));
  expect(response.status).toBe(400);
  expect(requests).toEqual([]);
});

it.each(["DELETE", "PUT", "PATCH"])(
  "refuses unsupported hub mutation method %s",
  async (method) => {
    const { handler, requests } = fixture([AuthOrchestrationOperateScope]);
    const response = await handler(
      new Request("http://t3.test/api/device-hub/vendor/serve-emu/api/fold?device=one", { method }),
    );
    expect(response.status).toBe(405);
    expect(requests).toEqual([]);
  },
);

it("does not disclose or follow a hub redirect", async () => {
  const { handler, requests } = fixture(
    [AuthOrchestrationReadScope],
    false,
    undefined,
    undefined,
    undefined,
    undefined,
    new Response(null, {
      status: 302,
      headers: { location: "http://private-daemon.test/token", "set-cookie": "daemon=private" },
    }),
  );
  const response = await handler(new Request("http://t3.test/api/device-hub/api/devices"));
  expect(response.status).toBe(502);
  expect(response.headers.get("location")).toBeNull();
  expect(response.headers.get("set-cookie")).toBeNull();
  expect(await response.text()).not.toContain("private");
  expect(requests).toEqual(["http://hub.test/api/devices"]);
});

it("keeps an HTTPS relay's forwarded protocol out of a loopback hub mutation", async () => {
  const { handler, upstreamHeaders } = fixture([AuthOrchestrationOperateScope]);
  const response = await handler(
    new Request(
      "https://relay.test/api/device-hub/vendor/serve-emu/api/fold?device=emulator-5554",
      {
        method: "POST",
        headers: { origin: "https://relay.test", "x-forwarded-proto": "https" },
        body: '{"posture":"opened"}',
      },
    ),
  );
  expect(response.status).toBe(200);
  await response.text();
  expect(upstreamHeaders).toHaveLength(1);
  expect(upstreamHeaders[0]?.origin).toBe("http://hub.test");
  expect(upstreamHeaders[0]).not.toHaveProperty("x-forwarded-proto");
});

it.each([
  ["PUT", "stream-mode", '{"mode":"scrcpy"}'],
  ["PATCH", "stream-settings", '{"h264Fps":30}'],
])("preserves pinned hub %s %s JSON requests", async (method, operation, body) => {
  const operator = fixture([AuthOrchestrationOperateScope]);
  const response = await operator.handler(
    new Request(
      `http://t3.test/api/device-hub/vendor/serve-emu/api/${operation}?device=emulator-5554`,
      { method, headers: { "content-type": "application/json" }, body },
    ),
  );
  expect(response.status).toBe(200);
  expect(operator.upstreamHeaders[0]?.["content-type"]).toBe("application/json");
  await response.text();
  const reader = fixture([AuthOrchestrationReadScope]);
  const denied = await reader.handler(
    new Request(
      `http://t3.test/api/device-hub/vendor/serve-emu/api/${operation}?device=emulator-5554`,
      { method, headers: { "content-type": "application/json" }, body },
    ),
  );
  expect(denied.status).toBe(403);
  expect(reader.requests).toEqual([]);
});
