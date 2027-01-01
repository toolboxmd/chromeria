import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { CookieMirrorBatch } from "@t3tools/contracts/browserCookieMirror";
import type { BrowserContext, Page } from "playwright-core";
import { describe, expect, it, vi } from "vite-plus/test";

import type { ServerBrowserContexts } from "./ServerBrowserContexts.ts";
import { ServerCookieMirror } from "./ServerCookieMirror.ts";
import type { ProfileRemovals } from "./ServerCookieMirrorRemovals.ts";

const batch: CookieMirrorBatch = {
  environmentId: EnvironmentId.make("synthetic-environment"),
  sequence: 0,
  profile: { id: "work", name: "Work", kind: "persistent" },
  mutations: [],
};

const harness = () => {
  const page = { close: vi.fn(async () => {}) } as unknown as Page;
  const sessions: Array<{ send: ReturnType<typeof vi.fn>; detach: ReturnType<typeof vi.fn> }> = [];
  const closeListeners: Array<() => void> = [];
  const context = {
    newCDPSession: vi.fn(async () => {
      const session = {
        send: vi.fn(async () => ({ cookies: [] })),
        detach: vi.fn(async () => {}),
        on: vi.fn((event: string, listener: () => void) => {
          if (event === "close") closeListeners.push(listener);
        }),
      };
      sessions.push(session);
      return session;
    }),
  } as unknown as BrowserContext & { newCDPSession: ReturnType<typeof vi.fn> };
  const contexts = {
    contextFor: vi.fn(async () => context),
    openContextFor: vi.fn(async () => context),
    reservedPage: vi.fn(async () => page),
  } as unknown as ServerBrowserContexts;
  return { page, context, contexts, sessions, closeListeners };
};

/** A cookie jar behind the CDP calls the mirror makes. */
const jarContext = () => {
  type Stored = { name: string; value: string; domain: string; path: string; expires: number };
  const jar = new Map<string, Stored>();
  const context = {
    newCDPSession: vi.fn(async () => ({
      on: vi.fn(),
      detach: vi.fn(async () => {}),
      send: vi.fn(
        async (
          method: string,
          params?: { cookies?: Array<Omit<Stored, "expires">>; name?: string },
        ) => {
          if (method === "Storage.getCookies")
            return {
              cookies: [...jar.values()].map((cookie) => ({
                ...cookie,
                secure: true,
                httpOnly: true,
                session: true,
              })),
            };
          if (method === "Storage.setCookies")
            for (const { name, value, domain, path } of params!.cookies!) {
              if (value === "refused") throw new Error("invalid cookie");
              jar.set(name, { name, value, domain, path, expires: -1 });
            }
          if (method === "Network.deleteCookies") jar.delete(params!.name!);
          return {};
        },
      ),
    })),
  } as unknown as BrowserContext;
  const put = (name: string, value: string) =>
    jar.set(name, { name, value, domain: ".dash.example.test", path: "/", expires: -1 });
  const values = () => Object.fromEntries([...jar].map(([name, { value }]) => [name, value]));
  return { context, jar, put, values };
};
const set = (name: string, value: string): CookieMirrorBatch["mutations"][number] => ({
  type: "set",
  cookie: {
    name,
    value,
    domain: ".dash.example.test",
    path: "/",
    secure: true,
    httpOnly: true,
    sameSite: "unspecified",
  },
});
const remove = (name: string): CookieMirrorBatch["mutations"][number] => ({
  type: "remove",
  key: { name, domain: ".dash.example.test", path: "/" },
});

describe("ServerCookieMirror for a closed profile", () => {
  const closable = (written: Array<unknown> = [], undelivered?: ProfileRemovals) => {
    const { context, ...jar } = jarContext();
    let open = false;
    const contextFor = vi.fn(async () => context);
    const mirror = new ServerCookieMirror(
      {
        contextFor,
        openContextFor: () => (open ? Promise.resolve(context) : undefined),
        reservedPage: async () => ({}) as Page,
      },
      { write: async (profiles) => void written.push(profiles) },
      undelivered,
    );
    const send = (...mutations: CookieMirrorBatch["mutations"]) =>
      mirror.apply({ ...batch, mutations });
    return {
      ...jar,
      context,
      contextFor,
      mirror,
      send,
      launch: async () => {
        open = true;
        return mirror.flush("work", context);
      },
      close: () => {
        open = false;
      },
    };
  };

  it("keeps only each cookie's last mutation and delivers it when the profile opens", async () => {
    const profile = closable();
    profile.put("signed-out", "old");

    expect(await profile.send(set("a", "1"), set("b", "1"), set("signed-out", "x"))).toBe(
      undefined,
    );
    await profile.send(set("a", "2"), remove("b"), remove("signed-out"));
    expect(profile.contextFor).not.toHaveBeenCalled();
    expect(profile.values()).toEqual({ "signed-out": "old" });

    expect(await profile.launch()).toBe(true);
    expect(profile.values()).toEqual({ a: "2" });
    // Delivered once: a later launch has nothing left to write over the profile.
    profile.put("a", "agent-login");
    expect(await profile.launch()).toBe(false);
    expect(profile.values()).toEqual({ a: "agent-login" });
  });

  it("decides waiting replays and withdrawals as if each had been applied in turn", async () => {
    const profile = closable();
    const names = ["replayed", "removed", "returned", "renewed-then-removed"];
    await profile.launch();
    await profile.send(...names.map((name) => set(name, "desktop")));
    for (const name of names) profile.put(name, "agent-login");
    for (const name of ["datadome", "_abck"]) profile.put(name, "mirrored-earlier");
    profile.close();

    await profile.send(...names.map((name) => set(name, "desktop")), remove("datadome"));
    // A desktop built before verdicts stopped travelling sends one after its withdrawal.
    await profile.send(
      remove("removed"),
      set("returned", "new"),
      set("renewed-then-removed", "new"),
      remove("_abck"),
      set("datadome", "desktop-verdict"),
    );
    await profile.send(set("returned", "desktop"), remove("renewed-then-removed"));
    await profile.launch();

    expect(profile.values()).toEqual({
      replayed: "agent-login",
      removed: "agent-login",
      returned: "desktop",
    });
    profile.put("datadome", "earned-here");
    profile.close();
    await profile.send(remove("datadome"));
    await profile.launch();
    expect(profile.values()).toMatchObject({ datadome: "earned-here" });
  });

  it("keeps an accepted removal through a server restart, and drops it once delivered or cleared", async () => {
    const written: Array<ProfileRemovals> = [];
    const before = closable(written);
    await before.send(set("a", "secret-value"), remove("signed-out"));
    expect(written).toEqual([
      [{ id: "work", keys: [{ name: "signed-out", domain: ".dash.example.test", path: "/" }] }],
    ]);

    const after = closable(written, written[0]);
    after.put("signed-out", "old");
    await after.launch();
    expect(after.values()).toEqual({});
    expect(written.at(-1)).toEqual([]);

    await before.mirror.discard("work");
    expect(await before.launch()).toBe(false);
  });

  it("retries an undelivered removal but lets a refused cookie go back to the desktop", async () => {
    const profile = closable();
    profile.put("signed-out", "old");
    await profile.send(set("bad", "refused"), remove("signed-out"));
    // The mutations run in order, so the refusal comes before the removal.
    await expect(profile.launch()).rejects.toThrow();
    await expect(profile.send(set("a", "1"))).rejects.toThrow();
    expect(profile.values()).toEqual({ "signed-out": "old" });
    await profile.send(set("a", "1"));
    expect(profile.values()).toEqual({ a: "1" });
  });
});

describe("ServerCookieMirror", () => {
  it("leaves the reserved page open when attaching fails, then attaches on the next batch", async () => {
    const { page, context, contexts } = harness();
    context.newCDPSession.mockRejectedValueOnce(new Error("attach failed"));
    const mirror = new ServerCookieMirror(contexts);

    await expect(mirror.apply(batch)).rejects.toThrow("attach failed");

    expect(page.close).not.toHaveBeenCalled();
    await mirror.apply(batch);
    expect(context.newCDPSession).toHaveBeenCalledTimes(2);
    expect(context.newCDPSession).toHaveBeenLastCalledWith(page);
  });

  it("reuses one session per context and re-attaches after it closes", async () => {
    const { context, contexts, closeListeners } = harness();
    const mirror = new ServerCookieMirror(contexts);

    await mirror.apply(batch);
    await mirror.apply(batch);
    expect(context.newCDPSession).toHaveBeenCalledTimes(1);
    for (const listener of closeListeners) listener();
    await mirror.apply(batch);

    expect(context.newCDPSession).toHaveBeenCalledTimes(2);
  });

  it("replays never overwrite a cookie the server profile changed, but fresh desktop values do", async () => {
    const { context, contexts } = harness();
    type Stored = { name: string; value: string; domain: string; path: string; expires: number };
    const jar = new Map<string, Stored>();
    context.newCDPSession.mockImplementation(async () => ({
      on: vi.fn(),
      detach: vi.fn(async () => {}),
      send: vi.fn(
        async (
          method: string,
          params?: {
            cookies?: Array<Omit<Stored, "expires"> & { expires?: number }>;
            name?: string;
          },
        ) => {
          if (method === "Storage.getCookies")
            return {
              cookies: [...jar.values()].map((cookie) => ({
                ...cookie,
                secure: true,
                httpOnly: true,
                session: cookie.expires < 0,
              })),
            };
          if (method === "Storage.setCookies")
            for (const { name, value, domain, path, expires } of params!.cookies!)
              jar.set(name, { name, value, domain: domain!, path, expires: expires ?? -1 });
          if (method === "Network.deleteCookies") jar.delete(params!.name!);
          return {};
        },
      ),
    }));
    const mirror = new ServerCookieMirror(contexts);
    const desktop = (
      name: string,
      value: string,
      expires?: number,
    ): CookieMirrorBatch["mutations"][number] => ({
      type: "set",
      cookie: {
        name,
        value,
        domain: ".dash.example.test",
        path: "/",
        secure: true,
        httpOnly: true,
        sameSite: "unspecified",
        ...(expires === undefined ? {} : { expires }),
      },
    });
    const send = (mutations: CookieMirrorBatch["mutations"]) =>
      mirror.apply({ ...batch, mutations });
    const state = () =>
      Object.fromEntries([...jar].map(([name, { value, expires }]) => [name, [value, expires]]));
    const replay = [
      desktop("session", "desktop-logged-out"),
      desktop("other", "desktop-other"),
      desktop("renewed", "shared", 2_000_000_000),
    ];

    await send(replay);
    jar.set("session", { ...jar.get("session")!, value: "agent-login" });
    jar.set("renewed", { ...jar.get("renewed")!, expires: 2_100_000_000 });
    jar.set("own", { ...jar.get("other")!, name: "own", value: "agent-own" });
    // A reconnect or resync replays every cookie the desktop already sent.
    await send(replay);
    await send([
      { type: "remove", key: { name: "session", domain: ".dash.example.test", path: "/" } },
    ]);
    expect(state()).toEqual({
      session: ["agent-login", -1],
      other: ["desktop-other", -1],
      renewed: ["shared", 2_100_000_000],
      own: ["agent-own", -1],
    });

    jar.delete("other");
    await send([
      desktop("session", "desktop-login"),
      desktop("other", "desktop-other"),
      desktop("renewed", "shared", 2_200_000_000),
    ]);
    expect(state()).toEqual({
      session: ["desktop-login", -1],
      other: ["desktop-other", -1],
      renewed: ["shared", 2_200_000_000],
      own: ["agent-own", -1],
    });

    jar.set("datadome", { ...jar.get("own")!, name: "datadome", value: "mirrored-earlier" });
    await send([desktop("datadome", "desktop-verdict"), desktop("_px3", "desktop-verdict")]);
    expect(state()).toMatchObject({ datadome: ["mirrored-earlier", -1] });
    expect(jar.has("_px3")).toBe(false);
    // A delivery that fails before it applies is retried in full.
    const failing = vi.spyOn(jar, "delete").mockImplementationOnce(() => {
      throw new Error("synthetic disconnect");
    });
    await expect(
      send([
        { type: "remove", key: { name: "datadome", domain: ".dash.example.test", path: "/" } },
      ]),
    ).rejects.toThrow();
    failing.mockRestore();
    expect(jar.has("datadome")).toBe(true);
    const withdraw = () =>
      send([
        { type: "remove", key: { name: "datadome", domain: ".dash.example.test", path: "/" } },
      ]);
    await withdraw();
    expect(jar.has("datadome")).toBe(false);
    // A replay after a lost acknowledgement leaves a verdict the profile earned since.
    jar.set("datadome", { ...jar.get("own")!, name: "datadome", value: "earned-here" });
    await withdraw();
    expect(state()).toMatchObject({ datadome: ["earned-here", -1] });

    // A batch that fails partway retries only the withdrawals that did not happen.
    for (const name of ["cf_clearance", "_abck"])
      jar.set(name, { ...jar.get("own")!, name, value: "mirrored-earlier" });
    const both = () =>
      send(
        ["cf_clearance", "_abck"].map((name) => ({
          type: "remove" as const,
          key: { name, domain: ".dash.example.test", path: "/" },
        })),
      );
    const deleteCookie = jar.delete.bind(jar);
    let deletes = 0;
    const partial = vi.spyOn(jar, "delete").mockImplementation((name) => {
      if (++deletes === 2) throw new Error("synthetic disconnect");
      return deleteCookie(name);
    });
    await expect(both()).rejects.toThrow();
    partial.mockRestore();
    expect(jar.has("cf_clearance")).toBe(false);
    jar.set("cf_clearance", { ...jar.get("own")!, name: "cf_clearance", value: "earned-here" });
    await both();
    expect(state()).toMatchObject({ cf_clearance: ["earned-here", -1] });
    expect(jar.has("_abck")).toBe(false);
  });
});
