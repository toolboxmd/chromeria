import { describe, expect, it, vi } from "vite-plus/test";
import type { MirrorCookie } from "@t3tools/contracts/browserCookieMirror";

import { cdpCookieMirrorStore } from "./browserCookieMirror.ts";

const cookie: MirrorCookie = {
  name: "synthetic-login",
  value: "synthetic-only",
  domain: "example.test",
  path: "/",
  secure: true,
  httpOnly: true,
  sameSite: "unspecified",
};

describe("CDP mirror boundary", () => {
  it("binds Electron observations and writes to its partition's target", async () => {
    const send = vi.fn(async (method: string) =>
      method === "Network.getAllCookies" ? { cookies: [] } : {},
    );
    const store = cdpCookieMirrorStore({ send }, "target");
    expect(await store.read()).toEqual([]);
    await store.apply([{ type: "set", cookie }]);
    expect(send.mock.calls.map(([method]) => method)).toEqual([
      "Network.getAllCookies",
      "Network.setCookies",
    ]);
  });
  it("does not invent SameSite, a domain scope or an expiry on a host-only session cookie", async () => {
    const send = vi.fn(async () => ({}));
    await cdpCookieMirrorStore({ send }).apply([{ type: "set", cookie }]);
    expect(send).toHaveBeenCalledWith("Storage.setCookies", {
      cookies: [
        {
          name: "synthetic-login",
          value: "synthetic-only",
          url: "https://example.test/",
          path: "/",
          secure: true,
          httpOnly: true,
        },
      ],
    });
  });

  it("uses both partition-key fields when writing and removing, including false ancestors", async () => {
    const send = vi.fn(async () => ({}));
    const partitionKey = { topLevelSite: "https://top.test", hasCrossSiteAncestor: false };
    const domainCookie = {
      ...cookie,
      domain: ".example.test",
      sameSite: "strict" as const,
      expires: 2_000_000_000,
      partitionKey,
    };
    const store = cdpCookieMirrorStore({ send });
    await store.apply([
      { type: "set", cookie: domainCookie },
      {
        type: "remove",
        key: { name: cookie.name, domain: ".example.test", path: "/", partitionKey },
      },
    ]);
    expect(send.mock.calls).toEqual([
      [
        "Storage.setCookies",
        {
          cookies: [
            {
              name: cookie.name,
              value: cookie.value,
              url: "https://example.test/",
              domain: ".example.test",
              path: "/",
              secure: true,
              httpOnly: true,
              sameSite: "Strict",
              expires: 2_000_000_000,
              partitionKey,
            },
          ],
        },
      ],
      [
        "Network.deleteCookies",
        { name: cookie.name, domain: ".example.test", path: "/", partitionKey },
      ],
    ]);
  });

  it("batches consecutive set mutations into one CDP call while preserving order around removes", async () => {
    const send = vi.fn(async () => ({}));
    const store = cdpCookieMirrorStore({ send });
    const second = { ...cookie, name: "second" };
    const third = { ...cookie, name: "third" };
    await store.apply([
      { type: "set", cookie },
      { type: "set", cookie: second },
      { type: "remove", key: { name: "gone", domain: "example.test", path: "/" } },
      { type: "set", cookie: third },
    ]);
    expect(send.mock.calls).toEqual([
      [
        "Storage.setCookies",
        {
          cookies: [
            expect.objectContaining({ name: "synthetic-login" }),
            expect.objectContaining({ name: "second" }),
          ],
        },
      ],
      ["Network.deleteCookies", { name: "gone", domain: "example.test", path: "/" }],
      [
        "Storage.setCookies",
        {
          cookies: [expect.objectContaining({ name: "third" })],
        },
      ],
    ]);
  });

  it("falls back to per-cookie writes when a Chromium batch fails so valid cookies still apply", async () => {
    const applied: string[] = [];
    const send = vi.fn(async (method: string, params?: unknown) => {
      if (
        method === "Storage.setCookies" &&
        params &&
        typeof params === "object" &&
        "cookies" in params
      ) {
        const cookies = (params as { cookies: ReadonlyArray<{ name: string }> }).cookies;
        if (cookies.some((item) => item.name === "bad")) {
          throw new Error("Protocol error (Storage.setCookies): Invalid cookie fields");
        }
        for (const item of cookies) applied.push(item.name);
      }
      return {};
    });
    const store = cdpCookieMirrorStore({ send });
    const good1 = { ...cookie, name: "good1" };
    const bad = { ...cookie, name: "bad" };
    const good2 = { ...cookie, name: "good2" };
    await expect(
      store.apply([
        { type: "set", cookie: good1 },
        { type: "set", cookie: bad },
        { type: "set", cookie: good2 },
      ]),
    ).rejects.toThrow("Could not apply browser mirror cookies.");
    expect(applied).toEqual(["good1", "good2"]);
  });

  it("redacts failed reads and writes even when the browser error contains a cookie payload", async () => {
    const sentinel = "synthetic-cookie-do-not-log";
    const send = vi.fn(async () => {
      throw new Error(sentinel);
    });
    const store = cdpCookieMirrorStore({ send });
    const readError = await store.read().catch((error: unknown) => error);
    const writeError = await store
      .apply([{ type: "set", cookie }])
      .catch((error: unknown) => error);
    expect(String(readError)).toBe("Error: Could not read browser mirror cookies.");
    expect(String(writeError)).toBe("Error: Could not apply browser mirror cookies.");
    expect(JSON.stringify([readError, writeError])).not.toContain(sentinel);
  });

  it("rejects an opaque partition and malformed browser data as a failed whole observation", async () => {
    const browserCookie = { ...cookie, session: true, expires: -1, partitionKeyOpaque: true };
    const store = cdpCookieMirrorStore({ send: async () => ({ cookies: [browserCookie] }) });
    await expect(store.read()).rejects.toThrow("Could not read browser mirror cookies.");
    const invalid = cdpCookieMirrorStore({
      send: async () => ({ cookies: [{ value: "synthetic-schema-sentinel" }] }),
    });
    await expect(invalid.read()).rejects.toThrow("Could not read browser mirror cookies.");
  });
});
