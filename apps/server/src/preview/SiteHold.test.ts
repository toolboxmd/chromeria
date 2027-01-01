import { describe, expect, it, vi } from "vite-plus/test";

import {
  classifyAntiBotPage,
  isSameSiteApiCheckResponse,
  selfResolveWaitOf,
  SiteHolds,
  siteOf,
} from "./SiteHold.ts";

const page = (status: number, html: string, headers: Record<string, string> = {}) =>
  classifyAntiBotPage({ status, headers, html });

describe("classifyAntiBotPage", () => {
  it.each([
    [
      "DataDome interstitial",
      page(
        403,
        `<p id="cmsg">Please enable JS and disable any ad blocker</p>
        <script data-cfasync="false" src="https://ct.captcha-delivery.com/i.js"></script>`,
      ),
      { vendor: "datadome", kind: "challenge" },
    ],
    [
      "DataDome captcha",
      page(
        403,
        `<script>var dd={'rt':'c','cid':'x','t':'fe'}</script>
        <iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`,
      ),
      { vendor: "datadome", kind: "challenge" },
    ],
    [
      "DataDome ban",
      page(
        403,
        `<script>var dd={'rt':'c','cid':'x','t':'bv'}</script>
        <script src="https://ct.captcha-delivery.com/c.js"></script>`,
      ),
      { vendor: "datadome", kind: "blocked" },
    ],
    [
      "Cloudflare managed challenge header",
      page(403, "<title>Just a moment...</title>", { "cf-mitigated": "challenge" }),
      { vendor: "cloudflare", kind: "challenge" },
    ],
    [
      "Cloudflare challenge without the header",
      page(503, `<script>window._cf_chl_opt={}</script>`, { server: "cloudflare" }),
      { vendor: "cloudflare", kind: "challenge" },
    ],
    [
      "Cloudflare block",
      page(403, `<div id="cf-error-details">Sorry, you have been blocked</div>`, {
        server: "cloudflare",
      }),
      { vendor: "cloudflare", kind: "blocked" },
    ],
    [
      "HUMAN press and hold",
      page(403, `<div id="px-captcha"></div><script>window._pxAppId='PX1'</script>`),
      { vendor: "human", kind: "challenge" },
    ],
    [
      "Akamai challenge",
      page(428, `<div id="sec-if-cpt-container"></div>`),
      { vendor: "akamai", kind: "challenge" },
    ],
    [
      // An Akamai sec-cpt page answers 200 and reloads itself once its timed check passes.
      "200 Akamai crypto challenge",
      page(
        200,
        `<div id="sec-if-container"><iframe id="sec-cpt-if" provider="crypto" data-duration=5
         src="/_sec/cp_challenge/ak-challenge-4-3.htm"></iframe></div>`,
      ),
      { vendor: "akamai", kind: "challenge" },
    ],
    [
      // Walmart's /blocked route, where a challenged visitor lands, answers 200.
      "200 HUMAN press-and-hold page",
      page(
        200,
        `<title>Robot or human?</title><div id="px-captcha"></div>
         <script>window._pxAppId = 'PXu6b0qd2S';
         var captchajs = "/px/" + window._pxAppId + "/captcha/captcha.js?a=c&m=0&g=" + hc</script>`,
      ),
      { vendor: "human", kind: "challenge" },
    ],
    [
      "Akamai block",
      page(
        403,
        `<H1>Access Denied</H1> Reference #18.1 <a href="https://errors.edgesuite.net/18.1">`,
        { server: "AkamaiGHost" },
      ),
      { vendor: "akamai", kind: "blocked" },
    ],
    [
      "Imperva challenge",
      page(403, `<script src="/_Incapsula_Resource?SWJIYLWA=1"></script>`),
      { vendor: "imperva", kind: "challenge" },
    ],
    [
      "Imperva block",
      page(403, `Request unsuccessful. Incapsula incident ID: 1-2`),
      { vendor: "imperva", kind: "blocked" },
    ],
  ])("recognizes a %s", (_name, verdict, expected) => {
    expect(verdict).toEqual(expected);
  });

  it.each([
    [
      "a 200 form with an embedded Turnstile, DataDome or HUMAN widget",
      page(
        200,
        `<script src="https://challenges.cloudflare.com/turnstile/v0/api.js"></script>
         <iframe src="https://geo.captcha-delivery.com/captcha/"></iframe>
         <div id="px-captcha"></div>`,
        { server: "cloudflare" },
      ),
    ],
    [
      "a 200 page Imperva protects, which carries its script",
      page(200, `<script src="/_Incapsula_Resource?SWJIYLWA=719d34d31c8e3a6e"></script>`),
    ],
    [
      "a 200 DataDome slider markup",
      page(200, `<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`),
    ],
    ["an ordinary 403", page(403, "<title>Access denied</title><p>Forbidden</p>")],
    [
      "a HUMAN-protected 404 that carries the sitewide snippet",
      page(404, "<title>Not found</title><script>window._pxAppId='PX1'</script>"),
    ],
    [
      "a Cloudflare 502 error page",
      page(502, `<div id="cf-error-details">Bad gateway</div>`, { server: "cloudflare" }),
    ],
    ["an ordinary Cloudflare 404", page(404, "<title>Not found</title>", { server: "cloudflare" })],
    [
      "a DataDome-protected 404",
      page(404, "<title>Not found</title>", { "x-datadome": "protected" }),
    ],
  ])("ignores %s", (_name, verdict) => {
    expect(verdict).toBeUndefined();
  });
});

describe("siteOf", () => {
  it("holds a registrable domain, so subdomains share one hold", () => {
    expect(siteOf("https://www.allegro.pl/listing?string=x")).toBe("allegro.pl");
    expect(siteOf("https://shop.example.co.uk/")).toBe("example.co.uk");
    expect(siteOf("http://127.0.0.1:3000/")).toBe("127.0.0.1");
    expect(siteOf("about:blank")).toBeUndefined();
  });
});

describe("SiteHolds.covering", () => {
  it("finds every hold a tab falls under, by scope or by thread", () => {
    const holds = new SiteHolds();
    const hold = (threadId: string, tabId: string) => ({
      site: "shop.test",
      vendor: "datadome" as const,
      kind: "challenge" as const,
      url: "https://shop.test/",
      since: "2026-11-27T00:00:00.000Z",
      threadId,
      tabId,
      metAt: 0,
    });
    const profile = hold("thread-a", "tab-1");
    const isolated = hold("thread-a", "tab-2");
    const other = hold("thread-b", "tab-3");
    holds.create("profile:default", profile);
    holds.create("isolated:thread-a:tab-2", isolated);
    holds.create("profile:work", other);
    expect(holds.covering("profile:default", "thread-a", "shop.test")).toEqual([profile, isolated]);
    expect(holds.covering("profile:work", "thread-c", "shop.test")).toEqual([other]);
    expect(holds.covering("profile:default", "thread-a", "other.test")).toEqual([]);
  });
});

describe("SiteHolds ordering", () => {
  const hold = (threadId: string, tabId: string) => ({
    site: "shop.test",
    vendor: "datadome" as const,
    kind: "challenge" as const,
    url: "https://shop.test/",
    since: "2026-11-27T00:00:00.000Z",
    threadId,
    tabId,
    metAt: 0,
  });

  it("holds back a release while a response from before the hold is still classified", () => {
    const holds = new SiteHolds();
    // B's headers arrive first; A's check is classified first and raises the hold.
    const earlier = holds.receive("profile:default", "thread-a", "shop.test", "tab-x");
    const held = hold("thread-a", "tab-a");
    holds.create("profile:default", held);
    expect(holds.classifyingUnder("profile:default", held)).toBe(true);
    earlier.done();
    expect(holds.classifyingUnder("profile:default", held)).toBe(false);
    // The thread's isolated tab counts against the profile hold too.
    const isolated = holds.receive("isolated:thread-a:tab-b", "thread-a", "shop.test", "tab-x");
    expect(holds.classifyingUnder("profile:default", held)).toBe(true);
    isolated.done();
    expect(holds.classifyingUnder("profile:default", held)).toBe(false);
  });

  it("dismisses only responses received before a person's clear, in order not by clock", () => {
    const holds = new SiteHolds();
    const held = hold("thread-a", "tab-a");
    holds.create("profile:default", held);
    const before = holds.receive("profile:default", "thread-a", "shop.test", "tab-x");
    const isolatedBefore = holds.receive(
      "isolated:thread-a:tab-b",
      "thread-a",
      "shop.test",
      "tab-x",
    );
    holds.clear("profile:default", held, true);
    const after = holds.receive("profile:default", "thread-a", "shop.test", "tab-x");
    expect(holds.dismissed("profile:default", "thread-a", "shop.test", before.at)).toBe(true);
    expect(
      holds.dismissed("isolated:thread-a:tab-b", "thread-a", "shop.test", isolatedBefore.at),
      "the thread's other tab dismissed it too",
    ).toBe(true);
    expect(holds.dismissed("profile:default", "thread-a", "shop.test", after.at)).toBe(false);
    before.done();
    expect(holds.dismissed("profile:default", "thread-a", "shop.test", before.at)).toBe(false);
    expect(
      holds.dismissed("isolated:thread-a:tab-b", "thread-a", "shop.test", isolatedBefore.at),
    ).toBe(true);
    // Clearing the thread's incognito hold leaves a check its profile is still classifying.
    const incognito = hold("thread-a", "tab-b");
    holds.create("isolated:thread-a:tab-b", incognito);
    const profilePending = holds.receive("profile:default", "thread-a", "shop.test", "tab-x");
    holds.clear("isolated:thread-a:tab-b", incognito, true);
    expect(holds.dismissed("profile:default", "thread-a", "shop.test", profilePending.at)).toBe(
      false,
    );
    // A verified release is no person's dismissal.
    const again = hold("thread-a", "tab-a");
    holds.create("profile:default", again);
    const pending = holds.receive("profile:default", "thread-a", "shop.test", "tab-x");
    holds.clear("profile:default", again);
    expect(holds.dismissed("profile:default", "thread-a", "shop.test", pending.at)).toBe(false);
  });

  it("lets a person's clear release the responses it dismissed, so they stop fencing the tab", async () => {
    const holds = new SiteHolds();
    const held = hold("thread-a", "tab-a");
    holds.create("profile:default", held);
    holds.receive("profile:default", "thread-a", "shop.test", "tab-a");
    expect(holds.classifyingOn("tab-a")).toBe(true);
    const changed = holds.changed();
    holds.clear("profile:default", held, true);
    await changed;
    expect(holds.classifyingOn("tab-a")).toBe(false);
    // A hold the clear left still waits for that response before a release.
    const surviving = hold("thread-a", "tab-c");
    holds.create("isolated:thread-a:tab-c", surviving);
    expect(holds.classifyingUnder("isolated:thread-a:tab-c", surviving)).toBe(true);
    // A response after the clear is classified as usual.
    const later = holds.receive("profile:default", "thread-a", "shop.test", "tab-a");
    expect(holds.classifyingOn("tab-a")).toBe(true);
    later.done();
    expect(holds.classifyingOn("tab-a")).toBe(false);
  });
});

describe("SiteHolds fence", () => {
  it("stops a response that never finishes from holding the tab back after its fence", () => {
    let now = 0;
    const holds = new SiteHolds(10_000, () => now);
    holds.receive("profile:default", "thread-a", "shop.test", "tab-a");
    expect(holds.classifyingOn("tab-a")).toBe(true);
    now = 10_001;
    expect(holds.classifyingOn("tab-a"), "a stalled body lapses").toBe(false);
    expect(holds.verdictPendingOn("tab-a"), "cleanup still waits for its verdict").toBe(true);
    const held = {
      site: "shop.test",
      vendor: "datadome" as const,
      kind: "challenge" as const,
      url: "https://shop.test/",
      since: "2026-11-27T00:00:00.000Z",
      threadId: "thread-a",
      tabId: "tab-b",
      metAt: 0,
    };
    holds.create("profile:default", held);
    expect(holds.classifyingUnder("profile:default", held), "a release still waits for it").toBe(
      true,
    );
  });
});

const dataDomeInterstitial = `<p id="cmsg">Please enable JS and disable any ad blocker</p>
  <script data-cfasync="false" src="https://ct.captcha-delivery.com/i.js"></script>`;
const dataDomeCaptcha = `<script>var dd={'rt':'c','cid':'x','t':'fe'}</script>
  <iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=x"></iframe>`;
const dataDomeBan = `<script>var dd={'rt':'c','cid':'x','t':'bv'}</script>
  <script src="https://ct.captcha-delivery.com/c.js"></script>`;

describe("selfResolveWaitOf", () => {
  it("gives Cloudflare and DataDome's interstitial time to clear, and other challenges none", () => {
    expect(selfResolveWaitOf({ vendor: "cloudflare", kind: "challenge" })).toBe("long");
    const interstitial = classifyAntiBotPage({
      status: 403,
      headers: {},
      html: dataDomeInterstitial,
    });
    expect(interstitial).toEqual({ vendor: "datadome", kind: "challenge" });
    expect(selfResolveWaitOf(interstitial!, dataDomeInterstitial)).toBe("short");
    // The slider never clears by itself: it times out to a Retry button.
    const captcha = classifyAntiBotPage({ status: 403, headers: {}, html: dataDomeCaptcha });
    expect(captcha).toEqual({ vendor: "datadome", kind: "challenge" });
    expect(selfResolveWaitOf(captcha!, dataDomeCaptcha)).toBe("none");
    const ban = classifyAntiBotPage({ status: 403, headers: {}, html: dataDomeBan });
    expect(ban, "a ban is no challenge, so it never reaches the solver").toEqual({
      vendor: "datadome",
      kind: "blocked",
    });
    expect(selfResolveWaitOf({ vendor: "human", kind: "challenge" })).toBe("none");
    expect(selfResolveWaitOf({ vendor: "akamai", kind: "challenge" })).toBe("none");
    expect(selfResolveWaitOf({ vendor: "imperva", kind: "challenge" })).toBe("none");
  });
});

describe("isSameSiteApiCheckResponse", () => {
  it.each([
    ["Cloudflare manifest challenge", "manifest", 403, { "cf-mitigated": "challenge" }],
    ["Cloudflare image challenge", "image", 403, { "cf-mitigated": "challenge" }],
    ["Cloudflare fetch challenge", "fetch", 403, { "cf-mitigated": "challenge" }],
    ["Cloudflare xhr challenge", "xhr", 403, { "cf-mitigated": "challenge" }],
    ["DataDome manifest subresource", "manifest", 403, { "x-datadome": "protected" }],
    ["DataDome image subresource", "image", 403, { "x-dd-b": "1" }],
    ["DataDome 200 fetch", "fetch", 200, { "x-datadome": "protected" }],
    [
      "fetch with both cf-mitigated and DataDome header",
      "fetch",
      403,
      { "cf-mitigated": "challenge", "x-datadome": "protected" },
    ],
  ])("ignores %s", (_name, resourceType, status, headers) => {
    expect(isSameSiteApiCheckResponse({ resourceType, status, headers })).toBe(false);
  });

  it.each([
    ["DataDome fetch with x-datadome", "fetch", 403, { "x-datadome": "protected" }],
    ["DataDome xhr with x-dd-b", "xhr", 403, { "x-dd-b": "1" }],
  ])("accepts %s", (_name, resourceType, status, headers) => {
    expect(isSameSiteApiCheckResponse({ resourceType, status, headers })).toBe(true);
  });
});

describe("SiteHolds challenge settle", () => {
  it("resolves cleanly when the same tab reaches a clean document on the same site", async () => {
    vi.useFakeTimers();
    try {
      const holds = new SiteHolds(10_000, Date.now, 6_000);
      const pending = holds.passChallenge(
        "tab-a",
        "trackersignup.org",
        "short",
        async () => "failed",
      );
      expect(holds.settlingOn("tab-a")).toBe(true);
      // A clean document on another site or tab does not settle this challenge.
      expect(holds.noteCleanDocument("tab-a", "other.test")).toBe(false);
      expect(holds.noteCleanDocument("tab-b", "trackersignup.org")).toBe(false);
      expect(holds.settlingOn("tab-a")).toBe(true);
      expect(holds.noteCleanDocument("tab-a", "trackersignup.org")).toBe(true);
      await expect(pending).resolves.toBe("clean");
      expect(holds.settlingOn("tab-a")).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    ["DataDome's interstitial", "short", 6_000],
    ["a challenge that never clears by itself, such as a slider", "none", 0],
  ] as const)(
    "tries the solver on %s before any hold, after its own head start",
    async (_name, selfResolve, headStart) => {
      vi.useFakeTimers();
      try {
        const holds = new SiteHolds(10_000, Date.now, 6_000);
        const attempt = vi.fn(async () => "failed" as const);
        const pending = holds.passChallenge("tab-a", "shop.test", selfResolve, attempt);
        await vi.advanceTimersByTimeAsync(0);
        expect(attempt).toHaveBeenCalledTimes(headStart === 0 ? 3 : 0);
        await vi.advanceTimersByTimeAsync(headStart);
        await expect(pending).resolves.toBe("hold");
        expect(attempt).toHaveBeenCalledTimes(3);
        expect(holds.settlingOn("tab-a")).toBe(false);
      } finally {
        vi.useRealTimers();
      }
    },
  );

  it("leaves a challenge that clears after 8 s to the page, whatever a caller's deadline", async () => {
    vi.useFakeTimers();
    try {
      const holds = new SiteHolds();
      const attempt = vi.fn(async () => "failed" as const);
      const pending = holds.passChallenge("tab-a", "shop.test", "long", attempt);
      await vi.advanceTimersByTimeAsync(8_000);
      expect(holds.classifyingOn("tab-a"), "other agent actions still wait").toBe(true);
      holds.noteCleanDocument("tab-a", "shop.test");
      await expect(pending).resolves.toBe("clean");
      await vi.advanceTimersByTimeAsync(60_000);
      expect(attempt).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("holds a challenge only once a third attempt left no clean document", async () => {
    vi.useFakeTimers();
    try {
      const holds = new SiteHolds();
      const outcomes: Array<() => Promise<"solved" | "failed">> = [
        async () => Promise.reject(new Error("the solver broke")),
        // A solve the page never confirms is a failed attempt.
        async () => "solved",
        async () => "failed",
      ];
      const attempt = vi.fn((count: number) => outcomes[count - 1]!());
      const pending = holds.passChallenge("tab-a", "shop.test", "long", attempt);
      // The site challenges the tab again after the second attempt; the budget stays one.
      await vi.advanceTimersByTimeAsync(15_000);
      expect(attempt).toHaveBeenCalledTimes(2);
      expect(holds.passChallenge("tab-a", "shop.test", "none", attempt)).toBe(pending);
      expect(holds.settlingOn("tab-a")).toBe(true);
      await vi.advanceTimersByTimeAsync(6_000);
      await expect(pending).resolves.toBe("hold");
      expect(attempt).toHaveBeenCalledTimes(3);
      expect(holds.classifyingOn("tab-a")).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });

  it("stops the running attempt once the page clears, and tries none where nobody may act", async () => {
    vi.useFakeTimers();
    try {
      const holds = new SiteHolds();
      let running: AbortSignal | undefined;
      const cleared = holds.passChallenge("tab-a", "shop.test", "long", (_count, signal) => {
        running = signal;
        return new Promise(() => {});
      });
      const refused = vi.fn(async () => "refused" as const);
      const controlled = holds.passChallenge("tab-b", "shop.test", "long", refused);
      await vi.advanceTimersByTimeAsync(15_000);
      expect(running?.aborted).toBe(false);
      holds.noteCleanDocument("tab-a", "shop.test");
      expect(running?.aborted).toBe(true);
      await expect(cleared).resolves.toBe("clean");
      await expect(controlled).resolves.toBe("hold");
      expect(refused).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("cancels pending settles when a hold is created (e.g. a block) or the tab closes", async () => {
    vi.useFakeTimers();
    try {
      const holds = new SiteHolds(10_000, Date.now, 6_000);
      const never = () => new Promise<"failed">(() => {});
      const blocked = holds.passChallenge("tab-a", "shop.test", "short", never);
      holds.create("profile:default", {
        site: "shop.test",
        vendor: "cloudflare",
        kind: "blocked",
        url: "https://shop.test/",
        since: "2026-12-05T08:00:00.000Z",
        threadId: "thread-a",
        tabId: "tab-a",
        metAt: 1,
      });
      await expect(blocked).resolves.toBe("cancelled");

      const closed = holds.passChallenge("tab-b", "shop.test", "short", never);
      holds.cancelPending("tab-b");
      await expect(closed).resolves.toBe("cancelled");
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps classifyingOn fenced past FENCE_MS while settling and notifies waiters on settle", async () => {
    vi.useFakeTimers();
    try {
      let now = 0;
      const holds = new SiteHolds(10_000, () => now, 6_000);
      const received = holds.receive("profile:default", "thread-a", "shop.test", "tab-a");
      now = 5_000;
      const pending = holds.passChallenge("tab-a", "shop.test", "short", async () => "failed");
      // The receive fence lapses at 10s, but the confirmed challenge is still settling until 11s.
      now = 10_001;
      expect(holds.classifyingOn("tab-a")).toBe(true);
      const woke = holds.changed();
      holds.noteCleanDocument("tab-a", "shop.test");
      await expect(pending).resolves.toBe("clean");
      await woke;
      received.done();
      expect(holds.classifyingOn("tab-a")).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });
});
