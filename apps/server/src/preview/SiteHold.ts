import type { PreviewSiteHold, PreviewSiteHoldVendor } from "@t3tools/contracts/preview";

import { registrableDomain } from "./CredentialFill.ts";

export interface AntiBotVerdict {
  readonly vendor: PreviewSiteHoldVendor;
  readonly kind: PreviewSiteHold["kind"];
}

export interface MainDocument {
  readonly status: number;
  /** Lower-case names, as Playwright reports them. */
  readonly headers: Readonly<Record<string, string>>;
  readonly html: string;
}

/**
 * Whether a main-frame document is a vendor's challenge or block page. Vendors serve
 * those as errors, so a 2xx page with an embedded widget is never one; only Cloudflare
 * labels its challenge in a header. Ordinary 403s carry no vendor marker.
 */
export const classifyAntiBotPage = (page: MainDocument): AntiBotVerdict | undefined => {
  const { status, headers, html } = page;
  if (headers["cf-mitigated"] === "challenge") return { vendor: "cloudflare", kind: "challenge" };
  if (status < 400) return undefined;
  if (/captcha-delivery\.com/.test(html))
    // `'t':'bv'` is a ban. The device-check interstitial is the page that loads `i.js`.
    return {
      vendor: "datadome",
      kind: /['"]t['"]\s*:\s*['"]bv['"]/.test(html) ? "blocked" : "challenge",
    };
  // `_pxAppId` is on every HUMAN-protected page, so only the captcha itself counts.
  if (/px-captcha|captcha\.px-cdn\.net/.test(html)) return { vendor: "human", kind: "challenge" };
  if (/_Incapsula_Resource|Incapsula incident ID/.test(html))
    return {
      vendor: "imperva",
      kind: /Request unsuccessful\. Incapsula incident ID/.test(html) ? "blocked" : "challenge",
    };
  if (/sec-if-cpt-container|sec-cpt-if|_sec\/cp_challenge/.test(html))
    return { vendor: "akamai", kind: "challenge" };
  if (
    /^AkamaiGHost/.test(headers.server ?? "") &&
    /Access Denied/.test(html) &&
    /errors\.edgesuite\.net/.test(html)
  )
    return { vendor: "akamai", kind: "blocked" };
  if (headers.server === "cloudflare") {
    if (/cf-chl-|challenge-platform|_cf_chl_opt/.test(html))
      return { vendor: "cloudflare", kind: "challenge" };
    // Cloudflare's 5xx pages share `cf-error-details`; only the firewall block says this.
    if (status === 403 && /cf-error-details/.test(html) && /you have been blocked/i.test(html))
      return { vendor: "cloudflare", kind: "blocked" };
  }
  return undefined;
};

/** Holds bind to the registrable domain, so a check on www.example.com covers shop.example.com. */
export const siteOf = (url: string): string | undefined => {
  let host: string;
  try {
    const parsed = new URL(url);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return undefined;
    host = parsed.hostname.toLowerCase();
  } catch {
    return undefined;
  }
  return registrableDomain(host) ?? host;
};

/** A hold names the tab and thread that met the check, so clearing it can tell them. */
export interface HeldSite extends PreviewSiteHold {
  threadId: string;
  readonly tabId: string;
  /** When any covered tab last met a check on the site; a release needs a newer document. */
  metAt: number;
}

/**
 * A challenge the browser can finish without a person. DataDome's device check is the
 * interstitial whose first document loads `i.js` (`ct.captcha-delivery.com/i.js` requests
 * `/interstitial/`). Its slider (`c.js`) and its ban do not.
 */
export const maySelfResolveChallenge = (verdict: AntiBotVerdict, html = ""): boolean =>
  verdict.kind === "challenge" &&
  (verdict.vendor === "cloudflare" ||
    (verdict.vendor === "datadome" && /captcha-delivery\.com\/i\.js\b/.test(html)));

const API_RESOURCE_TYPES = new Set(["fetch", "xhr"]);

/**
 * Only same-site API answers (`fetch` / `xhr`) carrying DataDome's headers can trigger an
 * in-page challenge without a main-frame navigation. Passive subresources (manifests,
 * images, scripts, etc.) and Cloudflare `cf-mitigated` subresource responses must never
 * raise a Site hold when the main document is clean.
 */
export const isSameSiteApiCheckResponse = (response: {
  readonly resourceType: string;
  readonly status: number;
  readonly headers: Readonly<Record<string, string>>;
}): boolean =>
  response.status >= 400 &&
  API_RESOURCE_TYPES.has(response.resourceType) &&
  response.headers["cf-mitigated"] === undefined &&
  (response.headers["x-dd-b"] !== undefined || response.headers["x-datadome"] !== undefined);

export type ChallengeSettleOutcome = "clean" | "hold" | "cancelled";

/** `refused` means nobody may act on the tab, such as while a person controls it. */
export type ChallengeAttempt = "solved" | "failed" | "refused";

/**
 * Site holds per browser scope (one cookie jar): one per site, kept in memory. A
 * restart forgets them, and the next challenge page creates the hold again.
 */
// A response still being read holds actions and releases back for at most this long; it is
// still classified afterwards, and a late verdict still raises the hold.
const FENCE_MS = 10_000;
// A passed check reloads to a clean page within seconds; give it a bounded window before
// raising a hold so interactive checks still stop and hand off.
const CHALLENGE_SETTLE_MS = 6_000;
// 34 of 36 recorded Cloudflare challenges cleared within 9.6 s. The other two took over two
// minutes, so ones like them still go to the solver, and to a hold if it fails.
const SELF_RESOLVE_MS = 15_000;
const SOLVE_ATTEMPTS = 3;

export class SiteHolds {
  private readonly holds = new Map<string, Map<string, HeldSite>>();
  private readonly fenceMs: number;
  private readonly now: () => number;
  private readonly challengeSettleMs: number;

  constructor(
    fenceMs = FENCE_MS,
    now: () => number = Date.now,
    challengeSettleMs = CHALLENGE_SETTLE_MS,
  ) {
    this.fenceMs = fenceMs;
    this.now = now;
    this.challengeSettleMs = challengeSettleMs;
  }
  // Events are ordered by one counter, not the clock, so two in one millisecond keep their order.
  private sequence = 0;
  // Responses that may be checks and are still being classified, whatever holds exist yet.
  private readonly classifying = new Set<{
    readonly scope: string;
    readonly threadId: string;
    readonly site: string;
    readonly tabId: string;
    readonly at: number;
    readonly since: number;
    dismissed: boolean;
  }>();
  private readonly settled = new Set<() => void>();
  private readonly settling = new Set<{
    readonly tabId: string;
    readonly site: string;
    readonly finish: (outcome: ChallengeSettleOutcome) => void;
    /** Set while the challenge may still be solved, so no caller's deadline ends it early. */
    readonly passing?: Promise<ChallengeSettleOutcome>;
  }>();

  /**
   * Waits up to `challengeSettleMs` for a self-resolving challenge on `(tabId, site)` to
   * commit a clean main-frame document before raising a Site hold.
   */
  waitForChallengeSettle(tabId: string, site: string): Promise<ChallengeSettleOutcome> {
    return new Promise((resolve) => {
      const finish = (outcome: ChallengeSettleOutcome) => {
        if (!this.settling.delete(entry)) return;
        clearTimeout(timer);
        resolve(outcome);
        this.notify();
      };
      const entry = { tabId, site, finish };
      this.settling.add(entry);
      // oxlint-disable-next-line effecttsgo/global-timers -- Browser callbacks run outside the Effect runtime.
      const timer = setTimeout(() => finish("hold"), this.challengeSettleMs);
      timer.unref?.();
    });
  }

  /**
   * Waits for a challenge to clear by itself, then runs up to three solver attempts. Only a
   * clean document ends it as clean: an attempt that reports `solved` gets `challengeSettleMs`
   * to show one. A challenge served again meanwhile joins the wait already running.
   */
  passChallenge(
    tabId: string,
    site: string,
    attempt: (attempt: number, signal: AbortSignal) => Promise<ChallengeAttempt>,
  ): Promise<ChallengeSettleOutcome> {
    for (const entry of this.settling)
      if (entry.tabId === tabId && entry.site === site && entry.passing) return entry.passing;
    const { promise: passing, resolve } = Promise.withResolvers<ChallengeSettleOutcome>();
    const abort = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const finish = (outcome: ChallengeSettleOutcome) => {
      if (!this.settling.delete(entry)) return;
      clearTimeout(timer);
      abort.abort();
      resolve(outcome);
      this.notify();
    };
    const entry = { tabId, site, finish, passing };
    this.settling.add(entry);
    const wait = (ms: number) =>
      new Promise<void>((done) => {
        // oxlint-disable-next-line effecttsgo/global-timers -- Browser callbacks run outside the Effect runtime.
        timer = setTimeout(done, ms);
        timer.unref?.();
      });
    void (async () => {
      await wait(SELF_RESOLVE_MS);
      for (let count = 1; count <= SOLVE_ATTEMPTS; count++) {
        const result = await attempt(count, abort.signal).catch(() => "failed" as const);
        if (abort.signal.aborted) return;
        if (result === "refused") break;
        if (result === "solved") await wait(this.challengeSettleMs);
      }
      finish("hold");
    })();
    return passing;
  }

  /** Whether a tab's challenge is still waiting to clear or being solved. */
  passingOn(tabId: string): boolean {
    for (const entry of this.settling) if (entry.tabId === tabId && entry.passing) return true;
    return false;
  }

  /** Whether a tab has a confirmed challenge waiting to see if it self-resolves. */
  settlingOn(tabId: string): boolean {
    for (const entry of this.settling) if (entry.tabId === tabId) return true;
    return false;
  }

  /** Marks a verified clean main-frame document on `(tabId, site)`, resolving any pending settle. */
  noteCleanDocument(tabId: string, site: string): boolean {
    let resolved = false;
    for (const entry of this.settling) {
      if (entry.tabId === tabId && entry.site === site) {
        entry.finish("clean");
        resolved = true;
      }
    }
    return resolved;
  }

  /**
   * Escalates any pending challenge on `tabId` to a hold now (e.g. caller deadline expired),
   * except one that may still be solved.
   */
  escalatePending(tabId: string): boolean {
    let escalated = false;
    for (const entry of this.settling) {
      if (entry.tabId === tabId && !entry.passing) {
        entry.finish("hold");
        escalated = true;
      }
    }
    return escalated;
  }

  /** Cancels pending challenge settles on `tabId` (optionally scoped to `site`). */
  cancelPending(tabId: string, site?: string): void {
    for (const entry of this.settling) {
      if (entry.tabId === tabId && (site === undefined || entry.site === site))
        entry.finish("cancelled");
    }
  }

  /** A response that may be a check holds back every release on its site until it is classified. */
  receive(scope: string, threadId: string, site: string, tabId: string) {
    const entry = {
      scope,
      threadId,
      site,
      tabId,
      at: ++this.sequence,
      since: this.now(),
      dismissed: false,
    };
    this.classifying.add(entry);
    // Waiters learn when this response stops holding them back.
    // oxlint-disable-next-line effecttsgo/global-timers -- Browser callbacks run outside the Effect runtime.
    const lapse = setTimeout(() => this.notify(), this.fenceMs);
    lapse.unref?.();
    return {
      at: entry.at,
      done: () => {
        clearTimeout(lapse);
        this.classifying.delete(entry);
        this.notify();
      },
    };
  }

  private fencing() {
    const from = this.now() - this.fenceMs;
    return [...this.classifying].filter((each) => each.since > from);
  }

  /**
   * Whether a tab still owns a response being classified, however long it takes: automatic
   * cleanup keeps such a tab, so a late challenge can still hand it to the person.
   */
  verdictPendingOn(tabId: string) {
    return [...this.classifying].some((each) => each.tabId === tabId && !each.dismissed);
  }

  /** Whether a response a tab received is still being classified or settling, not dismissed or lapsed. */
  classifyingOn(tabId: string) {
    return (
      this.settlingOn(tabId) ||
      this.fencing().some((each) => each.tabId === tabId && !each.dismissed)
    );
  }

  /** Resolves on the next change to what is being classified. */
  changed(): Promise<void> {
    return new Promise((resolve) => this.settled.add(resolve));
  }

  private notify() {
    const waiting = [...this.settled];
    this.settled.clear();
    for (const resolve of waiting) resolve();
  }

  /**
   * Whether a response received at `at` came before a person ended this site's hold. A
   * thread's clear reaches only its isolated tabs, the ones a thread hold covers; a profile
   * keeps checks of its own.
   */
  dismissed(scope: string, threadId: string, site: string, at: number) {
    return [...this.classifying].some(
      (entry) =>
        entry.at === at &&
        entry.scope === scope &&
        entry.threadId === threadId &&
        entry.site === site &&
        entry.dismissed,
    );
  }

  /** Whether a response that could hold this site again is still being classified. */
  classifyingUnder(scope: string, hold: HeldSite) {
    // No lapse here: a release waits for every covered verdict, and Clear hold stays available.
    return [...this.classifying].some(
      (each) =>
        each.site === hold.site && (each.scope === scope || each.threadId === hold.threadId),
    );
  }

  get(scope: string, site: string | undefined): HeldSite | undefined {
    return site === undefined ? undefined : this.holds.get(scope)?.get(site);
  }

  /** Any hold this thread's tabs met on the site, whatever the cookie jar. */
  forThread(threadId: string, site: string | undefined): HeldSite | undefined {
    if (site === undefined) return undefined;
    for (const sites of this.holds.values()) {
      const hold = sites.get(site);
      if (hold?.threadId === threadId) return hold;
    }
    return undefined;
  }

  /** Every hold on the site that a tab in this scope and thread falls under. */
  covering(scope: string, threadId: string, site: string): ReadonlyArray<HeldSite> {
    return [...this.holds].flatMap(([each, sites]) => {
      const hold = sites.get(site);
      return hold && (each === scope || hold.threadId === threadId) ? [hold] : [];
    });
  }

  heldBy(tabId: string): ReadonlyArray<readonly [scope: string, hold: HeldSite]> {
    return [...this.holds].flatMap(([scope, sites]) =>
      [...sites.values()]
        .filter((hold) => hold.tabId === tabId)
        .map((hold) => [scope, hold] as const),
    );
  }

  /** The first detection wins, so two tabs on one site make one hold. */
  create(scope: string, hold: HeldSite): boolean {
    let sites = this.holds.get(scope);
    if (!sites) {
      sites = new Map();
      this.holds.set(scope, sites);
    }
    if (sites.has(hold.site)) return false;
    sites.set(hold.site, hold);
    this.cancelPending(hold.tabId, hold.site);
    return true;
  }

  /** Ends a hold; a person's clear also dismisses the responses received before it. */
  clear(scope: string, hold: HeldSite, byPerson = false): boolean {
    const sites = this.holds.get(scope);
    if (sites?.get(hold.site) !== hold) return false;
    sites.delete(hold.site);
    if (sites.size === 0) this.holds.delete(scope);
    if (byPerson) {
      for (const entry of this.classifying) {
        if (
          entry.site === hold.site &&
          (entry.scope === scope ||
            (entry.scope.startsWith("isolated:") && entry.threadId === hold.threadId))
        )
          entry.dismissed = true;
      }
      // What the person dismissed stops fencing actions; it still counts for other holds' releases.
      this.notify();
    }
    return true;
  }
}
