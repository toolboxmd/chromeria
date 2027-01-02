import {
  cookieMirrorKey,
  type CookieMirrorBatch,
  type CookieMirrorMutation,
  type MirrorCookie,
} from "@t3tools/contracts/browserCookieMirror";
import {
  cdpCookieMirrorStore,
  cdpMirrorCookies,
  isAntiBotVerdictCookie,
  mirrorCookieSignature,
} from "@t3tools/shared/browserCookieMirror";

import type { ServerBrowserContexts } from "./ServerBrowserContexts.ts";
import type { ProfileRemovals, ServerCookieMirrorRemovals } from "./ServerCookieMirrorRemovals.ts";
import type { BrowserContext, CDPSession } from "playwright-core";
import type { CookieMirrorStore } from "@t3tools/shared/browserCookieMirror";

/** A stored signature no real cookie has: the profile removed this desktop cookie itself. */
const REMOVED_HERE = "\u0000removed-here";

type MirrorContexts = Pick<ServerBrowserContexts, "contextFor" | "openContextFor" | "reservedPage">;

interface PendingMutation {
  readonly mutation: CookieMirrorMutation;
  /** A value the desktop had not sent before came earlier in the wait, so it wins as if applied. */
  readonly fresh: boolean;
}

const mutationKey = (mutation: CookieMirrorMutation) =>
  cookieMirrorKey(mutation.type === "set" ? mutation.cookie : mutation.key);

/**
 * Borrows each persistent context's reserved page: it owns only its CDP
 * session, never the page, and re-attaches after the page or session goes.
 */
export class ServerCookieMirror {
  private readonly stores = new WeakMap<
    BrowserContext,
    { readonly cdp: CDPSession; readonly store: CookieMirrorStore }
  >();
  /**
   * Per profile and cookie key: the signature the desktop last sent and the one
   * the profile stored for it. Outlives context restarts, not server restarts.
   */
  private readonly mirrored = new Map<
    string,
    Map<string, { readonly sent: string; readonly stored: string | undefined }>
  >();
  /** Verdict keys whose mirrored copy was already withdrawn, per profile. Process memory. */
  private readonly withdrawn = new Map<string, Set<string>>();
  /**
   * Per closed profile, the last mutation of each cookie key, delivered when the profile next
   * opens. Values stay in process memory: a desktop resends its cookies when it reconnects after
   * a restart. It does not resend removals, so `removals` keeps those.
   */
  private readonly pending = new Map<string, Map<string, PendingMutation>>();
  private readonly contexts: MirrorContexts;
  /** Mirror batches and login imports touch the same jars, so they run one at a time. */
  private queue: Promise<unknown> = Promise.resolve();
  private readonly removals: Pick<ServerCookieMirrorRemovals, "write"> | undefined;
  private savedRemovals = "[]";
  private saving: Promise<unknown> = Promise.resolve();
  constructor(
    contexts: MirrorContexts,
    removals?: Pick<ServerCookieMirrorRemovals, "write">,
    undelivered: ProfileRemovals = [],
  ) {
    this.contexts = contexts;
    this.removals = removals;
    for (const { id, keys } of undelivered)
      this.pending.set(
        id,
        new Map(
          keys.map((key) => [
            cookieMirrorKey(key),
            { mutation: { type: "remove", key }, fresh: false },
          ]),
        ),
      );
    this.savedRemovals = JSON.stringify(this.pendingRemovals());
  }

  private pendingRemovals(): ProfileRemovals {
    return [...this.pending].flatMap(([id, waiting]) => {
      const keys = [...waiting.values()].flatMap(({ mutation }) =>
        mutation.type === "remove" ? [mutation.key] : [],
      );
      return keys.length > 0 ? [{ id, keys }] : [];
    });
  }

  /** Writes one at a time, each what is pending by then. */
  private saveRemovals(): Promise<void> {
    const save = async () => {
      const profiles = this.pendingRemovals();
      const serialized = JSON.stringify(profiles);
      if (this.removals === undefined || serialized === this.savedRemovals) return;
      await this.removals.write(profiles);
      this.savedRemovals = serialized;
    };
    const next = this.saving.then(save, save);
    this.saving = next.catch(() => undefined);
    return next;
  }

  private serialized<A>(run: () => Promise<A>): Promise<A> {
    const next = this.queue.then(run, run);
    this.queue = next.catch(() => undefined);
    return next;
  }

  private async attach(context: BrowserContext) {
    const existing = this.stores.get(context);
    if (existing) return existing;
    const page = await this.contexts.reservedPage(context);
    const cdp = await context.newCDPSession(page);
    const current = { cdp, store: cdpCookieMirrorStore(cdp) };
    cdp.on("close", () => {
      if (this.stores.get(context) === current) this.stores.delete(context);
    });
    this.stores.set(context, current);
    return current;
  }

  private async detachAfter(context: BrowserContext, cdp: CDPSession) {
    this.stores.delete(context);
    await cdp.detach().catch(() => undefined);
  }

  private async readAttached(context: BrowserContext, cdp: CDPSession) {
    try {
      return cdpMirrorCookies(await cdp.send("Storage.getCookies"), "skip");
    } catch {
      await this.detachAfter(context, cdp);
      // Protocol and schema errors may embed cookie values.
      throw new Error("Could not read browser profile cookies.");
    }
  }

  /** The profile's cookies, opaque partitions left out. Callers check the profile id first. */
  readProfile(profileId: string): Promise<ReadonlyArray<MirrorCookie>> {
    return this.serialized(async () => {
      const context = await this.contexts.contextFor(profileId);
      const attached = await this.attach(context);
      return this.readAttached(context, attached.cdp);
    });
  }

  /**
   * Writes a login import computed from `plan(current)`. The desktop's last-sent
   * signatures stay as they were, so the replay guard treats the import as a
   * change the profile made itself: a replay keeps it, a new desktop value wins.
   */
  writeProfile<A>(
    profileId: string,
    plan: (current: ReadonlyArray<MirrorCookie>) => {
      readonly mutations: ReadonlyArray<CookieMirrorMutation>;
      readonly result: A;
    },
  ): Promise<A> {
    return this.serialized(async () => {
      const context = await this.contexts.contextFor(profileId);
      const attached = await this.attach(context);
      const { mutations, result } = plan(await this.readAttached(context, attached.cdp));
      try {
        await attached.store.apply(mutations);
      } catch (error) {
        await this.detachAfter(context, attached.cdp);
        throw error;
      }
      // An absent cookie normally lets a replay restore it; one the import deleted must stay gone.
      const mirrored = this.mirrored.get(profileId);
      for (const mutation of mutations) {
        if (mutation.type !== "remove") continue;
        const key = cookieMirrorKey(mutation.key);
        const last = mirrored?.get(key);
        if (last !== undefined) mirrored!.set(key, { sent: last.sent, stored: REMOVED_HERE });
      }
      return result;
    });
  }

  /** Succeeds with the context written to, or undefined when the closed profile gets it later. */
  apply(batch: CookieMirrorBatch): Promise<BrowserContext | undefined> {
    return this.serialized(async () => {
      const profileId = batch.profile.id;
      for (
        let opening = this.contexts.openContextFor(profileId);
        opening !== undefined;
        opening = this.contexts.openContextFor(profileId)
      ) {
        const context = await opening.catch(() => undefined);
        if (context === undefined) continue;
        try {
          await this.deliver(profileId, context, batch.mutations);
        } catch (error) {
          this.keepRemovals(profileId);
          throw error;
        }
        return context;
      }
      this.buffer(profileId, batch.mutations);
      // Accepting the batch ends the desktop's own record of its removals.
      await this.saveRemovals();
      return undefined;
    });
  }

  /**
   * Delivers what a closed profile missed. Succeeds with whether there was anything. Runs outside
   * the queue: a queued read or write may itself be waiting for this profile to open.
   */
  async flush(profileId: string, context: BrowserContext): Promise<boolean> {
    if (!this.pending.has(profileId)) return false;
    await this.deliver(profileId, context);
    return true;
  }

  /** Forgets undelivered cookies, for a profile whose data the person clears. */
  async discard(profileId: string) {
    this.pending.delete(profileId);
    await this.saveRemovals();
  }

  private buffer(profileId: string, mutations: ReadonlyArray<CookieMirrorMutation>) {
    const pending = this.pending.get(profileId) ?? new Map<string, PendingMutation>();
    for (const mutation of mutations) {
      // Never applied, so it must not replace a waiting withdrawal of the same verdict.
      if (mutation.type === "set" && isAntiBotVerdictCookie(mutation.cookie.name)) continue;
      const key = mutationKey(mutation);
      const fresh =
        pending.get(key)?.fresh === true ||
        (mutation.type === "set" &&
          mirrorCookieSignature(mutation.cookie) !== this.mirrored.get(profileId)?.get(key)?.sent);
      pending.delete(key);
      pending.set(key, { mutation, fresh });
    }
    if (pending.size > 0) this.pending.set(profileId, pending);
  }

  /**
   * The desktop resends every cookie after a failed batch, but not a removal it saw accepted. A
   * cookie Chrome refuses must not stay here and fail each later batch.
   */
  private keepRemovals(profileId: string) {
    const waiting = this.pending.get(profileId);
    if (waiting === undefined) return;
    const removals = [...waiting].filter(([, { mutation }]) => mutation.type === "remove");
    if (removals.length > 0) this.pending.set(profileId, new Map(removals));
    else this.pending.delete(profileId);
  }

  private async deliver(
    profileId: string,
    context: BrowserContext,
    mutations?: ReadonlyArray<CookieMirrorMutation>,
  ) {
    const waiting = this.pending.get(profileId);
    if (waiting !== undefined) {
      await this.applyMutations(
        profileId,
        context,
        [...waiting.values()].map(({ mutation }) => mutation),
        new Set([...waiting].flatMap(([key, { fresh }]) => (fresh ? [key] : []))),
      );
      // A failed delivery keeps them for the next batch or launch.
      if (this.pending.get(profileId) === waiting) this.pending.delete(profileId);
      // A removal left on disk is only repeated after a restart.
      await this.saveRemovals().catch(() => undefined);
    }
    if (mutations !== undefined) await this.applyMutations(profileId, context, mutations);
  }

  private async applyMutations(
    profileId: string,
    context: BrowserContext,
    requested: ReadonlyArray<CookieMirrorMutation>,
    fresh: ReadonlySet<string> = new Set(),
  ) {
    const attached = await this.attach(context);
    let withdrawn = this.withdrawn.get(profileId);
    if (!withdrawn) {
      withdrawn = new Set();
      this.withdrawn.set(profileId, withdrawn);
    }
    let mirrored = this.mirrored.get(profileId);
    if (!mirrored) {
      mirrored = new Map();
      this.mirrored.set(profileId, mirrored);
    }
    try {
      // Reconnects and resyncs replay the desktop's cookies. A replay must not
      // clobber a cookie the profile changed itself, such as an agent-tab login.
      const read = async () =>
        new Map(
          cdpMirrorCookies(await attached.cdp.send("Storage.getCookies"), "skip").map((cookie) => [
            cookieMirrorKey(cookie),
            mirrorCookieSignature(cookie),
          ]),
        );
      const current = await read();
      const mutations = requested.filter((mutation) => {
        // A desktop built before verdicts stopped travelling still sends them.
        if (mutation.type === "set" && isAntiBotVerdictCookie(mutation.cookie.name)) return false;
        // The one-time withdrawal of a mirrored verdict is applied once; a replay after a lost
        // acknowledgement must not delete a verdict the profile earned since.
        if (mutation.type === "remove" && isAntiBotVerdictCookie(mutation.key.name)) {
          const key = cookieMirrorKey(mutation.key);
          return !withdrawn.has(key);
        }
        const key = mutationKey(mutation);
        const last = mirrored.get(key);
        const changedHere =
          last !== undefined &&
          (current.has(key) ? current.get(key) !== last.stored : last.stored === REMOVED_HERE);
        return (
          !changedHere ||
          fresh.has(key) ||
          (mutation.type === "set" && mirrorCookieSignature(mutation.cookie) !== last.sent)
        );
      });
      // Each withdrawal is marked once it is applied, so a failed delivery retries only
      // the ones that did not happen.
      const withdrawals = mutations.flatMap((mutation) =>
        mutation.type === "remove" && isAntiBotVerdictCookie(mutation.key.name) ? [mutation] : [],
      );
      for (const withdrawal of withdrawals) {
        await attached.store.apply([withdrawal]);
        withdrawn.add(cookieMirrorKey(withdrawal.key));
      }
      await attached.store.apply(
        mutations.filter(
          (mutation) => !(withdrawals as ReadonlyArray<typeof mutation>).includes(mutation),
        ),
      );
      const stored = mutations.length > 0 ? await read() : current;
      for (const mutation of mutations)
        if (mutation.type === "set") {
          const key = cookieMirrorKey(mutation.cookie);
          mirrored.set(key, {
            sent: mirrorCookieSignature(mutation.cookie),
            stored: stored.get(key),
          });
        } else mirrored.delete(cookieMirrorKey(mutation.key));
    } catch (error) {
      await this.detachAfter(context, attached.cdp);
      throw error;
    }
  }
}
