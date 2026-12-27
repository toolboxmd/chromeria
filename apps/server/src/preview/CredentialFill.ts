import {
  PreviewCredentialError,
  type PreviewAutomationFillCredentialInput,
  type PreviewAutomationFillCredentialResult,
  type PreviewCredentialReason,
} from "@t3tools/contracts/previewCredential";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import type { Frame, Locator } from "playwright-core";
import { getDomain } from "tldts";

import type { CredentialVault } from "./CredentialVault.ts";
import { ServerBrowserOperationError } from "./ServerBrowserPage.ts";

const DEFAULT_TIMEOUT_MS = 15_000;
const FILLABLE_INPUT_TYPES = new Set(["", "text", "email", "password", "tel", "number", "search"]);

// Refusals carry a fixed reason and the tab, never page data such as its origin.
const refused = (reason: PreviewCredentialReason, tabId?: string) => {
  const error = new PreviewCredentialError({ reason });
  return new ServerBrowserOperationError({
    tag: "PreviewCredentialError",
    message: error.message,
    detail: {
      reason,
      ...(tabId === undefined ? {} : { tabId }),
    },
  });
};

export const serverBrowserOnly = () => refused("serverBrowserOnly");

const hostOf = (uri: string) => {
  // Bitwarden stores bare hosts such as shopify.com as well as full URLs.
  const withScheme = /^[a-z][a-z0-9+.-]*:\/\//i.test(uri) ? uri : `https://${uri}`;
  try {
    const url = new URL(withScheme);
    if (url.protocol !== "https:" && url.protocol !== "http:") return undefined;
    return url.hostname.toLowerCase().replace(/\.$/, "") || undefined;
  } catch {
    return undefined;
  }
};

const isIpHost = (host: string) => host.startsWith("[") || /^\d+(?:\.\d+){3}$/.test(host);

// The registrable domain (eTLD+1) under the public suffix list, private suffixes such as
// github.io included. IP hosts, single-label hosts and public suffixes have none.
export const registrableDomain = (host: string): string | undefined =>
  isIpHost(host) || !host.includes(".")
    ? undefined
    : (getDomain(host, { allowPrivateDomains: true, extractHostname: false }) ?? undefined);

/**
 * Bitwarden's default base-domain match: the first item URI host whose registrable domain
 * equals the page host's, so www.example.com covers portal.example.com. Hosts without a
 * registrable domain match only exactly. Schemes and ports are not compared; the page must
 * be https on its own.
 */
export const matchingItemHost = (pageUrl: string, uris: ReadonlyArray<string>) => {
  const host = hostOf(pageUrl);
  if (host === undefined) return undefined;
  const domain = registrableDomain(host);
  return uris
    .map(hostOf)
    .find(
      (itemHost) =>
        itemHost !== undefined &&
        (host === itemHost || (domain !== undefined && registrableDomain(itemHost) === domain)),
    );
};

const vaultCall = async <A>(effect: Effect.Effect<A, PreviewCredentialError>, tabId: string) => {
  const result = await Effect.runPromise(Effect.result(effect));
  if (Result.isFailure(result)) throw refused(result.failure.reason, tabId);
  return result.success;
};

const originOf = (frame: Frame) => {
  try {
    return new URL(frame.url()).origin;
  } catch {
    return "null";
  }
};

const FILLED_PLACEHOLDER = "[filled credential]";
const HTML_ENTITIES: Readonly<Record<string, string>> = {
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  '"': "&quot;",
  "'": "&apos;",
};

/** One character as plain text, or as JSON, HTML, a URL or the accessibility tree's YAML writes it. */
const characterPattern = (character: string) => {
  const json = JSON.stringify(character).slice(1, -1);
  const hex = character.codePointAt(0)!.toString(16);
  const percent = Array.from(
    new TextEncoder().encode(character),
    (byte) => `%${byte.toString(16).padStart(2, "0")}`,
  ).join("");
  const forms = [
    percent,
    percent.toUpperCase(),
    json,
    // JSON inside JSON.
    JSON.stringify(json).slice(1, -1),
    `\\u${hex.padStart(4, "0")}`,
    `&#${character.codePointAt(0)};`,
    `&#x${hex};`,
    `&#x${hex.toUpperCase()};`,
    ...(HTML_ENTITIES[character] === undefined ? [] : [HTML_ENTITIES[character]]),
    ...(character === "'" ? ["''"] : []),
    ...(character === " " ? ["+"] : []),
    character,
  ];
  // Longest first: a bare & must not match the start of &amp;.
  const ordered = [...new Set(forms)].toSorted((left, right) => right.length - left.length);
  return `(?:${ordered.map((form) => form.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("|")})`;
};

/** Reply fields that carry text from the page. The rest, such as ids and fixed codes, is the server's. */
const PAGE_TEXT_FIELDS = new Set([
  "accessibilityTree",
  "defaultValue",
  "description",
  "error",
  "errorText",
  "finalUrl",
  "html",
  "message",
  "selected",
  "site",
  "source",
  "text",
  "title",
  "url",
  "visibleText",
]);

/**
 * Replaces every filled value in a browser reply's page text. What a page script returned sits
 * under a `value` key and is masked whole, object keys included.
 */
const compileMask = (values: readonly string[]) => {
  // Avoid constructing an unbounded pattern. V8 may also reject it lazily on first use.
  if (values.reduce((n, value) => n + value.length, 0) > 8192) return null;
  try {
    const pattern = new RegExp(
      values.map((value) => Array.from(value, characterPattern).join("")).join("|"),
      "g",
    );
    pattern.test("");
    return pattern;
  } catch {
    return null;
  }
};

const masks = new WeakMap<Set<string>, { values: string[]; pattern: RegExp | null }>();
export const maskFilledValues = <A>(result: A, values: Iterable<string>): A => {
  const ordered = [...new Set(values)].filter(Boolean).toSorted((a, b) => b.length - a.length);
  if (!ordered.length) return result;
  const cached = values instanceof Set ? masks.get(values) : undefined;
  const filled =
    cached &&
    cached.values.length === ordered.length &&
    ordered.every((value, i) => value === cached.values[i])
      ? cached.pattern
      : compileMask(ordered);
  if (values instanceof Set && (!cached || cached.pattern !== filled))
    masks.set(values, { values: ordered, pattern: filled });
  const mask = (value: unknown, fromPage: boolean): unknown => {
    if (typeof value === "string") {
      if (!fromPage) return value;
      try {
        return filled ? value.replace(filled, FILLED_PLACEHOLDER) : FILLED_PLACEHOLDER;
      } catch {
        return FILLED_PLACEHOLDER;
      }
    }
    if (Array.isArray(value)) return value.map((entry) => mask(entry, fromPage));
    if (typeof value !== "object" || value === null) return value;
    const prototype = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) return value;
    return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => {
        if (fromPage) return [mask(key, true), mask(entry, true)];
        // A failed reply's `error` is an object with fields of its own.
        const nested = typeof entry === "object" && !Array.isArray(entry);
        // A `reason` is a one-word code or a sentence that can quote the page.
        const sentence = key === "reason" && typeof entry === "string" && entry.includes(" ");
        return [
          key,
          mask(entry, key === "value" || sentence || (PAGE_TEXT_FIELDS.has(key) && !nested)),
        ];
      }),
    );
  };
  return mask(result, false) as A;
};

/**
 * Fills one input from the vault. The value is read only after the input's own
 * frame proved to be an https page of the item's sites, and is written only if
 * that frame still shows the same origin.
 */
export const fillCredential = async (input: {
  readonly tabId: string;
  readonly vault: CredentialVault["Service"];
  readonly request: PreviewAutomationFillCredentialInput;
  readonly locate: (locator: string) => Locator;
  /** Runs just before the value enters the page, and may refuse. */
  readonly beforeTyping?: () => Promise<void>;
  /** Collects each typed password or code, for `maskFilledValues`. */
  readonly filledValues?: Set<string>;
}): Promise<PreviewAutomationFillCredentialResult> => {
  const { request, tabId } = input;
  const timeout = request.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  const handle = await input.locate(request.locator).elementHandle({ timeout });
  if (handle === null)
    throw new ServerBrowserOperationError({
      tag: "PreviewAutomationInvalidSelectorError",
      message: "No element matches this locator. Take a fresh snapshot and use its locator.",
    });
  try {
    const target = await handle.evaluate((element) => ({
      tag: element.localName,
      type: element.localName === "input" ? (element.getAttribute("type") ?? "").toLowerCase() : "",
    }));
    const fillable =
      target.tag === "textarea" ||
      (target.tag === "input" && FILLABLE_INPUT_TYPES.has(target.type));
    if (!fillable || !(await handle.isEditable())) {
      throw new ServerBrowserOperationError({
        tag: "PreviewAutomationTargetNotEditableError",
        message: "The target is not an enabled text input, so no credential was read.",
      });
    }
    const frame = await handle.ownerFrame();
    if (frame === null) throw refused("fillFailed", tabId);
    const origin = originOf(frame);
    if (!frame.url().startsWith("https:")) throw refused("insecureOrigin", tabId);
    const uris = await vaultCall(input.vault.uris(request.item), tabId);
    // The result names this vault host, never the live page.
    const site = matchingItemHost(frame.url(), uris);
    if (site === undefined) throw refused("originMismatch", tabId);
    const value = await vaultCall(input.vault.read(request.item, request.field), tabId);
    // The page may have navigated or moved the input while the vault answered.
    if (frame.isDetached() || originOf(frame) !== origin || (await handle.ownerFrame()) !== frame)
      throw refused("originMismatch", tabId);
    await input.beforeTyping?.();
    if (request.field !== "username") input.filledValues?.add(value);
    try {
      await handle.fill(value, { timeout });
    } catch {
      // Playwright's message and call log can quote the value.
      throw refused("fillFailed", tabId);
    }
    const verified = await handle.inputValue({ timeout }).then(
      (shown) => shown === value,
      () => false,
    );
    if (!verified) throw refused("fillFailed", tabId);
    return { filled: true, item: request.item, field: request.field, site, tabId };
  } finally {
    void handle.dispose().catch(() => undefined);
  }
};
