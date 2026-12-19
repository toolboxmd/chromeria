// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-date, effecttsgo/global-timers -- Playwright callbacks run outside the Effect runtime.

import {
  type BrowserRecordingFrameRate,
  PreviewWatchError,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
  type PreviewAutomationClickInput,
  type PreviewAutomationConsoleEntry,
  type PreviewAutomationDragInput,
  type PreviewAutomationEvaluateInput,
  type PreviewAutomationHoverInput,
  type PreviewAutomationNetworkEntry,
  type PreviewAutomationPressInput,
  type PreviewAutomationScrollInput,
  type PreviewAutomationSelectInput,
  type PreviewAutomationSelectResult,
  type PreviewAutomationSnapshot,
  type PreviewAutomationSnapshotMetadata,
  type PreviewAutomationSnapshotStage,
  type PreviewAutomationTypeInput,
  type PreviewAutomationUploadInput,
  type PreviewAutomationWaitForInput,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { constVoid } from "effect/Function";
import type { CDPSession, ConsoleMessage, Frame, Locator, Page } from "playwright-core";
import * as NodeCrypto from "node:crypto";
import * as NodeUtil from "node:util";
import { previewViewportSize } from "./ServerBrowserContexts.ts";
import * as HumanInput from "./HumanInput.ts";
import { BrowserControlInterrupted } from "./SessionControl.ts";

const isBrowserControlInterrupted = Schema.is(BrowserControlInterrupted);

const MAX_EVALUATION_BYTES = 64_000;
const MAX_VISIBLE_TEXT_LENGTH = 20_000;
const MAX_SCREENSHOT_WIDTH = 1280;
// Two attempts must fit in a snapshot's 10-second deadline.
const SCREENSHOT_TIMEOUT_MS = 3_000;
// Bound isolated-world JPEG shrinking so a JS dialog or busy page falls back instead of dropping stills.
const SHRINK_STILL_TIMEOUT_MS = 500;
const WAIT_POLL_MS = 100;
export const DIAGNOSTIC_BUFFER_LIMIT = 200;

export class ServerBrowserOperationError extends Schema.TaggedError<ServerBrowserOperationError>()(
  "ServerBrowserOperationError",
  {
    tag: Schema.String,
    message: Schema.String,
    detail: Schema.optional(Schema.Unknown),
    cause: Schema.optional(Schema.Defect()),
  },
) {}

const isServerBrowserOperationError = Schema.is(ServerBrowserOperationError);

const isWatchError = Schema.is(PreviewWatchError);
export const toOperationError = (
  cause: unknown,
  timeoutMs?: number,
): ServerBrowserOperationError => {
  if (isWatchError(cause))
    return new ServerBrowserOperationError({
      tag: "PreviewWatchError",
      message: cause.message,
      detail: { reason: cause.reason },
    });
  if (isBrowserControlInterrupted(cause))
    return new ServerBrowserOperationError({
      tag: "PreviewAutomationControlInterruptedError",
      message: cause.message,
      detail: cause.reason,
    });
  if (isServerBrowserOperationError(cause)) return cause;
  const message = cause instanceof Error ? cause.message : String(cause);
  const firstLine = message.split("\n")[0] ?? message;
  if (cause instanceof Error && cause.name === "TimeoutError") {
    return new ServerBrowserOperationError({
      tag: "PreviewAutomationTimeoutError",
      message: withActionabilityReason(firstLine, cause),
      detail: timeoutMs === undefined ? undefined : { timeoutMs },
    });
  }
  if (/while parsing selector|Unknown engine|Unexpected token/i.test(message)) {
    return new ServerBrowserOperationError({
      tag: "PreviewAutomationInvalidSelectorError",
      message: firstLine,
    });
  }
  if (/not an <input>|not editable|not an editable/i.test(message)) {
    return new ServerBrowserOperationError({
      tag: "PreviewAutomationTargetNotEditableError",
      message: firstLine,
    });
  }
  return new ServerBrowserOperationError({
    tag: "PreviewAutomationExecutionError",
    message: firstLine,
  });
};

/** Playwright puts why an element was not actionable in its call log, below the first line. */
const withActionabilityReason = (message: string, cause: Error) => {
  // Playwright dims call-log lines with ANSI escapes when colour is on.
  const reason = NodeUtil.stripVTControlCharacters(cause.message)
    .split("\n")
    .map((line) => line.trim())
    .findLast((line) => line.startsWith("- element is "))
    ?.slice(2);
  return reason === undefined ? message : `${message} Playwright last saw: ${reason}.`;
};

const DEFAULT_TIMEOUT_MS = 15_000;
const TARGET_COUNT_MS = 250;
const MAX_TARGET_CHARS = 200;

const pageRefs = new WeakMap<Page, { generation: string; refs: Map<string, string> }>();
// A compact runtime namespace prevents old refs from aliasing after a server restart.
const refNamespace = NodeCrypto.randomUUID().slice(0, 8);
let snapshotSequence = 0;
const nextRefGeneration = () => `${refNamespace}-${(++snapshotSequence).toString(36)}`;

/** A takeover revokes previously issued refs even when the document stays unchanged. */
export const invalidateRefs = (page: Page) => {
  const state = pageRefs.get(page);
  if (state) {
    state.generation = nextRefGeneration();
    state.refs.clear();
  }
};

const refsFor = (page: Page) => {
  let state = pageRefs.get(page);
  if (!state) {
    state = { generation: nextRefGeneration(), refs: new Map<string, string>() };
    pageRefs.set(page, state);
    page.on("framenavigated", () => invalidateRefs(page));
    page.on("framedetached", () => invalidateRefs(page));
  }
  return state;
};

export const targetLocator = (
  page: Page,
  input: { readonly locator?: string | undefined; readonly selector?: string | undefined },
): Locator | null => {
  const selector = input.locator ?? input.selector;
  if (selector === undefined) return null;
  const engines = selector.replace(
    /\\.|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`/g,
    " ",
  );
  if (/(?:^|>>)\s*\*?aria-ref\s*=/.test(engines)) {
    const ref = /^\s*aria-ref\s*=\s*(\S+)\s*$/.exec(selector)?.[1];
    const nativeRef = ref === undefined ? undefined : pageRefs.get(page)?.refs.get(ref);
    if (nativeRef === undefined) {
      throw new ServerBrowserOperationError({
        tag: "PreviewAutomationInvalidSelectorError",
        message:
          "This element ref is stale or belongs to another tab. Take a fresh snapshot and use its locator.",
        detail: { staleRef: true },
      });
    }
    return page.locator(`aria-ref=${nativeRef}`);
  }
  // Playwright's strict locators reject ambiguous controls rather than acting on row one.
  return page.locator(selector);
};

/** Present on public pages: the pacing source and where the tab's pointer last was. */
export interface HumanInputPlan {
  readonly pacing: HumanInput.HumanPacing;
  readonly from: HumanInput.Point;
  /** Date.now() time by which the whole call must answer. */
  readonly deadline: number;
}

const TRAVEL_BUDGET_MS = 1_500;

/** Travels the pointer to a spot inside the target's box, as a hand would. */
const travel = async (
  page: Page,
  box: {
    readonly x: number;
    readonly y: number;
    readonly width: number;
    readonly height: number;
  } | null,
  fallback: HumanInput.Point,
  human: HumanInputPlan,
  timeout: () => number,
  authorize: Authorize,
) => {
  const point = box ? HumanInput.pointInBox(box, human.pacing.random) : fallback;
  // A hidden tab acknowledges each move only on its next frame, about once a second,
  // so the path stops at its budget and finishes with one move onto the target.
  const budget =
    Date.now() + Math.min(TRAVEL_BUDGET_MS, timeout() / 4, (human.deadline - Date.now()) / 4);
  // Each move is a send, so each one is authorized: a takeover or expiry stops the path.
  for (const step of HumanInput.pointerPath(human.from, point, human.pacing.random)) {
    await authorize();
    if (Date.now() >= budget) {
      await page.mouse.move(point.x, point.y);
      break;
    }
    await page.mouse.move(step.x, step.y);
  }
  return { point, box };
};

export type PointerReporter = (
  point: { readonly x: number; readonly y: number },
  phase: "move" | "click",
) => Promise<void>;
const noPointer: PointerReporter = async () => {};
/** Native callers carry their original invocation; ordinary local helpers have none. */
type Authorize = () => Promise<void>;
const noAuthorization: Authorize = async () => {};

// Locator.scrollIntoViewIfNeeded resolves its node once and fails when the page replaces it; the
// input actions after it re-resolve, so the scroll does too, within the same timeout.
const DETACHED = /^locator\.scrollIntoViewIfNeeded: Element is not attached to the DOM(?:\n|$)/;

const scrollIntoView = async (locator: Locator, timeout: number) => {
  const deadline = Date.now() + timeout;
  for (;;) {
    try {
      return await locator.scrollIntoViewIfNeeded({ timeout: Math.max(1, deadline - Date.now()) });
    } catch (cause) {
      if (!(cause instanceof Error && DETACHED.test(cause.message)) || Date.now() >= deadline) {
        throw cause;
      }
    }
  }
};

const targetPoint = async (
  page: Page,
  locator: Locator | null,
  input: { readonly x?: number | undefined; readonly y?: number | undefined },
  timeout: () => number,
  authorize: Authorize,
) => {
  if (locator === null) return { point: { x: input.x ?? 0, y: input.y ?? 0 }, box: null };
  await authorize();
  await scrollIntoView(locator, timeout());
  await authorize();
  const box = await locator.boundingBox({ timeout: timeout() });
  if (box) return { point: { x: box.x + box.width / 2, y: box.y + box.height / 2 }, box };
  const viewport = previewViewportSize(page);
  return {
    point: { x: (viewport?.width ?? 0) / 2, y: (viewport?.height ?? 0) / 2 },
    box: null,
  };
};

const SNAPSHOT_SCRIPT = `(() => {
  return {
    url: location.href,
    title: document.title,
    loading: document.readyState !== "complete",
    visibleText: document.body?.innerText || "",
  };
})()`;

const MASKED_VALUE = "••••••••";

/**
 * A `data:` URL carries its content, which can be a whole file, and URLs and diagnostics
 * reach tool results and provider logs. Keeps only the media type: the payload can hold any
 * character and parameters are page-chosen too.
 */
export const withoutDataPayload = (url: string) => {
  // Read the scheme as a browser would: it ignores leading controls and spaces, and tabs and
  // newlines anywhere. A snapshot's YAML value may be quoted and escaped; an escape that isn't a
  // tab or newline still decodes to something that can't start a scheme.
  const value = url
    .replace(/^["']/, "")
    .replace(/\\(x[\da-f]{2}|u[\da-f]{4}|.)/gi, (_escape, code: string) =>
      code.length > 1
        ? String.fromCharCode(Number.parseInt(code.slice(1), 16))
        : ({ t: "\t", n: "\n", r: "\r", '"': '"', "\\": "\\" }[code] ?? "\u0001"),
    )
    .replace(/[\t\n\r]/g, "")
    .replace(/^[\u0000-\u0020]+/, "");
  const parsed = /^data:([^,;]*)/i.exec(value);
  if (!parsed) return url;
  const type = parsed[1]!.trim();
  const mediaType = /^[\w.+-]{1,64}\/[\w.+-]{1,64}$/.test(type) ? type : "";
  return `data:${mediaType},…`;
};

const isConsoleApiMessage = (message: ConsoleMessage) =>
  message.args().length > 0 ||
  (message as { readonly _event?: { readonly chromeriaConsoleApi?: boolean } })._event
    ?.chromeriaConsoleApi === true;

/**
 * Chromium's own console messages, which carry no arguments, quote `data:` URLs whole, as in a
 * blocked navigation or a CSP violation. Everything after the first one goes, since Chromium
 * accepts any type and a payload can hold any character. What a page logs itself is its own
 * text, like anything else it shows, so it stays.
 */
export const consoleText = (message: ConsoleMessage) =>
  isConsoleApiMessage(message)
    ? message.text()
    : message.text().replace(/(?<![a-z\d])data:[^,;]*[,;][\s\S]*/i, withoutDataPayload);

// Split on LF alone: a value keeps any U+2028 that a multiline regex would treat as a line end.
const withoutTreeDataPayloads = (tree: string) =>
  tree
    .split("\n")
    .map((line) => {
      const url = /^(\s*- \/url: )(.*)$/s.exec(line);
      return url ? url[1] + withoutDataPayload(url[2]!) : line;
    })
    .join("\n");

// The broker waits 15s for the host; a snapshot, retry included, answers well before.
const SNAPSHOT_TIMEOUT_MS = 10_000;
const FRAME_ANSWER_MS = 1_000;

// Include password and CSS-masked text in open shadow roots, normalized like accessible text.
const DOTTED_SCRIPT = `(() => {
  const values = [];
  const visit = (root) => {
    for (const element of root.querySelectorAll("*")) {
      if (element.shadowRoot) visit(element.shadowRoot);
      const field = element.localName === "input" || element.localName === "textarea";
      if (!field && !element.isContentEditable) continue;
      if (field && !element.value && !element.defaultValue) continue;
      if (element.type !== "password") {
        const dots = getComputedStyle(element).getPropertyValue("-webkit-text-security");
        if (dots === "none" || dots === "") continue;
      }
      // Raw as page text shows it, and normalized as the tree does.
      for (const value of field ? [element.value, element.defaultValue] : [element.textContent ?? ""])
        values.push(value, value.replace(/[\\u200b\\u00ad]/g, "").trim().replace(/\\s+/g, " "));
    }
  };
  visit(document);
  return [...new Set(values.filter((value) => value.trim()))];
})()`;

const pageChanged = () =>
  new ServerBrowserOperationError({
    tag: "PreviewAutomationExecutionError",
    message: "The page changed while capturing its snapshot. Take another snapshot.",
  });

type SnapshotStage = typeof PreviewAutomationSnapshotStage.Type;

/**
 * Running stages are counted, since a retry can overlap the previous attempt's unanswered
 * screenshot. A stage whose own timeout fired has stopped running but is still the cause.
 */
interface SnapshotStages {
  readonly running: Map<SnapshotStage, number>;
  readonly timedOut: Set<SnapshotStage>;
}

const snapshotTimedOut = (stages?: SnapshotStages) =>
  new ServerBrowserOperationError({
    tag: "PreviewAutomationTimeoutError",
    message: `Snapshot capture timed out after ${SNAPSHOT_TIMEOUT_MS}ms. Try the snapshot again.`,
    detail: {
      timeoutMs: SNAPSHOT_TIMEOUT_MS,
      pendingStages: stages ? [...new Set([...stages.timedOut, ...stages.running.keys()])] : [],
    },
  });

const frameUnanswered = () =>
  new ServerBrowserOperationError({
    tag: "PreviewAutomationTimeoutError",
    message: `A frame on the page didn't answer within ${FRAME_ANSWER_MS}ms, so its content couldn't be checked for hidden values. Try the snapshot again.`,
    detail: { timeoutMs: FRAME_ANSWER_MS, pendingStages: ["frames"] },
  });

const isTimeout = (cause: unknown) => cause instanceof Error && cause.name === "TimeoutError";

const VALUE_TOO_LONG = "A password field holds a value too long to hide, so no snapshot was taken.";

/** Reuse one CDP session per out-of-process frame across snapshots. */
const frameSessions = new WeakMap<Frame, Promise<CDPSession>>();

/** Returns undefined on failure or frame timeout. */
const answered = <A>(promise: Promise<A>) => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<undefined>((resolve) => {
    timer = setTimeout(() => resolve(undefined), FRAME_ANSWER_MS);
  });
  return Promise.race([promise.catch(() => undefined), late]).finally(() => clearTimeout(timer));
};

/**
 * Reads dotted values in isolated worlds through each frame's own CDP session, so page script cannot
 * change them; an unattachable frame is read in the page's world instead. `read` gives each reader's
 * values or undefined, and fails if the page's frames don't answer or change.
 */
const openReaders = async (page: Page, cdp: CDPSession, authorize: Authorize) => {
  const frames = page.frames();
  const owners = new Map<Frame, CDPSession | null | undefined>(
    await Promise.all(
      frames.map(async (frame) => {
        if (frame === page.mainFrame()) return [frame, cdp] as const;
        await authorize();
        const session = frameSessions.get(frame) ?? page.context().newCDPSession(frame);
        frameSessions.set(frame, session);
        try {
          return [frame, await session] as const;
        } catch (cause) {
          frameSessions.delete(frame);
          // CdpRelay supports only the page; other refusals fall back to the parent session, failing if the frame is absent.
          const desktop = String(cause).includes("Only this preview tab's page can be attached");
          return [frame, desktop ? null : undefined] as const;
        }
      }),
    ),
  );
  const ownerOf = (frame: Frame): CDPSession | null => {
    const owner = owners.get(frame);
    if (owner !== undefined) return owner;
    const parent = frame.parentFrame();
    return parent ? ownerOf(parent) : null;
  };
  const sessionReader = (frame: Frame, session: CDPSession) => {
    const owned = frames.filter((each) => ownerOf(each) === session);
    const open = async () => {
      await authorize();
      const { frameTree } = await session.send("Page.getFrameTree");
      const ids = (node: typeof frameTree): Array<string> => [
        node.frame.id,
        ...(node.childFrames ?? []).flatMap(ids),
      ];
      // A frame Playwright knows but this session doesn't would go unread.
      if (ids(frameTree).length !== owned.length) throw pageChanged();
      return Promise.all(
        ids(frameTree).map(async (frameId) => {
          await authorize();
          const world = await session.send("Page.createIsolatedWorld", {
            frameId,
            worldName: "t3-preview",
          });
          return world.executionContextId;
        }),
      );
    };
    let contexts: ReturnType<typeof open> | undefined;
    const read = async () => {
      const values = (contexts ??= open()).then((ids) =>
        Promise.all(
          ids.map(async (contextId) => {
            await authorize();
            const { result, exceptionDetails } = await session.send("Runtime.evaluate", {
              contextId,
              expression: DOTTED_SCRIPT,
              returnByValue: true,
            });
            if (exceptionDetails) throw pageChanged();
            return result.value as Array<string>;
          }),
        ),
      );
      try {
        return (await values).flat();
      } catch (cause) {
        // The frame may have moved to another process; the next snapshot opens a new session.
        if (session !== cdp) {
          frameSessions.delete(frame);
          void session.detach().catch(constVoid);
        }
        throw cause;
      }
    };
    return {
      frames: owned,
      read,
      firstContextId: () =>
        contexts?.then(
          (ids) => ids[0],
          () => undefined,
        ),
    };
  };
  const mainReader = sessionReader(page.mainFrame(), cdp);
  const readers = [
    mainReader,
    ...frames.flatMap((frame) => {
      const owner = owners.get(frame);
      if (owner) return owner === cdp ? [] : [sessionReader(frame, owner)];
      const own = async () => {
        await authorize();
        return frame.evaluate(DOTTED_SCRIPT) as Promise<Array<string>>;
      };
      return ownerOf(frame) === null ? [{ frames: [frame], read: own }] : [];
    }),
  ];
  return {
    readers,
    mainContextId: () => mainReader.firstContextId(),
    read: async (before?: ReadonlyArray<unknown>) => {
      await authorize();
      const now = page.frames();
      if (now.length !== frames.length || now.some((frame, i) => frame !== frames[i])) {
        throw pageChanged();
      }
      return Promise.all(
        readers.map((reader, i) => {
          if (i === 0) return reader.read().catch(() => Promise.reject(pageChanged()));
          return before && !before[i] ? undefined : answered(reader.read());
        }),
      );
    },
  };
};

/** Short values need word boundaries to avoid masking unrelated text. */
const dottedPattern = (values: ReadonlyArray<string>) => {
  const sources = values
    .flatMap((value) => {
      const json = JSON.stringify(value).slice(1, -1);
      // Playwright writes control characters like JSON does, with \xNN for the unnamed ones.
      const quoted = value.replace(/[\\"\p{Cc}]/gu, (char) =>
        '\\"\b\f\n\r\t'.includes(char)
          ? JSON.stringify(char).slice(1, -1)
          : `\\x${char.charCodeAt(0).toString(16).padStart(2, "0")}`,
      );
      const forms = [value, json, quoted].flatMap((form) => [form, form.replaceAll("'", "''")]);
      return [...new Set(forms)].map((form) => ({ form, word: value.length < 4 }));
    })
    // Longest first, so a form inside another never leaves the rest showing.
    .toSorted((a, b) => b.form.length - a.form.length)
    .map(({ form, word }) => {
      const literal = form.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      return word ? `(?<![\\p{L}\\p{N}_])${literal}(?![\\p{L}\\p{N}_])` : literal;
    });
  if (sources.length === 0) return undefined;
  const pattern = new RegExp(sources.join("|"), "gu");
  try {
    // Force regex compilation for one-byte and two-byte strings now; size errors name every value.
    pattern.test("");
    pattern.test("\u2022");
  } catch {
    throw new ServerBrowserOperationError({
      tag: "PreviewAutomationExecutionError",
      message: VALUE_TOO_LONG,
    });
  }
  return pattern;
};

// Playwright single-quotes keys containing ': ' and leaves /.../ names unquoted. Recognize only its attributes so name text cannot spoof them.
const TREE_LINE =
  /^(\s*- '?[^\s"':]+)( "(?:[^"\\]|\\.)*"| \/(?:.*?\/)?)?((?: \[(?:active|checked(?:=mixed)?|disabled|expanded|level=\d+|pressed(?:=mixed)?|selected|ref=(?:f\d+)?e\d+|cursor=pointer|box=-?\d+,-?\d+,\d+,\d+)\])*'?)(:.*)?$/;

/** Preserve roles and attributes so refs work; unquoted /.../ names can make matches cross boundaries. */
const maskTree = (tree: string, dotted: RegExp) =>
  tree
    .split("\n")
    .map((line) => {
      const node = TREE_LINE.exec(line);
      const name = node?.[1]?.length ?? 0;
      const attributes = name + (node?.[2]?.length ?? 0);
      const end = attributes + (node?.[3]?.length ?? 0);
      const kept = (from: number, to: number) => to <= name || (from >= attributes && to <= end);
      return line.replace(dotted, (match: string, offset: number) =>
        kept(offset, offset + match.length) ? match : MASKED_VALUE,
      );
    })
    .join("\n");

/** Chromium sizes the capture, so the reported size is read from the PNG header. */
const pngSize = (base64: string) => {
  const header = Buffer.from(base64.slice(0, 32), "base64");
  return { width: header.readUInt32BE(16), height: header.readUInt32BE(20) };
};

const jpegSize = (base64: string) => {
  const bytes = Buffer.from(base64, "base64");
  if (bytes.length < 4 || bytes.readUInt16BE(0) !== 0xffd8)
    throw new Error("Invalid JPEG screenshot.");
  let offset = 2;
  while (offset < bytes.length) {
    if (bytes[offset++] !== 0xff) throw new Error("Invalid JPEG screenshot.");
    while (bytes[offset] === 0xff) offset++;
    const marker = bytes[offset++];
    if (marker === undefined || marker === 0xd9 || marker === 0xda) break;
    if (marker === 0x01 || (marker >= 0xd0 && marker <= 0xd7)) continue;
    if (offset + 2 > bytes.length) break;
    const length = bytes.readUInt16BE(offset);
    if (length < 2 || offset + length > bytes.length) break;
    if (marker >= 0xc0 && marker <= 0xcf && ![0xc4, 0xc8, 0xcc].includes(marker)) {
      if (length < 7) break;
      const height = bytes.readUInt16BE(offset + 3);
      const width = bytes.readUInt16BE(offset + 5);
      if (width && height) return { width, height };
      break;
    }
    offset += length;
  }
  throw new Error("Invalid JPEG screenshot.");
};

const scaledSize = (size: { readonly width: number; readonly height: number }, scale: number) =>
  scale < 1
    ? { width: Math.round(size.width * scale), height: Math.round(size.height * scale) }
    : size;

/**
 * A page's display ratio and CSS viewport, read in an isolated world since page script can
 * reassign `devicePixelRatio`, `innerWidth`, and `innerHeight` in its own, and its page zoom.
 */
const readPageMetrics = async (cdp: CDPSession) => {
  const { frameTree } = await cdp.send("Page.getFrameTree");
  const { executionContextId } = await cdp.send("Page.createIsolatedWorld", {
    frameId: frameTree.frame.id,
    worldName: "t3-preview-metrics",
  });
  let { cssVisualViewport } = await cdp.send("Page.getLayoutMetrics");
  // Desktop zoom applies asynchronously; bracket the CSS metrics to reject a torn read.
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const zoom = cssVisualViewport.zoom ?? 1;
    const { result } = await cdp.send("Runtime.evaluate", {
      expression: "({ ratio: devicePixelRatio, width: innerWidth, height: innerHeight })",
      contextId: executionContextId,
      returnByValue: true,
    });
    ({ cssVisualViewport } = await cdp.send("Page.getLayoutMetrics"));
    if ((cssVisualViewport.zoom ?? 1) === zoom) {
      const { ratio, width, height } = result.value as {
        readonly ratio: number;
        readonly width: number;
        readonly height: number;
      };
      return { ratio, width, height, zoom };
    }
  }
  throw new Error(
    "The page's zoom kept changing while the snapshot read its size. Try the snapshot again.",
  );
};

/** Runs in the page's own isolated world, as the server has no image library. */
const SHRINK_IMAGE = `async function (encoded, mimeType, width, height, quality) {
  const bytes =
    typeof Uint8Array.fromBase64 === "function"
      ? Uint8Array.fromBase64(encoded)
      : Uint8Array.from(atob(encoded), (char) => char.charCodeAt(0));
  const bitmap = await createImageBitmap(new Blob([bytes], { type: mimeType }));
  // Namespaced, as an XML document's createElement makes a plain element with no getContext.
  const canvas = document.createElementNS("http://www.w3.org/1999/xhtml", "canvas");
  canvas.width = width;
  canvas.height = height;
  const context = canvas.getContext("2d");
  context.imageSmoothingQuality = "high";
  context.drawImage(bitmap, 0, 0, width, height);
  bitmap.close();
  const prefix = "data:" + mimeType + ";base64,";
  const url = quality === undefined ? canvas.toDataURL(mimeType) : canvas.toDataURL(mimeType, quality);
  return url.slice(prefix.length);
}`;

const shrinkImage = async (
  cdp: CDPSession,
  encoded: string,
  mimeType: "image/png" | "image/jpeg",
  width: number,
  height: number,
  quality?: number,
  contextId?: number,
) => {
  const executionContextId =
    contextId ??
    (await (async () => {
      const { frameTree } = await cdp.send("Page.getFrameTree");
      const created = await cdp.send("Page.createIsolatedWorld", {
        frameId: frameTree.frame.id,
        worldName: "t3-preview-screenshot",
      });
      return created.executionContextId;
    })());
  const { result, exceptionDetails } = await cdp.send("Runtime.callFunctionOn", {
    functionDeclaration: SHRINK_IMAGE,
    executionContextId,
    arguments: [
      { value: encoded },
      { value: mimeType },
      { value: width },
      { value: height },
      ...(quality === undefined ? [] : [{ value: quality }]),
    ],
    awaitPromise: true,
    returnByValue: true,
  });
  if (exceptionDetails) throw new Error("The snapshot could not shrink its screenshot.");
  return result.value as string;
};

// Never pass a clip scale: Chromium mirrors the top-left of the page into a `backdrop-filter`
// in any capture it shrinks.
export const captureViewport = async (
  cdp: CDPSession,
  options: {
    readonly format: "png" | "jpeg";
    readonly quality?: number;
    readonly maxWidth?: number;
    readonly maxHeight?: number;
    readonly timeoutMs?: number;
  },
  authorize: Authorize = noAuthorization,
) => {
  // Without a recheck the capture starts at once, as upstream's callers expect.
  if (authorize !== noAuthorization) await authorize();
  const timeoutMs = options.timeoutMs ?? SCREENSHOT_TIMEOUT_MS;
  const deadline = performance.now() + timeoutMs;
  const capture = cdp.send("Page.captureScreenshot", {
    format: options.format,
    ...(options.quality === undefined ? {} : { quality: options.quality }),
  });
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () =>
        reject(
          new ServerBrowserOperationError({
            tag: "PreviewAutomationExecutionError",
            message:
              "The browser is not producing screenshot frames. For a desktop tab, show or restore the T3 Code window and try again.",
          }),
        ),
      timeoutMs,
    );
  });
  // Hidden native guests can leave CDP captures pending forever. This deadline also
  // releases a viewer's still-capture lock, which an agent snapshot may be waiting for.
  const { data } = await Promise.race([capture, expired]).finally(() => clearTimeout(timer));
  if (
    options.format !== "jpeg" ||
    (options.maxWidth === undefined && options.maxHeight === undefined)
  ) {
    return data;
  }
  let size: { readonly width: number; readonly height: number };
  try {
    size = jpegSize(data);
  } catch {
    return data;
  }
  const maxWidth = options.maxWidth ?? size.width;
  const maxHeight = options.maxHeight ?? size.height;
  if (size.width <= maxWidth && size.height <= maxHeight) {
    return data;
  }
  const shrinkBudgetMs = Math.min(SHRINK_STILL_TIMEOUT_MS, deadline - performance.now());
  if (shrinkBudgetMs <= 0) {
    return data;
  }
  const scale = Math.min(maxWidth / size.width, maxHeight / size.height);
  const width = Math.max(1, Math.round(size.width * scale));
  const height = Math.max(1, Math.round(size.height * scale));
  let shrinkTimer: ReturnType<typeof setTimeout> | undefined;
  try {
    const shrunk = shrinkImage(
      cdp,
      data,
      "image/jpeg",
      width,
      height,
      options.quality === undefined
        ? undefined
        : Math.min(1, Math.max(0.01, options.quality / 100)),
    );
    shrunk.catch(constVoid);
    return await Promise.race([
      shrunk,
      new Promise<string>((resolve) => {
        shrinkTimer = setTimeout(() => resolve(data), shrinkBudgetMs);
      }),
    ]);
  } catch {
    return data;
  } finally {
    clearTimeout(shrinkTimer);
  }
};

export const captureFinalRecordingFrame = (cdp: CDPSession, quality: number) =>
  answered(
    cdp
      .send("Runtime.evaluate", {
        // Capture the destination of finite transitions, not their initially transparent frame.
        expression: `(async () => {
          const paint = () => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
          await paint();
          await Promise.allSettled(document.getAnimations()
            .filter(animation => animation.playState === "running" && animation.effect?.getComputedTiming().iterations !== Infinity)
            .map(animation => animation.finished));
          await paint();
        })()`,
        awaitPromise: true,
      })
      .then(() => captureViewport(cdp, { format: "jpeg", quality })),
  );

const shrinkPng = (cdp: CDPSession, png: string, scale: number, contextId?: number) => {
  const size = pngSize(png);
  return shrinkImage(
    cdp,
    png,
    "image/png",
    Math.round(size.width * scale),
    Math.round(size.height * scale),
    undefined,
    contextId,
  );
};

type SnapshotInput = {
  readonly page: Page;
  readonly cdp: CDPSession;
  /** Headless pages render at the scale the server set; a desktop page at its display's. */
  readonly renderScale: number | "display";
  readonly fullScreenshot?: boolean | undefined;
  readonly consoleEntries: ReadonlyArray<PreviewAutomationConsoleEntry>;
  readonly networkEntries: ReadonlyArray<PreviewAutomationNetworkEntry>;
  readonly actionTimeline: PreviewAutomationSnapshot["actionTimeline"];
};

/** The scale a page renders at and its viewport in device-independent pixels. */
const renderingOf = async (input: SnapshotInput) => {
  if (input.renderScale !== "display") {
    const viewport = previewViewportSize(input.page) ?? { width: 1280, height: 800 };
    return { renderScale: input.renderScale, viewport };
  }
  // The display ratio a desktop page reports includes its page zoom, and its sizes are CSS pixels.
  const page = await readPageMetrics(input.cdp);
  return {
    renderScale: page.ratio / page.zoom,
    viewport: {
      width: Math.round(page.width * page.zoom),
      height: Math.round(page.height * page.zoom),
    },
  };
};

const capture = async (
  input: SnapshotInput,
  deadline: number,
  stages: SnapshotStages,
  metadataOnly: boolean,
  authorize: Authorize,
) => {
  const { running } = stages;
  const track = async <A>(stage: SnapshotStage, operation: () => Promise<A>) => {
    running.set(stage, (running.get(stage) ?? 0) + 1);
    try {
      const result = await operation();
      stages.timedOut.delete(stage);
      return result;
    } catch (cause) {
      if (isTimeout(cause)) stages.timedOut.add(stage);
      throw cause;
    } finally {
      const count = (running.get(stage) ?? 1) - 1;
      if (count === 0) running.delete(stage);
      else running.set(stage, count);
    }
  };
  await authorize();
  const { renderScale, viewport } = await track("metrics", () => renderingOf(input));
  // A late metrics reply must not begin a capture after viewers have resumed.
  if (Date.now() >= deadline) throw snapshotTimedOut();
  const scale = Math.min(1, MAX_SCREENSHOT_WIDTH / (viewport.width * renderScale));
  const state = refsFor(input.page);
  invalidateRefs(input.page);
  const generation = state.generation;
  // Start viewport capture immediately so CDP screenshot encoding overlaps with frame reads and ariaSnapshot.
  const rawScreenshot = track("screenshot", () =>
    metadataOnly
      ? captureViewport(input.cdp, { format: "jpeg", quality: 10 }, authorize)
      : captureViewport(input.cdp, { format: "png" }, authorize),
  );
  void rawScreenshot.catch(constVoid);
  const { readers, mainContextId, read } = await track("frames", () =>
    openReaders(input.page, input.cdp, authorize),
  );
  const before = await track("frames", () => read());
  // Bracket the tree with value reads to detect changes; await tree completion before retrying failed captures.
  const pageAndScreenshot = Promise.all([
    track(
      "page state",
      () =>
        authorize().then(() => input.page.evaluate(SNAPSHOT_SCRIPT)) as Promise<
          Pick<PreviewAutomationSnapshot, "url" | "title" | "loading" | "visibleText">
        >,
    ),
    // A cheap real frame still sizes the screenshot; computing it from metrics drifted from the PNG.
    rawScreenshot.then(async (raw) => {
      if (metadataOnly || scale >= 1) return { data: raw, full: undefined };
      const contextId = await mainContextId();
      return {
        data: await track("screenshot", () => shrinkPng(input.cdp, raw, scale, contextId)),
        full: input.fullScreenshot ? raw : undefined,
      };
    }),
  ]);
  void pageAndScreenshot.catch(constVoid);
  // Leaves time for the second read; a frame that never loads holds the tree until then.
  await authorize();
  const tree = await track("accessibility tree", () =>
    input.page.ariaSnapshot({
      mode: "ai",
      boxes: true,
      timeout: Math.max(1, deadline - Date.now() - 2_000),
    }),
  );
  const after = await track("frames", () => read(before));
  // A value that changed meanwhile may be in the tree under neither reading.
  if (after.some((values, i) => values && JSON.stringify(values) !== JSON.stringify(before[i])))
    throw pageChanged();
  const dotted = dottedPattern(after.flatMap((values) => values ?? []));
  // Unread frames can expose values only if their content appears in the tree.
  const unread = readers.flatMap((reader, i) => (after[i] ? [] : reader.frames));
  const filled = /^\s*- iframe (?:\[active\] )?\[ref=(\S+?)\].*:$/gm;
  for (const [, ref] of unread.length ? tree.matchAll(filled) : []) {
    await authorize();
    const iframe = await track("frames", () =>
      input.page.locator(`aria-ref=${ref}`).elementHandle({ timeout: 2_000 }),
    );
    if (!iframe) throw pageChanged();
    await authorize();
    const frame = await track("frames", () => iframe.contentFrame());
    void iframe.dispose().catch(constVoid);
    if (frame && unread.includes(frame)) throw frameUnanswered();
  }
  const [page, { full, data }] = await pageAndScreenshot;
  await authorize();
  if (state.generation !== generation) throw pageChanged();
  const mask = (text: string) => (dotted ? text.replace(dotted, MASKED_VALUE) : text);
  // Redacted before the cut, so a payload crossing it can't leave its start showing, and before
  // masking, which could hide the `data:` scheme behind a password value's dots.
  const redacted = withoutTreeDataPayloads(tree);
  const accessibilityTree = (dotted ? maskTree(redacted, dotted) : redacted)
    .slice(0, MAX_VISIBLE_TEXT_LENGTH)
    .replace(/\[ref=((?:f\d+)?e\d+)\]/g, (_match, nativeRef: string) => {
      const ref = `t3-${generation}-${nativeRef}`;
      state.refs.set(ref, nativeRef);
      return `[ref=${ref}]`;
    });
  return {
    ...page,
    url: withoutDataPayload(page.url),
    // Mask text before truncating so a value crossing the cut cannot leak its prefix.
    visibleText: mask(page.visibleText).slice(0, MAX_VISIBLE_TEXT_LENGTH),
    accessibilityTree,
    consoleEntries: [...input.consoleEntries],
    networkEntries: [...input.networkEntries],
    actionTimeline: [...input.actionTimeline],
    // Reports the size the PNG path would have shrunk to.
    screenshot: metadataOnly
      ? scaledSize(jpegSize(data), scale)
      : { mimeType: "image/png" as const, data, ...pngSize(data) },
    ...(full !== undefined ? { fullScreenshot: { data: full, ...pngSize(full) } } : {}),
  };
};

/** Snapshots begun per page; observers' snapshots aren't queued, so two can overlap. */
const snapshotTurns = new WeakMap<Page, number>();

const runSnapshot = async (input: SnapshotInput, metadataOnly: boolean, authorize: Authorize) => {
  await authorize();
  const deadline = Date.now() + SNAPSHOT_TIMEOUT_MS;
  const stages: SnapshotStages = { running: new Map(), timedOut: new Set() };
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(snapshotTimedOut(stages)), SNAPSHOT_TIMEOUT_MS);
  });
  const turn = (snapshotTurns.get(input.page) ?? 0) + 1;
  snapshotTurns.set(input.page, turn);
  // A page that changed mid-capture, like one rotating ads, has usually settled by a second
  // try. None starts late or after another snapshot began, since it would revoke the refs of
  // whichever snapshot came next.
  const captured = capture(input, deadline, stages, metadataOnly, authorize).catch(
    async (cause: unknown) => {
      // A refused invocation must escape the snapshot's page/frame retry policy.
      await authorize();
      if (
        Date.now() < deadline &&
        snapshotTurns.get(input.page) === turn &&
        !(cause instanceof Error && cause.message === VALUE_TOO_LONG)
      )
        return capture(input, deadline, stages, metadataOnly, authorize);
      throw cause;
    },
  );
  try {
    return await Promise.race([captured, expired]);
  } catch (cause) {
    throw isTimeout(cause) ? snapshotTimedOut(stages) : cause;
  } finally {
    clearTimeout(timer);
  }
};

export const snapshot = (input: SnapshotInput, authorize: Authorize = noAuthorization) =>
  runSnapshot(input, false, authorize) as Promise<PreviewAutomationSnapshot>;

export const snapshotMetadata = (input: SnapshotInput, authorize: Authorize = noAuthorization) =>
  runSnapshot(input, true, authorize) as Promise<PreviewAutomationSnapshotMetadata>;

/** Return when a dialog opens; waiting for the action to finish would block until dialog resolution. */
export const click = async (
  page: Page,
  input: PreviewAutomationClickInput,
  pointer: PointerReporter | null = noPointer,
  authorize: Authorize = noAuthorization,
  human?: HumanInputPlan,
): Promise<{ readonly x: number; readonly y: number }> => {
  // One deadline across steps keeps the reply inside the broker's grace; Playwright reads 0 as none.
  const deadline = Date.now() + (input.timeoutMs ?? DEFAULT_TIMEOUT_MS);
  const remaining = () => Math.max(1, deadline - Date.now());
  const locator = targetLocator(page, input);
  try {
    return await clickTarget(page, locator, input, remaining, pointer, authorize, human);
  } catch (cause) {
    throw locator === null ? cause : await namedTargetTimeout(locator, input, cause);
  }
};

/**
 * Playwright's timeout names neither the target nor why it waited. Counting only after the
 * wait failed keeps auto-wait intact, but the count describes the page after the timeout, not
 * what the click did: Playwright can dispatch the click and then time out waiting for the
 * navigation it started.
 */
const namedTargetTimeout = async (
  locator: Locator,
  input: { readonly locator?: string | undefined; readonly selector?: string | undefined },
  cause: unknown,
) => {
  if (!(cause instanceof Error && cause.name === "TimeoutError")) return cause;
  const selector = JSON.stringify(input.locator ?? input.selector);
  // The warning leads and the target is capped, so a reply cut short still carries the warning.
  const target =
    selector.length > MAX_TARGET_CHARS
      ? `${selector.slice(0, MAX_TARGET_CHARS).replace(/[\uD800-\uDBFF]$/, "")}...`
      : selector;
  // The host's reply must still beat the broker's short grace after the operation timeout.
  let timer: ReturnType<typeof setTimeout> | undefined;
  const matches = await Promise.race([
    locator.count().catch(() => undefined),
    new Promise<undefined>((resolve) => {
      timer = setTimeout(() => resolve(undefined), TARGET_COUNT_MS);
    }),
  ]).finally(() => clearTimeout(timer));
  const reason =
    matches === undefined
      ? `The click may have happened; check the page before retrying. Whether ${target} still matches an element is unknown.`
      : matches === 0
        ? `The click may have happened and removed its target or navigated; check the page before retrying. No element matches ${target} after the timeout; take a fresh snapshot and use its locator.`
        : `The click may have happened; check the page before retrying. ${target} still matches an element after the timeout.`;
  const message = withActionabilityReason(reason, cause);
  return new ServerBrowserOperationError({
    tag: "PreviewAutomationTimeoutError",
    message,
    detail: { reason: message },
    cause,
  });
};

const clickTarget = async (
  page: Page,
  locator: Locator | null,
  input: PreviewAutomationClickInput,
  timeout: () => number,
  pointer: PointerReporter | null,
  authorize: Authorize,
  human?: HumanInputPlan,
) => {
  let point: HumanInput.Point = { x: input.x ?? 0, y: input.y ?? 0 };
  if (locator === null || pointer !== null || human !== undefined) {
    const target = await targetPoint(page, locator, input, timeout, authorize);
    point = target.point;
    if (human) {
      await authorize();
      const traveled = await travel(page, target.box, point, human, timeout, authorize);
      point = traveled.point;
    }
    if (pointer !== null) {
      await authorize();
      await pointer(point, "click");
    }
  }
  const options = {
    button: input.button ?? "left",
    clickCount: input.clickCount ?? 1,
    ...(human ? { delay: HumanInput.pressMs(human.pacing.random) } : {}),
  } as const;
  await authorize();
  // The locator click keeps Playwright's actionability, hit-target checks and hit point.
  const clicked =
    locator === null
      ? page.mouse.click(point.x, point.y, options)
      : locator.click({ ...options, timeout: timeout() });
  let onDialog = constVoid;
  const dialogOpened = new Promise<"dialog">((resolve) => {
    onDialog = () => resolve("dialog");
    page.once("dialog", onDialog);
  });
  try {
    if ((await Promise.race([clicked, dialogOpened])) === "dialog") void clicked.catch(constVoid);
  } finally {
    page.off("dialog", onDialog);
  }
  return point;
};

type FocusCandidate = EventTarget & {
  readonly tagName: string;
  readonly type?: string;
  readonly disabled?: boolean;
  readonly readOnly?: boolean;
  readonly isContentEditable?: boolean;
  readonly parentElement?: FocusCandidate | null;
  readonly shadowRoot?: { readonly activeElement: FocusCandidate | null } | null;
  readonly focus?: () => void;
  readonly ownerDocument?: {
    readonly defaultView?: {
      getSelection?: () => {
        readonly rangeCount: number;
        readonly anchorNode: unknown;
        removeAllRanges: () => void;
        addRange: (range: unknown) => void;
      } | null;
    } | null;
    createRange?: () => {
      selectNodeContents: (node: unknown) => void;
      collapse: (toStart: boolean) => void;
    };
  } | null;
  closest(selector: string): { readonly control?: FocusCandidate | null } | null;
  getRootNode(): { readonly activeElement?: FocusCandidate | null };
  contains(other: FocusCandidate): boolean;
};

// Serialized into the page's main world, so it must not reference module scope.
const textTarget = (target: FocusCandidate | null, fill = false) => {
  const editingHost = (node: FocusCandidate): FocusCandidate => {
    let host = node;
    while (host.parentElement?.isContentEditable) host = host.parentElement;
    return host;
  };
  // Resolve labels before fill, whose input event can move focus to another field.
  if (target && fill) {
    if (target.tagName === "INPUT" || target.tagName === "TEXTAREA" || target.isContentEditable)
      return target;
    return target.closest("label")?.control ?? target;
  }
  let element =
    target ??
    (globalThis as unknown as { document: { activeElement: FocusCandidate | null } }).document
      .activeElement;
  if (target === null) {
    while (element?.shadowRoot?.activeElement) element = element.shadowRoot.activeElement;
    // focusedTextTarget looks inside frames; an editable frame would pass as contentEditable here.
    if (element && ["IFRAME", "FRAME", "FENCEDFRAME", "OBJECT", "EMBED"].includes(element.tagName))
      return null;
  }
  if (element == null) return null;
  // Require an enabled, focused text target to avoid losing input or sending it to the previous field.
  const nonText = [
    "button",
    "checkbox",
    "color",
    "file",
    "hidden",
    "image",
    "radio",
    "range",
    "reset",
    "submit",
  ];
  const textControl =
    element.tagName === "TEXTAREA" ||
    (element.tagName === "INPUT" && !nonText.includes(element.type ?? "text"));
  if (!(textControl || element.isContentEditable)) return null;
  const host = textControl ? element : editingHost(element);
  if (host.disabled || host.readOnly) return null;
  host.focus?.();
  const active = host.getRootNode().activeElement;
  if (active == null || !(active === host || host.contains(active))) return null;
  if (textControl) return active;
  const doc = host.ownerDocument;
  const selection = doc?.defaultView?.getSelection?.();
  if (
    selection &&
    doc?.createRange &&
    (selection.rangeCount === 0 ||
      !(selection.anchorNode && host.contains(selection.anchorNode as FocusCandidate)))
  ) {
    const range = doc.createRange();
    range.selectNodeContents(target ?? host);
    range.collapse(false);
    selection.removeAllRanges();
    selection.addRange(range);
  }
  return active;
};

type FrameFocus = { activeElement: { focus?: () => void } | null };
type FrameSelection = {
  readonly rangeCount: number;
  getRangeAt: (index: number) => { cloneRange: () => unknown };
  removeAllRanges: () => void;
  addRange: (range: unknown) => void;
} | null;

// Focusing an element inside a cross-origin OOPIF in a hidden desktop tab does not always move
// the parent document's activeElement onto the <iframe>; focusing the frame chain top-down keeps
// main-frame focus aligned so CDP key routing reaches the child frame. Focusing an <iframe> resets
// the element focused inside it, so a frame already focused is left alone and the rest restored.
const focusFrameChain = async (page: Page, frame: Frame, remaining: () => number) => {
  const chain: Array<Frame> = [];
  for (let current: Frame | null = frame; current && current !== page.mainFrame();) {
    chain.push(current);
    current = current.parentFrame();
  }
  chain.reverse();
  await using saved = await pageAnswer(
    frame.evaluateHandle(() => {
      const scope = globalThis as unknown as {
        document: FrameFocus;
        getSelection: () => FrameSelection;
      };
      const selection = scope.getSelection();
      return {
        element: scope.document.activeElement,
        range: selection && selection.rangeCount > 0 ? selection.getRangeAt(0).cloneRange() : null,
      };
    }),
    remaining(),
  );
  let moved = false;
  for (const child of chain) {
    await using frameElement = await pageAnswer(child.frameElement(), remaining());
    const focused = await pageAnswer(
      frameElement.evaluate((element) => {
        const target = element as unknown as {
          focus?: () => void;
          ownerDocument: FrameFocus;
        };
        if (target.ownerDocument.activeElement === target) return false;
        target.focus?.();
        return true;
      }),
      remaining(),
    );
    moved ||= focused;
  }
  if (!moved) return;
  await pageAnswer(
    saved.evaluate(({ element, range }) => {
      element?.focus?.();
      const selection = (
        globalThis as unknown as { getSelection: () => FrameSelection }
      ).getSelection();
      if (range === null || selection === null) return;
      selection.removeAllRanges();
      selection.addRange(range);
    }),
    remaining(),
  );
};

// A frame still loading has no context to answer from, and one that does not answer at once is
// not where the agent is typing; it must not hold the key back for the whole deadline.
const FRAME_FOCUS_PROBE_MS = 500;

const activeTagName = (frame: Frame, remaining: () => number) =>
  pageAnswer(
    frame.evaluate(
      () =>
        (
          globalThis as unknown as {
            document: { activeElement: { readonly tagName: string } | null };
          }
        ).document.activeElement?.tagName ?? null,
    ),
    Math.min(remaining(), FRAME_FOCUS_PROBE_MS),
  ).catch(() => null);

const holdsFocus = (tagName: string | null) =>
  tagName !== null && tagName !== "BODY" && tagName !== "HTML";

// In a hidden desktop tab, a routed click into a cross-origin OOPIF can focus its editor without
// moving the parent's activeElement onto the <iframe>, so ask the frames. Chromium resets a frame's
// activeElement to <body> when the frame loses focus.
const focusedChildFrame = async (page: Page, remaining: () => number) => {
  const children = page
    .frames()
    .filter((frame) => frame !== page.mainFrame() && !frame.isDetached());
  const tags = await Promise.all(children.map((frame) => activeTagName(frame, remaining)));
  const focused = children.filter((_, index) => holdsFocus(tags[index] ?? null));
  // The focused frame's ancestors report its <iframe> as their activeElement.
  return focused.find((frame) => !focused.some((other) => other.parentFrame() === frame)) ?? null;
};

const focusedTextTarget = async (page: Page, remaining: () => number) => {
  const main = await pageAnswer(page.evaluateHandle(textTarget, null), remaining());
  if (main.asElement() || page.frames().length === 1) return main;
  await main.dispose().catch(constVoid);
  const frame = await focusedChildFrame(page, remaining);
  if (frame === null) return null;
  await focusFrameChain(page, frame, remaining);
  return await pageAnswer(frame.evaluateHandle(textTarget, null), remaining());
};

// Playwright's own timeout covers finding the element, not a page that stops answering the evaluation.
const pageAnswer = async <A>(answer: Promise<A>, timeout: number) => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () =>
        reject(
          new ServerBrowserOperationError({
            tag: "PreviewAutomationTimeoutError",
            message: `The page did not answer within ${timeout}ms. Check the field before retrying.`,
            detail: { timeoutMs: timeout },
          }),
        ),
      timeout,
    );
  });
  return await Promise.race([answer, expired]).finally(() => clearTimeout(timer));
};

// Chromium can redirect a key between keydown and beforeinput. On blur, block
// that edit in the page and notify the sender without polling across processes.
const guardTyping = (target: FocusCandidate | null, timeout: number) => {
  // fill selects the requested subtree, but the editing host receives focus.
  let field = target;
  if (field?.isContentEditable && field.tagName !== "INPUT" && field.tagName !== "TEXTAREA") {
    while (field.parentElement?.isContentEditable) field = field.parentElement;
  }
  const events = new AbortController();
  const signal = AbortSignal.any([events.signal, AbortSignal.timeout(timeout)]);
  const lost = Promise.withResolvers<void>();
  const view = globalThis as unknown as EventTarget;
  let blocked = false;
  let blurred = false;
  const editable = () => !blurred && field != null && !field.disabled && !field.readOnly;
  const preventRedirect = (event: Event) => {
    if (!event.isTrusted || editable()) return;
    blocked = true;
    event.preventDefault();
    event.stopImmediatePropagation();
    lost.resolve();
  };
  const options = { capture: true, signal };
  // Only watch for edits once fill has focused the target. Other inputs may
  // still be in use while Playwright waits for the field to become actionable.
  const arm = () => {
    view.addEventListener("keydown", preventRedirect, options);
    // A keydown that removes the field drops its character without a beforeinput.
    view.addEventListener("keypress", preventRedirect, options);
    view.addEventListener("beforeinput", preventRedirect, options);
    field?.addEventListener(
      "blur",
      () => {
        blurred = true;
        lost.resolve();
      },
      { ...options, once: true },
    );
  };
  const focused = () => field != null && field.getRootNode().activeElement === field;
  if (focused()) arm();
  else field?.addEventListener("focus", arm, { ...options, once: true });
  signal.addEventListener("abort", () => lost.resolve(), { once: true });
  return {
    lost: lost.promise,
    ready: () => !blocked && !signal.aborted && editable() && focused(),
    stop: () => {
      events.abort();
      return blocked;
    },
  };
};

export const type = async (
  page: Page,
  input: PreviewAutomationTypeInput,
  authorize: Authorize = noAuthorization,
  human?: HumanInputPlan,
) => {
  // One deadline across steps keeps the reply inside the broker's grace; Playwright reads 0 as none.
  const timeoutMs = input.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  const deadline = Date.now() + timeoutMs;
  const remaining = () => Math.max(1, deadline - Date.now());
  const locator = targetLocator(page, input);
  const timeout = remaining();
  // Fork: every step that reaches the page is authorized first (preview credential fill).
  await authorize();
  await using field =
    locator === null
      ? // A `*:focus` locator needs Playwright's utility world, which some desktop tabs never get.
        await focusedTextTarget(page, remaining)
      : await pageAnswer(locator.evaluateHandle(textTarget, input.clear, { timeout }), timeout);
  const element = field?.asElement() ?? null;
  if (!field || !element) {
    throw new ServerBrowserOperationError({
      tag: "PreviewAutomationTargetNotEditableError",
      message: "The target is not an enabled text field, so no text was typed.",
    });
  }
  if (locator !== null) {
    const ownerFrame = await pageAnswer(element.ownerFrame(), remaining());
    if (ownerFrame && ownerFrame !== page.mainFrame()) {
      await focusFrameChain(page, ownerFrame, remaining);
      if (!input.clear) {
        await pageAnswer(element.focus(), remaining());
      }
    }
  }

  if (input.clear && locator !== null) {
    // Pickers and sliders take a value such as 2026-01-31 only from fill, and some reject an empty one.
    const valueOnly = await pageAnswer(
      field.evaluate(
        (el) =>
          el?.tagName === "INPUT" &&
          ["color", "date", "datetime-local", "month", "range", "time", "week"].includes(
            el.type ?? "",
          ),
      ),
      remaining(),
    );
    if (valueOnly) {
      await authorize();
      await element.fill(input.text, { timeout: remaining() });
      return;
    }
  }

  const guardTimeout = remaining();
  await using guard = await pageAnswer(
    field.evaluateHandle(guardTyping, guardTimeout),
    guardTimeout,
  );
  let interrupted = false;
  const interrupt = () => {
    interrupted = true;
  };
  void guard.evaluate((g) => g.lost).then(interrupt, interrupt);
  let sent = 0;
  const progress = () =>
    `Sent ${sent} of ${input.text.length} UTF-16 code units. Check the field before retrying.`;
  const lostFocus = () =>
    new ServerBrowserOperationError({
      tag: "PreviewAutomationExecutionError",
      message: `The target lost focus. ${progress()}`,
    });
  const checkDeadline = () => {
    if (Date.now() >= deadline) {
      throw new ServerBrowserOperationError({
        tag: "PreviewAutomationTimeoutError",
        message: progress(),
        detail: { timeoutMs, reason: progress() },
      });
    }
  };
  const requireFocus = async () => {
    checkDeadline();
    const ready = await pageAnswer(
      guard.evaluate((g) => g.ready()),
      remaining(),
    );
    if (!ready) throw lostFocus();
  };

  const stop = () => guard.evaluate((g) => g.stop());
  try {
    if (input.clear && locator !== null) {
      await authorize();
      await element.fill("", { timeout: remaining() });
    } else if (input.clear) {
      await requireFocus();
      await authorize();
      await page.keyboard.press("ControlOrMeta+A");
      await requireFocus();
      await authorize();
      await page.keyboard.press("Delete");
    }

    // Fork: a person's cadence, planned to use at most half of what the deadline leaves.
    const delays = human
      ? HumanInput.keyDelays(input.text, (deadline - Date.now()) / 2, human.pacing.random)
      : [];
    let keyIndex = 0;

    // A single keyboard.type call cannot be cancelled when focus leaves the frame.
    for (const [key] of input.text.matchAll(/[\r\n]+|./gsu)) {
      const delay = delays[keyIndex];
      keyIndex += [...key].length;
      if (human && delay) await human.pacing.sleep(delay);
      // Checked after the wait, so a late wake never sends a key past the deadline.
      // A document cannot intercept events routed to a different frame.
      if (sent === 0 || page.frames().length > 1) await requireFocus();
      else checkDeadline();
      if (interrupted) throw lostFocus();
      await authorize();
      if (key[0] === "\r" || key[0] === "\n") await page.keyboard.insertText(key);
      else await page.keyboard.type(key);
      sent += key.length;
    }
  } catch (cause) {
    // Preserve the original error even if the deadline passed or the page navigated.
    await pageAnswer(stop(), 100).catch(() => undefined);
    throw cause;
  }
  if (await pageAnswer(stop(), remaining())) throw lostFocus();
};

export const hover = async (
  page: Page,
  input: PreviewAutomationHoverInput,
  pointer: PointerReporter | null = noPointer,
  authorize: Authorize = noAuthorization,
  human?: HumanInputPlan,
): Promise<HumanInput.Point> => {
  const deadline = Date.now() + (input.timeoutMs ?? DEFAULT_TIMEOUT_MS);
  const remaining = () => Math.max(1, deadline - Date.now());
  const locator = targetLocator(page, input);
  let point: HumanInput.Point = { x: input.x ?? 0, y: input.y ?? 0 };
  if (locator === null || pointer !== null || human !== undefined) {
    const target = await targetPoint(page, locator, input, remaining, authorize);
    point = target.point;
    if (human) {
      await authorize();
      point = (await travel(page, target.box, point, human, remaining, authorize)).point;
    }
    if (pointer !== null) {
      await authorize();
      await pointer(point, "move");
    }
  }
  await authorize();
  if (locator === null) {
    await page.mouse.move(input.x ?? 0, input.y ?? 0);
    return point;
  }
  await locator.hover({ timeout: remaining() });
  return point;
};

export const select = async (
  page: Page,
  input: PreviewAutomationSelectInput,
  authorize: Authorize = noAuthorization,
): Promise<PreviewAutomationSelectResult> => {
  const deadline = Date.now() + (input.timeoutMs ?? DEFAULT_TIMEOUT_MS);
  const remaining = () => Math.max(1, deadline - Date.now());
  const locator = targetLocator(page, input)!;
  // Each entry matches an option by value first, then by its visible label.
  await authorize();
  const options = await locator.evaluate(
    (element) =>
      element.tagName === "SELECT"
        ? Array.from(
            (element as unknown as { options: ArrayLike<{ value: string; label: string }> })
              .options,
            ({ value, label }) => ({ value, label }),
          )
        : null,
    undefined,
    { timeout: remaining() },
  );
  if (options === null)
    throw new ServerBrowserOperationError({
      tag: "PreviewAutomationTargetNotEditableError",
      message: "This element is not a <select>. Click a custom dropdown, then click its option.",
    });
  // A label match passes value and label: options can share a value, and Playwright matches labels
  // whitespace-normalized, so either alone can pick an earlier option.
  const choices = input.values.map((entry) => {
    if (options.some((option) => option.value === entry)) return { value: entry };
    const option =
      options.find((option) => option.label === entry) ??
      options.find((option) => option.label.trim() === entry.trim());
    return option && { value: option.value, label: option.label };
  });
  const resolved = choices.filter((choice) => choice !== undefined);
  // Playwright takes all strings or all objects, so an option not loaded yet sends resolved ones as values.
  await authorize();
  return {
    selected: await locator.selectOption(
      resolved.length === choices.length
        ? resolved
        : choices.map((choice, index) => choice?.value ?? input.values[index]!),
      { timeout: remaining() },
    ),
  };
};

export const drag = async (
  page: Page,
  input: PreviewAutomationDragInput,
  pointer: PointerReporter | null = noPointer,
  authorize: Authorize = noAuthorization,
) => {
  const deadline = Date.now() + (input.timeoutMs ?? DEFAULT_TIMEOUT_MS);
  const remaining = () => Math.max(1, deadline - Date.now());
  const source = targetLocator(page, { locator: input.source })!;
  const target = targetLocator(page, { locator: input.target })!;
  if (pointer === null) {
    await authorize();
    await source.dragTo(target, { timeout: remaining(), steps: 5 });
    return;
  }
  const { point } = await targetPoint(page, source, {}, remaining, authorize);
  await authorize();
  await pointer(point, "move");
  // Observe drag rejection immediately; an unhandled rejection during cursor movement exits the server.
  // Chromium delivers a single move before dragstart; steps give the page mousemoves during the drag.
  await authorize();
  const dragFailure = source.dragTo(target, { timeout: remaining(), steps: 5 }).then(
    () => null,
    (error: unknown) => ({ error }),
  );
  let failure;
  try {
    await authorize();
    const end = await target.boundingBox({ timeout: remaining() }).catch(() => null);
    if (end) {
      await authorize();
      await pointer({ x: end.x + end.width / 2, y: end.y + end.height / 2 }, "move");
    }
  } finally {
    // An already dispatched drag must settle before the tab's control queue drains.
    failure = await dragFailure;
  }
  if (failure) throw failure.error;
};

/** Sets files on one file input; false when no locator or selector names one. */
export const setInputFiles = async (
  page: Page,
  input: Omit<PreviewAutomationUploadInput, "paths" | "artifacts"> & {
    readonly paths: ReadonlyArray<string>;
  },
  authorize: Authorize = noAuthorization,
) => {
  const locator = targetLocator(page, input);
  if (locator === null) return false;
  await authorize();
  await locator.setInputFiles([...input.paths], { timeout: input.timeoutMs ?? DEFAULT_TIMEOUT_MS });
  return true;
};

export const press = async (
  page: Page,
  input: PreviewAutomationPressInput,
  authorize: Authorize = noAuthorization,
) => {
  await authorize();
  const deadline = Date.now() + DEFAULT_TIMEOUT_MS;
  const remaining = () => Math.max(1, deadline - Date.now());
  if (page.frames().length > 1 && !holdsFocus(await activeTagName(page.mainFrame(), remaining))) {
    const frame = await focusedChildFrame(page, remaining);
    if (frame !== null) await focusFrameChain(page, frame, remaining);
  }
  await page.keyboard.press([...(input.modifiers ?? []), input.key].join("+"));
};

export const scroll = async (
  page: Page,
  input: PreviewAutomationScrollInput,
  authorize: Authorize = noAuthorization,
  human?: HumanInputPlan,
) => {
  const delta = [input.deltaX ?? 0, input.deltaY ?? 0] as const;
  const locator = targetLocator(page, input);
  await authorize();
  // Wheel events scroll what is under the pointer, so only a page scroll over no
  // scrollable box uses them; elsewhere the page scrolls as before.
  const pointerOverBox =
    locator === null && human
      ? await page.evaluate(
          `(() => {
            let start = document.elementFromPoint(${human.from.x}, ${human.from.y});
            // Shadow roots hide their scroll boxes from the document's hit test.
            while (start && start.shadowRoot) {
              const inner = start.shadowRoot.elementFromPoint(${human.from.x}, ${human.from.y});
              if (!inner || inner === start) break;
              start = inner;
            }
            // A frame's scrollable content cannot be seen from here.
            if (start && ["IFRAME", "FRAME", "OBJECT", "EMBED"].includes(start.tagName)) return true;
            for (let node = start; node && node !== document.scrollingElement && node !== document.body; node = node.parentElement ?? node.getRootNode().host) {
              const style = getComputedStyle(node);
              if (/(auto|scroll)/.test(style.overflowY + style.overflowX) && (node.scrollHeight > node.clientHeight || node.scrollWidth > node.clientWidth)) return true;
            }
            return false;
          })()`,
        )
      : true;
  if (locator === null && human && pointerOverBox === false) {
    // As with pointer travel, a hidden tab's slow frames end the wheel early.
    const budget = Date.now() + Math.min(TRAVEL_BUDGET_MS, (human.deadline - Date.now()) / 4);
    const position = () => page.evaluate("[scrollX, scrollY]") as Promise<[number, number]>;
    const before = await position();
    // The wheel goes to the probed point, wherever the pointer was left.
    await authorize();
    await page.mouse.move(human.from.x, human.from.y);
    for (const [x, y] of HumanInput.wheelSteps(delta[0], delta[1], human.pacing.random)) {
      if (Date.now() >= budget) break;
      await authorize();
      await page.mouse.wheel(x, y);
      await human.pacing.sleep(30 + human.pacing.random() * 60);
    }
    // What the page still owes is measured once its scrolling settles: a box the probe
    // cannot see, such as one in a closed shadow root, may have taken some notches.
    // A wheel lands on the page's next frames, which a hidden tab draws about once a second.
    await Promise.race([
      page.evaluate(
        "new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done)))",
      ),
      new Promise((resolve) => setTimeout(resolve, 2_500)),
    ]).catch(() => undefined);
    let after = await position();
    // Settled means unchanged for half a second: a page may take the gesture and scroll
    // itself a little later, and filling in before it does would scroll twice.
    for (let check = 0, still = 0; check < 20 && still < 5; check++) {
      await new Promise((resolve) => setTimeout(resolve, 100));
      const now = await position();
      still = now[0] === after[0] && now[1] === after[1] ? still + 1 : 0;
      after = now;
    }
    const left = [delta[0] - (after[0] - before[0]), delta[1] - (after[1] - before[1])];
    // The rest goes by scrollBy; an expired or taken-over call fails rather than stopping short.
    if (Math.abs(left[0]!) >= 1 || Math.abs(left[1]!) >= 1) {
      await authorize();
      await page.evaluate(`scrollBy(${left[0]}, ${left[1]})`);
    }
    return;
  }
  // The probe above awaited the page, so authority is checked again right before the scroll.
  if (human) await authorize();
  if (locator === null) {
    // Page-side code is passed as source: the server compiles without DOM types.
    await page.evaluate(`scrollBy(${delta[0]}, ${delta[1]})`);
    return;
  }
  await locator.evaluate((element, [x, y]) => element.scrollBy(x, y), delta);
};

const UNRESPONSIVE_SCRIPT_PROBE_MS = 1_000;

/**
 * A same-site navigation reuses the renderer, so it never commits while a page script holds it.
 * Call before starting the navigation: Chrome does not deliver a terminate once one is pending.
 */
export const stopUnresponsiveScript = async (cdp: CDPSession, budgetMs = Infinity) => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const answered = cdp.send("Runtime.evaluate", { expression: "0" }).then(
    () => true,
    () => true,
  );
  const expired = new Promise<boolean>((resolve) => {
    timer = setTimeout(() => resolve(false), Math.min(budgetMs, UNRESPONSIVE_SCRIPT_PROBE_MS));
  });
  const responsive = await Promise.race([answered, expired]).finally(() => clearTimeout(timer));
  // Not awaited: a renderer blocked on something other than script may never acknowledge it.
  if (!responsive) void cdp.send("Runtime.terminateExecution").catch(constVoid);
};

/** Terminate expired page scripts so a hung expression cannot block the tab's control queue. */
export const evaluate = async (
  cdp: CDPSession,
  input: PreviewAutomationEvaluateInput,
  timeoutMs: number,
  authorize: Authorize = noAuthorization,
  world: "isolated" | "main" = "main",
) => {
  await authorize();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let timedOut = false;
  let dispatched = false;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      timedOut = true;
      // Stops this call's busy script; before dispatch there is none, and the page's own
      // scripts are left alone. An awaited promise is abandoned and settles unread.
      if (dispatched) void cdp.send("Runtime.terminateExecution").catch(constVoid);
      reject(
        new ServerBrowserOperationError({
          tag: "PreviewAutomationTimeoutError",
          message: `Evaluation did not finish within ${timeoutMs}ms and was stopped.`,
        }),
      );
    }, timeoutMs);
  });
  // Settled when nobody waits on it, so a refusal before the race never goes unhandled.
  void expired.catch(constVoid);
  try {
    // A world of its own shares the DOM, but pages cannot see the agent's globals or wrappers.
    // Its setup runs under the same deadline, and authority is checked again before dispatch.
    const isolated =
      world === "isolated"
        ? cdp.send("Page.getFrameTree").then(({ frameTree }) =>
            cdp.send("Page.createIsolatedWorld", {
              frameId: frameTree.frame.id,
              worldName: "t3-agent",
            }),
          )
        : undefined;
    if (isolated) void isolated.catch(constVoid);
    const contextId = isolated
      ? (await Promise.race([isolated, expired])).executionContextId
      : undefined;
    await Promise.race([authorize(), expired]);
    if (timedOut)
      throw new ServerBrowserOperationError({
        tag: "PreviewAutomationTimeoutError",
        message: `Evaluation did not finish within ${timeoutMs}ms and was stopped.`,
      });
    const params = {
      expression: input.expression,
      awaitPromise: input.awaitPromise ?? true,
      returnByValue: true,
      ...(contextId === undefined ? {} : { contextId }),
    };
    // The devtools console's replMode allows top-level await but returns a trailing promise unawaited,
    // so it only retries what the page's parser rejected. A parse error has a scriptId but no stack and
    // ran nothing; a browser-internal rejection has neither.
    dispatched = true;
    const evaluation = cdp.send("Runtime.evaluate", params).then(async (classic) => {
      const failure = classic.exceptionDetails;
      const unparsed =
        failure?.exception?.className === "SyntaxError" &&
        failure.scriptId !== undefined &&
        failure.stackTrace === undefined;
      if (!unparsed || timedOut || !input.expression.includes("await")) return classic;
      // The parse failure ran nothing, so the retry is the first run: it is authorized again,
      // and until it is sent an expiry has no script of this call to stop.
      dispatched = false;
      await authorize();
      if (timedOut) throw new Error("Evaluation expired before its retry.");
      dispatched = true;
      return cdp.send("Runtime.evaluate", { ...params, replMode: true });
    });
    void evaluation.catch(constVoid);
    const result = await Promise.race([evaluation, expired]);
    if (result.exceptionDetails) {
      throw new ServerBrowserOperationError({
        tag: "PreviewAutomationExecutionError",
        message: result.exceptionDetails.exception?.description ?? result.exceptionDetails.text,
      });
    }
    const value =
      "value" in result.result ? result.result.value : (result.result.description ?? null);
    const actualBytes = Buffer.byteLength(JSON.stringify(value ?? null), "utf8");
    if (actualBytes > MAX_EVALUATION_BYTES) {
      throw new ServerBrowserOperationError({
        tag: "PreviewAutomationResultTooLargeError",
        message: `Evaluation result is ${actualBytes} bytes; the limit is ${MAX_EVALUATION_BYTES}.`,
        detail: { maximumBytes: MAX_EVALUATION_BYTES },
      });
    }
    return value;
  } finally {
    // Every way out stops the timer, so no termination reaches a tab after the request ended.
    clearTimeout(timer);
  }
};

export const waitFor = async (
  page: Page,
  input: PreviewAutomationWaitForInput,
  authorize: Authorize = noAuthorization,
) => {
  const timeoutMs = input.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  const locator = targetLocator(page, input);
  const { text, urlIncludes } = input;
  const checks: Array<() => Promise<boolean>> = [];
  if (locator !== null) checks.push(async () => (await locator.count()) > 0);
  if (text !== undefined) {
    // A navigation can destroy the context mid-check; that counts as not yet.
    checks.push(() =>
      page
        .evaluate(`(document.body?.innerText ?? "").includes(${JSON.stringify(text)})`)
        .then((found) => found === true)
        .catch(() => false),
    );
  }
  if (urlIncludes !== undefined) checks.push(async () => page.url().includes(urlIncludes));
  // `count()` and `evaluate()` take no timeout; a stalled check would hold the tab's control queue.
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () =>
        reject(
          new ServerBrowserOperationError({
            tag: "PreviewAutomationTimeoutError",
            message: `Waited ${timeoutMs}ms without every condition holding.`,
          }),
        ),
      timeoutMs,
    );
  });
  try {
    for (;;) {
      const results = await Promise.race([
        Promise.all(
          checks.map(async (check) => {
            await authorize();
            return check();
          }),
        ),
        expired,
      ]);
      await authorize();
      if (results.every(Boolean)) return;
      await Promise.race([new Promise((resolve) => setTimeout(resolve, WAIT_POLL_MS)), expired]);
    }
  } finally {
    clearTimeout(timer);
  }
};

const NET_ERROR_CODES: Readonly<Record<string, number>> = {
  ERR_FAILED: -2,
  ERR_TIMED_OUT: -7,
  ERR_CONNECTION_CLOSED: -100,
  ERR_CONNECTION_RESET: -101,
  ERR_CONNECTION_REFUSED: -102,
  ERR_NAME_NOT_RESOLVED: -105,
  ERR_INTERNET_DISCONNECTED: -106,
  ERR_ADDRESS_UNREACHABLE: -109,
  ERR_CERT_AUTHORITY_INVALID: -202,
  ERR_EMPTY_RESPONSE: -324,
};

export const parseNetError = (errorText: string) => {
  // Names can hold digits, as in ERR_HTTP2_PROTOCOL_ERROR.
  const description = /ERR_[A-Z\d_]+/.exec(errorText)?.[0] ?? errorText;
  return { description, code: NET_ERROR_CODES[description] ?? -2 };
};

/** How long a recorded agent cursor eases toward its target; actions wait for it before dispatching. */
export const RECORDING_CURSOR_GLIDE_MS = 300;

export const recordingEncoderScript = (frameRate: BrowserRecordingFrameRate) => `(() => {
  const canvas = document.createElement("canvas");
  const context = canvas.getContext("2d");
  const chunks = [];
  let recorder = null;
  let started = null;
  let stopped = null;
  let sizeBytes = 0;
  let tooLarge = false;
  let frame = null;
  let cursor = null;
  let ring = null;
  const AGENT_CURSOR_PATH = new Path2D("M4.037 4.688a.495.495 0 0 1 .651-.651l16 6.5a.5.5 0 0 1-.063.947l-6.124 1.58a2 2 0 0 0-1.438 1.435l-1.579 6.126a.5.5 0 0 1-.947.063z");
  let ringTimer = null;
  let idleTimer = null;
  let scale = 1;
  let offsetX = 0;
  let offsetY = 0;
  const cursorAt = (now) => {
    const t = Math.min(1, Math.max(0, (now - cursor.at) / ${RECORDING_CURSOR_GLIDE_MS}));
    const eased = 1 - (1 - t) ** 3;
    return { x: cursor.fromX + (cursor.x - cursor.fromX) * eased, y: cursor.fromY + (cursor.y - cursor.fromY) * eased };
  };
  // Count active timer ticks, so suspending the page cannot exhaust the budget.
  // Stop feeding a stalled recorder after four seconds without encoded output.
  let ticksWithoutOutput = 0;
  const paint = (final = false) => {
    if (!frame || (!final && ticksWithoutOutput >= 4 * ${frameRate})) return;
    const now = performance.now();
    const fit = Math.min(canvas.width / frame.width, canvas.height / frame.height);
    const width = frame.width * fit;
    const height = frame.height * fit;
    offsetX = (canvas.width - width) / 2;
    offsetY = (canvas.height - height) / 2;
    if (width < canvas.width || height < canvas.height) {
      context.fillStyle = "#000";
      context.fillRect(0, 0, canvas.width, canvas.height);
    }
    context.drawImage(frame, offsetX, offsetY, width, height);
    scale = (width / frame.width) * frame.cssScale;
    if (ring) {
      const age = (now - ring.at) / 400;
      if (age >= 0 && age < 1) {
        context.beginPath();
        context.arc(offsetX + ring.x * scale, offsetY + ring.y * scale, (8 + 18 * age) * scale, 0, Math.PI * 2);
        context.strokeStyle = "rgba(59,130,246," + (0.9 * (1 - age)) + ")";
        context.lineWidth = 3 * scale;
        context.stroke();
      }
    }
    if (cursor) {
      // The agent cursor (lucide MousePointer2, as in the live panel), never the human arrow.
      const s = 20 / 24 * scale;
      const point = cursorAt(now);
      context.save();
      context.translate(offsetX + point.x * scale - 2 * scale, offsetY + point.y * scale - 2 * scale);
      context.scale(s, s);
      context.lineWidth = 2;
      context.lineJoin = "round";
      context.lineCap = "round";
      context.fillStyle = "#fff";
      context.strokeStyle = "#2563eb";
      context.shadowColor = "rgba(0,0,0,0.25)";
      context.shadowBlur = 2;
      context.fill(AGENT_CURSOR_PATH);
      context.shadowColor = "transparent";
      context.stroke(AGENT_CURSOR_PATH);
      context.restore();
    }
  };
  window.__t3Recorder = {
    async frame(base64, cssWidth) {
      if (tooLarge) return false;
      // A per-character atob copy costs ~30 ms on a 3200x1800 frame and throttles recordings.
      const bytes = Uint8Array.fromBase64(base64);
      const bitmap = await createImageBitmap(new Blob([bytes], { type: "image/jpeg" }));
      if (tooLarge) { bitmap.close(); return false; }
      if (!recorder) {
        // At 2x, a 1080p viewport would allocate a 4K encoder before the first
        // encoded chunk. Fit either orientation without changing page geometry.
        const fit = Math.min(1, 1920 / Math.max(bitmap.width, bitmap.height), 1080 / Math.min(bitmap.width, bitmap.height));
        canvas.width = Math.max(1, Math.round(bitmap.width * fit));
        canvas.height = Math.max(1, Math.round(bitmap.height * fit));
        const mimeType = ["video/mp4;codecs=avc1.640033", "video/webm;codecs=vp9", "video/webm"].find((type) => MediaRecorder.isTypeSupported(type));
        const bitsPerSecond = Math.min(50e6, Math.max(2.5e6, canvas.width * canvas.height * ${frameRate} * 0.05));
        recorder = new MediaRecorder(canvas.captureStream(${frameRate}), { mimeType, videoBitsPerSecond: bitsPerSecond, videoKeyFrameIntervalDuration: 1000 });
        started = new Promise((resolve, reject) => {
          recorder.onstart = resolve;
          recorder.onerror = (event) => reject(event.error);
        });
        stopped = new Promise((resolve) => { recorder.onstop = resolve; });
        recorder.ondataavailable = (event) => {
          if (tooLarge || event.data.size === 0) return;
          if (sizeBytes + event.data.size > ${PROVIDER_SEND_TURN_MAX_FILE_BYTES}) {
            // Keep the chunks under the attachment limit; a prefix of the stream still plays.
            tooLarge = true;
            clearInterval(ringTimer);
            clearInterval(idleTimer);
            frame?.close();
            frame = null;
            if (recorder.state !== "inactive") recorder.stop();
            for (const track of recorder.stream.getTracks()) track.stop();
            return;
          }
          ticksWithoutOutput = 0;
          sizeBytes += event.data.size;
          chunks.push(event.data);
        };
        recorder.start(1000);
        // captureStream only emits on a paint; repainting an idle frame lets the encoder sharpen it.
        idleTimer = setInterval(() => { ticksWithoutOutput++; paint(); }, 1000 / ${frameRate});
      }
      // Frame px per page CSS px, before fitting into the canvas.
      bitmap.cssScale = bitmap.width / cssWidth;
      frame?.close();
      frame = bitmap;
      paint();
      await started;
      return true;
    },
    cursor(x, y, click) {
      if (tooLarge) return;
      const now = performance.now();
      // The idle repaint animates the glide; a retarget eases on from wherever the cursor is.
      const from = cursor ? cursorAt(now) : { x, y };
      if (!cursor || cursor.x !== x || cursor.y !== y) cursor = { fromX: from.x, fromY: from.y, x, y, at: now };
      if (click) {
        ring = { x, y, at: Math.max(now, cursor.at + ${RECORDING_CURSOR_GLIDE_MS}) };
        clearInterval(ringTimer);
        ringTimer = setInterval(() => {
          paint();
          if (performance.now() - ring.at > 400) { ring = null; clearInterval(ringTimer); paint(); }
        }, 33);
      }
      paint();
    },
    async stop() {
      if (!recorder) return { mimeType: null, count: 0, bytes: 0 };
      if (recorder.state !== "inactive") {
        // Consume the cached frame, then wait for the final paint to reach the
        // capture stream. Animation ticks alone can stop before it is delivered.
        const video = document.createElement("video");
        video.muted = true;
        video.srcObject = recorder.stream;
        const nextFrame = () => Promise.race([
          new Promise(resolve => video.requestVideoFrameCallback(resolve)),
          stopped,
        ]);
        const initial = nextFrame();
        void video.play().catch(() => {});
        paint(true);
        await initial;
        if (recorder.state !== "inactive") {
          const delivered = nextFrame();
          recorder.stream.getVideoTracks()[0].requestFrame();
          paint(true);
          await delivered;
        }
        video.pause();
        video.srcObject = null;
        if (recorder.state !== "inactive") recorder.stop();
      }
      clearInterval(idleTimer);
      await stopped;
      return { mimeType: recorder.mimeType, count: chunks.length, bytes: sizeBytes };
    },
    async chunk(index) {
      const bytes = new Uint8Array(await chunks[index].arrayBuffer());
      if (typeof bytes.toBase64 === "function") return bytes.toBase64();
      let binary = "";
      for (let offset = 0; offset < bytes.length; offset += 0x8000) {
        binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
      }
      return btoa(binary);
    },
    download() {
      const link = document.createElement("a");
      link.href = URL.createObjectURL(new Blob(chunks, { type: recorder.mimeType }));
      link.download = "recording";
      link.click();
    },
  };
})()`;
