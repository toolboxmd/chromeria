import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Clock from "effect/Clock";
import * as Path from "effect/Path";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";
import { NativeBrowserDownloadAssetResource } from "@t3tools/contracts/assets";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_FILE_BYTES } from "@t3tools/contracts/chatAttachment";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { PreviewTabId } from "@t3tools/contracts/preview";
import {
  PREVIEW_RECORDING_STOP_TIMEOUT_MS,
  PreviewAutomationRecordingTransferError,
  PreviewAutomationRecordingDesktopUpdateRequiredError,
  PreviewAutomationRecordingArtifact,
  PreviewAutomationActInputs,
  type PreviewAutomationOperation,
  type PreviewAutomationOpenInput,
  type PreviewAutomationRecordingStatus,
  type PreviewAutomationResizeResult,
  type PreviewAutomationSetColorSchemeResult,
  type PreviewAutomationSnapshot,
  type PreviewAutomationSnapshotMetadata,
  type PreviewAutomationSnapshotPixels,
  type PreviewAutomationStatus,
  PreviewAutomationSelectResult,
  type PreviewEvaluateWorld,
  PreviewAutomationUploadInput,
  type PreviewAutomationSolveCaptchaInput,
  type PreviewAutomationAction,
} from "@t3tools/contracts/previewAutomation";
import type {
  PreviewAutomationFillCredentialResult,
  PreviewAutomationSaveSecretResult,
} from "@t3tools/contracts/previewCredential";
import * as ServerBrowser from "../../../preview/ServerBrowser.ts";
import { ChallengeSolver, type ChallengeAction } from "../../../preview/ChallengeSolver.ts";
import { externalReplay, requestDigest, CurrentRequest } from "../../McpRequestReceipts.ts";
import { loadCaller } from "../../threadAccess.ts";
import { assertSameLink, callerLinkOrigin, fencingLinkOrigin } from "../../linkOrigin.ts";
import * as Option from "effect/Option";
import type { ToolActivityIcon } from "@t3tools/contracts/providerRuntime";
import type {
  CaptchaAnswerGenerationResult,
  CaptchaWidgetKind,
} from "@t3tools/provider-core/server/textGeneration";
import {
  parseAttachmentUuid,
  parseAttachmentFileExtension,
  PENDING_ATTACHMENT_THREAD_SEGMENT,
  toSafeThreadAttachmentSegment,
  createPendingAttachmentId,
} from "../../../attachmentStore.ts";
import { resolveAttachmentRelativePath } from "../../../attachmentPaths.ts";
import * as ServerConfig from "../../../config.ts";
import { recordCredentialFill } from "../../../preview/CredentialAudit.ts";
import * as Manager from "../../../preview/Manager.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as TextGeneration from "../../../textGeneration/TextGeneration.ts";
import { fallbackTextGenerationModelSelection } from "@t3tools/shared/serverSettings";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as AttachmentStaging from "../../../assets/AttachmentStaging.ts";
import * as PreviewAutomationBroker from "../../PreviewAutomationBroker.ts";
import { PreviewSnapshotToolkit, PreviewStandardToolkit, PreviewToolkit } from "./tools.ts";

/** Whether a preview the agent
 * said nothing about surfaces is the user's `browserAutoShowFloatingPreview`
 * preference, which is desktop-local and unreadable from here — filling in
 * `true` would silently override it for every `preview_open`.
 */
function normalizePreviewOpenInput(input: PreviewAutomationOpenInput): PreviewAutomationOpenInput {
  const open = input.open ?? input.show;
  return {
    ...input,
    ...(open === undefined ? {} : { open, show: open }),
    reuseExistingTab: input.reuseExistingTab ?? true,
  };
}

const decodePortableDownloads = Schema.decodeUnknownEffect(
  Schema.Array(
    Schema.Struct({
      fileName: Schema.String.check(Schema.isMaxLength(255)),
      resource: NativeBrowserDownloadAssetResource,
      sizeBytes: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 1024 * 1024 * 1024 })),
      completedAt: Schema.String.check(Schema.isMaxLength(64)),
    }),
  ),
);

const isReportedEvaluation = (
  result: unknown,
): result is { readonly value: unknown; readonly evaluatedIn: PreviewEvaluateWorld } =>
  typeof result === "object" &&
  result !== null &&
  Object.keys(result).length === 2 &&
  "value" in result &&
  "evaluatedIn" in result &&
  (result.evaluatedIn === "isolated" || result.evaluatedIn === "main");

const invoke = Effect.fn("PreviewToolkit.invoke")(function* <A>(
  operation: PreviewAutomationOperation,
  input: unknown,
  timeoutMs?: number,
  tabId?: PreviewTabId,
): Effect.fn.Return<
  { result: A; toolIcon?: ToolActivityIcon },
  | import("@t3tools/contracts/previewAutomation").PreviewAutomationError
  | import("@t3tools/contracts/orchestratorMcp").OrchestratorMcpFailure,
  McpInvocationContext.McpInvocationContext | PreviewAutomationBroker.PreviewAutomationBroker
> {
  const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview");
  const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
  let targetTabId = tabId;
  let reportedPageUrl: string | null | undefined;
  const response = yield* broker.invoke<A>({
    onTargetTab: (resolvedTabId) => {
      targetTabId = resolvedTabId;
    },
    onPageUrl: (url) => {
      reportedPageUrl = url;
    },
    scope,
    operation,
    input,
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
    ...(tabId === undefined ? {} : { tabId }),
  });
  // A remote caller cannot use a destination-local path or private download URL.
  const result =
    scope.client?.linked === true &&
    scope.requestOwner !== undefined &&
    typeof response === "object" &&
    response !== null &&
    "downloads" in response
      ? {
          ...response,
          downloads: yield* decodePortableDownloads(response.downloads).pipe(
            Effect.mapError(
              () =>
                // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
                new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "Portable native browser downloads are unsupported by this host.",
                }),
            ),
          ),
        }
      : response;
  // A fill's result carries only vault data, so no live page URL rides along with it.
  // Dialog returns PreviewAutomationStatus directly (no toolIcon field) and close just closed the tab.
  if (
    [
      "status",
      "open",
      "navigate",
      "snapshot",
      "recordingStop",
      "fillCredential",
      "saveSecret",
      "dialog",
      "close",
    ].includes(operation)
  )
    return { result };
  const pageUrl =
    reportedPageUrl !== undefined
      ? reportedPageUrl
      : yield* (() => {
          const statusTabId =
            (operation !== "evaluate" && typeof result === "object" && result !== null
              ? (result as { tabId?: PreviewTabId }).tabId
              : undefined) ?? targetTabId;
          return broker
            .invoke<Pick<PreviewAutomationStatus, "url">>({
              scope,
              operation: "status",
              input: { urlOnly: true },
              timeoutMs: 500,
              updateCurrentTab: false,
              ...(statusTabId === undefined ? {} : { tabId: statusTabId }),
            })
            .pipe(
              Effect.map((page) => page.url),
              Effect.orElseSucceed(() => null),
            );
        })();
  return {
    result,
    ...(pageUrl && /^https?:\/\//i.test(pageUrl) && pageUrl.length <= 4096
      ? { toolIcon: { _tag: "website" as const, pageUrl } }
      : {}),
  };
});

const authorizeVaultLogin = Effect.gen(function* () {
  const caller = yield* loadCaller();
  const origin = callerLinkOrigin(caller);
  const limits = McpInvocationContext.clientModeCeiling(caller.scope.client);
  if (
    fencingLinkOrigin(caller) !== undefined ||
    (caller.scope.client?.linked &&
      (caller.scope.peer === undefined ||
        limits.runtimeMode !== "full-access" ||
        limits.interactionMode !== "default"))
  )
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "A linked caller needs full access to use this environment's credential vault.",
    });
  return origin === undefined ? [] : [origin.label];
});

const invokeTargeted = <A extends object>(
  operation: PreviewAutomationOperation,
  input: {
    readonly tabId?: PreviewTabId | undefined;
    readonly [key: string]: unknown;
  },
  timeoutMs?: number,
) => {
  const { tabId, ...operationInput } = input;
  return invoke<A>(operation, operationInput, timeoutMs, tabId).pipe(
    Effect.map(({ result, toolIcon }) => ({
      ...result,
      ...(toolIcon ? { toolIcon } : {}),
    })),
  );
};

// One bounded solve per call: one action per pass inside a wall budget, so an image grid's
// tile clicks and its Verify fit a single call; a failed solve reveals the tab for the person
// instead of stalling the caller.
const SOLVE_CAPTCHA_MAX_PASSES = 12;
const SOLVE_CAPTCHA_WALL_MS = 60_000;
// A 4x4 grid is the largest reCAPTCHA challenge; more steps per answer are a hostile page, not a widget.
const SOLVE_CAPTCHA_MAX_STEPS = 16;
// Targets come from a snapshot just taken, so a missing locator should fail fast instead of
// burning Playwright's 15 s default wait.
const SOLVE_CAPTCHA_STEP_TIMEOUT_MS = 3_000;
// HUMAN's press-and-hold fills in several seconds and its page reloads once it passes, which
// ends the hold early. A drag by hand takes about a second after the pointer travels.
const SOLVE_CAPTCHA_HOLD_MS = 12_000;
const SOLVE_CAPTCHA_DRAG_TIMEOUT_MS = 6_000;
const SOLVE_CAPTCHA_SNAPSHOT_TIMEOUT_MS = 15_000;
// A page still moving after this long, or this many tree reads, is read as it stands. A
// reCAPTCHA checkbox spins about 0.2 s before its grid opens.
const SOLVE_CAPTCHA_SETTLE_MS = 3_000;
const SOLVE_CAPTCHA_SETTLE_READS = 30;
const CAPTCHA_ACTIONS_WITH_TIMEOUT: ReadonlySet<PreviewAutomationAction> = new Set([
  "click",
  "type",
  "drag",
  "select",
]);

// The tree prints refs as `[ref=t3-<namespace>-<seq>-<f1>e5]` and the click path resolves
// only `aria-ref=<ref>`, so a ref copied bare or as `ref=` would otherwise run as CSS.
const SNAPSHOT_REF = /^(?:ref=)?(t3-[0-9a-z]+-[0-9a-z]+-(?:f\d+)?e\d+)$/;
const snapshotRefLocator = (locator: string | undefined) => {
  const trimmed = locator?.trim();
  if (trimmed === undefined || trimmed.length === 0) return undefined;
  const ref = SNAPSHOT_REF.exec(trimmed)?.[1];
  return ref === undefined ? trimmed : `aria-ref=${ref}`;
};

const CAPTCHA_CHECKBOX_LINE =
  /\bcheckbox\s+"(i'm not a robot|i am not a robot|i am human|verify you are human)"([^\n]*)/i;
const CAPTCHA_OPEN_CHALLENGE =
  /\biframe\s+"[^"]*(?:recaptcha challenge|main content of the hcaptcha challenge)[^"]*"[^:\n]*:|\bbutton\s+"(?:get a new challenge|get an audio challenge|get a visual challenge)"/i;
const INLINE_SNAPSHOT_REF = /\[ref=(t3-[0-9a-z]+-[0-9a-z]+-(?:f\d+)?e\d+)\]/;
// A site's own text captcha, such as Apple's, is an image of characters above a textbox named
// for them. Only a main-frame ref's box is in page coordinates, so frames are left alone.
// Playwright single-quotes YAML lines whose name contains ": ", and hidden inputs report 0x0 boxes.
const TEXT_CAPTCHA_INPUT =
  /^\s*- '?textbox "(?:[^"\\\n]|\\.)*(?:captcha|characters|the (?:image|picture))(?:[^"\\\n]|\\.)*"[^\n]*\[ref=t3-[0-9a-z]+-[0-9a-z]+-e\d+\][^\n]*\[box=-?\d+,(-?\d+),([1-9]\d*),([1-9]\d*)\]/im;
// A text captcha's character image sits directly above its textbox; keep headroom when scrolled.
const TEXT_CAPTCHA_IMAGE_HEADROOM_PX = 160;
const SOLVER_TREE_MAX_CHARS = 20_000;
const SOLVER_MAX_OPTIONS_PER_GROUP = 16;
const OPTION_LINE = /^(\s*)- '?option\b/;
const ZERO_BOX = /\[box=0,0,0,0\]/;

interface CaptchaAction {
  readonly operation: PreviewAutomationAction;
  readonly input: Record<string, unknown>;
}

const findCaptchaCheckbox = (
  tree: string | undefined,
): {
  readonly checked: boolean;
  readonly disabled: boolean;
  readonly ref: string | undefined;
} | null => {
  if (tree === undefined) return null;
  const match = CAPTCHA_CHECKBOX_LINE.exec(tree);
  if (match === null) return null;
  const attrs = match[2] ?? "";
  return {
    checked: /\[checked\]/i.test(attrs),
    disabled: /\[disabled\]/i.test(attrs),
    ref: INLINE_SNAPSHOT_REF.exec(attrs)?.[1],
  };
};

const hasOpenCaptchaChallenge = (tree: string | undefined): boolean =>
  tree !== undefined && CAPTCHA_OPEN_CHALLENGE.test(tree);

/** Page-side code that jumps a text captcha's box into view; true when scrollY actually changed. */
export const textCaptchaIntoView = (tree: string | undefined): string | undefined => {
  const match = tree === undefined ? null : TEXT_CAPTCHA_INPUT.exec(tree);
  if (match === null) return undefined;
  const top = Number(match[1]);
  const height = Number(match[3]);
  return `(() => { const minTop = scrollY > 0 ? Math.min(${TEXT_CAPTCHA_IMAGE_HEADROOM_PX}, Math.max(0, (innerHeight - ${height}) / 2)) : 0; if (${top} >= minTop && ${top + height} <= innerHeight) return false; const before = scrollY; scrollBy({ top: ${top} - Math.max(0, (innerHeight - ${height}) / 2), behavior: "instant" }); return scrollY !== before; })()`;
};

const collapseBulkyOptions = (lines: ReadonlyArray<string>): Array<string> => {
  const compacted: Array<string> = [];
  for (let i = 0; i < lines.length;) {
    const start = OPTION_LINE.exec(lines[i]!);
    if (start === null) {
      compacted.push(lines[i]!);
      i++;
      continue;
    }
    const indent = start[1]!;
    let end = i + 1;
    while (end < lines.length) {
      const next = OPTION_LINE.exec(lines[end]!);
      if (next === null || next[1] !== indent) break;
      end++;
    }
    const count = end - i;
    if (count <= SOLVER_MAX_OPTIONS_PER_GROUP) {
      for (let j = i; j < end; j++) compacted.push(lines[j]!);
    } else {
      let dropped = 0;
      for (let j = i; j < end; j++) {
        const line = lines[j]!;
        if (/\[selected\]/i.test(line) || INLINE_SNAPSHOT_REF.test(line) || !ZERO_BOX.test(line)) {
          compacted.push(line);
        } else {
          dropped++;
        }
      }
      if (dropped > 0) compacted.push(`${indent}- ... (${dropped} options omitted)`);
    }
    i = end;
  }
  return compacted;
};

/**
 * Keeps the solver's prompt small even when fullTree captured 100k chars: drops unselected
 * zero-box `<option>` noise from long selects and windows oversized trees around captcha anchors.
 */
export const compactTreeForSolver = (tree: string | undefined): string | undefined => {
  if (tree === undefined) return undefined;
  const hasOptions = tree.includes("- option") || tree.includes("- 'option");
  if (!hasOptions && tree.length <= SOLVER_TREE_MAX_CHARS) return tree;
  const lines = hasOptions ? collapseBulkyOptions(tree.split("\n")) : tree.split("\n");
  const joined = lines.join("\n");
  if (joined.length <= SOLVER_TREE_MAX_CHARS) return joined;
  const anchorIndices: Array<number> = [];
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]!;
    if (
      CAPTCHA_OPEN_CHALLENGE.test(line) ||
      CAPTCHA_CHECKBOX_LINE.test(line) ||
      TEXT_CAPTCHA_INPUT.test(line)
    ) {
      anchorIndices.push(i);
    }
  }
  if (anchorIndices.length === 0) {
    const marker = "\n... (middle omitted)\n";
    const half = Math.floor((SOLVER_TREE_MAX_CHARS - marker.length) / 2);
    return `${joined.slice(0, half)}${marker}${joined.slice(-half)}`;
  }
  const firstAnchor = anchorIndices[0]!;
  const lastAnchor = anchorIndices[anchorIndices.length - 1]!;
  // Start with the span covering all captcha anchors, then expand downward then upward within budget.
  let from = Math.max(0, firstAnchor - 2);
  let to = Math.min(lines.length - 1, lastAnchor + 1);
  const selectedLength = (startIdx: number, endIdx: number) => {
    let total = 0;
    for (let i = startIdx; i <= endIdx; i++) total += lines[i]!.length + 1;
    return total;
  };
  let size = selectedLength(from, to);
  while (size < SOLVER_TREE_MAX_CHARS && (to < lines.length - 1 || from > 0)) {
    let grew = false;
    if (to < lines.length - 1 && size + lines[to + 1]!.length + 1 <= SOLVER_TREE_MAX_CHARS) {
      to++;
      size += lines[to]!.length + 1;
      grew = true;
    }
    if (from > 0 && size + lines[from - 1]!.length + 1 <= SOLVER_TREE_MAX_CHARS) {
      from--;
      size += lines[from]!.length + 1;
      grew = true;
    }
    if (!grew) break;
  }
  return lines
    .slice(from, to + 1)
    .join("\n")
    .slice(0, SOLVER_TREE_MAX_CHARS);
};

// A tree line's element: Playwright keeps an element's native ref (`f2e9`) across snapshots,
// while every snapshot, navigation or frame swap re-issues the `t3-<namespace>-<generation>-`
// prefix around it. Playwright single-quotes lines whose accessible name contains ": ".
const TREE_LINE_ELEMENT =
  /^\s*- '?([a-z]+)(?: "((?:[^"\\]|\\.)*)")?.*?\[ref=(t3-[0-9a-z]+-[0-9a-z]+-((?:f\d+)?e\d+))\](?:.*?(\[box=-?\d+,-?\d+,-?\d+,-?\d+\]))?/;
const TREE_REF_GENERATION = /t3-[0-9a-z]+-[0-9a-z]+-((?:f\d+)?e\d+)/g;

interface TreeElement {
  readonly ref: string;
  readonly native: string;
  readonly identity: string;
  readonly box: string | undefined;
}

const treeElements = (tree: string): ReadonlyArray<TreeElement> => {
  const elements: Array<TreeElement> = [];
  for (const line of tree.split("\n")) {
    const match = TREE_LINE_ELEMENT.exec(line);
    if (match === null) continue;
    elements.push({
      ref: match[3]!,
      native: match[4]!,
      identity: `${match[1]} ${match[2] ?? ""}`,
      box: match[5],
    });
  }
  return elements;
};

/** The tree without its ref generations, so two reads of an unchanged page compare equal. */
const treeShape = (tree: string | undefined) => tree?.replace(TREE_REF_GENERATION, "$1");

const ARIA_REF_LOCATOR = /^aria-ref=(t3-[0-9a-z]+-[0-9a-z]+-((?:f\d+)?e\d+))$/;
const STEP_REF_KEYS = ["locator", "source", "target"] as const;

const stepNativeRefs = (step: CaptchaAction | undefined): ReadonlyArray<string> => {
  if (step === undefined) return [];
  const refs: Array<string> = [];
  for (const key of STEP_REF_KEYS) {
    const value = step.input[key];
    const native = typeof value === "string" ? ARIA_REF_LOCATOR.exec(value)?.[2] : undefined;
    if (native !== undefined) refs.push(`${key}:${native}`);
  }
  return refs;
};

const usesSnapshotRef = (step: CaptchaAction) => stepNativeRefs(step).length > 0;

const sameStepNativeRefs = (
  a: CaptchaAction | undefined,
  b: CaptchaAction | undefined,
): boolean => {
  const refsA = stepNativeRefs(a);
  const refsB = stepNativeRefs(b);
  return refsA.length === refsB.length && refsA.every((ref, i) => ref === refsB[i]);
};

/**
 * Rewrites every snapshot-ref step (locator, drag source/target) onto a fresher tree: same native
 * ref with the same role and name, or else the one element with the same role, name, and box that
 * replaced it in place. Null when any ref cannot follow.
 */
export const remapCaptchaPlan = (
  plan: ReadonlyArray<CaptchaAction>,
  from: string,
  to: string,
): ReadonlyArray<CaptchaAction> | null => {
  if (!plan.some(usesSnapshotRef)) return plan;
  const fromByRef = new Map<string, TreeElement>();
  for (const element of treeElements(from)) {
    if (!fromByRef.has(element.ref)) fromByRef.set(element.ref, element);
  }
  const toByNativeIdentity = new Map<string, string>();
  const toByIdentityBox = new Map<string, string | null>();
  for (const element of treeElements(to)) {
    const nativeKey = `${element.native}\0${element.identity}`;
    if (!toByNativeIdentity.has(nativeKey)) toByNativeIdentity.set(nativeKey, element.ref);
    if (element.box !== undefined) {
      const boxKey = `${element.identity}\0${element.box}`;
      toByIdentityBox.set(boxKey, toByIdentityBox.has(boxKey) ? null : element.ref);
    }
  }
  const remapRef = (ref: string): string | undefined => {
    const old = fromByRef.get(ref);
    if (old === undefined) return undefined;
    const same = toByNativeIdentity.get(`${old.native}\0${old.identity}`);
    if (same !== undefined) return same;
    if (old.box === undefined) return undefined;
    const inPlace = toByIdentityBox.get(`${old.identity}\0${old.box}`);
    return inPlace ?? undefined;
  };
  const remapped: Array<CaptchaAction> = [];
  for (const step of plan) {
    let nextInput: Record<string, unknown> | undefined;
    for (const key of STEP_REF_KEYS) {
      const value = step.input[key];
      const ref = typeof value === "string" ? ARIA_REF_LOCATOR.exec(value)?.[1] : undefined;
      if (ref === undefined) continue;
      const next = remapRef(ref);
      if (next === undefined) return null;
      nextInput ??= { ...step.input };
      nextInput[key] = `aria-ref=${next}`;
    }
    remapped.push(nextInput === undefined ? step : { ...step, input: nextInput });
  }
  return remapped;
};

const clickAction = (
  locator: string | undefined,
  x: number | undefined,
  y: number | undefined,
): CaptchaAction | null =>
  locator !== undefined
    ? { operation: "click", input: { locator } }
    : x !== undefined && y !== undefined
      ? { operation: "click", input: { x, y } }
      : null;

/** The answer's own action, then a grid's remaining tile clicks and its Verify, in order. */
export const captchaPlan = (
  answer: CaptchaAnswerGenerationResult,
): ReadonlyArray<CaptchaAction> | null => {
  const locator = snapshotRefLocator(answer.locator);
  const own: ReadonlyArray<CaptchaAction> = (() => {
    switch (answer.kind) {
      case "type": {
        if (answer.text === undefined || answer.text.length === 0) return [];
        if (locator === undefined && answer.x !== undefined && answer.y !== undefined) {
          return [
            { operation: "click", input: { x: answer.x, y: answer.y } },
            { operation: "type", input: { text: answer.text, clear: true } },
          ];
        }
        return [
          {
            operation: "type",
            input: {
              text: answer.text,
              ...(locator === undefined ? {} : { locator }),
              clear: true,
            },
          },
        ];
      }
      case "click": {
        const action = clickAction(locator, answer.x, answer.y);
        return action === null ? [] : [action];
      }
      case "hold": {
        const action = clickAction(locator, answer.x, answer.y);
        return action === null
          ? []
          : [{ ...action, input: { ...action.input, holdMs: SOLVE_CAPTCHA_HOLD_MS } }];
      }
      case "drag": {
        const source = snapshotRefLocator(answer.source);
        const target = snapshotRefLocator(answer.target);
        const from =
          source !== undefined
            ? { source }
            : answer.x !== undefined && answer.y !== undefined
              ? { from: { x: answer.x, y: answer.y } }
              : undefined;
        const to =
          target !== undefined
            ? { target }
            : answer.toX !== undefined && answer.toY !== undefined
              ? { to: { x: answer.toX, y: answer.toY } }
              : undefined;
        return from !== undefined && to !== undefined
          ? [{ operation: "drag", input: { ...from, ...to } }]
          : [];
      }
      case "press":
        return answer.key === undefined ? [] : [{ operation: "press", input: { key: answer.key } }];
      case "select":
        return locator !== undefined && answer.values !== undefined && answer.values.length > 0
          ? [{ operation: "select", input: { locator, values: answer.values } }]
          : [];
      default:
        return [];
    }
  })();
  const steps = (answer.steps ?? []).slice(0, SOLVE_CAPTCHA_MAX_STEPS).flatMap((step) => {
    const action = clickAction(snapshotRefLocator(step.locator), step.x, step.y);
    return action === null ? [] : [action];
  });
  const combined = [...own, ...steps];
  return combined.length === 0 ? null : combined;
};

const solveCaptchaOutcome = (
  solved: boolean,
  revealed: boolean,
  kind: CaptchaWidgetKind | undefined,
  detail: string | undefined,
) => ({
  solved,
  revealed,
  ...(kind === undefined ? {} : { kind }),
  ...(detail === undefined ? {} : { detail }),
});

const treeOf = (
  snapshot: Pick<PreviewAutomationSnapshot, "accessibilityTree">,
): string | undefined =>
  typeof snapshot.accessibilityTree === "string"
    ? snapshot.accessibilityTree
    : snapshot.accessibilityTree === undefined || snapshot.accessibilityTree === null
      ? undefined
      : JSON.stringify(snapshot.accessibilityTree);

/** The broker lifts the flag onto its error; the server browser keeps it in `detail`. */
const isStaleRef = (failure: object): boolean =>
  ("staleRef" in failure && failure.staleRef === true) ||
  ("detail" in failure &&
    typeof failure.detail === "object" &&
    failure.detail !== null &&
    isStaleRef(failure.detail));

/** The solver behind `preview_solve_captcha`, on whatever tab `invokeRaw` reaches. */
const runCaptchaSolver = Effect.fn("PreviewToolkit.runCaptchaSolver")(function* <
  E extends { readonly message: string },
>({
  invokeRaw,
  reveal,
  wallMs,
}: {
  readonly invokeRaw: <A>(
    operation: PreviewAutomationOperation,
    operationInput: Record<string, unknown>,
    timeoutMs?: number,
  ) => Effect.Effect<A, E>;
  readonly reveal: () => Effect.Effect<boolean>;
  readonly wallMs: number;
}) {
  const textGenerationOption = yield* Effect.serviceOption(TextGeneration.TextGeneration);
  const serverSettingsOption = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const serverConfig = yield* ServerConfig.ServerConfig;
  const settings =
    serverSettingsOption._tag === "Some"
      ? yield* serverSettingsOption.value.getSettings.pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("Could not read fallback model settings for the captcha solver.", {
              cause,
            }),
          ),
          Effect.mapError(
            () =>
              new OrchestratorMcpFailure({
                code: "capability_denied",
                message: "Could not read fallback model settings.",
              }),
          ),
        )
      : null;
  const preferred = settings?.defaultModelSelection ?? null;
  // The eyes gate lives in TextGeneration.make, which knows every instance's driver;
  // a blind preferred model falls back there instead of here guessing from settings.
  const selection =
    settings === null
      ? null
      : (preferred ?? fallbackTextGenerationModelSelection(settings.providerInstances, () => true));
  if (textGenerationOption._tag === "None" || selection === null)
    return solveCaptchaOutcome(
      false,
      yield* reveal(),
      undefined,
      "No text-generation provider can read the page.",
    );
  const textGeneration = textGenerationOption.value;
  const startedAt = yield* Clock.currentTimeMillis;
  const remainingWallMs = () =>
    Clock.currentTimeMillis.pipe(Effect.map((now) => wallMs - (now - startedAt)));
  const askSolver = Effect.fn("PreviewToolkit.solveCaptcha.askSolver")(function* (
    image: { readonly mimeType: string; readonly data: string },
    accessibilityTree: string | undefined,
    previousFailure: string | undefined,
  ) {
    const remaining = yield* remainingWallMs();
    if (remaining <= 0) return null;
    const bytes = Buffer.from(image.data, "base64");
    const attachmentId = createPendingAttachmentId(".png");
    const file = path.join(serverConfig.attachmentsDir, `${attachmentId}.png`);
    yield* fileSystem.writeFile(file, bytes).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("Could not stage the captcha capture.", { cause }),
      ),
      Effect.mapError(
        () =>
          new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Could not stage the captcha capture.",
          }),
      ),
    );
    const remainingSeconds = Math.max(1, Math.floor(remaining / 1000));
    return yield* textGeneration
      .generateCaptchaAnswer({
        cwd: process.cwd(),
        modelSelection: selection,
        projectId: null,
        attachments: [
          {
            type: "image",
            id: attachmentId,
            name: "captcha.png",
            mimeType: image.mimeType,
            sizeBytes: bytes.length,
          },
        ],
        responseTimeout: `${remainingSeconds} seconds` as `${number} seconds`,
        accessibilityTree,
        ...(previousFailure === undefined ? {} : { previousFailure }),
      })
      .pipe(
        Effect.orElseSucceed(() => null),
        Effect.ensuring(
          fileSystem.remove(file, { force: true }).pipe(Effect.orElseSucceed(() => undefined)),
        ),
      );
  });
  const snapshotPage = Effect.fn("PreviewToolkit.solveCaptcha.snapshotPage")(function* () {
    const remaining = yield* remainingWallMs();
    if (remaining <= 0) return null;
    const snapshotResult = yield* invokeRaw<PreviewAutomationSnapshot>(
      "snapshot",
      { pixelsRequired: true, fullTree: true },
      Math.min(SOLVE_CAPTCHA_SNAPSHOT_TIMEOUT_MS, Math.max(1, remaining)),
    ).pipe(Effect.option);
    if (snapshotResult._tag === "None") return null;
    const snapshot = snapshotResult.value;
    const image = "data" in snapshot.screenshot ? snapshot.screenshot : undefined;
    if (image === undefined) return null;
    return { image, tree: treeOf(snapshot) };
  });
  // No screenshot to encode or send to a model: for pass-1 inspection, settling, and remapping.
  const readTree = Effect.fn("PreviewToolkit.solveCaptcha.readTree")(function* () {
    const remaining = yield* remainingWallMs();
    if (remaining <= 0) return undefined;
    const snapshotResult = yield* invokeRaw<PreviewAutomationSnapshotMetadata>(
      "snapshot",
      { pixelsRequired: false, fullTree: true },
      Math.min(SOLVE_CAPTCHA_SNAPSHOT_TIMEOUT_MS, Math.max(1, remaining)),
    ).pipe(Effect.option);
    return snapshotResult._tag === "Some" ? treeOf(snapshotResult.value) : undefined;
  });
  // The solver sees one viewport, so a text captcha outside it is jumped into view before the PNG.
  const scrollTextCaptcha = Effect.fn("PreviewToolkit.solveCaptcha.scrollTextCaptcha")(function* (
    tree: string | undefined,
  ) {
    const expression = textCaptchaIntoView(tree);
    if (expression === undefined) return false;
    const remaining = yield* remainingWallMs();
    if (remaining <= 0) return false;
    const scrolled = yield* invokeRaw<{ readonly value?: unknown }>(
      "evaluate",
      { expression, world: "isolated" },
      Math.min(SOLVE_CAPTCHA_STEP_TIMEOUT_MS, Math.max(1, remaining)),
    ).pipe(Effect.option);
    return scrolled._tag === "Some" && scrolled.value.value === true;
  });
  let actionFailure: string | undefined;
  let acted = false;
  let triedDirectCheckbox = false;
  let needsConfirm = false;
  let sawUncheckedCaptchaCheckbox = false;
  let solvedKind: CaptchaWidgetKind | undefined;
  let passesRun = 0;
  let unseen = false;
  let knownTree: string | undefined;
  const isCheckboxSolved = (tree: string | undefined): boolean => {
    if (!acted || !sawUncheckedCaptchaCheckbox || hasOpenCaptchaChallenge(tree)) return false;
    const checkbox = findCaptchaCheckbox(tree);
    return checkbox !== null && checkbox.checked;
  };
  // A screenshot taken mid-transition shows a half-loaded grid or a spinning checkbox, which the
  // model misreads; read the tree until two reads agree with no checkbox spinning, and after a
  // checkbox click until the page has also moved. Returns the settled tree so the next pass can
  // scroll before taking a PNG, and solved=true when the checkbox is already done.
  const settle = Effect.fn("PreviewToolkit.solveCaptcha.settle")(function* (
    before: string | undefined,
    expectChange: boolean,
  ) {
    const beforeShape = expectChange ? treeShape(before) : undefined;
    const settleUntil = (yield* Clock.currentTimeMillis) + SOLVE_CAPTCHA_SETTLE_MS;
    let previous: string | undefined;
    let lastTree: string | undefined;
    for (let read = 0; read < SOLVE_CAPTCHA_SETTLE_READS; read++) {
      if (read > 0) {
        const interval = SOLVE_CAPTCHA_SETTLE_MS / SOLVE_CAPTCHA_SETTLE_READS;
        if (
          (yield* Clock.currentTimeMillis) + interval >= settleUntil ||
          (yield* remainingWallMs()) <= interval
        )
          return { solved: false, tree: lastTree };
        yield* Effect.sleep(interval);
      }
      if ((yield* Clock.currentTimeMillis) >= settleUntil) return { solved: false, tree: lastTree };
      const tree = yield* readTree();
      if (tree === undefined) return { solved: false, tree: lastTree };
      lastTree = tree;
      if (isCheckboxSolved(tree)) return { solved: true, tree };
      const shape = treeShape(tree);
      const spinning =
        findCaptchaCheckbox(tree)?.disabled === true && !hasOpenCaptchaChallenge(tree);
      if (shape === previous && !spinning && !(expectChange && shape === beforeShape))
        return { solved: false, tree };
      previous = shape;
    }
    return { solved: false, tree: lastTree };
  });
  const runPlan = Effect.fn("PreviewToolkit.solveCaptcha.runPlan")(function* (
    plan: ReadonlyArray<CaptchaAction>,
    readTreeAtPlan: string | undefined,
  ) {
    let steps = plan;
    let tree = readTreeAtPlan;
    let landed = 0;
    let remapped = false;
    for (let index = 0; index < steps.length;) {
      const step = steps[index];
      if (step === undefined) break;
      const remaining = yield* remainingWallMs();
      if (remaining <= 0)
        return {
          landed,
          failure: `The solver's ${step.operation} did not land: solve timeout budget exhausted.`,
        };
      const holdMs = step.input["holdMs"];
      const stepTimeoutMs = Math.min(
        typeof holdMs === "number"
          ? holdMs + SOLVE_CAPTCHA_STEP_TIMEOUT_MS
          : step.operation === "drag"
            ? SOLVE_CAPTCHA_DRAG_TIMEOUT_MS
            : SOLVE_CAPTCHA_STEP_TIMEOUT_MS,
        Math.max(1, remaining),
      );
      const stepInput = CAPTCHA_ACTIONS_WITH_TIMEOUT.has(step.operation)
        ? { ...step.input, timeoutMs: stepTimeoutMs }
        : step.input;
      const result = yield* invokeRaw<object>(step.operation, stepInput, stepTimeoutMs).pipe(
        Effect.result,
      );
      if (result._tag === "Success") {
        landed++;
        index++;
        continue;
      }
      // Refs the model read can go stale while it thinks or as the grid swaps a tile; one tree
      // read recovers them instead of a fresh screenshot and model read.
      if (!remapped && tree !== undefined && usesSnapshotRef(step)) {
        remapped = true;
        const fresh = yield* readTree();
        const rest = fresh === undefined ? null : remapCaptchaPlan(steps.slice(index), tree, fresh);
        const stale = isStaleRef(result.failure);
        if (fresh !== undefined && rest !== null && (stale || !sameStepNativeRefs(rest[0], step))) {
          steps = [...steps.slice(0, index), ...rest];
          tree = fresh;
          continue;
        }
      }
      return {
        landed,
        failure: `The solver's ${step.operation} did not land: ${result.failure.message}`,
      };
    }
    return { landed, failure: undefined };
  });
  for (let pass = 0; pass < SOLVE_CAPTCHA_MAX_PASSES; pass++) {
    if ((yield* remainingWallMs()) <= 0) break;
    passesRun++;
    needsConfirm = false;
    // Pass 1 reads the cheap tree first so direct checkbox clicks take 0 PNGs and below-the-fold
    // text captchas scroll before the single PNG capture.
    const preTree = pass === 0 ? yield* readTree() : knownTree;
    knownTree = undefined;
    let plan: ReadonlyArray<CaptchaAction> | null;
    let answerKind: CaptchaWidgetKind | undefined;
    let checkboxClick = false;
    let skippedCheckbox: string | undefined;
    let pageTree: string | undefined;
    const preCheckbox = findCaptchaCheckbox(preTree);
    if (preCheckbox !== null && !preCheckbox.checked) {
      sawUncheckedCaptchaCheckbox = true;
    }
    const preChallengeOpen = hasOpenCaptchaChallenge(preTree);
    if (
      !acted &&
      !triedDirectCheckbox &&
      preCheckbox !== null &&
      !preCheckbox.checked &&
      preCheckbox.ref !== undefined &&
      !preChallengeOpen
    ) {
      triedDirectCheckbox = true;
      plan = [{ operation: "click", input: { locator: `aria-ref=${preCheckbox.ref}` } }];
      answerKind = "click";
      checkboxClick = true;
      pageTree = preTree;
    } else {
      if (preTree !== undefined) {
        yield* scrollTextCaptcha(preTree);
      }
      let page = yield* snapshotPage();
      if (page === null) break;
      if (preTree === undefined && (yield* scrollTextCaptcha(page.tree))) {
        page = yield* snapshotPage();
        if (page === null) break;
      }
      pageTree = page.tree;
      if (isCheckboxSolved(page.tree)) {
        return solveCaptchaOutcome(true, false, solvedKind, undefined);
      }
      const checkbox = findCaptchaCheckbox(page.tree);
      if (checkbox !== null && !checkbox.checked) {
        sawUncheckedCaptchaCheckbox = true;
      }
      const challengeOpen = hasOpenCaptchaChallenge(page.tree);
      if (
        !acted &&
        !triedDirectCheckbox &&
        checkbox !== null &&
        !checkbox.checked &&
        checkbox.ref !== undefined &&
        !challengeOpen
      ) {
        triedDirectCheckbox = true;
        plan = [{ operation: "click", input: { locator: `aria-ref=${checkbox.ref}` } }];
        answerKind = "click";
        checkboxClick = true;
      } else {
        const answerResult = yield* askSolver(
          page.image,
          compactTreeForSolver(page.tree),
          actionFailure,
        ).pipe(Effect.option);
        const answer = answerResult._tag === "Some" ? answerResult.value : null;
        if (answer === null) break;
        // Each pass re-reads the page, so the next read is also the confirmation: a widget gone
        // after an action means that action landed the solve.
        if (answer.present !== true) {
          // A model that calls a still-open challenge gone has misread it; the tree decides.
          if (acted && !challengeOpen)
            return solveCaptchaOutcome(true, false, solvedKind, undefined);
          unseen = !acted;
          break;
        }
        plan = captchaPlan(answer);
        answerKind = answer.kind;
        // Clicking the checkbox under an open grid resets the challenge the tiles were chosen for.
        if (plan !== null && challengeOpen && checkbox?.ref !== undefined) {
          const checkboxLocator = `aria-ref=${checkbox.ref}`;
          const kept = plan.filter((step) => step.input["locator"] !== checkboxLocator);
          if (kept.length < plan.length) {
            skippedCheckbox =
              "The challenge is open, so the checkbox click was skipped; act on its tiles and its Verify or Skip button.";
            plan = kept.length === 0 ? null : kept;
          }
        }
      }
    }
    // An answer that names no action is the model stalling on a widget that still stands, not a
    // finished solve: read the page again instead of giving up.
    if (plan === null) {
      if (skippedCheckbox !== undefined) actionFailure = skippedCheckbox;
      continue;
    }
    const run = yield* runPlan(plan, pageTree);
    actionFailure = run.failure ?? skippedCheckbox;
    if (run.landed > 0) {
      acted = true;
      needsConfirm = true;
      if (run.failure === undefined) solvedKind = answerKind;
      const settled = yield* settle(pageTree, checkboxClick);
      if (settled.solved) return solveCaptchaOutcome(true, false, solvedKind, undefined);
      knownTree = settled.tree;
    }
  }
  // The last action can land after the final read, leaving a solved widget the loop never saw;
  // confirm once more before reporting a failure.
  if (needsConfirm) {
    if (knownTree !== undefined) {
      yield* scrollTextCaptcha(knownTree);
    }
    let finalPage = yield* snapshotPage();
    if (
      finalPage !== null &&
      knownTree === undefined &&
      (yield* scrollTextCaptcha(finalPage.tree))
    ) {
      finalPage = yield* snapshotPage();
    }
    if (finalPage !== null) {
      if (isCheckboxSolved(finalPage.tree)) {
        return solveCaptchaOutcome(true, false, solvedKind, undefined);
      }
      const finalAnswer = yield* askSolver(
        finalPage.image,
        compactTreeForSolver(finalPage.tree),
        actionFailure,
      ).pipe(Effect.option);
      if (
        finalAnswer._tag === "Some" &&
        finalAnswer.value !== null &&
        finalAnswer.value.present === false &&
        !hasOpenCaptchaChallenge(finalPage.tree)
      )
        return solveCaptchaOutcome(true, false, solvedKind, undefined);
    }
  }
  return solveCaptchaOutcome(
    false,
    yield* reveal(),
    undefined,
    actionFailure ??
      (unseen
        ? "The solver saw no captcha widget in the page capture."
        : `The widget survived ${passesRun} passes.`),
  );
});

export const solveCaptcha = Effect.fn("PreviewToolkit.solveCaptcha")(function* (
  input: PreviewAutomationSolveCaptchaInput,
) {
  const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview");
  const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
  const managerOption = yield* Effect.serviceOption(Manager.PreviewManager);
  let tabId = input.tabId;
  if (tabId === undefined) {
    const status = yield* broker.invoke<PreviewAutomationStatus>({
      scope,
      operation: "status",
      input: {},
    });
    tabId = status.tabId ?? undefined;
  }
  return yield* runCaptchaSolver({
    invokeRaw: <A>(
      operation: PreviewAutomationOperation,
      operationInput: Record<string, unknown>,
      timeoutMs?: number,
    ) =>
      broker.invoke<A>({
        scope,
        operation,
        input: operationInput,
        ...(timeoutMs === undefined ? {} : { timeoutMs }),
        ...(tabId === undefined ? {} : { tabId }),
      }),
    reveal: () =>
      tabId === undefined || managerOption._tag === "None"
        ? Effect.succeed(false)
        : managerOption.value
            .requestReveal({ threadId: scope.thread.threadId, tabId, force: true })
            .pipe(
              Effect.as(true),
              Effect.orElseSucceed(() => false),
            ),
    wallMs: input.timeoutMs ?? SOLVE_CAPTCHA_WALL_MS,
  });
});

/** Lets the server browser try the same solver before a challenge becomes a Site hold. */
export const layerChallengeSolver = Layer.effect(
  ChallengeSolver,
  Effect.gen(function* () {
    const context = yield* Effect.context<
      | FileSystem.FileSystem
      | Path.Path
      | ServerConfig.ServerConfig
      | ServerSettings.ServerSettingsService
      | TextGeneration.TextGeneration
    >();
    return ChallengeSolver.of({
      // The hold that follows a last failure reveals the tab, so an attempt never does.
      solve: Effect.fn("ChallengeSolver.solve")((invokeRaw: ChallengeAction) =>
        runCaptchaSolver({
          invokeRaw,
          reveal: () => Effect.succeed(false),
          wallMs: SOLVE_CAPTCHA_WALL_MS,
        }).pipe(Effect.provideContext(context)),
      ),
    });
  }),
);

const decodeActInput = Record.map(PreviewAutomationActInputs, (schema) =>
  Schema.decodeUnknownEffect(schema),
);
const decodeUploadIntent = Schema.decodeUnknownEffect(PreviewAutomationUploadInput);
const uploadPreviewFiles = Effect.fn("PreviewToolkit.upload")(function* (untrusted: unknown) {
  const refused = () =>
    new OrchestratorMcpFailure({
      code: "invalid_request",
      message:
        "Provide either local paths or verified artifacts for the exact current browser opening (20 files/100 MiB).",
    });
  const input = yield* decodeUploadIntent(untrusted).pipe(Effect.mapError(refused));
  const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview");
  if (input.artifacts === undefined) {
    if (input.paths === undefined || (scope.client?.linked === true && input.paths.length > 0))
      return yield* refused();
    return yield* invokeTargeted<object>("upload", input, input.timeoutMs);
  }
  const resource = input.resource;
  const request = yield* CurrentRequest;
  const staging = yield* Effect.serviceOption(AttachmentStaging.AttachmentStaging);
  const browser = yield* Effect.serviceOption(ServerBrowser.ServerBrowser);
  if (
    resource === undefined ||
    request === undefined ||
    Option.isNone(staging) ||
    Option.isNone(browser) ||
    browser.value.authorizeViewer === undefined ||
    resource.environmentId !== scope.environmentId ||
    resource.threadId !== scope.thread.threadId ||
    (input.tabId !== undefined && input.tabId !== resource.tabId)
  )
    return yield* refused();
  const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
  const actual = browser.value.authorizeViewer;
  const current = actual(resource).pipe(
    Effect.mapError(refused),
    Effect.andThen(McpToolAccess.checkPreviewAccess(scope, resource.threadId)),
  );
  yield* current;
  const previous = yield* externalReplay<object>();
  if (Option.isSome(previous)) {
    yield* current;
    return { ...previous.value };
  }
  const status = yield* broker.invoke<PreviewAutomationStatus>({
    scope,
    operation: "status",
    input: {},
    tabId: resource.tabId,
    updateCurrentTab: false,
  });
  if (
    status.resource === undefined ||
    requestDigest(status.resource) !== requestDigest(resource) ||
    status.control?.owner === "human" ||
    (status.control?.owner === "agent" && status.control.ownedByCaller !== true)
  )
    return yield* refused();
  const attachments = input.artifacts.map((reference) => ({
    type: "file" as const,
    id: reference.attachmentId,
    name: reference.name,
    mimeType: reference.mimeType,
    sizeBytes: reference.sizeBytes,
  }));
  const verifiedPaths: Array<string> = [];
  for (const [index, reference] of input.artifacts.entries()) {
    yield* current;
    if (reference.environmentId !== scope.environmentId) return yield* refused();
    const verified = yield* staging.value.verify(scope, attachments[index]!);
    if (requestDigest(verified.reference) !== requestDigest(reference)) return yield* refused();
    yield* current;
    verifiedPaths.push(verified.path);
  }
  yield* staging.value.reserveTransfer(
    scope,
    `preview-input:${request.id}`,
    `preview:${requestDigest(resource)}`,
    attachments,
    input.artifacts,
  );
  yield* current;
  return yield* invokeTargeted<object>(
    "upload",
    {
      paths: verifiedPaths,
      tabId: resource.tabId,
      ...(input.selector === undefined ? {} : { selector: input.selector }),
      ...(input.locator === undefined ? {} : { locator: input.locator }),
      ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
    },
    input.timeoutMs,
  );
});

const UploadedRecordingArtifact = Schema.Struct({
  ...PreviewAutomationRecordingArtifact.fields,
  uploadedAttachmentId: Schema.optional(Schema.String),
});
const decodeUploadedRecordingArtifact = Schema.decodeUnknownEffect(UploadedRecordingArtifact);

export const claimPreviewRecording = Effect.fn("PreviewToolkit.claimRecording")(function* (
  threadId: ThreadId,
  response: unknown,
) {
  const artifact = yield* decodeUploadedRecordingArtifact(response).pipe(
    Effect.mapError(
      (cause) =>
        new PreviewAutomationRecordingTransferError({
          threadId,
          cause,
        }),
    ),
  );
  if (!artifact.uploadedAttachmentId) {
    return yield* new PreviewAutomationRecordingDesktopUpdateRequiredError({ threadId });
  }
  const config = yield* ServerConfig.ServerConfig;
  const uuid = parseAttachmentUuid(artifact.uploadedAttachmentId);
  const extension = parseAttachmentFileExtension(artifact.uploadedAttachmentId);
  const threadSegment = toSafeThreadAttachmentSegment(threadId);
  const pendingId = `${PENDING_ATTACHMENT_THREAD_SEGMENT}-${uuid}-${extension}`;
  if (!uuid || !extension || !threadSegment || artifact.uploadedAttachmentId !== pendingId) {
    return yield* new PreviewAutomationRecordingTransferError({
      threadId,
    });
  }
  const finalId = `${threadSegment}-${uuid}-${extension}`;
  const currentPath = resolveAttachmentRelativePath({
    attachmentsDir: config.attachmentsDir,
    relativePath: `${pendingId}.${extension}`,
  });
  const finalPath = resolveAttachmentRelativePath({
    attachmentsDir: config.attachmentsDir,
    relativePath: `${finalId}.${extension}`,
  });
  if (!currentPath || !finalPath) {
    return yield* new PreviewAutomationRecordingTransferError({ threadId });
  }
  const { uploadedAttachmentId: _uploadedAttachmentId, ...recording } = artifact;
  const attachment = {
    type: "file" as const,
    id: finalId,
    name: `recording.${extension}`,
    mimeType: artifact.mimeType,
    sizeBytes: artifact.sizeBytes,
  };
  const staging = yield* Effect.serviceOption(AttachmentStaging.AttachmentStaging);
  const scope = yield* Effect.serviceOption(McpInvocationContext.McpInvocationContext);
  if (Option.isSome(staging) && Option.isSome(scope)) {
    if (scope.value.thread?.threadId !== threadId)
      return yield* new PreviewAutomationRecordingTransferError({ threadId });
    const resource = yield* staging.value.claimRecording(
      scope.value,
      pendingId,
      attachment,
      "preview",
      McpToolAccess.checkPreviewAccess(scope.value, threadId),
    );
    return { ...recording, id: finalId, path: finalPath, resource };
  }
  // Minimal legacy compositions have no durable acceptance evidence. First
  // publication is exclusive; an existing path is never guessed to be ours.
  const fileSystem = yield* FileSystem.FileSystem;
  yield* Effect.gen(function* () {
    const bytes = yield* fileSystem.readFile(currentPath);
    if (
      bytes.byteLength !== artifact.sizeBytes ||
      artifact.sizeBytes < 1 ||
      artifact.sizeBytes > PROVIDER_SEND_TURN_MAX_FILE_BYTES
    )
      return yield* new PreviewAutomationRecordingTransferError({ threadId });
    yield* fileSystem.writeFile(finalPath, bytes, { flag: "wx" });
  }).pipe(
    Effect.mapError((cause) => new PreviewAutomationRecordingTransferError({ threadId, cause })),
  );
  return { ...recording, id: finalId, path: finalPath, resource: undefined };
});

/** Snapshot access is independent of any renderer, page or tab state. */
const authorizePreviewTarget = McpInvocationContext.requireThreadMcpCapability("preview").pipe(
  Effect.andThen(loadCaller()),
  Effect.flatMap((caller) =>
    caller.caller === undefined
      ? Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "Snapshot access needs its authorized calling thread.",
          }),
        )
      : assertSameLink(
          caller.scope.client?.linked ? { scope: caller.scope, caller: undefined } : caller,
          caller.caller,
        ),
  ),
);

export const authorizeSnapshot = authorizePreviewTarget;

const handlers = {
  preview_dialog: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<PreviewAutomationStatus>("dialog", input),
    "external-unknown",
  ),
  preview_status: McpToolAccess.readsAsCaller((input) =>
    invokeTargeted<PreviewAutomationStatus>("status", input ?? {}),
  ),
  // Models often pass a dev server as both `url` and `target`; the target knows the environment.
  preview_open: McpToolAccess.actsOnResource(
    "preview",
    ({ target, url, ...input }) =>
      Effect.gen(function* () {
        const opened = yield* invokeTargeted<PreviewAutomationStatus>(
          "open",
          normalizePreviewOpenInput(
            target === undefined && url !== undefined ? { ...input, url } : input,
          ),
        );
        if (target === undefined || opened.tabId === null) return opened;
        return yield* invokeTargeted<PreviewAutomationStatus>("navigate", {
          target,
          tabId: opened.tabId,
          ...((input.open ?? input.show) === true
            ? { [PreviewAutomationBroker.explicitReveal]: true }
            : {}),
        });
      }),
    "external-unknown",
  ),
  preview_navigate: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<PreviewAutomationStatus>("navigate", input, input.timeoutMs),
    "external-unknown",
  ),
  preview_resize: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<PreviewAutomationResizeResult>("resize", input, input.timeoutMs),
    "external-unknown",
  ),
  preview_set_appearance: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<PreviewAutomationSetColorSchemeResult>("setColorScheme", input),
    "external-unknown",
  ),
  preview_snapshot: McpToolAccess.readsAsCaller((input) => {
    const { includeImage, save, ...operationInput } = input ?? {};
    // The saved file is for people, so it keeps the resolution the agent's image is capped below.
    return authorizeSnapshot.pipe(
      Effect.andThen(
        invokeTargeted<
          | PreviewAutomationSnapshot
          | PreviewAutomationSnapshotMetadata
          | PreviewAutomationSnapshotPixels
        >("snapshot", {
          ...operationInput,
          ...(save === true ? { fullScreenshot: true } : {}),
          ...(includeImage === true || save === true ? {} : { pixelsRequired: false }),
          ...(save === true && includeImage !== true ? { pageDetailsRequired: false } : {}),
        }),
      ),
    );
  }),
  preview_act: McpToolAccess.actsAsCaller(({ action, ...input }) =>
    // The flat schema offers modifiers to every action; decoding would silently drop them.
    (input.modifiers !== undefined && !("modifiers" in PreviewAutomationActInputs[action].fields)
      ? Effect.fail(
          new OrchestratorMcpFailure({
            code: "invalid_request",
            message: `${action} does not take modifiers; only press does.`,
          }),
        )
      : decodeActInput[action](input).pipe(
          Effect.mapError(
            (cause) =>
              new OrchestratorMcpFailure({ code: "invalid_request", message: cause.message }),
          ),
        )
    ).pipe(
      Effect.flatMap((decoded) =>
        invokeTargeted<object>(
          action,
          decoded,
          "timeoutMs" in decoded ? decoded.timeoutMs : undefined,
        ),
      ),
    ),
  ),
  preview_click: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<object>("click", input, input.timeoutMs),
    "external-unknown",
  ),
  preview_type: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<object>("type", input, input.timeoutMs),
    "external-unknown",
  ),
  preview_hover: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<object>("hover", input, input.timeoutMs),
    "external-unknown",
  ),
  preview_select: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<PreviewAutomationSelectResult>("select", input, input.timeoutMs),
    "external-unknown",
  ),
  preview_drag: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<object>("drag", input, input.timeoutMs),
    "external-unknown",
  ),
  preview_fill_credential: McpToolAccess.actsOnResource(
    "preview",
    (input) =>
      Effect.gen(function* () {
        const links = yield* authorizeVaultLogin;
        const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview");
        // The audit line takes nothing from the page: only the matched vault host.
        const audit = (site: string | null, result: string) =>
          recordCredentialFill({
            environmentId: scope.environmentId,
            threadId: scope.thread.threadId,
            ...(links.length === 0 ? {} : { links }),
            item: input.item,
            field: input.field,
            site,
            result,
          });
        return yield* invokeTargeted<PreviewAutomationFillCredentialResult>(
          "fillCredential",
          input,
          input.timeoutMs,
        ).pipe(
          Effect.tap((result) => audit(result.site, "filled")),
          Effect.tapError((error) =>
            audit(null, error._tag === "PreviewCredentialError" ? error.reason : error._tag),
          ),
        );
      }),
    "external-unknown",
  ),
  preview_solve_captcha: McpToolAccess.actsOnResource(
    "preview",
    (input) => solveCaptcha(input),
    "external-unknown",
  ),
  // The path names a file on this machine, so a call forwarded from a linked environment is refused.
  preview_save_secret: McpToolAccess.actsOnResource(
    "preview",
    ({ tabId, ...input }) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview");
        if (scope.client?.linked === true)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message:
              "Calls from a linked environment cannot save page values on this machine, which they cannot read.",
          });
        const { result } = yield* invoke<PreviewAutomationSaveSecretResult>(
          "saveSecret",
          input,
          input.timeoutMs,
          tabId,
        );
        return {
          saved: true as const,
          path: result.path,
          length: result.length,
          tabId: result.tabId,
        };
      }),
    "external-unknown",
  ),
  preview_upload: McpToolAccess.actsOnResource(
    "preview",
    (input) => uploadPreviewFiles(input),
    "external-unknown",
  ),
  preview_press: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<object>("press", input),
    "external-unknown",
  ),
  preview_scroll: McpToolAccess.actsOnResource(
    "preview",
    (input) => invokeTargeted<object>("scroll", input),
    "external-unknown",
  ),
  preview_evaluate: McpToolAccess.actsOnResource(
    "preview",
    ({ tabId, ...input }) =>
      invoke<unknown>("evaluate", input, undefined, tabId).pipe(
        Effect.map(({ result, toolIcon }) => {
          // Browsers built before the world option return the bare value.
          const reported = isReportedEvaluation(result) ? result : undefined;
          return {
            value: (reported ? reported.value : result) ?? null,
            ...(reported ? { world: reported.evaluatedIn } : {}),
            ...(toolIcon ? { toolIcon } : {}),
          };
        }),
      ),
    "external-unknown",
  ),
  preview_wait_for: McpToolAccess.readsAsCaller((input) =>
    invokeTargeted<object>("waitFor", input, input.timeoutMs),
  ),
  preview_recording_start: McpToolAccess.actsOnResource(
    "preview",
    (input) =>
      invokeTargeted<PreviewAutomationRecordingStatus>("recordingStart", input ?? {}).pipe(
        Effect.map((status) => ({ ...status, maxSizeBytes: PROVIDER_SEND_TURN_MAX_FILE_BYTES })),
      ),
    "external-unknown",
  ),
  preview_recording_stop: McpToolAccess.actsOnResource(
    "preview",
    (input) =>
      Effect.gen(function* () {
        yield* authorizePreviewTarget;
        const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview");
        const staging = yield* Effect.serviceOption(AttachmentStaging.AttachmentStaging);
        const modern = scope.client?.linked === true && scope.requestOwner !== undefined;
        const request = yield* CurrentRequest;
        if ((modern || request !== undefined) && Option.isNone(staging))
          return yield* new OrchestratorMcpFailure({
            code: "orchestration_error",
            message:
              "The durable media reference owner is unavailable; recording stop was not dispatched.",
          });
        const { tabId, ...operationInput } = input;
        const response = yield* invoke<unknown>(
          "recordingStop",
          { ...operationInput, transferToEnvironment: true },
          PREVIEW_RECORDING_STOP_TIMEOUT_MS,
          tabId,
        );
        const { resource, ...artifact } = yield* claimPreviewRecording(
          scope.thread.threadId,
          response.result,
        );
        if (modern && resource !== undefined) {
          return {
            resource,
            tabId: artifact.tabId,
            mimeType: artifact.mimeType,
            sizeBytes: artifact.sizeBytes,
            createdAt: artifact.createdAt,
            ...(response.toolIcon ? { toolIcon: response.toolIcon } : {}),
          };
        }
        return { ...artifact, ...(response.toolIcon ? { toolIcon: response.toolIcon } : {}) };
      }),
    "external-unknown",
  ),
} satisfies McpToolAccess.Handlers<typeof PreviewToolkit.tools>;

const { preview_snapshot, ...standardHandlers } = handlers;

export const layerStandard = McpToolAccess.toLayer(PreviewStandardToolkit, standardHandlers);

export const layerSnapshot = McpToolAccess.toLayer(PreviewSnapshotToolkit, {
  preview_snapshot,
});
