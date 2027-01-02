// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-date, effecttsgo/global-timers -- Playwright callbacks run outside the Effect runtime.
// Screencasts ignore emulated device scale; real 2x keeps captures sharp.
// --disable-gpu uses cheaper software compositing while preserving SwiftShader WebGL.
import { graphemePrefix } from "@t3tools/shared/graphemes";
import type { NativeBrowserDownloadAssetResource } from "@t3tools/contracts/assets";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  CookieMirrorError,
  type CookieMirrorBatch,
  type MirrorCookie,
} from "@t3tools/contracts/browserCookieMirror";
import {
  BrowserProfile,
  BrowserProfileId,
  BUILT_IN_BROWSER_PROFILES,
  DEFAULT_BROWSER_PROFILE_ID,
  findBrowserProfile,
  INCOGNITO_BROWSER_PROFILE_ID,
  isBuiltInBrowserProfileId,
  resolveBrowserProfiles,
} from "@t3tools/contracts/browserProfile";
import { PROVIDER_SEND_TURN_MAX_FILE_BYTES } from "@t3tools/contracts/chatAttachment";
import {
  isDelegatedAppThread,
  isProviderNativeSubagentThread,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  DEFAULT_BROWSER_RECORDING_FRAME_RATE,
  FILL_PREVIEW_VIEWPORT,
  PreviewViewportSetting as PreviewViewportSettingSchema,
  PreviewClearProfileError,
  PREVIEW_TITLE_MAX_LENGTH,
  truncatePreviewTitle,
  type PreviewReportProfilesInput,
  type PreviewReportStatusInput,
  type PreviewNavStatus,
  type PreviewSessionSnapshot,
  type PreviewViewportSetting,
  type PreviewAppearancePreference,
  PreviewTabId,
  type PreviewViewerResource,
} from "@t3tools/contracts/preview";
import {
  PREVIEW_AUTOMATION_SERVER_OPERATIONS,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID,
  type PreviewAutomationActionEvent,
  type PreviewAutomationClickInput,
  type PreviewAutomationDialogInput,
  type PreviewAutomationConsoleEntry,
  type PreviewAutomationDragInput,
  type PreviewAutomationEvaluateInput,
  type PreviewAutomationHoverInput,
  type PreviewAutomationLoadError,
  type PreviewAutomationNavigateInput,
  type PreviewAutomationNetworkEntry,
  type PreviewAutomationOpenInput,
  type PreviewAutomationPressInput,
  type PreviewAutomationRequest,
  type PreviewAutomationResizeInput,
  type PreviewAutomationScrollInput,
  type PreviewAutomationSelectInput,
  type PreviewAutomationSetColorSchemeInput,
  type PreviewAutomationSnapshot,
  type PreviewAutomationSnapshotInput,
  type PreviewAutomationSnapshotMetadata,
  type PreviewAutomationSnapshotPixels,
  type PreviewAutomationStatus,
  type PreviewAutomationTypeInput,
  type PreviewAutomationUploadInput,
  type PreviewAutomationWaitForInput,
  PreviewWatchError,
  PreviewWatchStartInput,
  PreviewWatchStopInput,
  type PreviewWatchReadInput,
  type PreviewWatchReadResult,
  PreviewAutomationReadPageInput,
} from "@t3tools/contracts/previewAutomation";
import type {
  PreviewAutomationFillCredentialInput,
  PreviewAutomationSaveSecretInput,
} from "@t3tools/contracts/previewCredential";
import type {
  PreviewLoginExportResult,
  PreviewLoginImportResult,
} from "@t3tools/contracts/previewLoginImport";
import { AgentScope } from "@t3tools/shared/AgentScope";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { appLinkUrl } from "@t3tools/shared/appLinks";
import { normalizePreviewUrl } from "@t3tools/shared/preview";
import { resolvePreviewViewport } from "@t3tools/shared/previewViewport";
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Function from "effect/Function";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Exit from "effect/Exit";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type {
  CDPSession,
  ConsoleMessage,
  Download,
  FileChooser,
  Frame,
  Page,
  BrowserContext,
} from "playwright-core";
import { PENDING_ATTACHMENT_THREAD_SEGMENT } from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import { resolveRootCliCommand } from "../cli/invocation.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PreviewAutomationBroker from "../mcp/PreviewAutomationBroker.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import { fillCredential, maskFilledValues, serverBrowserOnly } from "./CredentialFill.ts";
import { CredentialVault, protocolLoggingEnabled } from "./CredentialVault.ts";
import { saveSecret, saveSecretServerBrowserOnly } from "./SecretCapture.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as DesktopBrowserChannel from "./DesktopBrowserChannel.ts";
import * as PreviewAgentActivity from "./PreviewAgentActivity.ts";
import * as PreviewManager from "./Manager.ts";
import * as ServerBrowserPage from "./ServerBrowserPage.ts";
import type { PreviewFrameDelivery } from "./PreviewFrameWindow.ts";
import * as PreviewBrowser from "./PreviewBrowser.ts";
import * as PreviewBrowserHost from "./PreviewBrowserHost.ts";
import { ServerCookieMirrorProfiles } from "./ServerCookieMirrorProfiles.ts";
import { ServerCookieMirrorRemovals } from "./ServerCookieMirrorRemovals.ts";
import { writeBrowserLauncher } from "./browserLauncher.ts";
import { ServerCookieMirror } from "./ServerCookieMirror.ts";
import { ServerLoginCookies } from "./ServerLoginCookies.ts";
import {
  grantPreviewPermissions,
  pagePainting,
  presentAsChrome,
  ServerBrowserContexts,
  agentColorScheme,
  previewViewportSize,
  previewViewportZoom,
  RENDER_SCALE,
  resizeAgentViewport,
  viewportAtZoom,
} from "./ServerBrowserContexts.ts";
import { PageWatchStore } from "./PageWatchStore.ts";
import { installPageWatch } from "./ServerBrowserWatch.ts";
import { BrowserControlInterrupted, SessionControl } from "./SessionControl.ts";
import {
  classifyAntiBotPage,
  isSameSiteApiCheckResponse,
  selfResolveWaitOf,
  siteOf,
  SiteHolds,
  type ChallengeAttempt,
  type HeldSite,
} from "./SiteHold.ts";
import { ChallengeSolver, type ChallengeAction } from "./ChallengeSolver.ts";
import { livePacing, pageClass, SiteActionGate, type Point } from "./HumanInput.ts";
import { installPdfDocumentNavigation, isPdfAssetUrl } from "./PdfDocumentNavigation.ts";
import { rawAsset } from "../rawAsset.ts";

type ServerBrowserContextsLike = Pick<
  ServerBrowserContexts,
  | "contextFor"
  | "openContextFor"
  | "scratchPage"
  | "connectDesktopPage"
  | "clearProfile"
  | "close"
  | "identity"
  | "reservedPage"
>;

interface ServerBrowserContextsFactory {
  readonly create: (
    options: ConstructorParameters<typeof ServerBrowserContexts>[0],
  ) => ServerBrowserContextsLike;
  readonly presentAsChrome: typeof presentAsChrome;
  readonly grantPreviewPermissions: typeof grantPreviewPermissions;
}

export const ServerBrowserContextsProvider = Context.Reference<ServerBrowserContextsFactory>(
  "t3/preview/ServerBrowser/ServerBrowserContextsProvider",
  {
    defaultValue: () => ({
      create: (options) => new ServerBrowserContexts(options),
      presentAsChrome,
      grantPreviewPermissions,
    }),
  },
);

const SERVER_HOST_CLIENT_ID = SERVER_BROWSER_AUTOMATION_CLIENT_ID;
// Each client's report is capped, but the saved catalog is their union, so it has no cap.
const SavedProfilesJson = Schema.fromJsonString(
  Schema.Struct({ profiles: Schema.Array(BrowserProfile), defaultProfileId: BrowserProfileId }),
);
const decodeSavedProfiles = Schema.decodeUnknownEffect(SavedProfilesJson);
const encodeSavedProfiles = Schema.encodeSync(SavedProfilesJson);
// Chromium sends its next frame once one is acked, so the spacing of acks caps viewers near
// 30 fps however many unacked frames the host allows (headless Chromium three, desktop one).
const SCREENCAST_ACK_INTERVAL_MS = 33;
const SCREENCAST_SETTLE_MS = 200;
const SCREENCAST_MOTION_QUALITY = 50;
const SCREENCAST_DOWNSCALE_THRESHOLD_MS = 175;
const SCREENCAST_RECOVER_THRESHOLD_MS = 100;
const SCREENCAST_DOWNSCALE_STREAK = 3;
const SCREENCAST_RECOVER_STREAK = 5;
const SCREENCAST_DOWNSCALE_MIN_DWELL_MS = 2_000;
const SCREENCAST_FULL_FRAME_WINDOW = 7;
const HOST_RECONNECT_DELAY = "1 second";
const DESKTOP_ATTACH_TIMEOUT = "10 seconds";
// A viewer still is best-effort; a capture Chromium never answers must not hold the capture lock.
const VIEWER_STILL_TIMEOUT_MS = 2_000;
const VIEWER_OUTPUT_LIMIT = 64;
const RECORDING_SCREENCAST = { format: "jpeg", quality: 90, everyNthFrame: 1 } as const;
const RECORDING_BINARY_EXPORT_MIN_BYTES = 8 * 1024 * 1024;
const RECORDING_DOWNLOAD_TIMEOUT_MS = 5_000;
const decodeViewportSetting = Schema.decodeUnknownSync(PreviewViewportSettingSchema);
const decodeReadPage = Schema.decodeUnknownSync(PreviewAutomationReadPageInput);
const decodeWatchStart = Schema.decodeUnknownSync(PreviewWatchStartInput);
const decodeWatchStop = Schema.decodeUnknownSync(PreviewWatchStopInput);
const isWatchReadFailure = Schema.is(Schema.Union([PreviewWatchError, OrchestratorMcpFailure]));
const encodeInputJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const AGENT_CURSOR_MOVE_MS = 160;
const AGENT_CURSOR_CLICK_LEAD_MS = 40;
/** A dialog blocks page script, so a desktop size read gives up after this. */
const DESKTOP_VIEWPORT_READ_TIMEOUT = "1 second";
/**
 * A screencast that never acknowledges a pause or resume holds the capture lock no
 * longer than this. Twice this plus the 10 second snapshot deadline fits the broker's
 * 15 second budget.
 */
const SCREENCAST_SETTLE_TIMEOUT_MS = 2000;
/** A desktop page that keeps its size draws nothing on a resize, so the wait gives up. */
const DESKTOP_RESIZE_WAIT_MS = 1000;
/** Answered only once the guest paints a frame; one pixel keeps it cheap. */
const DESKTOP_PAINT_CAPTURE = {
  format: "jpeg",
  quality: 1,
  clip: { x: 0, y: 0, width: 1, height: 1, scale: 1 },
} as const;
// A revealed tab's client opens the panel and attaches its stream a few round trips later, remote ones included.
const REVEAL_VIEWER_WAIT_MS = 1000;
// A desktop panel's shown report waits on the renderer's layout, which a busy machine can push past a second.
const REVEAL_DESKTOP_SHOWN_WAIT_MS = 3000;
const NOT_VISIBLE_REASON =
  "No client has this tab on screen: the user is not looking at this thread, or its browser panel shows something else. The tab stays in this thread's browser panel. If the user should see it, tell them to open it there; opening it again will not show it.";

const DESKTOP_MISSED_WARNING =
  "The desktop app did not take this tab, usually because no T3 Code window is open. It runs in T3's separate headless browser, which does not share the desktop app's sign-ins or cookies, and some sites refuse to sign in there. If the page needs the user's accounts, ask them to open the T3 Code window, then open the page again in a new tab (reuseExistingTab false).";

const sleepUntil = (deadline: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, Math.max(0, deadline - Date.now())));

const EDITABLE_AT_POINT_SCRIPT = rawAsset("preview/editableAtPoint.raw.js");
// Larger selects keep the real press: their options would not fit the 8 MB viewer socket bound.
const SELECT_MENU_OPTION_LIMIT = 10_000;
const SELECT_MENU_LABEL_LIMIT = 150;
/**
 * Guards the dropdown select at a viewport point so the trusted press that follows runs page
 * handlers, then is cancelled after them; `pressed` records whether the page cancelled it first.
 * Follows same-origin frames; returns null where the native popup should open, including selects
 * in cross-origin, sandboxed, or rotated and skewed frames.
 */
const GUARD_SELECT_AT_POINT_SCRIPT = rawAsset("preview/guardSelectAtPoint.raw.js");
/** Describes a pressed select in viewport CSS px and keeps the offered options. */
const OFFER_SELECT_MENU_SCRIPT = rawAsset("preview/offerSelectMenu.raw.js");
const CHOOSE_SELECT_OPTION_SCRIPT = rawAsset("preview/chooseSelectOption.raw.js");
const UNATTACHED_FILL_VIEWPORT = { width: 1280, height: 800 } as const;
const NAVIGATION_TIMEOUT_MS = 15_000;
const DESKTOP_SETUP_TIMEOUT_MS = 15_000;
// Status reads run in the renderer; a busy page must not hold a status past the broker's grace.
const STATUS_READ_MS = 250;
const VIEWER_NAVIGATION_OPTIONS = { waitUntil: "commit", timeout: NAVIGATION_TIMEOUT_MS } as const;
const ACTION_TIMELINE_LIMIT = 50;

export class ServerBrowserTabNotFoundError extends Schema.TaggedError<ServerBrowserTabNotFoundError>()(
  "ServerBrowserTabNotFoundError",
  { threadId: Schema.String, tabId: Schema.String },
) {
  override get message(): string {
    return "The server preview tab does not exist.";
  }
}

const isTabNotFound = Schema.is(ServerBrowserTabNotFoundError);
const isHostSetupError = Schema.is(
  Schema.Union([
    PreviewBrowserHost.PreviewBrowserSandboxError,
    PreviewBrowserHost.PreviewBrowserLibrariesError,
    PreviewBrowserHost.PreviewBrowserRootError,
  ]),
);

class ServerBrowserDownloadsCleanupError extends Schema.TaggedError<ServerBrowserDownloadsCleanupError>()(
  "ServerBrowserDownloadsCleanupError",
  { cause: Schema.Defect() },
) {
  override get message(): string {
    return "The server preview could not clear earlier downloads.";
  }
}

export class ServerBrowserLaunchError extends Schema.TaggedError<ServerBrowserLaunchError>()(
  "ServerBrowserLaunchError",
  { cause: Schema.Defect() },
) {
  override get message(): string {
    return "The server preview browser could not start.";
  }
}

export type ServerBrowserViewerOutput =
  | {
      readonly _tag: "frame";
      readonly data: Uint8Array;
      readonly ack: Effect.Effect<void>;
      /** Called once the viewer has the frame, unlike `ack`, which a fast link runs early. */
      readonly onReceived?: () => void;
    }
  | { readonly _tag: "viewport"; readonly width: number; readonly height: number }
  | {
      readonly _tag: "control";
      readonly canOperate: boolean;
      readonly controller: "agent" | "you" | "another-viewer" | "unclaimed";
      readonly generation: number;
      readonly dialog: {
        readonly dialogId: string;
        readonly type: string;
        readonly message: string;
        readonly defaultValue: string;
        readonly authChallengeId?: string;
      } | null;
    }
  | {
      readonly _tag: "probe";
      readonly x: number;
      readonly y: number;
      readonly editable: boolean;
    }
  | { readonly _tag: "clipboard"; readonly text: string }
  | {
      readonly _tag: "pointer";
      readonly phase: "move" | "click";
      readonly x: number;
      readonly y: number;
      readonly sequence: number;
    }
  | {
      readonly _tag: "fileChooser";
      readonly id: string;
      readonly multiple: boolean;
      readonly accept: string;
    }
  | { readonly _tag: "fileChooserClosed"; readonly id: string }
  | {
      readonly _tag: "selectMenu";
      readonly id: string;
      readonly options: ReadonlyArray<{ readonly label: string; readonly disabled: boolean }>;
      readonly selectedIndex: number;
      readonly x: number;
      readonly y: number;
      readonly width: number;
      readonly height: number;
    }
  | { readonly _tag: "selectMenuClosed"; readonly id: string }
  | { readonly _tag: "controlFailed"; readonly action: "take" | "release" }
  /** The page this viewer controls opened a new tab; the viewer shows it, as a browser would. */
  | { readonly _tag: "popup"; readonly tabId: string; readonly resource?: PreviewViewerResource }
  | {
      readonly _tag: "download";
      readonly id: string;
      readonly fileName: string;
      readonly sizeBytes: number;
    }
  | { readonly _tag: "gone" }
  | { readonly _tag: "reconnect" };

class BrowserInputOverloaded extends Schema.TaggedError<BrowserInputOverloaded>()(
  "BrowserInputOverloaded",
  {},
) {
  override get message() {
    return "Browser input backlog is full. Reconnect after pending input drains.";
  }
}

export interface ServerBrowserViewer {
  readonly output: Queue.Dequeue<ServerBrowserViewerOutput>;
  readonly input: (message: unknown) => Effect.Effect<void, BrowserInputOverloaded>;
  readonly enqueueInput: (
    message: unknown,
  ) => Effect.Effect<void, BrowserInputOverloaded, Scope.Scope>;
  readonly setPaused: (paused: boolean) => Effect.Effect<void>;
  /** Changes the frame size cap without detaching, so control stays with this viewer. */
  readonly setFrameCap: (maxWidth: number, maxHeight: number) => Effect.Effect<void>;
  /** Reports a clean single-frame delivery sample, or null for an unprobed/stale frame. */
  readonly reportDelivery?: (sample: PreviewFrameDelivery | null) => void;
  /** Whether the viewer is currently downscaled and needs fresh single-frame probes to recover. */
  readonly isDownscaled?: () => boolean;
}

export type ProfileReporter = (input: PreviewReportProfilesInput) => Effect.Effect<void>;

export class ServerBrowser extends Context.Service<
  ServerBrowser,
  {
    /** Retained queue only, including while the host thread is settled. */
    readonly readWatch?: <R>(
      input: PreviewWatchReadInput,
      authorizeReader: Effect.Effect<void, OrchestratorMcpFailure, R>,
    ) => Effect.Effect<PreviewWatchReadResult, PreviewWatchError | OrchestratorMcpFailure, R>;
    /** Masks the passwords and codes filled in the thread's tabs, for results built elsewhere. */
    readonly maskFilled?: <A>(threadId: string, result: A) => A;
    readonly attachViewer: (input: {
      readonly threadId: string;
      readonly tabId: string;
      readonly maxWidth: number;
      readonly maxHeight: number;
      readonly quality: number;
      readonly canOperate: boolean;
      /** The authenticated admission, distinct from this connection's control id. */
      readonly sessionId?: string;
      readonly paused?: boolean;
      readonly authorize?: () => Promise<void>;
    }) => Effect.Effect<
      ServerBrowserViewer,
      ServerBrowserTabNotFoundError | ServerBrowserLaunchError,
      Scope.Scope
    >;

    readonly answerFileChooser: (input: {
      readonly threadId: string;
      readonly tabId: string;
      readonly chooserId: string;
      readonly authorize?: () => Promise<void>;
      readonly resourceViewerId?: string;
      readonly files: ReadonlyArray<{
        readonly name: string;
        readonly mimeType: string;
        readonly buffer: Buffer;
      }>;
    }) => Effect.Effect<boolean>;
    readonly openDownload: (input: {
      readonly threadId: string;
      readonly tabId: string;
      readonly downloadId: string;
    }) => Effect.Effect<
      Option.Option<{
        readonly path: string;
        readonly fileName: string;
        readonly resource?: NativeBrowserDownloadAssetResource;
      }>
    >;
    /** Exact native file only; each read is bounded and independently reauthorized. */
    readonly inspectDownload?: (
      resource: NativeBrowserDownloadAssetResource,
      authorize: Effect.Effect<void, OrchestratorMcpFailure>,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly readDownloadBlock?: (
      resource: NativeBrowserDownloadAssetResource,
      offset: number,
      authorize: Effect.Effect<void, OrchestratorMcpFailure>,
    ) => Effect.Effect<Uint8Array, OrchestratorMcpFailure>;
    /** Deletes a human profile's server-side storage, closing its open tabs first. */
    readonly clearProfile: (profileId: string) => Effect.Effect<void, PreviewClearProfileError>;

    readonly profileReporter: Effect.Effect<ProfileReporter, never, Scope.Scope>;
    readonly mirrorResets: Stream.Stream<string>;
    readonly mirrorCookies: (input: CookieMirrorBatch) => Effect.Effect<void, CookieMirrorError>;
    /** Fork: one-snapshot login copies between linked environments' server browsers. */
    readonly loginCookies?: {
      readonly check: (profileId: string) => Effect.Effect<void, OrchestratorMcpFailure>;
      readonly export: (input: {
        readonly profileId: string;
        readonly hosts: ReadonlyArray<string>;
      }) => Effect.Effect<PreviewLoginExportResult, OrchestratorMcpFailure>;
      readonly import: (input: {
        readonly profileId: string;
        readonly hosts: ReadonlyArray<string>;
        readonly cookies: ReadonlyArray<MirrorCookie>;
        readonly skipped: PreviewLoginExportResult["skipped"];
      }) => Effect.Effect<PreviewLoginImportResult, OrchestratorMcpFailure>;
    };

    readonly authorizeViewer?: (
      resource: PreviewViewerResource,
    ) => Effect.Effect<void, ServerBrowserTabNotFoundError>;
  }
>()("t3/preview/ServerBrowser") {}

interface PageSize {
  readonly width: number;
  readonly height: number;
}

/** An unknown size differs from nothing. */
const sizesDiffer = (left: PageSize | null | undefined, right: PageSize | null | undefined) =>
  !!left && !!right && (left.width !== right.width || left.height !== right.height);

interface SentFrame {
  readonly size: PageSize | null;
  /** The first frame of a new page size. */
  readonly resized: boolean;
}

interface ViewerState {
  readonly authorize: () => Promise<void>;
  id: string;
  /** The signed-in client, which stays the same when its viewer reconnects. */
  readonly sessionId: string | undefined;
  readonly canOperate: boolean;
  readonly pressedKeys: Map<string, { key: string; code: string; keyCode: number }>;
  readonly pressedButtons: Map<"left" | "middle" | "right", { x: number; y: number }>;
  /** Handle for the guarded select under a held left press; its release offers the menu. */
  selectPress: string | null;
  /** Handle for the select and options this viewer was last offered; only that offer answers. */
  selectMenu: {
    readonly id: string;
    readonly objectId: string;
    readonly session: CDPSession;
  } | null;
  readonly push: (output: ServerBrowserViewerOutput) => void;
  readonly pause: () => Promise<void>;
  readonly resume: () => Promise<void>;
  paused: boolean;
  /** Set once the viewer starts detaching; it can no longer receive a human claim. */
  leaving: boolean;

  requestedSize: { width: number; height: number; order: number } | null;
}

interface EncoderWindow {
  __t3Recorder: {
    cursor(x: number, y: number, click: boolean): void;
    frame(data: string, width: number): Promise<boolean>;
    stop(): Promise<{ mimeType: string | null; count: number; bytes: number }>;
    chunk(index: number): Promise<string>;
    download(): void;
  };
}

interface Recording {
  readonly encoder: Page;
  readonly session: CDPSession;
  readonly startedAt: string;
  readonly framesInFlight: Set<Promise<void>>;
  screencastParams: Promise<void>;
  stopping: boolean;
  crashed: boolean;
  readonly authorize: () => Promise<void>;
}

const recorderCrashed = (stage: string) =>
  new ServerBrowserPage.ServerBrowserOperationError({
    tag: "PreviewAutomationExecutionError",
    message: `The recording encoder crashed ${stage}; the recording was discarded.`,
  });

interface DialogResponse {
  readonly accept: boolean;
  /** Older clients do not name the dialog they answer. */
  readonly dialogId?: string | undefined;
  readonly promptText?: string | undefined;
  readonly authChallengeId?: string | undefined;
  readonly username?: string;
  readonly password?: string;
}

interface PendingDialog {
  readonly dialogId: string;
  readonly authChallengeId?: string;
  readonly type: string;
  readonly message: string;
  readonly defaultValue: string;
  readonly accept: (input: DialogResponse) => Promise<void>;
  readonly dismiss: () => Promise<void>;
}

interface ServerTab {
  authorize: () => Promise<void>;
  threadId: ThreadId;
  parentThreadId: ThreadId | null;
  rootThreadId: ThreadId;
  delegateSettledAt: number | null;
  readonly tabId: string;
  readonly page: Page;
  readonly cdp: CDPSession;
  readonly frameSessions: Map<Frame, CDPSession>;
  /** Copy reads run in key order, outside the input queue. */
  copyReads: Promise<void>;
  /** When the last copy or cut key was acknowledged; the next one starts after it. */
  copyKeyedUntil: number;
  readonly createdAt: number;
  usedAt: number;
  readonly viewers: Set<ViewerState>;
  onViewerActive: (() => void) | null;
  readonly consoleEntries: Array<PreviewAutomationConsoleEntry>;
  readonly networkEntries: Array<PreviewAutomationNetworkEntry>;
  /** Requests the page made before the server listened, as last read from the page. */
  earlierRequests: ReadonlyArray<PreviewAutomationNetworkEntry>;
  readonly actionTimeline: Array<PreviewAutomationActionEvent>;
  readonly control: SessionControl;
  agentOperating: boolean;
  /** Classification of the latest error document, so an action can report the hold it caused. */
  siteHoldCheck: Promise<void>;
  /** Latest clean 2xx main-frame document on this tab, used to settle self-resolving challenges. */
  cleanDocument: {
    readonly site: string;
    readonly status: number;
    readonly generation: number;
    navigated: boolean;
    /** Its body carries no challenge, which some vendors serve as 200. */
    classified: boolean;
    /** It reached DOMContentLoaded and waits only for its body to be classified. */
    loaded: boolean;
    committed: boolean;
  } | null;
  /** Where agent input last left the pointer, so the next move starts there. */
  pointerAt: Point;
  fileChooserIntercepted: boolean;
  readonly onFileChooser: (chooser: FileChooser) => void;
  readonly watches: Set<string>;

  readonly isolatedContext: boolean;

  readonly desktop: { readonly close: () => Promise<void> } | null;
  /** A desktop app was connected but did not take the tab, so it runs without the user's profile. */
  readonly desktopMissed: boolean;
  readonly profileId: string | undefined;
  openerTabId: string | undefined;

  readonly downloads: Array<ServerDownload>;
  fileChooser: {
    readonly id: string;
    readonly chooser: FileChooser;
    readonly accept: string;
    readonly offeredTo: string | null;
  } | null;
  dialog: PendingDialog | null;
  /** Released when an HTTP auth challenge holds a navigation until it is answered. */
  readonly authWaiters: Set<() => void>;
  setting: PreviewViewportSetting;
  /** The setting a desktop tab was last sized for; `setting` may run ahead of it. */
  desktopSetting: PreviewViewportSetting;
  colorScheme: PreviewAppearancePreference;
  appliedColorScheme: "light" | "dark" | null | undefined;
  /** Set once a resize is done, unlike Playwright's size, which changes before the page does. */
  announcedSize: PageSize | null;
  /** Last usable CSS size measured on the desktop. */
  desktopViewport: { readonly width: number; readonly height: number } | null;
  desktopViewportRead: Promise<ServerTab["desktopViewport"]>;
  /** A read queued behind `desktopViewportRead`, shared by every caller that waits for it. */
  desktopViewportNext: Promise<ServerTab["desktopViewport"]> | null;
  /** A page resize or load since the last read started; status measures again. */
  desktopViewportStale: boolean;
  /** Counts page resizes, loads and dialog closes, so a caller can tell one landed during a read. */
  desktopViewportChanges: number;
  desktopViewportMeasuredChanges: number;
  /** Settles at the desktop page's next main-frame resize. */
  desktopResize: PromiseWithResolvers<void>;
  /** The last resize failed undrawn, so the tab's setting is a size the page never took. */
  desktopResizeUndrawn: boolean;
  loading: boolean;
  loadError: PreviewAutomationLoadError | undefined;
  /** The renderer crash this page died of, or the one the page it replaced died of. */
  crash: PreviewAutomationLoadError | undefined;
  /** What Reload loads after a crash; the reported URL is shortened and drops data payloads. */
  crashedUrl: string | undefined;
  closing: boolean;
  /** What dropping the tab told its viewers, for one that was still attaching. */
  ended: "gone" | "reconnect" | null;
  /** Released when the tab ends, for attach steps still waiting on its page. */
  readonly endWaiters: Set<() => void>;
  recording: Recording | null;
  initialNavigation: Promise<void> | null;
  pendingInitialRequestUrl: string | null;
  navigationGeneration: number;
  stoppedGeneration: number | null;
  /** The reported title a watch in the main document's isolated world waits to change from. */
  titleWatch: { readonly contextId: number; readonly title: string } | null;
  lastReport: PreviewReportStatusInput | null;

  abortedNavigation: {
    readonly url: string;
    readonly generation: number;
    readonly timer: ReturnType<typeof setTimeout>;
  } | null;

  /** Agent starts still queued or running, so a stop sent meanwhile waits its turn. */
  pendingRecordingStarts: number;
  captureLock: Promise<void>;
  capturing: number;

  /** Absent for a desktop page, which its window paints. */
  readonly setPainting: ((painting: boolean) => void) | undefined;
  painting: boolean;
  /** When someone last started or stopped to need the page. */
  neededAt: number;
  /** Pieces of work on the page now. A page that does not paint never answers a click. */
  working: number;
  /** Settles once a page that paints again has caught up. */
  caughtUp: Promise<unknown>;
}

interface ServerDownload {
  readonly digest: string;
  readonly blockDigests: ReadonlyArray<string>;
  readonly fingerprint: string;
  readonly id: string;
  readonly fileName: string;
  readonly path: string;
  readonly sizeBytes: number;
  readonly url: string;
  readonly completedAt: string;
}

/**
 * Operations an agent may run on any tab in its thread, even while a human
 * drives it. Evaluate is not one: page script can change anything, so it needs
 * the same control as clicking.
 */
const READ_OPERATIONS: ReadonlySet<PreviewAutomationRequest["operation"]> = new Set([
  "status",
  "snapshot",
  "waitFor",
]);

/** Operations that can send a request to the tab's site, so a Site hold refuses them. */
// How long a release waits for its tab's classification before deciding on what it has.
const RELEASE_CLASSIFY_WAIT_MS = 3_000;

// The broker's own default for one operation.
const CHALLENGE_ACTION_TIMEOUT_MS = 15_000;

const SITE_HOLD_OPERATIONS: ReadonlySet<PreviewAutomationRequest["operation"]> = new Set([
  "navigate",
  "readPage",
  "click",
  "type",
  "press",
  "scroll",
  "hover",
  "select",
  "drag",
  "upload",
  "fillCredential",
  "evaluate",
  "watchStart",
]);

const SITE_HOLD_VENDOR_NAMES = {
  datadome: "DataDome",
  cloudflare: "Cloudflare",
  akamai: "Akamai",
  human: "HUMAN",
  imperva: "Imperva",
} as const;

const siteHoldError = (hold: HeldSite) =>
  new BrowserControlInterrupted({
    reason: hold.kind === "challenge" ? "antiBotChallenge" : "antiBotBlocked",
    message:
      hold.kind === "challenge"
        ? `${hold.site} shows a ${SITE_HOLD_VENDOR_NAMES[hold.vendor]} anti-bot check. Agent actions on ${hold.site} are stopped in this browser profile, and the user was asked to pass it in this tab. Do not retry, reload, or open the site in another tab or profile. Tell the user and end your turn; the user tells you when the check is done.`
        : `${hold.site} blocked this browser (${SITE_HOLD_VENDOR_NAMES[hold.vendor]}). Agent actions on ${hold.site} are stopped in this browser profile, and the user was told. Do not retry, reload, or open the site in another tab or profile. Tell the user and end your turn.`,
  });

const AGENT_TAB_LIMIT = 8;
const SERVER_TAB_LIMIT = 32;
const AGENT_TAB_IDLE_MS = 30 * 60 * 1000;
const IDLE_SWEEP_INTERVAL = "1 minute";
/** Longer than almost every pause between two steps of an agent. */
const UNWATCHED_PAINT_MS = 2 * 60 * 1000;

const isResumableDelegate = (
  thread: Pick<OrchestrationV2AppThread, "lineage" | "delegatedFrom" | "creationSource">,
) => isDelegatedAppThread(thread) && !isProviderNativeSubagentThread(thread);

const isThreadEnded = (
  shell: Pick<
    OrchestrationV2AppThread,
    "settledOverride" | "settledAt" | "archivedAt" | "deletedAt"
  > | null,
) =>
  shell === null ||
  shell.settledOverride === "settled" ||
  shell.settledAt !== null ||
  shell.archivedAt !== null ||
  shell.deletedAt !== null;

const DOWNLOAD_LIMIT = 20;
const ABORTED_NAVIGATION_DOWNLOAD_WAIT_MS = 5_000;
const PAGE_CLOSE_GRACE_MS = 5_000;
/** Longer than the 10 seconds a disconnected viewer waits at most before it tries again. */
const HELD_CONTROL_MS = 15_000;
const DOWNLOAD_MAX_BYTES = 1024 * 1024 * 1024;
export const DOWNLOAD_BLOCK_BYTES = 1024 * 1024;
const fileFingerprint = (stat: Awaited<ReturnType<NodeFSP.FileHandle["stat"]>>) =>
  `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeMs}:${stat.ctimeMs}`;
const readDownloadBlockBytes = async (file: NodeFSP.FileHandle, offset: number, size: number) => {
  const bytes = new Uint8Array(Math.min(DOWNLOAD_BLOCK_BYTES, size - offset));
  let read = 0;
  while (read < bytes.byteLength) {
    const result = await file.read(bytes, read, bytes.byteLength - read, offset + read);
    if (result.bytesRead === 0) throw new Error("Native download was truncated.");
    read += result.bytesRead;
  }
  return bytes;
};

const tabKey = (threadId: string, tabId: string) => `${threadId}\u0000${tabId}`;

const pushBounded = <A>(
  buffer: Array<A>,
  entry: A,
  limit = ServerBrowserPage.DIAGNOSTIC_BUFFER_LIMIT,
) => {
  buffer.push(entry);
  if (buffer.length > limit) buffer.splice(0, buffer.length - limit);
};

const viewportSettingsEqual = (left: PreviewViewportSetting, right: PreviewViewportSetting) =>
  left._tag === right._tag &&
  (left._tag === "fill" ||
    (right._tag !== "fill" && left.width === right.width && left.height === right.height));

const fixedViewportSize = (setting: PreviewViewportSetting) =>
  setting._tag === "fill" ? null : { width: setting.width, height: setting.height };

const asRecord = (value: unknown): Record<string, unknown> | null =>
  typeof value === "object" && value !== null ? (value as Record<string, unknown>) : null;

// Retain only native-consumed fields, including the existing paste clamp,
// before charging queued work. Legacy local viewers send whole clipboards.
const viewerInputFields = new Map<string, readonly string[]>([
  ["takeControl", []],
  ["releaseControl", []],
  ["dialog", ["accept", "dialogId", "promptText", "authChallengeId", "username", "password"]],
  ["mouse", ["action", "button", "x", "y", "buttons", "clickCount", "modifiers"]],
  ["wheel", ["x", "y", "deltaX", "deltaY", "modifiers"]],
  ["key", ["action", "key", "code", "text", "keyCode", "modifiers"]],
  ["text", ["text"]],
  ["resize", ["width", "height"]],
  ["viewport", []],
  ["navigate", ["url"]],
  ["history", ["delta"]],
  ["reload", ["ignoreCache"]],
  ["stopLoading", []],
  ["probe", ["x", "y"]],
  ["selectMenu", ["id", "index"]],
]);
const normalizeViewerInput = (raw: unknown): Record<string, unknown> | null => {
  const source = asRecord(raw);
  if (!source || typeof source.type !== "string") return null;
  const fields = viewerInputFields.get(source.type);
  if (!fields) return null;
  const message: Record<string, unknown> = { type: source.type };
  for (const field of fields) {
    const value = source[field];
    if (["accept", "ignoreCache"].includes(field)) {
      if (typeof value === "boolean") message[field] = value;
    } else if (
      [
        "action",
        "button",
        "key",
        "code",
        "text",
        "url",
        "promptText",
        "dialogId",
        "authChallengeId",
        "username",
        "password",
        "id",
      ].includes(field)
    ) {
      if (typeof value === "string") message[field] = value;
    } else if (typeof value === "number" && Number.isFinite(value)) message[field] = value;
  }
  if (source.type === "mouse") {
    message.action = source.action === "down" || source.action === "up" ? source.action : "move";
    try {
      const button = String(source.button);
      if (["none", "left", "middle", "right"].includes(button)) message.button = button;
      else delete message.button;
    } catch {
      return null;
    }
  }
  if (source.type === "key") {
    message.action = source.action === "up" ? "up" : "down";
    if (message.action === "up") {
      delete message.text;
      delete message.keyCode;
    }
  }
  if (source.type === "dialog" && message.accept !== true) delete message.promptText;
  if (source.type === "text" && typeof message.text === "string")
    message.text = graphemePrefix(message.text, 10_000);
  if (source.type === "viewport") {
    try {
      message.setting = decodeViewportSetting(source.setting);
    } catch {
      return null;
    }
  }
  return message;
};

const num = (value: unknown, fallback = 0) =>
  typeof value === "number" && Number.isFinite(value) ? value : fallback;

const modifiersOf = (message: Record<string, unknown>) => {
  const value = num(message.modifiers);
  return Number.isInteger(value) && value >= 0 && value < 16 ? value : 0;
};

// Cmd shortcuts from Apple viewers are no editing shortcut for Linux or headless
// Chromium, so they carry the command. Ctrl already works natively on Linux,
// except copy and cut, which headless Chromium only runs as commands.
const editingCommand = (key: string, modifiers: number) => {
  const modifier = modifiers & 0b0111;
  if (modifier !== 2 && modifier !== 4) return null;
  const lower = key.toLowerCase();
  const command =
    lower === "c"
      ? "copy"
      : lower === "x"
        ? "cut"
        : modifier !== 4
          ? null
          : lower === "a"
            ? "selectAll"
            : lower === "z"
              ? modifiers & 8
                ? "redo"
                : "undo"
              : null;
  return command ? { commands: [command] } : null;
};

const TITLE_WORLD = "t3-preview-title";
const TITLE_BINDING = "__t3PreviewTitleChanged";
const titleTemplate = rawAsset("preview/titleChange.raw.js");
// Observe root replacement without subscribing to body subtree mutations.
const titleChange = (reported: string) =>
  titleTemplate
    .replace("__limit__", String(PREVIEW_TITLE_MAX_LENGTH))
    .replace("__binding__", TITLE_BINDING)
    .replace("__reported__", () => JSON.stringify(reported));

const CLIPBOARD_WORLD = "t3-preview-clipboard";
// Chromium shares its clipboard across contexts; capture real copy/cut keys in a page-inaccessible world instead.
const CLIPBOARD_SCRIPT = rawAsset("preview/previewClipboard.raw.js");

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const host = { platform: yield* HostProcess.Platform, arch: yield* HostProcess.Architecture };
  const manager = yield* PreviewManager.PreviewManager;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const environmentId = yield* environment.getEnvironmentId;
  const previewBrowser = yield* PreviewBrowser.PreviewBrowser;
  const desktopChannel = yield* DesktopBrowserChannel.DesktopBrowserChannel;
  const agentTurns = yield* (yield* PreviewAgentActivity.PreviewAgentActivity).changes;
  const vault = yield* CredentialVault;
  const secrets = yield* SecretRequests.SecretRequests;
  const challengeSolver = yield* ChallengeSolver;
  const protocolLogging = yield* protocolLoggingEnabled;
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
  const runSyncExit = Effect.runSyncExitWith(yield* Effect.context<never>());
  const launchServices = yield* Effect.context<
    ChildProcessSpawner.ChildProcessSpawner | FileSystem.FileSystem
  >();
  // sudo resets the environment, so the command has to name this server's home.
  const setupCommand = yield* resolveRootCliCommand(PreviewBrowserHost.SETUP_SUBCOMMAND, [
    "--base-dir",
    config.baseDir,
  ]);
  const agentScope = yield* AgentScope;
  const launchersDir = NodePath.join(config.stateDir, "server-browser", "launchers");

  const tabs = new Map<string, ServerTab>();
  const watches = new PageWatchStore(NodeCrypto.randomUUID());
  const stopTabWatches = (tab: ServerTab, reason: PreviewWatchError["reason"]) => {
    for (const id of tab.watches) void watches.terminate(id, reason).catch(Function.constVoid);
  };
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      for (const tab of tabs.values()) stopTabWatches(tab, "closed");
    }),
  );
  const pendingTabs = new Map<
    string,
    {
      readonly agentId: string | null;
      readonly threadId?: string;
      promise?: Promise<ServerTab>;
      settled?: boolean;
      delegateSettledAt?: number | null;
      /** Rejects once a desktop page has kept the setup waiting too long. */
      stalled?: Promise<never>;
    }
  >();
  // Retain the original invocation across a failed launch or a desktop reconnect.
  // These are current checks, never cached grant results.
  const tabAuthorizations = new Map<string, () => Promise<void>>();
  /** Recording starts still finding their tab, which takes a while when its page is reopening. */
  const startsFindingTab = new Set<{
    readonly request: PreviewAutomationRequest;
    readonly found: Promise<ServerTab>;
  }>();

  /** Sessions closed while their tab was still opening; the open discards its page. */
  const closedPendingTabs = new Set<string>();
  const adoptedPages = new Map<
    string,
    {
      readonly page: Page;
      readonly openerTabId: string;
      readonly desktopMissed: boolean;
      readonly isolatedContext: boolean;
    }
  >();
  /** Passwords and codes filled in each open session; agent results mask them. */
  const filledValues = new Map<
    string,
    { readonly threadId: string; readonly values: Set<string> }
  >();
  const filledValuesOf = (tab: ServerTab) => {
    const key = tabKey(tab.threadId, tab.tabId);
    const filled = filledValues.get(key) ?? { threadId: tab.threadId, values: new Set<string>() };
    // A closed session's entry is already gone, and nothing would delete a new one.
    if (!tab.closing) filledValues.set(key, filled);
    return filled;
  };
  const siteHolds = new SiteHolds();
  const hasActiveViewer = (tab: ServerTab) => tab.viewers.values().some((viewer) => !viewer.paused);
  const isVisible = (tab: ServerTab, explicitReveal = false) =>
    hasActiveViewer(tab) || desktopChannel.isShown(tab, !explicitReveal);
  const reclaimingTabs = new Set<ServerTab>();
  // A tab holding its site waits for the person, so no automatic cleanup closes it.
  const isReclaimableAgentTab = (tab: ServerTab) =>
    tab.control.agentId !== null &&
    tab.control.controller === null &&
    !reclaimingTabs.has(tab) &&
    tab.working === 0 &&
    // A paused viewer still holds the tab open.
    tab.viewers.size === 0 &&
    !isVisible(tab) &&
    tab.watches.size === 0 &&
    siteHolds.heldBy(tab.tabId).length === 0 &&
    // A check still being read may be about to hold this tab for the person.
    !siteHolds.verdictPendingOn(tab.tabId);
  const readThreadLineage = async (threadId: ThreadId) => {
    const shell = await runPromise(
      orchestrator.getThreadShell(threadId).pipe(Effect.orElseSucceed(() => null)),
    );
    return {
      parentThreadId: shell?.lineage.parentThreadId ?? null,
      rootThreadId: shell?.lineage.rootThreadId ?? threadId,
    };
  };
  const closedSessions = new Set<string>();
  /** Crashed pages the desktop has yet to remove. A setup that connects to one never finishes. */
  const crashedPages = new Map<string, Deferred.Deferred<void>>();
  /** Who controlled a page that went away. The next page stays theirs until they reconnect. */
  const heldControl = new Map<
    string,
    { readonly viewerId: string; readonly sessionId: string | undefined }
  >();
  let hostConnectionId: string | null = null;
  let viewerResizeOrder = 0;

  const mirrorResets = yield* PubSub.unbounded<string>();
  const mirroredContexts = new WeakMap<BrowserContext, string>();
  const catalog = new ServerCookieMirrorProfiles(
    NodePath.join(config.stateDir, "server-browser", "mirrored-profiles.json"),
  );
  const catalogRead = yield* Effect.tryPromise({
    try: () => catalog.read(),
    catch: () => new CookieMirrorError({ reason: "unavailable" }),
  }).pipe(Effect.result);
  if (catalogRead._tag === "Failure")
    yield* Effect.logWarning(
      "Mirrored browser profile catalog unavailable; cookie mirroring stopped.",
    );
  const contextsProvider = yield* ServerBrowserContextsProvider;
  const contexts = contextsProvider.create({
    profilesDir: NodePath.join(config.stateDir, "server-browser", "profiles"),
    idleBrowserMs: 5 * 60_000,
    idleProfileTrimMs: 60_000,
    idleProfileCloseMs: 15 * 60_000,
    isProfileIdle: (_profileId, context) => {
      for (const tab of tabs.values()) {
        if (tab.page.context() === context) return false;
      }
      return true;
    },
    executable: () => runPromise(previewBrowser.executable),
    // An agent scope keeps Chrome out of the server's memory protection and OOM score.
    launcher: async (executable) =>
      writeBrowserLauncher(
        executable,
        await runPromise(
          agentScope.wrap({ command: executable, args: [], name: "preview-browser" }),
        ),
        launchersDir,
      ),
    // An unsupported host never launches: its executable fails first.
    version: PreviewBrowser.previewBrowserRelease(host.platform, host.arch)?.version ?? "",
    host,
    // Playwright's launch error drops Chrome's own output; its sandbox note survives.
    diagnose: (executable, cause) =>
      Effect.runPromiseWith(launchServices)(
        PreviewBrowserHost.diagnoseLaunchFailure({
          executable,
          setupCommand,
          output: /sandboxing failed/i.test(String(cause))
            ? PreviewBrowserHost.NO_SANDBOX_SIGNATURE
            : String(cause),
        }),
      ),
    onProfileOpen: async (profileId, context) => {
      try {
        if (await cookieMirror.flush(profileId, context)) mirroredContexts.set(context, profileId);
      } catch {
        // The tab still opens; the next batch or launch delivers them. The cause may quote cookies.
        runFork(
          Effect.logWarning("Could not deliver mirrored cookies to an opening browser profile.", {
            profileId,
          }),
        );
      }
    },
    onContextClose: (context) => {
      const profileId = mirroredContexts.get(context);
      if (profileId !== undefined) runFork(PubSub.publish(mirrorResets, profileId));
      for (const tab of tabs.values()) {
        if (tab.page.context() === context) dropTab(tab, true);
      }
    },
  });
  const removals = new ServerCookieMirrorRemovals(
    NodePath.join(config.stateDir, "server-browser", "mirrored-removals.json"),
  );
  const undelivered = yield* Effect.tryPromise({
    try: () => removals.read(),
    catch: () => new CookieMirrorError({ reason: "unavailable" }),
  }).pipe(
    Effect.catch(() =>
      Effect.logWarning(
        "Undelivered cookie removals unavailable; mirrored sign-outs may be lost.",
      ).pipe(Effect.as([])),
    ),
  );
  const cookieMirror = new ServerCookieMirror(contexts, removals, undelivered);

  // A transferred popup can outlive its opener in the same isolated context.
  const closeUnusedContext = async (tab: ServerTab) => {
    const context = tab.page.context();
    for (const other of tabs.values()) if (other.page.context() === context) return;
    await context.close().catch(Function.constVoid);
  };

  // Playwright cannot reload a crashed page, so a fresh page takes over its tab.
  const reopenCrashedTab = async (tab: ServerTab) => {
    const key = tabKey(tab.threadId, tab.tabId);
    if (tabs.get(key) !== tab) return;
    if (tab.desktop) {
      // The desktop mounts a fresh page for this session, which attaches again.
      crashedPages.set(key, Deferred.makeUnsafe());
      return dropTab(tab, false);
    }
    const crash = {
      url: ServerBrowserPage.withoutDataPayload(tab.page.url()).slice(0, 2048),
      code: -2,
      description: "Page crashed",
    };
    tab.crash = crash;
    const reopening = (async () => {
      // The session must name the crash before a new page reads it, or it would load the URL again.
      await runPromise(
        manager
          .reportStatus({
            threadId: tab.threadId,
            tabId: tab.tabId,
            serverControlled: true,
            navStatus: { _tag: "LoadFailed", title: "", ...crash },
            canGoBack: false,
            canGoForward: false,
          })
          .pipe(Effect.ignore),
      );
      dropTab(tab, false, true);
      // A context that is still closing would take the new page down with it.
      if (tab.isolatedContext) await closeUnusedContext(tab);
      const { sessions } = await runPromise(manager.list({ threadId: tab.threadId }));
      const snapshot = sessions.find(
        (session) => session.tabId === tab.tabId && session.runtime === "server",
      );
      if (!snapshot) {
        throw new ServerBrowserTabNotFoundError({ threadId: tab.threadId, tabId: tab.tabId });
      }
      return createTab(snapshot, tabAuthorizations.get(key) ?? (async () => {}), tab.page.url());
    })().finally(() => {
      pendingTabs.delete(key);
      closedPendingTabs.delete(key);
    });
    // Reserved before the dead page leaves, so a lookup in between waits for its replacement.
    pendingTabs.set(key, { agentId: tab.control.agentId, promise: reopening });
    await reopening.catch(Function.constVoid);
  };

  const dialogStatus = (tab: ServerTab) =>
    tab.dialog
      ? {
          dialogId: tab.dialog.dialogId,
          type: tab.dialog.type,
          message: graphemePrefix(tab.dialog.message, 4_000),
          defaultValue: graphemePrefix(tab.dialog.defaultValue, 4_000),
          ...(tab.dialog.authChallengeId ? { authChallengeId: tab.dialog.authChallengeId } : {}),
        }
      : null;

  const updateFileChooserInterception = (tab: ServerTab) => {
    // Only agents and streamed controllers can answer intercepted uploads; native desktop views use the OS picker.
    const intercept = !tab.desktop || tab.agentOperating || tab.control.controller !== null;
    if (intercept === tab.fileChooserIntercepted) return;
    tab.fileChooserIntercepted = intercept;
    if (intercept) tab.page.on("filechooser", tab.onFileChooser);
    else tab.page.off("filechooser", tab.onFileChooser);
  };

  const broadcastControl = (tab: ServerTab) => {
    updateFileChooserInterception(tab);
    for (const viewer of tab.viewers)
      viewer.push({
        _tag: "control",
        canOperate: viewer.canOperate,
        controller:
          tab.control.controller === viewer.id
            ? "you"
            : tab.control.humanDisconnected
              ? "unclaimed"
              : tab.control.controller !== null
                ? "another-viewer"
                : tab.control.agentId !== null
                  ? "agent"
                  : "unclaimed",
        generation: tab.control.generation,
        dialog: dialogStatus(tab),
      });
  };

  /** A claim parked by a lost viewer goes to an operating viewer, which then offers Release control. */
  const resumeHumanControl = (tab: ServerTab) => {
    const viewer = [...tab.viewers].findLast(
      (candidate) => candidate.canOperate && !candidate.leaving,
    );
    if (viewer && tab.control.resume(viewer.id)) pushFileChooser(tab);
  };

  const resolveDialog = async (tab: ServerTab, input: DialogResponse) => {
    const dialog = tab.dialog;
    if (!dialog) throw new Error("No dialog is pending.");
    if (
      dialog.authChallengeId !== input.authChallengeId ||
      (input.dialogId !== undefined && dialog.dialogId !== input.dialogId)
    ) {
      throw new Error("The browser dialog has changed. Read its current status before responding.");
    }
    // A wrong password is challenged again at once, and an abandoned request cannot be answered.
    if (dialog.type === "auth") tab.dialog = null;
    try {
      if (input.accept) await dialog.accept(input);
      else await dialog.dismiss();
      if (tab.dialog === dialog) tab.dialog = null;
    } finally {
      if (tab.dialog !== dialog) {
        ServerBrowserPage.invalidateRefs(tab.page);
        broadcastControl(tab);
      }
    }
  };

  /** Credentials go straight to Chromium; they are never stored or reported in status. */
  const requestAuth = (
    tab: ServerTab,
    requestId: string,
    challenge: { readonly source?: string; readonly origin: string; readonly realm: string },
  ) => {
    const respond = (
      authChallengeResponse:
        | { response: "CancelAuth" }
        | { response: "ProvideCredentials"; username: string; password: string },
    ) =>
      tab.cdp
        .send("Fetch.continueWithAuth", { requestId, authChallengeResponse })
        .then(Function.constVoid);
    // Only one dialog can be answered at a time.
    if (tab.closing || tab.dialog) {
      void respond({ response: "CancelAuth" }).catch(Function.constVoid);
      return;
    }
    tab.dialog = {
      dialogId: NodeCrypto.randomUUID(),
      type: "auth",
      authChallengeId: NodeCrypto.randomUUID(),
      message: `${challenge.source === "Proxy" ? "The proxy " : ""}${challenge.origin} asks you to sign in.${challenge.realm ? ` It says: ${challenge.realm}` : ""}`,
      defaultValue: "",
      accept: (input) =>
        respond({
          response: "ProvideCredentials",
          username: input.username ?? "",
          password: input.password ?? "",
        }),
      dismiss: () => respond({ response: "CancelAuth" }),
    };
    broadcastControl(tab);
    for (const release of tab.authWaiters) release();
  };

  /** A sign-in prompt holds its navigation, so waiting for one ends when the prompt shows. */
  const settleOnAuth = (tab: ServerTab, start: () => Promise<unknown>): Promise<void> => {
    let release = Function.constVoid;
    const challenged = new Promise<void>((resolve) => {
      release = resolve;
      tab.authWaiters.add(resolve);
    });
    return Promise.race([
      start()
        .then(Function.constVoid)
        .finally(() => tab.authWaiters.delete(release)),
      challenged,
    ]);
  };

  /** Chromium holds input until an open dialog is answered, so waiting on it ends at a dialog. */
  const settleOnDialog = (tab: ServerTab, work: Promise<unknown>) =>
    ServerBrowserPage.orDialog(
      tab.page,
      tab.dialog ? Promise.race([work, undefined]) : work,
      Function.constVoid,
    );

  /** A page that is gone may never answer, so waiting on it ends with its tab. */
  const untilEnded = <A>(tab: ServerTab, work: Promise<A>) => {
    const { promise: ended, resolve } = Promise.withResolvers<void>();
    if (tab.ended) resolve();
    else tab.endWaiters.add(resolve);
    return Promise.race([work, ended]).finally(() => tab.endWaiters.delete(resolve));
  };

  // A tab's page starts on about:blank; going back there shows a blank page under the old URL.
  const canGoBack = (history: { currentIndex: number; entries: Array<{ url: string }> } | null) =>
    history !== null &&
    history.currentIndex > 0 &&
    !(history.currentIndex === 1 && history.entries[0]?.url === "about:blank");

  const report = (tab: ServerTab, navStatus: PreviewNavStatus) => {
    const generation = tab.navigationGeneration;
    const loadError = tab.loadError;
    void tab.cdp
      .send("Page.getNavigationHistory")
      .catch(() => null)
      .then((history) => {
        // A status the dead page still had in flight must not replace the crash.
        if (tab.crash) return;
        if (
          navStatus._tag === "Success" &&
          (tab.navigationGeneration !== generation || tab.loadError !== loadError)
        )
          return;
        const index = history?.currentIndex ?? 0;
        const count = history?.entries.length ?? 0;
        const input = {
          threadId: tab.threadId,
          tabId: tab.tabId,
          serverControlled: true,
          navStatus,
          canGoBack: canGoBack(history),
          canGoForward: index < count - 1,
        };
        if (NodeUtil.isDeepStrictEqual(tab.lastReport, input)) return;
        tab.lastReport = input;
        runFork(manager.reportStatus(input).pipe(Effect.ignore));
      });
  };

  const reportLoaded = async (tab: ServerTab) => {
    const url = tab.page.url();
    // Chromium's error page loads after `requestfailed` and must not clear LoadFailed.
    if (url === "about:blank" || url.startsWith("chrome-error://")) return;
    // A navigation that starts and fails during the title read leaves the URL unchanged.
    const generation = tab.navigationGeneration;
    const loadError = tab.loadError;
    const title = truncatePreviewTitle(await tab.page.title().catch(() => ""));
    if (
      tab.navigationGeneration !== generation ||
      tab.loadError !== loadError ||
      tab.loading ||
      tab.page.url() !== url
    )
      return;
    report(tab, {
      _tag: "Success",
      url: ServerBrowserPage.withoutDataPayload(url).slice(0, 2048),
      title,
    });
    void watchTitle(tab, title);
  };

  // A title change fires no page event, so one watch per document reports the next one. It
  // answers through a binding: a desktop guest stays painted while any command is unanswered.
  const watchTitle = async (tab: ServerTab, title: string) => {
    // Chromium keeps one world per name and document, so a new document gets a new context.
    const world = await tab.cdp
      .send("Page.getFrameTree")
      .then(({ frameTree }) =>
        tab.cdp.send("Page.createIsolatedWorld", {
          frameId: frameTree.frame.id,
          worldName: TITLE_WORLD,
        }),
      )
      // Without Runtime.enable, a binding reaches only the worlds that exist when it is added.
      .then((world) =>
        tab.cdp
          .send("Runtime.addBinding", { name: TITLE_BINDING, executionContextName: TITLE_WORLD })
          .then(() => world),
      )
      .catch(() => null);
    if (!world) return;
    const watch = { contextId: world.executionContextId, title };
    if (tab.titleWatch?.contextId === watch.contextId && tab.titleWatch.title === title) return;
    tab.titleWatch = watch;
    const watching = await tab.cdp
      .send("Runtime.evaluate", { contextId: watch.contextId, expression: titleChange(title) })
      .then(
        ({ exceptionDetails }) => exceptionDetails === undefined,
        () => false,
      );
    if (!watching && tab.titleWatch === watch) tab.titleWatch = null;
  };

  const titleChanged = async (tab: ServerTab, contextId: number) => {
    if (tab.titleWatch?.contextId !== contextId) return;
    tab.titleWatch = null;
    // A dropped tab's page can still change its title while it unloads.
    if (!tab.closing && !tab.loadError) await reportLoaded(tab);
  };

  const reportLiveTabs = () => {
    const connectionId = hostConnectionId;
    if (connectionId === null) return;
    runFork(
      environment.getEnvironmentId.pipe(
        Effect.flatMap((environmentId) =>
          broker.focusHost({
            clientId: SERVER_HOST_CLIENT_ID,
            environmentId,
            connectionId,
            focused: true,
            liveTabs: [...tabs.values()].map((tab) => ({
              threadId: tab.threadId,
              tabId: tab.tabId,
              visible: tab.viewers.size > 0,
            })),
          }),
        ),
      ),
    );
  };

  // Desktop pages have no Playwright viewport; an isolated world keeps page script
  // from overriding the CSS size. A failed read answers null and keeps the last usable size.
  const readDesktopViewport = async (tab: ServerTab) => {
    const changes = tab.desktopViewportChanges;
    const readSize = async () => {
      const { frameTree } = await tab.cdp.send("Page.getFrameTree");
      const { executionContextId } = await tab.cdp.send("Page.createIsolatedWorld", {
        frameId: frameTree.frame.id,
        worldName: "t3-preview-viewport",
      });
      const { result } = await tab.cdp.send("Runtime.evaluate", {
        expression: "({ width: innerWidth, height: innerHeight })",
        contextId: executionContextId,
        returnByValue: true,
      });
      return asRecord(result.value);
    };
    const size = await runPromise(
      // A navigation can destroy the isolated world mid-read.
      Effect.promise(() => readSize().catch(() => null)).pipe(
        Effect.timeoutOption(DESKTOP_VIEWPORT_READ_TIMEOUT),
        Effect.map(Option.getOrNull),
      ),
    );
    const width = size?.width;
    const height = size?.height;
    if (typeof width === "number" && width > 0 && typeof height === "number" && height > 0) {
      tab.desktopViewportMeasuredChanges = changes;
      return (tab.desktopViewport = { width, height });
    }
    tab.desktopViewportStale = true;
    return null;
  };

  // Reads run one at a time, and callers that arrive during a read share the next one.
  const measureDesktopViewport = (tab: ServerTab) =>
    (tab.desktopViewportNext ??= tab.desktopViewportRead.then(() => {
      tab.desktopViewportNext = null;
      tab.desktopViewportStale = false;
      return (tab.desktopViewportRead = readDesktopViewport(tab));
    }));

  /** The size last measured; null while a desktop page's new size is still unread. */
  const currentPageSize = (tab: ServerTab): PageSize | null => {
    if (tab.desktop) {
      return tab.desktopViewportMeasuredChanges === tab.desktopViewportChanges
        ? tab.desktopViewport
        : null;
    }
    const size = previewViewportSize(tab.page);
    return size && viewportAtZoom(size, previewViewportZoom(tab.page));
  };

  const layoutSize = async (tab: ServerTab) => {
    // A dialog blocks page script; its close measures again.
    if (tab.desktop) {
      return tab.dialog
        ? tab.desktopViewport
        : ((await measureDesktopViewport(tab)) ?? tab.desktopViewport);
    }
    return currentPageSize(tab);
  };

  // Page resizes and loads mark the size stale; only then does status read the page. One
  // during the read it waits for can leave that answer old, so it reads once more.
  const desktopStatusViewport = async (tab: ServerTab) => {
    const changes = tab.desktopViewportChanges;
    await (tab.desktopViewportStale || tab.dialog ? layoutSize(tab) : tab.desktopViewportRead);
    if (tab.desktopViewportChanges !== changes) await layoutSize(tab);
    return tab.desktopViewport;
  };

  const broadcastViewport = async (tab: ServerTab) => {
    const size = await layoutSize(tab);
    if (!size || tab.closing) return;
    tab.announcedSize = size;
    for (const viewer of tab.viewers) viewer.push({ _tag: "viewport", ...size });
  };

  const offerViewerSize = (
    tab: ServerTab,
    size: { readonly width: number; readonly height: number } | null,
  ) => {
    runFork(
      desktopChannel.viewerSize(
        { threadId: tab.threadId, tabId: tab.tabId },
        size && { width: size.width, height: size.height },
      ),
    );
  };

  const applySetting = async (
    tab: ServerTab,
    setting: PreviewViewportSetting,
    authorize = async () => {},
  ) => {
    await authorize();
    tab.setting = setting;

    const latest = [...tab.viewers]
      .map((viewer) => viewer.requestedSize)
      .filter((requested) => requested !== null)
      .sort((left, right) => right.order - left.order)[0];
    if (tab.desktop) {
      tab.desktopSetting = setting;
      offerViewerSize(tab, setting._tag === "fill" ? (latest ?? null) : null);
      return;
    }
    const size = fixedViewportSize(setting) ?? latest ?? UNATTACHED_FILL_VIEWPORT;
    await resizeAgentViewport(
      tab.page,
      tab.cdp,
      { width: size.width, height: size.height },
      previewViewportZoom(tab.page),
    );
    await broadcastViewport(tab);
  };

  /** Applies a tab's published appearance and, for headless tabs, zoom. */
  const applyRendering = async (
    tab: ServerTab,
    snapshot: PreviewSessionSnapshot,
    authorize = async () => {},
  ) => {
    await authorize();
    const colorScheme = snapshot.colorScheme ?? "system";
    // Playwright starts in light mode. Native tabs on System follow the desktop's scheme.
    const appliedColorScheme =
      colorScheme === "system"
        ? tab.desktop
          ? null
          : agentColorScheme(new Date().getHours())
        : colorScheme;
    if (appliedColorScheme !== tab.appliedColorScheme) {
      await tab.page.emulateMedia({ colorScheme: appliedColorScheme });
      tab.appliedColorScheme = appliedColorScheme;
    }
    tab.colorScheme = colorScheme;
    const zoomFactor = snapshot.zoomFactor ?? 1;
    const previousZoom = previewViewportZoom(tab.page);
    if (zoomFactor !== previousZoom && !tab.desktop) {
      await authorize();
      await resizeAgentViewport(
        tab.page,
        tab.cdp,
        previewViewportSize(tab.page) ?? UNATTACHED_FILL_VIEWPORT,
        zoomFactor,
      );
      await broadcastViewport(tab);
    }
  };

  const sessionOpen = (tab: ServerTab) => !closedSessions.has(tabKey(tab.threadId, tab.tabId));

  // Closing the session makes the desktop destroy its webview, which drops an unload still in
  // progress, and `runBeforeUnload` resolves before it runs. So wait for the page's `pagehide`.
  // A CDP binding, not `exposeFunction`: Playwright creates that one's disposable under the page,
  // and when the desktop destroys the webview first, the orphaned create throws uncaught.
  const unloadDesktopPage = async ({ page, cdp }: ServerTab) => {
    const unloaded = Promise.withResolvers<void>();
    const timeout = setTimeout(unloaded.resolve, PAGE_CLOSE_GRACE_MS);
    const binding = `__t3PreviewUnloaded${NodeCrypto.randomUUID().replaceAll("-", "")}`;
    const onBinding = ({ name }: { name: string }) => {
      if (name === binding) unloaded.resolve();
    };
    cdp.on("Runtime.bindingCalled", onBinding);
    // A page that closes first takes its `pagehide` report with it.
    page.once("close", () => unloaded.resolve());
    void (async () => {
      await cdp.send("Runtime.addBinding", { name: binding });
      const { exceptionDetails } = await cdp.send("Runtime.evaluate", {
        expression: `addEventListener("pagehide", () => ${binding}(""))`,
      });
      if (exceptionDetails) throw new Error(exceptionDetails.text);
      await page.close({ runBeforeUnload: true });
    })().catch(unloaded.resolve);
    await unloaded.promise;
    clearTimeout(timeout);
    cdp.off("Runtime.bindingCalled", onBinding);
  };

  const unloadingTabs = new WeakMap<ServerTab, Promise<void>>();
  yield* manager.registerSiteHoldClear(({ threadId, tabId, authorize }) =>
    Effect.promise(async () => {
      const tab = tabs.get(tabKey(threadId, tabId));
      if (tab) await settleSiteHold(tab, "clear", authorize);
      else {
        // A detached tab can still be cleared by the person.
        await authorize?.();
        for (const [scope, hold] of siteHolds.heldBy(tabId))
          if (hold.threadId === threadId) siteHolds.clear(scope, hold, true);
        await runPromise(
          manager
            .setSiteHold({ threadId: ThreadId.make(threadId), tabId, siteHold: undefined })
            .pipe(Effect.ignore),
        );
      }
    }),
  );
  yield* manager.registerBeforeClose((snapshots) =>
    Effect.suspend(() =>
      Effect.forEach(
        snapshots.map((snapshot) => {
          const key = tabKey(snapshot.threadId, snapshot.tabId);
          const tab = tabs.get(key);
          if (!tab) {
            const opening = pendingTabs.get(key);
            if (!opening) return;
            closedPendingTabs.add(key);
            if (!opening.promise) return;
            const settled = Promise.withResolvers<void>();
            const timeout = setTimeout(settled.resolve, PAGE_CLOSE_GRACE_MS);
            void opening.promise.finally(settled.resolve).catch(Function.constVoid);
            return settled.promise.finally(() => clearTimeout(timeout));
          }
          void tab.control.close().catch(Function.constVoid);
          if (!tab.desktop || tab.dialog !== null) return;
          const pending = unloadingTabs.get(tab);
          if (pending) return pending;
          tab.closing = true;
          siteHolds.cancelPending(tab.tabId);
          const unloading = unloadDesktopPage(tab);
          unloadingTabs.set(tab, unloading);
          return unloading;
        }),
        (closing) => (closing === undefined ? Effect.void : Effect.promise(() => closing)),
        { concurrency: "unbounded", discard: true },
      ),
    ),
  );

  const dropTab = (tab: ServerTab, closeSession: boolean, reopening = false) => {
    stopTabWatches(tab, "closed");
    const key = tabKey(tab.threadId, tab.tabId);
    if (tabs.get(key) !== tab) return;
    tabs.delete(key);
    tab.closing = true;
    siteHolds.cancelPending(tab.tabId);
    const controller = tab.viewers.values().find(({ id }) => id === tab.control.controller);
    if (controller && !closeSession && sessionOpen(tab))
      heldControl.set(key, { viewerId: controller.id, sessionId: controller.sessionId });
    tab.onViewerActive?.();
    clearAbortedNavigation(tab);
    // A desktop page outlives the connection unless its session closed with it.
    const end = (tab.ended =
      (tab.desktop || reopening) && !closeSession && sessionOpen(tab) ? "reconnect" : "gone");
    // Nobody can pass a check in a closed tab; the next challenge page holds the site again.
    if (end === "gone")
      for (const [scope, hold] of siteHolds.heldBy(tab.tabId)) siteHolds.clear(scope, hold);
    for (const viewer of tab.viewers) viewer.push({ _tag: end });
    for (const release of tab.endWaiters) release();
    void tab.control.close().catch(Function.constVoid);
    if (tab.desktop) void tab.desktop.close().catch(Function.constVoid);
    else {
      const page = tab.page;
      // `runBeforeUnload` returns before the page closes, so closing an isolated context
      // must wait for it. A pending dialog would block `beforeunload` from running at all.
      const closed = page.isClosed()
        ? Promise.resolve()
        : new Promise<void>((resolve) => page.once("close", () => resolve()));
      // A renderer that never finishes unloading would outlive its tab, so force it closed.
      const forceClose = setTimeout(
        () => void page.close().catch(Function.constVoid),
        PAGE_CLOSE_GRACE_MS,
      );
      void closed.then(() => clearTimeout(forceClose));
      void page
        // A crashed page never answers `beforeunload`, so that close would not finish.
        .close({ runBeforeUnload: tab.dialog === null && tab.crash === undefined })
        .catch(() => page.close())
        .catch(Function.constVoid);
      if (tab.isolatedContext)
        void closed.then(() => closeUnusedContext(tab)).catch(Function.constVoid);
    }
    void tab.recording?.encoder.close().catch(Function.constVoid);
    void NodeFSP.rm(downloadDir(tab), { recursive: true, force: true }).catch(Function.constVoid);
    reportLiveTabs();
    if (closeSession) {
      runFork(manager.close({ threadId: tab.threadId, tabId: tab.tabId }).pipe(Effect.ignore));
    }
  };

  const desktopRenders = (snapshot: PreviewSessionSnapshot) =>
    desktopChannel.available && !snapshot.headless && snapshot.serverPage !== true
      ? runPromise(
          Effect.gen(function* () {
            const key = { threadId: snapshot.threadId, tabId: snapshot.tabId };
            // A reloaded desktop mounts a thread's tabs again only once an event for it arrives,
            // and a renderer still reloading misses events, so repeat it until the wait ends.
            if (!(yield* desktopChannel.isAttached(key))) {
              yield* manager
                .announce({ threadId: ThreadId.make(key.threadId), tabId: key.tabId })
                .pipe(Effect.ignore, Effect.repeat(Schedule.spaced("1 second")), Effect.forkScoped);
            }
            return yield* desktopChannel.awaitAttached(key, DESKTOP_ATTACH_TIMEOUT);
          }).pipe(Effect.scoped),
        )
      : Promise.resolve(false);

  const connectDesktop = async (snapshot: PreviewSessionSnapshot) => {
    const scope = await runPromise(Scope.make());
    try {
      const endpoint = await runPromise(
        desktopChannel
          .endpoint({ threadId: snapshot.threadId, tabId: snapshot.tabId })
          .pipe(Scope.provide(scope)),
      );
      const connected = await contexts.connectDesktopPage(endpoint);
      return {
        page: connected.page,
        close: async () => {
          await connected.browser.close().catch(Function.constVoid);
          await runPromise(Scope.close(scope, Exit.void));
        },
      };
    } catch (cause) {
      await runPromise(Scope.close(scope, Exit.void));
      throw cause;
    }
  };

  interface SetupDeadline {
    readonly start: () => void;
    readonly stalled: Promise<never>;
    readonly abandon: boolean;
  }

  const createTab = async (
    snapshot: PreviewSessionSnapshot,
    authorize: () => Promise<void>,
    crashedUrl?: string,
    deadline?: SetupDeadline,
  ): Promise<ServerTab> => {
    await authorize();
    const adopted = adoptedPages.get(tabKey(snapshot.threadId, snapshot.tabId));
    adoptedPages.delete(tabKey(snapshot.threadId, snapshot.tabId));
    let desktop: Awaited<ReturnType<typeof connectDesktop>> | null = null;
    let context: BrowserContext | undefined;
    let isolatedContext = false;
    let pendingPage: Page | undefined = adopted?.page;
    let pendingCdp: CDPSession | undefined;
    let createdTab: ServerTab | undefined;
    const answered = <A>(step: Promise<A>) =>
      deadline?.abandon ? Promise.race([step, deadline.stalled]) : step;
    try {
      desktop =
        adopted === undefined && (await desktopRenders(snapshot))
          ? await connectDesktop(snapshot)
          : null;
      if (desktop) deadline?.start();
      // Otherwise a desktop that attaches late, or has no channel to draw it, shows its own page.
      if (!desktop) {
        await runPromise(
          manager
            .markHeadless({ threadId: ThreadId.make(snapshot.threadId), tabId: snapshot.tabId })
            .pipe(Effect.ignore),
        );
      }
      isolatedContext =
        adopted === undefined &&
        desktop === null &&
        ((snapshot.automationOwner !== undefined && snapshot.profileId === undefined) ||
          snapshot.profileId === INCOGNITO_BROWSER_PROFILE_ID);
      await authorize();
      context =
        adopted?.page.context() ??
        desktop?.page.context() ??
        (await contexts.contextFor(
          snapshot.profileId ?? "default",
          isolatedContext ? tabKey(snapshot.threadId, snapshot.tabId) : undefined,
        ));
      await authorize();
      if (adopted?.page.isClosed()) throw new Error("The popup closed before it opened.");
      await authorize();
      const page = (pendingPage = adopted?.page ?? desktop?.page ?? (await context.newPage()));
      await authorize();
      const cdp = (pendingCdp = await answered(context.newCDPSession(page)));
      // The desktop page already has its own clipboard.
      if (!desktop) {
        if (context.browser()) await contextsProvider.grantPreviewPermissions(context, page);
        else await grantClipboardWrite(context);
      }
      const setPainting =
        desktop || host.platform !== "linux" ? undefined : await pagePainting(page);
      // Until the tab exists a challenge has nowhere to ask, so it waits for the tab.
      const earlyAuth: Array<{
        readonly requestId: string;
        readonly authChallenge: Parameters<typeof requestAuth>[2];
      }> = [];
      if (!desktop)
        cdp.on("Fetch.authRequired", (event) => {
          if (createdTab) requestAuth(createdTab, event.requestId, event.authChallenge);
          else earlyAuth.push(event);
        });
      // Desktop tabs keep the desktop shell's own handling of HTTP auth.
      await answered(installPdfDocumentNavigation(cdp, { handleAuthRequests: !desktop }));
      await authorize();
      // The desktop's page is already a normal browser. A popup's first request went out
      // before it became a tab, under the launch user agent; everything after presents as Chrome.
      if (!desktop) await contextsProvider.presentAsChrome(cdp, contexts.identity);
      await authorize();
      if (!desktop) await recordCopies(cdp, authorize);
      cdp.on("Runtime.bindingCalled", ({ name, executionContextId }) => {
        if (name === TITLE_BINDING && createdTab)
          return titleChanged(createdTab, executionContextId);
      });
      page.setDefaultTimeout(NAVIGATION_TIMEOUT_MS);
      page.setDefaultNavigationTimeout(NAVIGATION_TIMEOUT_MS);
      const control = new SessionControl(
        snapshot.automationOwner ?? null,
        () => {
          ServerBrowserPage.invalidateRefs(page);
          if (createdTab) stopTabWatches(createdTab, "ownership");
        },
        (run, agent, leavesPage) => whilePainting(tab, run, agent, leavesPage),
      );
      let pendingFileChooserOffer = Promise.resolve();
      const threadId = ThreadId.make(snapshot.threadId);
      const lineage = await readThreadLineage(threadId);
      const tab: ServerTab = (createdTab = {
        setPainting,
        painting: true,
        neededAt: Date.now(),
        working: 0,
        caughtUp: Promise.resolve(),
        authorize,
        threadId,
        parentThreadId: lineage.parentThreadId,
        rootThreadId: lineage.rootThreadId,
        delegateSettledAt: null,
        tabId: snapshot.tabId,
        page,
        cdp,
        frameSessions: new Map(),
        copyReads: Promise.resolve(),
        copyKeyedUntil: 0,
        createdAt: Date.now(),
        usedAt: Date.now(),
        viewers: new Set(),
        onViewerActive: null,
        consoleEntries: [],
        networkEntries: [],
        earlierRequests: [],
        actionTimeline: [],
        control,
        agentOperating: false,
        siteHoldCheck: Promise.resolve(),
        cleanDocument: null,
        pointerAt: { x: 0, y: 0 },
        fileChooserIntercepted: false,
        onFileChooser: (chooser) => {
          pendingFileChooserOffer = pendingFileChooserOffer
            .then(() => offerFileChooser(tab, chooser))
            .catch(Function.constVoid);
        },
        watches: new Set(),
        isolatedContext: adopted?.isolatedContext ?? isolatedContext,
        desktop: desktop === null ? null : { close: desktop.close },
        // Fork: agents' server pages never go to the desktop, so only a tab it could take misses it.
        desktopMissed:
          adopted?.desktopMissed ??
          (desktopChannel.available && desktop === null && snapshot.serverPage !== true),
        profileId: snapshot.profileId,
        openerTabId: adopted?.openerTabId,
        downloads: [],
        fileChooser: null,
        dialog: null,
        authWaiters: new Set(),
        setting: snapshot.viewport ?? FILL_PREVIEW_VIEWPORT,
        desktopSetting: snapshot.viewport ?? FILL_PREVIEW_VIEWPORT,
        colorScheme: "system",
        appliedColorScheme: undefined,
        announcedSize: null,
        desktopViewport: null,
        desktopViewportRead: Promise.resolve(null),
        desktopViewportNext: null,
        desktopViewportStale: true,
        desktopViewportChanges: 0,
        desktopViewportMeasuredChanges: -1,
        desktopResize: Promise.withResolvers<void>(),
        desktopResizeUndrawn: false,
        loading: false,
        loadError: undefined,
        // The page a crash left behind is blank; the session still names what crashed.
        crash:
          !desktop && !adopted && snapshot.navStatus._tag === "LoadFailed"
            ? {
                url: snapshot.navStatus.url,
                code: snapshot.navStatus.code,
                description: snapshot.navStatus.description,
              }
            : undefined,
        crashedUrl,
        closing: false,
        ended: null,
        endWaiters: new Set(),
        recording: null,
        pendingRecordingStarts: 0,
        initialNavigation: null,
        pendingInitialRequestUrl: null,
        navigationGeneration: 0,
        stoppedGeneration: null,
        titleWatch: null,
        lastReport: null,
        abortedNavigation: null,
        captureLock: Promise.resolve(),
        capturing: 0,
      });
      for (const event of earlyAuth.splice(0)) {
        requestAuth(tab, event.requestId, event.authChallenge);
      }
      if (!desktop) {
        await authorize();
        await resizeAgentViewport(
          page,
          cdp,
          fixedViewportSize(tab.setting) ?? UNATTACHED_FILL_VIEWPORT,
          1,
        );
      }
      await answered(applyRendering(tab, snapshot, authorize));
      if (desktop) {
        // The desktop resizes and zooms its webview itself; viewers map input with the new size.
        const remeasure = () => {
          tab.desktopViewportStale = true;
          tab.desktopViewportChanges += 1;
          if (tab.viewers.size > 0) return broadcastViewport(tab).catch(Function.constVoid);
          // Recording frames scale the cursor by this width, so keep it current mid-recording.
          if (tab.recording) return layoutSize(tab).catch(Function.constVoid);
        };
        cdp.on("Page.frameResized", () => {
          const drawn = tab.desktopResize;
          tab.desktopResize = Promise.withResolvers();
          drawn.resolve();
          return remeasure();
        });
        // A read a navigation broke has a fresh page to measure.
        cdp.on("Page.loadEventFired", remeasure);
        // Closing a dialog resizes nothing, and the host can close it without us.
        cdp.on("Page.javascriptDialogClosed", () => {
          const shown = tab.dialog !== null;
          tab.dialog = null;
          // A viewer keeps showing the dialog until it hears the dialog is gone.
          if (shown) broadcastControl(tab);
          return remeasure();
        });
        await answered(cdp.send("Page.enable"));
      }
      const recordConsole = (message: ConsoleMessage) =>
        pushBounded(tab.consoleEntries, {
          level: message.type(),
          text: ServerBrowserPage.consoleText(message).slice(0, 2_000),
          timestamp: new Date(message.timestamp()).toISOString(),
        });
      const recordPageError = (error: Error) =>
        pushBounded(tab.consoleEntries, {
          level: "error",
          text: `Uncaught ${String(error)}`.slice(0, 2_000),
          timestamp: new Date().toISOString(),
          source: "exception",
        });
      // Desktop pages and popups log before the server listens. Playwright keeps those messages;
      // listening as soon as each list arrives neither misses nor repeats one.
      if (desktop || adopted)
        for (const message of await answered(page.consoleMessages({ filter: "all" })))
          recordConsole(message);
      page.on("console", recordConsole);
      // Playwright reports what a page throws and never catches here, not as a console message.
      // It needs Runtime.enable, which the patched Playwright skips by default, so this fires
      // only under CHROMERIA_PLAYWRIGHT_KEEP_RUNTIME=1.
      if (desktop || adopted)
        for (const error of await answered(page.pageErrors({ filter: "all" })))
          recordPageError(error);
      page.on("pageerror", recordPageError);
      // Playwright's `request.frame()` throws for a request issued before its frame exists, and a
      // throw from a page listener is uncaught, so such a request is not a main-frame navigation.
      const isMainFrameNavigation = (request: {
        isNavigationRequest(): boolean;
        frame(): unknown;
      }) => {
        try {
          return request.isNavigationRequest() && request.frame() === page.mainFrame();
        } catch {
          return false;
        }
      };
      // Chromium aborts an app link's request and keeps the page, so it is no navigation.
      const isMainNavigation = (request: {
        isNavigationRequest(): boolean;
        url(): string;
        frame(): unknown;
      }) => appLinkUrl(request.url()) === null && isMainFrameNavigation(request);
      const navigationGenerations = new WeakMap<object, number>();
      page.on("request", (request) => {
        if (appLinkUrl(request.url()) !== null && isMainFrameNavigation(request)) {
          // A redirect into an app link ends the navigation that led there.
          const redirectedFrom = request.redirectedFrom();
          const generation = redirectedFrom && navigationGenerations.get(redirectedFrom);
          if (generation) settleAbortedNavigation(tab, generation, request.url(), undefined);
          return;
        }
        if (!isMainNavigation(request)) return;
        stopTabWatches(tab, "navigation");
        // Playwright can deliver the first request after Stop has already settled its navigation.
        const stoppedInitialRequest =
          request.url() === tab.pendingInitialRequestUrl &&
          tab.stoppedGeneration === tab.navigationGeneration;
        tab.pendingInitialRequestUrl = null;
        navigationGenerations.set(request, ++tab.navigationGeneration);
        clearAbortedNavigation(tab);
        // A new navigation abandons a pending sign-in; release its paused request.
        if (tab.dialog?.type === "auth") {
          void tab.dialog.dismiss().catch(Function.constVoid);
          tab.dialog = null;
          broadcastControl(tab);
        }
        tab.loading = true;
        tab.loadError = undefined;
        tab.crash = undefined;
        tab.crashedUrl = undefined;
        if (stoppedInitialRequest) {
          tab.stoppedGeneration = tab.navigationGeneration;
          settleStoppedNavigation(tab, tab.navigationGeneration);
          return;
        }
        report(tab, {
          _tag: "Loading",
          url: ServerBrowserPage.withoutDataPayload(request.url()).slice(0, 2048),
          title: "",
        });
      });
      const commitCleanDocument = () => {
        const clean = tab.cleanDocument;
        if (
          clean !== null &&
          clean.navigated &&
          clean.generation === tab.navigationGeneration &&
          siteOf(page.url()) === clean.site
        ) {
          clean.loaded = true;
          if (!clean.classified) return;
          clean.committed = true;
          siteHolds.noteCleanDocument(tab.tabId, clean.site);
        }
      };
      page.on("domcontentloaded", commitCleanDocument);
      page.on("load", () => {
        tab.pendingInitialRequestUrl = null;
        tab.loading = false;
        commitCleanDocument();
        void reportLoaded(tab);
      });
      // frameNavigated is cross-document only; a select's handle dies with its document.
      cdp.on("Page.frameNavigated", ({ frame }) => {
        if (!frame.parentId) for (const viewer of tab.viewers) withdrawSelectMenu(viewer);
      });
      page.on("framenavigated", (frame) => {
        const open = tab.fileChooser;
        if (open)
          void isFileChooserCurrent(open.chooser).then((current) => {
            if (!current && tab.fileChooser?.chooser === open.chooser) closeFileChooser(tab);
          });
        if (frame === page.mainFrame()) {
          stopTabWatches(tab, "navigation");
          if (
            tab.cleanDocument !== null &&
            tab.cleanDocument.generation === tab.navigationGeneration &&
            siteOf(frame.url()) === tab.cleanDocument.site
          ) {
            tab.cleanDocument.navigated = true;
          }
        }
        // Same-document navigations (SPA routes) fire no load event.
        if (frame === page.mainFrame() && !tab.loading) void reportLoaded(tab);
        if (!desktop) void recordFrameCopies(tab, frame);
      });
      // An adopted popup's frames may have loaded before the tab listened.
      if (adopted) for (const frame of page.frames()) void recordFrameCopies(tab, frame);
      page.on("requestfailed", (request) => {
        const errorText = request.failure()?.errorText ?? "";
        pushBounded(tab.networkEntries, {
          url: ServerBrowserPage.withoutDataPayload(request.url()),
          method: request.method(),
          status: null,
          failed: true,
          errorText,
          timestamp: new Date().toISOString(),
        });
        if (!isMainNavigation(request)) return;
        // A navigation a newer one replaced leaves the status to the newer one. A
        // popup's first request can predate the listener, so it is untracked and
        // superseded by any tracked one.
        const generation = navigationGenerations.get(request) ?? 0;
        if (generation !== tab.navigationGeneration) return;
        // An aborted navigation is usually a download; its `download` event settles the status.
        if (errorText.includes("ERR_ABORTED")) {
          if (tab.stoppedGeneration === generation) {
            settleStoppedNavigation(tab, generation);
            return;
          }
          const url = request.url();
          const navigationGeneration = tab.navigationGeneration;
          clearAbortedNavigation(tab);
          tab.abortedNavigation = {
            url,
            generation: navigationGeneration,
            timer: setTimeout(() => {
              if (tab.abortedNavigation?.generation !== navigationGeneration) return;
              tab.abortedNavigation = null;
              if (!tab.closing) settleAbortedNavigation(tab, navigationGeneration, url, undefined);
            }, ABORTED_NAVIGATION_DOWNLOAD_WAIT_MS),
          };
          return;
        }
        tab.loading = false;
        const { code, description } = ServerBrowserPage.parseNetError(errorText);
        const url = ServerBrowserPage.withoutDataPayload(request.url()).slice(0, 2048);
        tab.loadError = { url, code, description };
        report(tab, { _tag: "LoadFailed", url, title: "", code, description });
      });
      page.on("response", (response) => {
        pushBounded(tab.networkEntries, {
          url: ServerBrowserPage.withoutDataPayload(response.url()),
          method: response.request().method(),
          status: response.status(),
          failed: false,
          timestamp: new Date().toISOString(),
        });
        const isDocument = isMainNavigation(response.request());
        // A same-site DataDome API answer can itself be the check a page shows without navigating.
        const answer = { status: response.status(), headers: response.headers() };
        if (
          isDocument ||
          (isSameSiteApiCheckResponse({
            resourceType: response.request().resourceType(),
            ...answer,
          }) &&
            siteOf(response.url()) === siteOf(page.url()))
        ) {
          const challengeGeneration =
            navigationGenerations.get(response.request()) ?? tab.navigationGeneration;
          const checkAnswer = (body: Promise<string>) => {
            const classified = suspectCheck(tab, response.url());
            const checked = body
              .then(async (text) => {
                const html = isDocument ? text : text.slice(0, 65_536);
                const verdict = classifyAntiBotPage({ ...answer, html });
                if (!verdict) return;
                const site = siteOf(response.url());
                if (
                  site !== undefined &&
                  (isDocument || verdict.vendor === "datadome") &&
                  verdict.kind === "challenge" &&
                  !tab.closing &&
                  siteHolds.covering(siteHoldScope(tab), tab.threadId, site).length === 0
                ) {
                  if (
                    tab.cleanDocument?.committed &&
                    tab.cleanDocument.site === site &&
                    tab.cleanDocument.generation > challengeGeneration
                  ) {
                    return;
                  }
                  const outcome = await siteHolds.passChallenge(
                    tab.tabId,
                    site,
                    selfResolveWaitOf(verdict, html),
                    (attempt, signal) => solveChallenge(tab, site, attempt, signal),
                  );
                  if (outcome !== "hold") return;
                }
                return raiseSiteHold(
                  tab,
                  verdict,
                  response.url(),
                  classified.at,
                  answer.status,
                  isDocument ? "document" : response.request().resourceType(),
                );
              })
              .catch(Function.constVoid)
              .finally(classified.done);
            tab.siteHoldCheck = Promise.all([tab.siteHoldCheck, checked]).then(Function.constVoid);
            return checked;
          };
          if (answer.status >= 400 || answer.headers["cf-mitigated"] !== undefined) {
            if (isDocument) tab.cleanDocument = null;
            // Cloudflare's header alone decides a challenge, so its body is not waited for.
            checkAnswer(
              answer.headers["cf-mitigated"] === "challenge"
                ? Promise.resolve("")
                : response.text().catch(() => ""),
            );
          } else if (
            isDocument &&
            answer.status >= 200 &&
            answer.status < 300 &&
            answer.status !== 204
          ) {
            const site = siteOf(response.url());
            if (site !== undefined) {
              const clean = {
                site,
                status: answer.status,
                generation: challengeGeneration,
                navigated: false,
                classified: false,
                loaded: false,
                committed: false,
              };
              tab.cleanDocument = clean;
              // HUMAN and Akamai serve some challenge pages as 200; other documents stay unfenced.
              const read = /html/i.test(answer.headers["content-type"] ?? "")
                ? response.text().catch(() => "")
                : Promise.resolve("");
              tab.siteHoldCheck = Promise.all([
                tab.siteHoldCheck,
                read.then((html) => {
                  if (tab.cleanDocument !== clean) return;
                  if (classifyAntiBotPage({ ...answer, html }) === undefined) {
                    clean.classified = true;
                    if (clean.loaded) commitCleanDocument();
                    return;
                  }
                  tab.cleanDocument = null;
                  return checkAnswer(Promise.resolve(html));
                }),
              ]).then(Function.constVoid);
            }
          }
        }
      });
      page.on("dialog", (dialog) => {
        // Closing is already decided, so an unsaved-changes guard must not keep the page open.
        if (tab.closing && dialog.type() === "beforeunload") {
          void dialog.accept().catch(Function.constVoid);
          return;
        }
        if (tab.dialog?.type === "auth") void tab.dialog.dismiss().catch(Function.constVoid);
        tab.dialog = {
          dialogId: NodeCrypto.randomUUID(),
          type: dialog.type(),
          message: dialog.message(),
          defaultValue: dialog.defaultValue(),
          accept: (input) => dialog.accept(input.promptText),
          dismiss: () => dialog.dismiss(),
        };
        broadcastControl(tab);
      });
      page.on("download", (download) => saveDownload(tab, download));
      updateFileChooserInterception(tab);
      // Popups become tabs and keep `window.opener`, so sign-in popups can report back.
      page.on("popup", (popup) => void adoptPopup(tab, popup));
      const key = tabKey(tab.threadId, tab.tabId);
      if (closedPendingTabs.delete(key)) {
        tab.closing = true;
        siteHolds.cancelPending(tab.tabId);
        if (desktop) {
          await unloadDesktopPage(tab).catch(Function.constVoid);
        }
        await control.close().catch(Function.constVoid);
        if (desktop) await desktop.close().catch(Function.constVoid);
        else await page.close().catch(Function.constVoid);
        if (isolatedContext) await context.close().catch(Function.constVoid);
        throw new ServerBrowserTabNotFoundError({ threadId: tab.threadId, tabId: tab.tabId });
      }
      page.on("close", () => dropTab(tab, true));
      page.on("crash", () => void reopenCrashedTab(tab));
      if (page.isClosed()) {
        tab.closing = true;
        siteHolds.cancelPending(tab.tabId);
        await control.close().catch(Function.constVoid);
        await page.close().catch(Function.constVoid);
        if (isolatedContext) await context.close().catch(Function.constVoid);
        await runPromise(
          manager.close({ threadId: tab.threadId, tabId: tab.tabId }).pipe(Effect.ignore),
        );
        throw new ServerBrowserTabNotFoundError({ threadId: tab.threadId, tabId: tab.tabId });
      }
      const held = heldControl.get(key);
      if (held) {
        void control.take(held.viewerId).catch(Function.constVoid);
        setTimeout(() => {
          if (tabs.get(key) !== tab || heldControl.get(key) !== held) return;
          heldControl.delete(key);
          void control.disconnect(held.viewerId).catch(Function.constVoid);
          broadcastControl(tab);
        }, HELD_CONTROL_MS);
      }
      tabs.set(key, tab);
      const pending = pendingTabs.get(key);
      if (pending?.delegateSettledAt !== undefined && pending.delegateSettledAt !== null) {
        tab.delegateSettledAt = pending.delegateSettledAt;
      }
      if (pending?.settled && tab.desktop === null && isReclaimableAgentTab(tab)) {
        dropTab(tab, true);
        throw new ServerBrowserTabNotFoundError({ threadId: tab.threadId, tabId: tab.tabId });
      }
      reportLiveTabs();
      // Desktop pages and popups navigate on their own and can finish loading before these listeners attach.
      if (desktop || adopted) {
        // A page that never finishes loading fires no load event, so report what already committed.
        void reportLoaded(tab);
        void page.waitForLoadState("load").then(() => reportLoaded(tab), Function.constVoid);
      }
      // Existing desktop and popup PDFs can start loading before interception attaches.
      if (
        snapshot.navStatus._tag === "Loading" &&
        ((!adopted && !desktop) || isPdfAssetUrl(snapshot.navStatus.url))
      ) {
        await authorize();
        tab.loading = true;
        const initialUrl = URL.parse(snapshot.navStatus.url);
        if (initialUrl) initialUrl.hash = "";
        tab.pendingInitialRequestUrl = initialUrl?.href ?? null;
        const options = { waitUntil: "commit", timeout: NAVIGATION_TIMEOUT_MS } as const;
        // An agent's first request is checked against holds raised while the tab was set up.
        const held =
          tab.control.agentId === null ? undefined : siteHoldOf(tab, snapshot.navStatus.url);
        const url = snapshot.navStatus.url;
        tab.initialNavigation = settleOnAuth(tab, () =>
          (held
            ? Promise.reject(siteHoldError(held))
            : (desktop || adopted) && page.url() === url
              ? page.reload(options)
              : page.goto(url, options)
          ).catch((cause: unknown) => {
            throw ServerBrowserPage.toOperationError(cause, NAVIGATION_TIMEOUT_MS);
          }),
        );
        // Background creation keeps the failed tab; automation awaits the original error.
        if (tab.control.agentId !== null) tab.control.track(tab.initialNavigation);
        else void tab.initialNavigation.catch(Function.constVoid);
      }
      return tab;
    } catch (cause) {
      if (
        createdTab !== undefined &&
        tabs.get(tabKey(createdTab.threadId, createdTab.tabId)) === createdTab
      ) {
        dropTab(createdTab, true);
      } else {
        const detached = pendingCdp?.detach().catch(Function.constVoid);
        // A stuck desktop page may never answer; closing its connection below ends the session.
        if (!desktop) await detached;
        if (desktop) await desktop.close().catch(Function.constVoid);
        else await pendingPage?.close().catch(Function.constVoid);
        if (isolatedContext) await context?.close().catch(Function.constVoid);
      }
      throw cause;
    }
  };

  const downloadsRoot = NodePath.join(config.stateDir, "server-browser", "downloads");
  // Saved downloads are indexed in memory, so an earlier run's files can never be opened again.
  yield* Effect.tryPromise({
    try: () => NodeFSP.rm(downloadsRoot, { recursive: true, force: true }),
    catch: (cause) => new ServerBrowserDownloadsCleanupError({ cause }),
  }).pipe(
    Effect.catch((cause) =>
      Effect.logWarning("server preview could not clear earlier downloads", { cause }),
    ),
  );
  // Tab ids are opaque server strings; hashing keeps them out of the path.
  const downloadDir = (tab: ServerTab) =>
    NodePath.join(downloadsRoot, NodeCrypto.createHash("sha256").update(tab.tabId).digest("hex"));

  const clearAbortedNavigation = (tab: ServerTab) => {
    if (tab.abortedNavigation !== null) clearTimeout(tab.abortedNavigation.timer);
    tab.abortedNavigation = null;
  };

  const settleStoppedNavigation = (tab: ServerTab, generation: number) => {
    if (tab.navigationGeneration !== generation || !tab.loading) return;
    clearAbortedNavigation(tab);
    tab.loading = false;
    if (tab.page.url() === "about:blank") report(tab, { _tag: "Idle" });
    else void reportLoaded(tab);
  };

  const settleAbortedNavigation = (
    tab: ServerTab,
    generation: number,
    url: string,
    offered: { readonly id: string; readonly fileName: string } | undefined,
  ) => {
    if (tab.navigationGeneration !== generation) return;
    tab.loading = false;
    if (tab.page.url() !== "about:blank") {
      void reportLoaded(tab);
      return;
    }
    report(tab, {
      _tag: "LoadFailed",
      url: ServerBrowserPage.withoutDataPayload(url).slice(0, 2048),
      title: "",
      code: -3,
      description: "ERR_ABORTED",
      ...(offered === undefined ? {} : { download: offered }),
    });
  };

  const saveDownload = async (tab: ServerTab, download: Download) => {
    const controller = [...tab.viewers].find((viewer) => viewer.id === tab.control.controller);
    const generation = tab.control.generation;
    const agentId = tab.control.agentId;
    const authorize = async () => {
      if (controller === undefined) await tab.authorize();
      else await controller.authorize();
      if (
        tab.closing ||
        tabs.get(tabKey(tab.threadId, tab.tabId)) !== tab ||
        tab.control.generation !== generation ||
        tab.control.agentId !== agentId ||
        tab.control.controller !== (controller?.id ?? null) ||
        (controller !== undefined && !controller.canOperate)
      )
        throw new BrowserControlInterrupted();
    };
    const id = NodeCrypto.randomUUID();
    // Clients and asset previews pick a viewer from the path's extension.
    const extension = NodePath.extname(download.suggestedFilename()).toLowerCase();
    const path = NodePath.join(
      downloadDir(tab),
      /^\.[a-z0-9]{1,10}$/.test(extension) ? `${id}${extension}` : id,
    );
    const navigation =
      download.url() === tab.abortedNavigation?.url ? tab.abortedNavigation.generation : null;
    if (navigation !== null) clearAbortedNavigation(tab);
    let offered: { readonly id: string; readonly fileName: string } | undefined;
    try {
      await authorize();
      if (await download.failure()) return;
      await authorize();
      await NodeFSP.mkdir(downloadDir(tab), { recursive: true, mode: 0o700 });
      // mkdir leaves the mode of a folder that already exists, such as one an older build made.
      await NodeFSP.chmod(downloadDir(tab), 0o700);
      await authorize();
      await download.saveAs(path);
      // saveAs copies with the process umask; a download should stay readable by its owner only.
      await NodeFSP.chmod(path, 0o600);
      await authorize();
      const { size } = await NodeFSP.stat(path);
      await authorize();
      if (tab.closing || size > DOWNLOAD_MAX_BYTES) {
        await NodeFSP.rm(path, { force: true });
        return;
      }
      const file = await NodeFSP.open(
        path,
        NodeFS.constants.O_RDONLY | NodeFS.constants.O_NOFOLLOW,
      );
      let digest: string;
      let fingerprint: string;
      const blockDigests: Array<string> = [];
      try {
        const initial = await file.stat();
        if (!initial.isFile() || initial.size !== size)
          throw new Error("Native download identity changed.");
        fingerprint = fileFingerprint(initial);
        const hash = NodeCrypto.createHash("sha256");
        for (let offset = 0; offset < size; offset += DOWNLOAD_BLOCK_BYTES) {
          await authorize();
          const block = await readDownloadBlockBytes(file, offset, size);
          await authorize();
          hash.update(block);
          blockDigests.push(NodeCrypto.createHash("sha256").update(block).digest("hex"));
        }
        if (fileFingerprint(await file.stat()) !== fingerprint)
          throw new Error("Native download changed during verification.");
        digest = hash.digest("hex");
        await authorize();
      } finally {
        await file.close();
      }
      const saved: ServerDownload = {
        digest,
        fingerprint,
        blockDigests,
        id,
        fileName:
          NodePath.basename(download.suggestedFilename())
            .replace(/[\x00-\x1f\x7f/\\]/g, "_")
            .slice(0, 255)
            .trim() || "download",
        path,
        sizeBytes: size,
        url: ServerBrowserPage.withoutDataPayload(download.url()).slice(0, 2048),
        completedAt: new Date().toISOString(),
      };
      tab.downloads.push(saved);
      for (const evicted of tab.downloads.splice(0, tab.downloads.length - DOWNLOAD_LIMIT)) {
        await NodeFSP.rm(evicted.path, { force: true }).catch(Function.constVoid);
      }
      await authorize();
      offered = { id, fileName: saved.fileName };
      const shownInTab =
        navigation === tab.navigationGeneration && tab.page.url() === "about:blank";
      if (shownInTab) return;
      // Only the person driving the page gets the file offered; agents read it from status.
      await authorize();
      controller?.push({
        _tag: "download",
        id,
        fileName: saved.fileName,
        sizeBytes: saved.sizeBytes,
      });
    } catch (cause) {
      const savedIndex = tab.downloads.findIndex((saved) => saved.id === id);
      if (savedIndex !== -1) tab.downloads.splice(savedIndex, 1);
      await NodeFSP.rm(path, { force: true }).catch(Function.constVoid);
      runFork(Effect.logWarning("server preview download failed", { cause }));
    } finally {
      if (navigation !== null && !tab.closing) {
        settleAbortedNavigation(tab, navigation, download.url(), offered);
      }
      // saveAs copies the artifact; cached profile contexts otherwise retain the original.
      await download.delete().catch(Function.constVoid);
    }
  };

  const fileChooserMessage = (tab: ServerTab): ServerBrowserViewerOutput | null =>
    tab.fileChooser
      ? {
          _tag: "fileChooser",
          id: tab.fileChooser.id,
          multiple: tab.fileChooser.chooser.isMultiple(),
          accept: tab.fileChooser.accept,
        }
      : null;

  // Not isConnected: upload helpers often click an input never added to the page. The handle's
  // context is destroyed with its document, so a replaced document rejects.
  const isFileChooserCurrent = (chooser: FileChooser) =>
    chooser
      .element()
      .evaluate(
        (element) =>
          element.ownerDocument === (globalThis as unknown as { document: unknown }).document,
      )
      .catch(() => false);

  const offerFileChooser = async (tab: ServerTab, chooser: FileChooser) => {
    const previous = tab.fileChooser;
    const accept =
      (await chooser
        .element()
        .getAttribute("accept")
        .catch(() => null)) ?? "";
    if (!(await isFileChooserCurrent(chooser))) return;
    if (previous) closeFileChooser(tab);
    tab.fileChooser = {
      id: NodeCrypto.randomUUID(),
      chooser,
      accept: accept.slice(0, 1024),
      offeredTo: null,
    };
    pushFileChooser(tab);
  };

  const pushFileChooser = (tab: ServerTab) => {
    const open = tab.fileChooser;
    const controller = [...tab.viewers].find((viewer) => viewer.id === tab.control.controller);
    if (!open || !controller) return;
    if (open.offeredTo !== controller.id) {
      // A new controller gets a fresh id; the previous one can no longer answer.
      tab.fileChooser = { ...open, id: NodeCrypto.randomUUID(), offeredTo: controller.id };
      if (open.offeredTo !== null)
        for (const viewer of tab.viewers) viewer.push({ _tag: "fileChooserClosed", id: open.id });
    }
    const message = fileChooserMessage(tab);
    if (message) controller.push(message);
  };

  const closeFileChooser = (tab: ServerTab) => {
    const open = tab.fileChooser;
    if (!open) return;
    tab.fileChooser = null;
    for (const viewer of tab.viewers) viewer.push({ _tag: "fileChooserClosed", id: open.id });
  };

  const setChooserFiles = async (
    input: Parameters<ServerBrowser["Service"]["answerFileChooser"]>[0],
  ) => {
    const authorize = input.authorize ?? (async () => {});
    await authorize();
    const tab = tabs.get(tabKey(input.threadId, input.tabId));
    const open = tab?.fileChooser;
    if (
      !tab ||
      !open ||
      open.id !== input.chooserId ||
      open.offeredTo === null ||
      open.offeredTo !== tab.control.controller
    )
      return false;
    const controller = [...tab.viewers].find((viewer) => viewer.id === open.offeredTo);
    if (controller?.sessionId !== input.resourceViewerId) return false;
    return tab.control.human(
      open.offeredTo,
      async () => {
        if (tab.fileChooser?.chooser !== open.chooser) return false;
        if (input.files.length > 0) {
          await open.chooser.setFiles(
            open.chooser.isMultiple() ? [...input.files] : input.files.slice(0, 1),
          );
        }
        if (tab.fileChooser?.chooser === open.chooser) closeFileChooser(tab);
        return true;
      },
      authorize,
    );
  };
  /** The agent's files go to a named file input, or else to the page's open picker. */
  const uploadFiles = async (
    tab: ServerTab,
    input: PreviewAutomationUploadInput,
    authorize: () => Promise<void>,
  ) => {
    if (input.paths === undefined || input.artifacts !== undefined || input.resource !== undefined)
      throw new ServerBrowserPage.ServerBrowserOperationError({
        tag: "PreviewAutomationExecutionError",
        message: "Browser files must be resolved by their native staging owner before dispatch.",
      });
    const resolved = { ...input, paths: input.paths };
    const relative = input.paths.find((path) => !NodePath.isAbsolute(path));
    if (relative !== undefined)
      throw new ServerBrowserPage.ServerBrowserOperationError({
        tag: "PreviewAutomationExecutionError",
        message: `Upload paths must be absolute: ${relative}`,
      });
    if (await ServerBrowserPage.setInputFiles(tab.page, resolved)) return undefined;
    const open = tab.fileChooser;
    if (!open)
      throw new ServerBrowserPage.ServerBrowserOperationError({
        tag: "PreviewAutomationExecutionError",
        message:
          "No file picker is open. Click the page's upload control first, or pass the file input's locator.",
      });
    if (input.paths.length > 1 && !open.chooser.isMultiple())
      throw new ServerBrowserPage.ServerBrowserOperationError({
        tag: "PreviewAutomationExecutionError",
        message: "This file picker accepts one file.",
      });
    if (input.paths.length > 0) {
      await authorize();
      await open.chooser.setFiles([...input.paths], {
        timeout: input.timeoutMs ?? NAVIGATION_TIMEOUT_MS,
      });
    }
    if (tab.fileChooser?.chooser === open.chooser) closeFileChooser(tab);
    return undefined;
  };

  const answerFileChooser: ServerBrowser["Service"]["answerFileChooser"] = (input) =>
    Effect.promise(() => setChooserFiles(input).catch(() => false));

  const openDownload: ServerBrowser["Service"]["openDownload"] = Effect.fn(
    "ServerBrowser.openDownload",
  )(function* (input) {
    const tab = tabs.get(tabKey(input.threadId, input.tabId));
    const download = tab?.downloads.find((candidate) => candidate.id === input.downloadId);
    if (tab === undefined || tab.closing || download === undefined) return Option.none();
    const { serverEpoch } = yield* manager.list({ threadId: tab.threadId });
    return Option.some({
      path: download.path,
      fileName: download.fileName,
      resource: {
        _tag: "native-browser-download" as const,
        resource: {
          type: "preview" as const,
          environmentId,
          threadId: tab.threadId,
          tabId: tab.tabId,
          serverEpoch,
        },
        downloadId: download.id,
        name: download.fileName,
        mimeType: "application/octet-stream" as const,
        sizeBytes: download.sizeBytes,
        digest: download.digest,
      },
    });
  });

  const nativeDownload = Effect.fn("ServerBrowser.nativeDownload")(function* (
    resource: NativeBrowserDownloadAssetResource,
    authorize: Effect.Effect<void, OrchestratorMcpFailure>,
    offset?: number,
  ) {
    const refused = () =>
      new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "The native browser download is no longer available to its current reader.",
      });
    const current = Effect.gen(function* () {
      yield* authorize;
      const { serverEpoch } = yield* manager.list({ threadId: resource.resource.threadId });
      const tab = tabs.get(tabKey(resource.resource.threadId, resource.resource.tabId));
      const download = tab?.downloads.find((candidate) => candidate.id === resource.downloadId);
      if (
        resource.resource.environmentId !== environmentId ||
        resource.resource.serverEpoch !== serverEpoch ||
        tab === undefined ||
        tab.closing ||
        download === undefined ||
        download.digest !== resource.digest ||
        download.sizeBytes !== resource.sizeBytes ||
        download.fileName !== resource.name ||
        resource.mimeType !== "application/octet-stream"
      )
        return yield* refused();
      return download;
    });
    const download = yield* current;
    return yield* Effect.acquireUseRelease(
      Effect.tryPromise({
        try: () =>
          NodeFSP.open(download.path, NodeFS.constants.O_RDONLY | NodeFS.constants.O_NOFOLLOW),
        catch: refused,
      }),
      (file) =>
        Effect.gen(function* () {
          const check = Effect.gen(function* () {
            if ((yield* current) !== download) return yield* refused();
            const info = yield* Effect.tryPromise({ try: () => file.stat(), catch: refused });
            if (!info.isFile() || fileFingerprint(info) !== download.fingerprint)
              return yield* refused();
          });
          yield* check;
          if (offset === undefined) return new Uint8Array(0);
          if (
            !Number.isSafeInteger(offset) ||
            offset < 0 ||
            offset >= download.sizeBytes ||
            offset % DOWNLOAD_BLOCK_BYTES !== 0
          )
            return yield* refused();
          const block = yield* Effect.tryPromise({
            try: () => readDownloadBlockBytes(file, offset, download.sizeBytes),
            catch: refused,
          });
          if (
            NodeCrypto.createHash("sha256").update(block).digest("hex") !==
            download.blockDigests[offset / DOWNLOAD_BLOCK_BYTES]
          )
            return yield* refused();
          yield* check;
          return block;
        }),
      (file) => Effect.promise(() => file.close()).pipe(Effect.orDie),
    );
  });

  // A persistent profile has no Browser session. Its reserved page keeps the grant alive.
  const contextGrants = new WeakMap<BrowserContext, Promise<void>>();
  const grantClipboardWrite = (context: BrowserContext): Promise<void> => {
    let grant = contextGrants.get(context);
    if (!grant) {
      grant = setClipboardWrite(context);
      contextGrants.set(context, grant);
      grant.catch(() => {
        if (contextGrants.get(context) === grant) contextGrants.delete(context);
      });
    }
    return grant;
  };
  const setClipboardWrite = async (context: BrowserContext) => {
    const permission = { permission: { name: "clipboard-write" }, setting: "granted" } as const;
    const reserved = await contexts.reservedPage(context);
    const session = await context.newCDPSession(reserved);
    await session.send("Browser.setPermission", permission);
  };

  /** Records the copies made in each frame a session reaches. */
  const recordCopies = async (cdp: CDPSession, authorize = async () => {}) => {
    // Scripts for new documents run only while this session's Page domain is on.
    await authorize();
    await cdp.send("Page.enable");
    await authorize();
    await cdp.send("Page.addScriptToEvaluateOnNewDocument", {
      source: CLIPBOARD_SCRIPT,
      worldName: CLIPBOARD_WORLD,
      runImmediately: true,
    });
  };

  /**
   * A frame in its own process, such as one with an `Origin-Agent-Cluster`
   * header, is out of the page session's reach, so it records copies through
   * its own session until that target closes.
   */
  const recordFrameCopies = async (tab: ServerTab, frame: Frame) => {
    if (frame === tab.page.mainFrame() || tab.frameSessions.has(frame)) return;

    const cdp = await tab.page
      .context()
      .newCDPSession(frame)
      .catch(() => null);
    if (!cdp) return;
    if (tab.frameSessions.has(frame) || frame.isDetached()) {
      await cdp.detach().catch(Function.constVoid);
      return;
    }
    tab.frameSessions.set(frame, cdp);
    cdp.on("close", () => {
      if (tab.frameSessions.get(frame) !== cdp) return;
      tab.frameSessions.delete(frame);

      if (!frame.isDetached()) void recordFrameCopies(tab, frame);
    });
    await recordCopies(cdp, tab.authorize).catch(Function.constVoid);
  };

  const takeSessionCopies = async (cdp: CDPSession, since: number, until: number) => {
    const tree = await cdp.send("Page.getFrameTree").catch(() => null);
    if (!tree) return [];
    const frameIds = (node: typeof tree.frameTree): Array<string> => [
      node.frame.id,
      ...(node.childFrames ?? []).flatMap(frameIds),
    ];
    return Promise.all(
      frameIds(tree.frameTree).map((frameId) =>
        cdp
          .send("Page.createIsolatedWorld", { frameId, worldName: CLIPBOARD_WORLD })
          .then(({ executionContextId }) =>
            cdp.send("Runtime.evaluate", {
              contextId: executionContextId,
              expression: `globalThis.takeCopy?.(${since}, ${until})`,
              returnByValue: true,
            }),
          )
          .then(
            ({ result }) => (typeof result.value === "string" ? result.value : ""),
            () => "",
          ),
      ),
    );
  };

  const takeCopiedText = async (tab: ServerTab, since: number, until: number) => {
    const copies = await Promise.all(
      [tab.cdp, ...tab.frameSessions.values()].map((cdp) => takeSessionCopies(cdp, since, until)),
    );
    return copies.flat().find((text) => text.length > 0);
  };

  const adoptPopup = async (opener: ServerTab, popup: Page) => {
    // The current controller owns a human popup, even when an agent opened its parent.
    const controller = [...opener.viewers].find(
      (viewer) => viewer.id === opener.control.controller,
    );
    const generation = opener.control.generation;
    const agentId = controller === undefined ? opener.control.agentId : null;
    const authorize = async () => {
      if (controller === undefined) return opener.authorize();
      await controller.authorize();
      if (
        opener.closing ||
        opener.control.controller !== controller.id ||
        opener.control.generation !== generation ||
        !controller.canOperate
      )
        throw new BrowserControlInterrupted();
    };
    // A popup past an agent's limit closes; its page sees window.open return a closed window.
    if (opener.closing || (agentId !== null && atTabLimit(agentId))) {
      await popup.close().catch(Function.constVoid);
      return;
    }
    // Read before waiting: a popup can carry its opener's value after the opener closes.
    const openerFilled = filledValuesOf(opener);
    try {
      await authorize();
    } catch {
      await popup.close().catch(Function.constVoid);
      return;
    }
    const url = popup.url();

    await runPromise(
      openTab({
        threadId: opener.threadId,
        ...(/^https?:/i.test(url) ? { url } : {}),
        runtime: "server",
        authorize,
        ...(opener.profileId === undefined ? {} : { profileId: opener.profileId }),
        colorScheme: opener.colorScheme,
        openerTabId: opener.tabId,
        // Agent popups stay with the agent and only float when it asks, like its own opens.
        ...(agentId === null ? {} : { automationOwner: agentId, reveal: false }),
        // A person's popup from a server page is still that page's popup, not a desktop one.
        ...(opener.desktop === null ? { serverPage: true } : {}),
        beforePublish: (snapshot) => {
          const key = tabKey(snapshot.threadId, snapshot.tabId);
          adoptedPages.set(key, {
            page: popup,
            openerTabId: opener.tabId,
            desktopMissed: opener.desktopMissed,
            isolatedContext: opener.isolatedContext,
          });
          filledValues.set(key, openerFilled);
        },
      }),
    ).then(
      async (snapshot) => {
        // The opener stays open behind it, so `window.opener` can still report back.
        if (controller !== undefined) {
          try {
            await authorize();
            const { serverEpoch } = await runPromise(
              manager.list({ threadId: ThreadId.make(snapshot.threadId) }),
            );
            await authorize();
            controller.push({
              _tag: "popup",
              tabId: snapshot.tabId,
              resource: {
                type: "preview",
                environmentId,
                threadId: ThreadId.make(snapshot.threadId),
                tabId: snapshot.tabId,
                serverEpoch,
              },
            });
          } catch {
            await popup.close().catch(Function.constVoid);
          }
        }
      },
      async () => {
        await popup.close().catch(Function.constVoid);
      },
    );
  };

  const ensureTab = (
    snapshot: PreviewSessionSnapshot,
    authorize?: () => Promise<void>,
  ): Promise<ServerTab> => {
    const key = tabKey(snapshot.threadId, snapshot.tabId);
    if (authorize !== undefined && !tabAuthorizations.has(key))
      tabAuthorizations.set(key, authorize);
    const pending = pendingTabs.get(key);
    if (pending?.promise) return pending.promise;
    const existing = tabs.get(key);
    if (existing) return Promise.resolve(existing);
    if (snapshot.automationOwner !== undefined && pending === undefined)
      assertTabCapacity(snapshot.automationOwner);
    const stalled = Promise.withResolvers<never>();
    void stalled.promise.catch(Function.constVoid);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const opening = createTab(snapshot, tabAuthorizations.get(key) ?? (async () => {}), undefined, {
      start: () => {
        const reason = "The page stopped responding while the tab was being set up.";
        timer = setTimeout(
          () =>
            stalled.reject(
              new ServerBrowserPage.ServerBrowserOperationError({
                tag: "PreviewAutomationTimeoutError",
                message: reason,
                detail: { timeoutMs: DESKTOP_SETUP_TIMEOUT_MS, reason },
              }),
            ),
          DESKTOP_SETUP_TIMEOUT_MS,
        );
      },
      stalled: stalled.promise,
      // `openTab` reserves its key and closes the session on failure, so its setup must end too:
      // Playwright never settles a session's pending commands, even once the socket closes.
      // Any other session outlives a failed setup, so that one waits for the page to recover.
      abandon: pending !== undefined,
    })
      .catch((cause: unknown) => {
        runFork(
          Effect.logWarning(
            isHostSetupError(cause) ? cause.message : "server preview tab failed to start",
            { cause },
          ),
        );
        throw cause;
      })
      .finally(() => {
        clearTimeout(timer);
        pendingTabs.delete(key);
        closedPendingTabs.delete(key);
      });
    pendingTabs.set(key, {
      agentId: snapshot.automationOwner ?? null,
      threadId: snapshot.threadId,
      promise: opening,
      settled: false,
      stalled: stalled.promise,
    });
    return opening;
  };

  /** Stops waiting for a stuck desktop page, whose setup goes on for the user. */
  const ensureTabUnlessStalled = (snapshot: PreviewSessionSnapshot) => {
    const opening = ensureTab(snapshot);
    const stalled = pendingTabs.get(tabKey(snapshot.threadId, snapshot.tabId))?.stalled;
    return stalled ? Promise.race([opening, stalled]) : opening;
  };

  const readServerSession = (threadId: string, tabId: string) =>
    manager
      .list({ threadId: ThreadId.make(threadId) })
      .pipe(
        Effect.map(({ sessions }) =>
          sessions.find((session) => session.tabId === tabId && session.runtime === "server"),
        ),
      );

  const findTab = Effect.fn("ServerBrowser.findTab")(function* (
    threadId: string,
    tabId: string,
    /** When an agent's request runs out. A viewer waits as long as it is connected. */
    deadlineMs?: number,
    wanted: (snapshot: PreviewSessionSnapshot) => boolean = () => true,
    ensure: (snapshot: PreviewSessionSnapshot) => Promise<ServerTab> = ensureTab,
  ) {
    const existing = tabs.get(tabKey(threadId, tabId));
    if (existing) return existing;
    const readSession = readServerSession(threadId, tabId);
    let snapshot = yield* readSession;
    if (!snapshot || !wanted(snapshot))
      return yield* new ServerBrowserTabNotFoundError({ threadId, tabId });
    const crashed = crashedPages.get(tabKey(threadId, tabId));
    if (crashed && deadlineMs === undefined) yield* Deferred.await(crashed);
    if (crashed && deadlineMs !== undefined) {
      const leftMs = Math.max(0, deadlineMs - performance.now());
      yield* Deferred.await(crashed).pipe(
        Effect.timeoutOrElse({
          duration: Math.min(DESKTOP_SETUP_TIMEOUT_MS, leftMs),
          orElse: () =>
            Effect.fail(
              new ServerBrowserLaunchError({
                cause: new ServerBrowserPage.ServerBrowserOperationError({
                  tag: "PreviewAutomationTimeoutError",
                  message: "The page crashed and has not come back yet.",
                }),
              }),
            ),
        }),
      );
    }
    if (crashed) {
      // The tab can have been closed meanwhile, and setting it up again would leave a hidden page.
      snapshot = yield* readSession;
      if (!snapshot) return yield* new ServerBrowserTabNotFoundError({ threadId, tabId });
    }
    const session = snapshot;
    return yield* Effect.tryPromise({
      try: () => ensure(session),
      catch: (cause) => (isTabNotFound(cause) ? cause : new ServerBrowserLaunchError({ cause })),
    });
  });

  /** Nothing when the tab is closed. A tab that is only not ready fails with its own error. */
  const findAgentTab = (...input: Parameters<typeof findTab>) =>
    runPromise(
      findTab(...input).pipe(
        Effect.catchTags({
          ServerBrowserTabNotFoundError: () => Effect.void,
          ServerBrowserLaunchError: (error) =>
            Effect.fail(
              ServerBrowserPage.isServerBrowserOperationError(error.cause) ? error.cause : error,
            ),
        }),
      ),
    );

  const openingReservations = () =>
    [...pendingTabs.entries()].filter(([key]) => !tabs.has(key)).map(([, pending]) => pending);
  const serverAtTabLimit = () => tabs.size + openingReservations().length >= SERVER_TAB_LIMIT;
  const agentAtTabLimit = (agentSessionId: string) =>
    [...tabs.values()].filter((tab) => tab.control.agentId === agentSessionId).length +
      openingReservations().filter((pending) => pending.agentId === agentSessionId).length >=
    AGENT_TAB_LIMIT;
  const atTabLimit = (agentSessionId: string) =>
    serverAtTabLimit() || agentAtTabLimit(agentSessionId);

  const assertTabCapacity = (agentSessionId: string) => {
    if (atTabLimit(agentSessionId))
      throw new BrowserControlInterrupted({
        message: `Too many server browser tabs are open (${AGENT_TAB_LIMIT} per agent session, ${SERVER_TAB_LIMIT} per server). Close one with t3_preview_close or reuse one from preview_status tabs.`,
        reason: "tabLimit",
      });
  };

  const idleAgentTabs = () => {
    const cutoff = Date.now() - AGENT_TAB_IDLE_MS;
    return [...tabs.values()].filter((tab) => isReclaimableAgentTab(tab) && tab.usedAt < cutoff);
  };

  // Tier 1: idle >= AGENT_TAB_IDLE_MS (oldest usedAt). Tier 2: settled delegate tabs (oldest usedAt).
  const evictableAgentTab = () => {
    const idle = idleAgentTabs().sort((left, right) => left.usedAt - right.usedAt)[0];
    if (idle) return idle;
    return [...tabs.values()]
      .filter((tab) => isReclaimableAgentTab(tab) && tab.delegateSettledAt !== null)
      .sort(
        (left, right) =>
          left.usedAt - right.usedAt ||
          (left.delegateSettledAt ?? 0) - (right.delegateSettledAt ?? 0),
      )[0];
  };

  // The desktop app renders every server tab, so idle desktop agent tabs would otherwise
  // hold the server's budget forever. Hidden ones give up their slots, longest idle first,
  // only when an agent needs one and has room for it.
  const freeIdleAgentSlot = async (agentSessionId: string) => {
    if (!serverAtTabLimit() || agentAtTabLimit(agentSessionId)) return;
    const victim = evictableAgentTab();
    if (victim) {
      reclaimingTabs.add(victim);
      try {
        await runPromise(manager.close({ threadId: victim.threadId, tabId: victim.tabId }));
        dropTab(victim, false);
      } finally {
        reclaimingTabs.delete(victim);
      }
    }
  };

  // A Playwright launch must settle before its capacity can be released.
  const openTab = Effect.fn("ServerBrowser.openTab")(function* (
    input: Parameters<typeof manager.open>[0],
    options: { readonly reclaimIdleSlot?: boolean } = {},
  ) {
    let key: string = NodeCrypto.randomUUID();
    const reservation = { agentId: input.automationOwner ?? null };
    return yield* Effect.acquireUseRelease(
      Effect.tryPromise({
        try: async () => {
          if (input.automationOwner !== undefined) {
            while (
              options.reclaimIdleSlot &&
              serverAtTabLimit() &&
              !agentAtTabLimit(input.automationOwner) &&
              evictableAgentTab() !== undefined
            ) {
              await freeIdleAgentSlot(input.automationOwner);
            }
            assertTabCapacity(input.automationOwner);
          }
          pendingTabs.set(key, reservation);
        },
        catch: ServerBrowserPage.toOperationError,
      }),
      () =>
        manager
          .open({
            ...input,
            beforePublish: (snapshot) => {
              pendingTabs.delete(key);
              key = tabKey(snapshot.threadId, snapshot.tabId);
              pendingTabs.set(key, reservation);
              input.beforePublish?.(snapshot);
            },
          })
          .pipe(
            Effect.flatMap((snapshot) =>
              Effect.tryPromise({
                try: () => ensureTab(snapshot, input.authorize),
                catch: ServerBrowserPage.toOperationError,
              }).pipe(
                Effect.onError(() =>
                  manager
                    .close({ threadId: ThreadId.make(snapshot.threadId), tabId: snapshot.tabId })
                    .pipe(Effect.ignore),
                ),
              ),
            ),
          ),
      () =>
        Effect.sync(() => {
          pendingTabs.delete(key);
        }),
    );
  }, Effect.uninterruptible);

  // Desktop browsing bypasses streamed viewers and server input tracking,
  // so these idle signals only apply to headless tabs.
  const closeIdleAgentTabs = () => {
    for (const tab of idleAgentTabs()) if (tab.desktop === null) dropTab(tab, true);
  };

  const needsPainting = (tab: ServerTab) =>
    tab.working > 0 || tab.recording !== null || [...tab.viewers].some((viewer) => !viewer.paused);

  const syncPainting = (tab: ServerTab) => {
    tab.neededAt = Date.now();
    if (tab.painting || !needsPainting(tab)) return;
    tab.painting = true;
    tab.setPainting?.(true);
    tab.caughtUp = ServerBrowserPage.catchUp(tab.page, tab.cdp);
  };

  // A headless page paints on the CPU whether or not anyone sees it, so an unwatched one stops.
  // Every sweep says so again, so a stop that got lost does not last.
  const stopUnwatchedTabs = () => {
    const cutoff = Date.now() - UNWATCHED_PAINT_MS;
    for (const tab of tabs.values()) {
      if (!tab.setPainting || needsPainting(tab) || tab.neededAt > cutoff) continue;
      tab.painting = false;
      tab.setPainting(false);
    }
  };

  const whilePainting = async <A>(
    tab: ServerTab,
    run: () => Promise<A>,
    agent: boolean,
    leavesPage: boolean,
  ): Promise<A> => {
    tab.working += 1;
    if (agent) {
      tab.usedAt = Date.now();
      tab.delegateSettledAt = null;
    }
    syncPainting(tab);
    try {
      // `run` then checks that the request has time left and the tab still the same owner.
      if (agent && !leavesPage && !tab.dialog) await tab.caughtUp;
      return await run();
    } finally {
      tab.working -= 1;
      syncPainting(tab);
    }
  };

  const latestThreadTab = (threadId: string, agentSessionId?: string) => {
    const threadTabs = [...tabs.values()].filter((tab) => tab.threadId === threadId);
    return (
      threadTabs
        .filter((tab) => tab.control.agentId === agentSessionId)
        .sort((left, right) => right.createdAt - left.createdAt)[0] ??
      threadTabs.sort(
        (left, right) =>
          Number(isVisible(right)) - Number(isVisible(left)) || right.usedAt - left.usedAt,
      )[0]
    );
  };

  const tabOwner = (tab: ServerTab) =>
    tab.control.controller !== null
      ? ("human" as const)
      : tab.control.agentId !== null
        ? ("agent" as const)
        : ("unclaimed" as const);

  const resolveReportedProfiles = (input: PreviewReportProfilesInput) => {
    const profiles = resolveBrowserProfiles(input.profiles);
    return {
      profiles,
      defaultProfileId:
        findBrowserProfile(profiles, input.defaultProfileId)?.id ?? DEFAULT_BROWSER_PROFILE_ID,
    };
  };

  // Clients report profiles only when they connect, so the catalog at the last report is
  // kept on disk for agents and scheduled tasks that open a profile after a restart.
  const savedProfilesPath = NodePath.join(
    config.stateDir,
    "server-browser",
    "reported-profiles.json",
  );
  const fileServices = yield* Effect.context<FileSystem.FileSystem | Path.Path>();
  const saveProfilesLock = yield* Semaphore.make(1);
  let savedProfiles = yield* (yield* FileSystem.FileSystem).readFileString(savedProfilesPath).pipe(
    Effect.tapError((cause) =>
      cause.reason._tag === "NotFound"
        ? Effect.void
        : Effect.logWarning("failed to read saved browser profiles", {
            path: savedProfilesPath,
            cause,
          }),
    ),
    Effect.orElseSucceed(() => ""),
  );
  const reportsByClient = new Map<number, PreviewReportProfilesInput>();
  let nextClient = 0;
  const mirroredProfiles = new Map<string, BrowserProfile>(
    catalogRead._tag === "Success"
      ? catalogRead.success.map((profile) => [profile.id, profile])
      : [],
  );
  const availableProfiles = () =>
    resolveBrowserProfiles([
      ...mirroredProfiles.values(),
      ...(reportedProfiles?.profiles ?? BUILT_IN_BROWSER_PROFILES),
    ]);
  let reportedProfiles: {
    readonly profiles: ReadonlyArray<BrowserProfile>;
    readonly defaultProfileId: string;
  } | null = yield* decodeSavedProfiles(savedProfiles).pipe(
    Effect.map(resolveReportedProfiles),
    Effect.tapError((cause) =>
      savedProfiles === ""
        ? Effect.void
        : Effect.logWarning("ignoring invalid saved browser profiles", {
            path: savedProfilesPath,
            cause,
          }),
    ),
    Effect.orElseSucceed(() => null),
  );
  // Only reports change what is saved, so the order clients disconnect in at shutdown,
  // even while a save waits for the lock, cannot shrink the saved catalog.
  let catalogToSave = reportedProfiles;

  // Agent recordings encode here, so they need the client's Browser recording frame rate. The
  // last report outlives the client, which lets agents record while no client is connected.
  let recordingFrameRate = DEFAULT_BROWSER_RECORDING_FRAME_RATE;
  // New agent tabs open at the client's Default browser viewport, kept the same way.
  let defaultViewport: PreviewViewportSetting = FILL_PREVIEW_VIEWPORT;

  // Each client reports only the profiles in its own settings, so the catalog is
  // their union while they stay connected. The last catalog stays usable after
  // every client disconnects, as a single report did before.
  const rebuildReportedProfiles = () => {
    const byId = new Map<string, BrowserProfile>();
    let latest: PreviewReportProfilesInput | undefined;
    for (const report of reportsByClient.values()) {
      for (const profile of report.profiles) byId.set(profile.id, profile);
      latest = report;
    }
    if (latest === undefined) return;
    reportedProfiles = resolveReportedProfiles({
      profiles: [...byId.values()],
      defaultProfileId: latest.defaultProfileId,
    });
  };

  const saveReportedProfiles = Effect.fn("ServerBrowser.saveReportedProfiles")(function* () {
    if (catalogToSave === null) return;
    const contents = encodeSavedProfiles({
      profiles: catalogToSave.profiles.filter((profile) => !isBuiltInBrowserProfileId(profile.id)),
      defaultProfileId: catalogToSave.defaultProfileId,
    });
    if (contents === savedProfiles) return;
    yield* writeFileStringAtomically({ filePath: savedProfilesPath, contents }).pipe(
      Effect.provideContext(fileServices),
      Effect.tap(() =>
        Effect.sync(() => {
          savedProfiles = contents;
        }),
      ),
      Effect.catch((cause) =>
        Effect.logWarning("failed to save reported browser profiles", { cause }),
      ),
    );
  }, saveProfilesLock.withPermits(1));

  const profileReporter: ServerBrowser["Service"]["profileReporter"] = Effect.acquireRelease(
    Effect.sync(() => nextClient++),
    (client) =>
      Effect.sync(() => {
        reportsByClient.delete(client);
        rebuildReportedProfiles();
      }),
  ).pipe(
    Effect.map(
      (client): ProfileReporter =>
        (input) =>
          Effect.sync(() => {
            if (input.recordingFrameRate !== undefined)
              recordingFrameRate = input.recordingFrameRate;
            if (input.defaultViewport !== undefined) defaultViewport = input.defaultViewport;
            reportsByClient.delete(client);
            reportsByClient.set(client, input);
            rebuildReportedProfiles();
            catalogToSave = reportedProfiles;
          }).pipe(
            Effect.andThen(saveReportedProfiles),
            // A disconnect, even while an earlier save holds the lock, must not drop this
            // report's save or leave the saved-content cache stale.
            Effect.uninterruptible,
          ),
    ),
  );

  const profileStatus = () => {
    const profiles = availableProfiles();
    return {
      profiles: profiles.map((profile) => ({
        id: profile.id,
        name: profile.name,
        ...(profile.kind === "incognito" ? { incognito: true } : {}),
      })),
      ...(reportedProfiles
        ? { defaultProfileId: reportedProfiles.defaultProfileId }
        : mirroredProfiles.has(DEFAULT_BROWSER_PROFILE_ID)
          ? { defaultProfileId: DEFAULT_BROWSER_PROFILE_ID }
          : {}),
    };
  };

  const resolveOpenProfile = (requested: string | undefined): string | undefined => {
    if (requested === undefined)
      return (
        reportedProfiles?.defaultProfileId ??
        (mirroredProfiles.has(DEFAULT_BROWSER_PROFILE_ID) ? DEFAULT_BROWSER_PROFILE_ID : undefined)
      );
    const profiles = availableProfiles();
    const wanted = requested.toLowerCase();
    const match =
      findBrowserProfile(profiles, requested) ??
      profiles.find((profile) => profile.name.toLowerCase() === wanted);
    if (match) return match.id;
    throw new ServerBrowserPage.ServerBrowserOperationError({
      tag: "PreviewAutomationUnknownProfileError",
      message: `No browser profile is named "${requested}". Use one of: ${profiles
        .map((profile) => `${profile.name} (id ${profile.id})`)
        .join(", ")}.`,
    });
  };

  const loadErrorOf = (tab: ServerTab): PreviewAutomationLoadError | undefined => {
    if (tab.crash) return tab.crash;
    if (!tab.page.url().startsWith("chrome-error://")) return undefined;
    // A desktop failure from before CDP attached is superseded by any navigation we observe.
    if (tab.loadError || !tab.desktop || tab.navigationGeneration > 0) return tab.loadError;
    const reported = desktopChannel.loadFailure({ threadId: tab.threadId, tabId: tab.tabId });
    return reported && { ...reported, url: ServerBrowserPage.withoutDataPayload(reported.url) };
  };

  const assertNavigationSucceeded = (tab: ServerTab) => {
    const failure = loadErrorOf(tab);
    if (failure) {
      const diagnosticUrl = URL.parse(failure.url);
      if (diagnosticUrl) {
        diagnosticUrl.username = "";
        diagnosticUrl.password = "";
        diagnosticUrl.search = "";
        diagnosticUrl.hash = "";
      }
      const url = diagnosticUrl
        ? ServerBrowserPage.withoutDataPayload(diagnosticUrl.href)
        : "the requested page";
      throw new ServerBrowserPage.ServerBrowserOperationError({
        tag: "PreviewAutomationExecutionError",
        message: `Navigation to ${url} failed: ${failure.description}`,
        detail: { ...failure, url },
      });
    }
  };

  const withinStatusDeadline = <A>(read: Promise<A>, late: () => A): Promise<A> => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const deadline = new Promise<A>((resolve) => {
      timer = setTimeout(() => resolve(late()), STATUS_READ_MS);
    });
    return Promise.race([read, deadline]).finally(() => clearTimeout(timer));
  };

  /**
   * Chromium answers a resize only once an open dialog or busy script is done. It still applies
   * then, so later work need not wait for it.
   */
  const dropViewerSize = async (tab: ServerTab) => {
    if (tab.closing) return;
    await withinStatusDeadline(
      applySetting(tab, tab.setting).catch(Function.constVoid),
      Function.constVoid,
    );
  };

  const statusUrlOf = (tab: ServerTab, loadError = loadErrorOf(tab)): string | null => {
    const url = ServerBrowserPage.withoutDataPayload(tab.page.url());
    return loadError?.url ?? (url === "about:blank" ? null : url);
  };

  let cachedServerEpoch: string | undefined;
  const serverEpochOf = async (threadId: ThreadId) => {
    if (cachedServerEpoch !== undefined) return cachedServerEpoch;
    const { serverEpoch } = await runPromise(manager.list({ threadId }));
    cachedServerEpoch = serverEpoch;
    return serverEpoch;
  };

  const statusWithTitle = async (
    tab: ServerTab | undefined,
    agentSessionId?: string,
    explicitReveal = false,
  ): Promise<PreviewAutomationStatus> => {
    if (!tab) {
      return {
        available: true,
        visible: false,
        tabId: null,
        url: null,
        title: null,
        loading: false,
        ...profileStatus(),
      };
    }
    const { threadId } = tab;
    const serverEpoch = await serverEpochOf(threadId);
    const resource = (candidate: ServerTab): PreviewViewerResource => ({
      type: "preview",
      environmentId,
      threadId: candidate.threadId,
      tabId: candidate.tabId,
      serverEpoch,
    });
    const loadError = loadErrorOf(tab);
    const statusUrl = statusUrlOf(tab, loadError);
    const [viewport, title] = await Promise.all([
      // A late measurement still lands in desktopViewport for the next status.
      tab.desktop
        ? withinStatusDeadline(desktopStatusViewport(tab), () => tab.desktopViewport)
        : currentPageSize(tab),
      statusUrl === null || tab.dialog
        ? null
        : withinStatusDeadline(
            tab.page.title().catch(() => ""),
            () => "",
          ).then((title) => title || null),
    ]);
    if (threadId !== tab.threadId) throw takeoverError(tab.tabId);
    tab.control.assertOpen();
    // Viewers and desktop reports can change during the title and viewport reads.
    const visible = isVisible(tab, explicitReveal);
    const status = {
      resource: resource(tab),
      available: true,
      visible,
      ...(visible ? {} : { notVisibleReason: NOT_VISIBLE_REASON }),
      ...(tab.desktopMissed ? { profileWarning: DESKTOP_MISSED_WARNING } : {}),
      tabId: tab.tabId,
      url: statusUrl,
      title,
      loading: tab.loading,
      ...(loadError ? { loadError } : {}),
      control: {
        owner: tabOwner(tab),
        ownedByCaller: tab.control.agentId === agentSessionId,
        generation: tab.control.generation,
      },
      dialog: dialogStatus(tab),
      fileChooser: tab.fileChooser
        ? { multiple: tab.fileChooser.chooser.isMultiple(), accept: tab.fileChooser.accept }
        : null,
      viewportSetting: tab.setting,
      ...(viewport ? { viewport } : {}),
      tabs: [...tabs.values()]
        .filter((candidate) => candidate.threadId === tab.threadId && candidate.control.isOpen)
        .map((candidate) => ({
          tabId: candidate.tabId,
          resource: resource(candidate),
          url: statusUrlOf(candidate),
          ...(candidate.openerTabId === undefined ? {} : { openerTabId: candidate.openerTabId }),
          owner: tabOwner(candidate),
          ownedByCaller: candidate.control.agentId === agentSessionId,
          visible: candidate === tab ? visible : isVisible(candidate),
          ...(candidate.profileId === undefined ? {} : { profileId: candidate.profileId }),
        })),
      ...profileStatus(),
      ...(() => {
        const hold = siteHoldOf(tab);
        return hold ? { siteHold: publicSiteHold(hold) } : {};
      })(),
      downloads: tab.downloads.map(
        ({ id, fileName, path, sizeBytes, url, completedAt, digest }) => ({
          resource: {
            _tag: "native-browser-download" as const,
            resource: resource(tab),
            downloadId: id,
            name: fileName,
            mimeType: "application/octet-stream" as const,
            sizeBytes,
            digest,
          },
          fileName,
          path,
          sizeBytes,
          url,
          completedAt,
        }),
      ),
    };
    return status;
  };

  const resolveNavigationUrl = (input: PreviewAutomationNavigateInput) => {
    if (input.url !== undefined) return normalizePreviewUrl(input.url);
    const target = input.target!;
    if (target.kind === "url") return normalizePreviewUrl(target.url);

    const path = target.path ?? "";
    return `${target.protocol ?? "http"}://localhost:${target.port}${path.startsWith("/") || path === "" ? path : `/${path}`}`;
  };

  /** A pending dialog also leaves the probe unanswered, but its script is waiting, not stuck. */
  const leaveBusyPage = (tab: ServerTab, cdp: CDPSession, budgetMs?: number) =>
    tab.dialog ? Promise.resolve() : ServerBrowserPage.stopUnresponsiveScript(cdp, budgetMs);

  const navigate = async (
    tab: ServerTab,
    url: string,
    readiness: "load" | "domContentLoaded" | "none",
    timeout: number,
    beforeRequest: () => Promise<void>,
    deadlineMs = Infinity,
    startedAt = performance.now(),
  ) => {
    tab.pendingInitialRequestUrl = null;
    const remaining = () => Math.max(1, timeout - (performance.now() - startedAt));
    await leaveBusyPage(tab, tab.cdp, remaining() / 2);
    // The last checks before the request leaves, after any check still being classified;
    // one that began during them is waited for and everything is checked again.
    for (;;) {
      await classifiedBy(tab, Math.min(startedAt + timeout, deadlineMs), url);
      await beforeRequest();
      if (!siteHolds.classifyingOn(tab.tabId)) break;
    }
    const held = siteHoldOf(tab, url);
    if (held) throw siteHoldError(held);
    // The navigation's own timeout never outlasts the request's, and a spent budget sends nothing.
    const budget = Math.min(
      timeout - (performance.now() - startedAt),
      deadlineMs - performance.now(),
    );
    if (budget <= 0) throw new DOMException("This browser request expired.", "TimeoutError");
    const pendingDialog = tab.dialog;
    if (pendingDialog)
      throw new BrowserControlInterrupted({
        message: "A browser dialog is pending. Read preview_status and use preview_dialog first.",
        reason: "dialogPending",
      });
    const navigation = settleOnAuth(tab, () =>
      tab.page.goto(url, { timeout: budget, waitUntil: "commit" }),
    );
    if (readiness === "none") {
      tab.control.track(navigation);
      return;
    }
    // Once the target commits, a stalled subresource only delays readiness; report the loading tab.
    const ready = () =>
      tab.page
        .waitForLoadState(readiness === "domContentLoaded" ? "domcontentloaded" : "load", {
          timeout: remaining(),
        })
        .catch((cause: unknown) => {
          if (!(cause instanceof Error && cause.name === "TimeoutError")) throw cause;
        });
    const loaded = navigation
      .then(() => {
        if (tab.dialog?.type !== "auth") return settleOnAuth(tab, ready);
      })
      .catch((cause: unknown) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        if (message.includes("Download is starting")) {
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: "PreviewAutomationExecutionError",
            message: `${url} is a file this browser cannot show, so it was downloaded instead. preview_status lists it under downloads.`,
          });
        }
        if (/ERR_[A-Z_]+/.test(message)) {
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: "PreviewAutomationExecutionError",
            message: `Navigation to ${url} failed: ${ServerBrowserPage.parseNetError(message).description}`,
          });
        }
        throw ServerBrowserPage.toOperationError(cause, timeout);
      });
    await ServerBrowserPage.orDialog(tab.page, loaded, Function.constVoid);
    assertNavigationSucceeded(tab);
    if (siteHolds.classifyingOn(tab.tabId)) {
      const beforeSettleGen = tab.navigationGeneration;
      await classifiedBy(tab, Math.min(startedAt + timeout, deadlineMs), tab.page.url(), false);
      if (tab.navigationGeneration !== beforeSettleGen && tab.dialog?.type !== "auth") {
        await settleOnAuth(tab, ready).catch(Function.constVoid);
      }
    }
  };

  const withCaptureLock = <A>(tab: ServerTab, operation: () => Promise<A>): Promise<A> => {
    const run = tab.captureLock.then(() => {
      if (tab.closing) throw new Error("The preview tab closed.");
      return operation();
    });
    tab.captureLock = run.then(Function.constVoid, Function.constVoid);
    return run;
  };

  // Pointer positions are page CSS pixels, so zoom shrinks the width they scale against.
  const recordingCssWidth = (tab: ServerTab, fallback: number = UNATTACHED_FILL_VIEWPORT.width) => {
    if (tab.desktop) {
      return tab.desktopViewportMeasuredChanges === tab.desktopViewportChanges
        ? tab.desktopViewport?.width
        : undefined;
    }
    const size = previewViewportSize(tab.page);
    return size === null || size === undefined
      ? fallback
      : viewportAtZoom(size, previewViewportZoom(tab.page)).width;
  };

  const captureRecordingFrame = async (
    tab: ServerTab,
    capture: () => Promise<string | undefined>,
  ) => {
    if (tab.desktop) await layoutSize(tab);
    const width = recordingCssWidth(tab);
    if (width === undefined) return;
    const changes = tab.desktopViewportChanges;
    const data = await capture();
    if (data !== undefined && changes === tab.desktopViewportChanges) return [data, width] as const;
  };

  const startRecording = (
    tab: ServerTab,
    authorize: () => Promise<void>,
    resourceAuthorization: () => Promise<void>,
    signal: AbortSignal,
  ): Promise<Recording> =>
    withCaptureLock(tab, async () => {
      signal.throwIfAborted();
      await authorize();
      if (tab.recording?.crashed) {
        await retireRecording(tab, tab.recording);
        throw recorderCrashed("during the recording");
      }
      if (tab.recording) return tab.recording;
      const encoder = await contexts.scratchPage();
      let session: CDPSession | null = null;
      let encoderCrashed = false;
      let recording: Recording | null = null;
      encoder.once("crash", () => {
        encoderCrashed = true;
        if (!recording) return;
        recording.crashed = true;
        void recording.session.send("Page.stopScreencast").catch(Function.constVoid);
      });
      try {
        await authorize();
        await encoder.evaluate(ServerBrowserPage.recordingEncoderScript(recordingFrameRate));
        // Seed idle pages before returning so an immediate stop has a frame to encode.
        await authorize();
        const firstFrame = await captureRecordingFrame(tab, () =>
          ServerBrowserPage.captureViewport(tab.cdp, {
            format: "jpeg",
            quality: RECORDING_SCREENCAST.quality,
          }),
        );
        if (firstFrame) {
          await encoder.evaluate(
            ([data, width]) =>
              (globalThis as unknown as EncoderWindow).__t3Recorder.frame(data, width),
            firstFrame,
          );
        }
        await authorize();
        const opened = await tab.page.context().newCDPSession(tab.page);
        session = opened;
        const framesInFlight = new Set<Promise<void>>();
        // Chrome withholds frames while acks are outstanding, so ack on arrival and let a
        // slow encoder skip to the newest frame instead of throttling the capture.
        let pendingFrame: { data: string; width: number | undefined; changes: number } | null =
          null;
        const deliverPending = async () => {
          while (pendingFrame) {
            const next = pendingFrame;
            pendingFrame = null;
            let width = next.width;
            if (next.changes !== tab.desktopViewportChanges) continue;
            if (width === undefined && !tab.dialog) {
              await (tab.desktopViewportNext ?? tab.desktopViewportRead);
              if (next.changes !== tab.desktopViewportChanges) continue;
              if (tab.desktopViewportStale && !tab.dialog) await measureDesktopViewport(tab);
              if (next.changes !== tab.desktopViewportChanges) continue;
              width = recordingCssWidth(tab);
            }
            if (width === undefined) continue;
            const frameWidth = width;
            const accepted = await resourceAuthorization()
              .then(() =>
                encoder.evaluate(
                  ([data, width]) =>
                    (globalThis as unknown as EncoderWindow).__t3Recorder.frame(data, width),
                  [next.data, frameWidth] as const,
                ),
              )
              // Stop a retired producer; cleanup never consumes more private media.
              .catch(() => false);
            if (!accepted) {
              pendingFrame = null;
              await opened.send("Page.stopScreencast").catch(Function.constVoid);
            }
          }
        };
        opened.on("Page.screencastFrame", (frame) => {
          void opened
            .send("Page.screencastFrameAck", { sessionId: frame.sessionId })
            .catch(Function.constVoid);
          if (recording?.stopping) return;
          const delivering = framesInFlight.size > 0;
          pendingFrame = {
            data: frame.data,
            width: recordingCssWidth(tab, frame.metadata.deviceWidth),
            changes: tab.desktopViewportChanges,
          };
          if (delivering) return;
          const delivered: Promise<void> = deliverPending().finally(() =>
            framesInFlight.delete(delivered),
          );
          framesInFlight.add(delivered);
        });
        await authorize();
        await opened.send("Page.startScreencast", RECORDING_SCREENCAST);
        if (tab.closing) throw new Error("The tab closed while the recording started.");
        if (encoderCrashed) throw recorderCrashed("while the recording started");
        signal.throwIfAborted();
        recording = {
          encoder,
          session: opened,
          startedAt: new Date().toISOString(),
          framesInFlight,
          screencastParams: Promise.resolve(),
          stopping: false,
          crashed: false,
          authorize: resourceAuthorization,
        };
        tab.recording = recording;
        return recording;
      } catch (cause) {
        await encoder.close().catch(Function.constVoid);
        await session?.detach().catch(Function.constVoid);
        throw encoderCrashed ? recorderCrashed("while the recording started") : cause;
      }
    });

  // Like viewers, recordings queue a restart behind any unanswered stop even
  // after the snapshot stops waiting for that session.
  const setRecordingScreencast = (tab: ServerTab, recording: Recording, paused: boolean) => {
    recording.screencastParams = recording.screencastParams.then(async () => {
      if (
        tab.recording !== recording ||
        recording.crashed ||
        (!paused && (tab.capturing > 0 || recording.stopping))
      )
        return;
      await recording.session
        .send(
          paused ? "Page.stopScreencast" : "Page.startScreencast",
          paused ? undefined : RECORDING_SCREENCAST,
        )
        .catch(Function.constVoid);
    });
    return recording.screencastParams;
  };

  // A stalled viewer or recording keeps its own late answer; the capture goes on without it.
  const settleScreencasts = async (pending: ReadonlyArray<Promise<unknown> | undefined>) => {
    if (pending.every((entry) => entry === undefined)) return true;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const settled = await Promise.race([
      Promise.all(pending).then(() => true),
      new Promise<false>((resolve) => {
        timer = setTimeout(() => resolve(false), SCREENCAST_SETTLE_TIMEOUT_MS);
      }),
    ]);
    clearTimeout(timer);
    return settled;
  };

  // Scaled captures repaint every screencast; pause them to avoid leaking that frame.
  const withScreencastsPaused = <A>(
    tab: ServerTab,
    capture: () => Promise<A>,
    authorize: () => Promise<void>,
  ): Promise<A> =>
    withCaptureLock(tab, async () => {
      await authorize();
      tab.capturing += 1;
      const recording = tab.recording;
      try {
        await settleScreencasts([
          ...[...tab.viewers].map((viewer) => viewer.pause()),
          recording ? setRecordingScreencast(tab, recording, true) : undefined,
        ]);
        return await capture();
      } finally {
        tab.capturing -= 1;

        await settleScreencasts([
          ...[...tab.viewers].map((viewer) => viewer.resume()),
          recording && tab.recording === recording
            ? setRecordingScreencast(tab, recording, false)
            : undefined,
        ]);
      }
    });

  const stopRecording = (tab: ServerTab, authorize: () => Promise<void>) =>
    withCaptureLock(tab, async () => {
      await authorize();
      const recording = tab.recording;
      if (!recording) {
        throw new ServerBrowserPage.ServerBrowserOperationError({
          tag: "PreviewAutomationRecordingNotActiveError",
          message: "No recording is active for this tab.",
        });
      }
      const crashedBeforeStop = recording.crashed;
      try {
        await recording.authorize();
        if (crashedBeforeStop) throw recorderCrashed("during the recording");
        recording.stopping = true;
        const screencastStopped = await settleScreencasts([
          setRecordingScreencast(tab, recording, true),
        ]);
        if (!screencastStopped) {
          runFork(
            Effect.logWarning("preview recording screencast stop timed out", { tabId: tab.tabId }),
          );
        }
        await (screencastStopped
          ? Promise.all(recording.framesInFlight)
          : settleScreencasts([...recording.framesInFlight]));
        // A screencast can miss the last paint when the page goes idle.
        if (screencastStopped && !tab.closing && !tab.dialog) {
          const finalFrame = await captureRecordingFrame(tab, () =>
            ServerBrowserPage.captureFinalRecordingFrame(tab.cdp, RECORDING_SCREENCAST.quality),
          );
          if (finalFrame) {
            await recording.encoder
              .evaluate(
                ([data, width]) =>
                  (globalThis as unknown as EncoderWindow).__t3Recorder.frame(data, width),
                finalFrame,
              )
              .catch(Function.constVoid);
          }
        }
        await authorize();
        await recording.authorize();
        const { mimeType, count, bytes } = (await stopRecordingEncoder(
          recording,
          screencastStopped,
        )) ?? { mimeType: null, count: 0, bytes: 0 };
        // Checked before the transfer so an oversized video never lands in this process.
        if (bytes > PROVIDER_SEND_TURN_MAX_FILE_BYTES) {
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: "PreviewAutomationRecordingTooLargeError",
            message: "The recording is larger than the attachment limit.",
          });
        }
        if (!mimeType || bytes === 0) {
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: "PreviewAutomationExecutionError",
            message: screencastStopped
              ? "The recording captured no frames."
              : "The recording's screencast stop timed out; the recording was discarded.",
          });
        }
        const extension = mimeType.startsWith("video/mp4") ? "mp4" : "webm";
        const pendingId = `${PENDING_ATTACHMENT_THREAD_SEGMENT}-${NodeCrypto.randomUUID()}-${extension}`;
        const path = NodePath.join(config.attachmentsDir, `${pendingId}.${extension}`);
        await authorize();
        await recording.authorize();
        await NodeFSP.mkdir(config.attachmentsDir, { recursive: true });
        await authorize();
        await recording.authorize();
        if (bytes >= RECORDING_BINARY_EXPORT_MIN_BYTES) {
          const stagedPath = `${path}.partial`;
          try {
            const [download] = await Promise.all([
              recording.encoder.waitForEvent("download", {
                timeout: RECORDING_DOWNLOAD_TIMEOUT_MS,
              }),
              recording.encoder.evaluate(() =>
                (globalThis as unknown as EncoderWindow).__t3Recorder.download(),
              ),
            ]);
            await download.saveAs(stagedPath);
            if ((await NodeFSP.stat(stagedPath)).size !== bytes) {
              throw new Error("The recording download is incomplete.");
            }
            await NodeFSP.rename(stagedPath, path);
          } finally {
            await NodeFSP.rm(stagedPath, { force: true }).catch(Function.constVoid);
          }
        } else {
          const chunks: Array<Buffer> = [];
          for (let index = 0; index < count; index += 1) {
            await authorize();
            await recording.authorize();
            const chunk = await recording.encoder.evaluate(
              (chunkIndex) =>
                (globalThis as unknown as EncoderWindow).__t3Recorder.chunk(chunkIndex),
              index,
            );
            chunks.push(Buffer.from(chunk, "base64"));
          }
          const data = Buffer.concat(chunks);
          if (data.byteLength !== bytes) throw new Error("The recording transfer is incomplete.");
          await NodeFSP.writeFile(path, data);
        }
        return {
          id: pendingId,
          tabId: tab.tabId,
          path,
          mimeType: mimeType.split(";")[0]!,
          sizeBytes: bytes,
          createdAt: new Date().toISOString(),
          uploadedAttachmentId: pendingId,
        };
      } catch (cause) {
        throw !crashedBeforeStop && recording.crashed
          ? recorderCrashed("while the recording was finishing")
          : cause;
      } finally {
        await retireRecording(tab, recording);
      }
    });

  const stopRecordingEncoder = async (recording: Recording, screencastStopped: boolean) => {
    const stopping = recording.encoder.evaluate(() =>
      (globalThis as unknown as EncoderWindow).__t3Recorder.stop(),
    );
    if (screencastStopped) return stopping;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let timedOut = false;
    const result = await Promise.race([
      stopping.catch((cause) => (!timedOut && recording.crashed ? Promise.reject(cause) : null)),
      new Promise<null>((resolve) => {
        timer = setTimeout(() => {
          timedOut = true;
          resolve(null);
        }, RECORDING_DOWNLOAD_TIMEOUT_MS);
      }),
    ]);
    clearTimeout(timer);
    return result;
  };

  // Retire before cleanup so a late queued restart cannot revive this
  // recording. Cleanup acknowledgements must not keep the capture lock.
  const retireRecording = async (tab: ServerTab, recording: Recording) => {
    tab.recording = null;
    await settleScreencasts([
      recording.session.detach().catch(Function.constVoid),
      recording.encoder.close().catch(Function.constVoid),
    ]);
  };

  let pointerSequence = 0;
  const pointerFor = (
    tab: ServerTab,
    authorize: () => Promise<void> = async () => {},
  ): ServerBrowserPage.PointerReporter | null => {
    const hasObserver =
      tab.recording?.encoder !== undefined ||
      tab.desktop !== null ||
      [...tab.viewers].some((viewer) => !viewer.paused);
    if (!hasObserver) return null;
    return async ({ x, y }, phase) => {
      const encoder = tab.recording?.encoder;
      const hasViewer = hasActiveViewer(tab);
      if (!hasViewer && !encoder && !tab.desktop) return;
      // A desktop tab off screen still gets the cursor's position, but nobody sees it glide there.
      const watched =
        hasViewer || encoder || desktopChannel.isShown(tab) || desktopChannel.isRecording(tab);
      const show = (next: "move" | "click") => {
        const sequence = ++pointerSequence;
        for (const viewer of tab.viewers) {
          if (!viewer.paused) viewer.push({ _tag: "pointer", phase: next, x, y, sequence });
        }
        if (tab.desktop)
          runFork(
            desktopChannel.pointer(
              { threadId: tab.threadId, tabId: tab.tabId },
              { phase: next, x, y },
            ),
          );
        return encoder
          ?.evaluate(
            ([px, py, click]) =>
              (globalThis as unknown as EncoderWindow).__t3Recorder?.cursor(px, py, click),
            [x, y, next === "click"] as const,
          )
          .catch(Function.constVoid);
      };
      await authorize();
      // A recording dispatches only once its cursor glide lands, so the video and the page agree.
      // The glide starts when the encoder page runs the call, so the wait starts after it has.
      // A closing or stalled encoder never answers, so that wait is capped at one glide.
      const glideMs = encoder ? ServerBrowserPage.RECORDING_CURSOR_GLIDE_MS : AGENT_CURSOR_MOVE_MS;
      const moved = show("move");
      if (watched) {
        await Promise.race([moved, sleepUntil(Date.now() + glideMs)]);
        await sleepUntil(Date.now() + glideMs);
      }
      if (phase !== "click") return;
      await authorize();
      void show("click");
      if (watched) await sleepUntil(Date.now() + AGENT_CURSOR_CLICK_LEAD_MS);
    };
  };

  const recordAction = <A>(tab: ServerTab, action: string, run: () => Promise<A>): Promise<A> => {
    const event: {
      -readonly [K in keyof PreviewAutomationActionEvent]: PreviewAutomationActionEvent[K];
    } = {
      id: NodeCrypto.randomUUID(),
      action,
      status: "running",
      startedAt: new Date().toISOString(),
    };
    pushBounded(tab.actionTimeline, event, ACTION_TIMELINE_LIMIT);
    return run().then(
      (result) => {
        event.status = "succeeded";
        event.completedAt = new Date().toISOString();
        return result;
      },
      (cause: unknown) => {
        event.status = "failed";
        event.completedAt = new Date().toISOString();
        event.error = cause instanceof Error ? cause.message.split("\n")[0] : String(cause);
        throw cause;
      },
    );
  };

  const transfers = new Map<string, { former: Set<string>; threadTitle: string }>();
  const takeoverError = (tabId: string) => {
    const threadTitle = transfers.get(tabId)?.threadTitle ?? "another thread";
    return new BrowserControlInterrupted({
      message: `This tab was taken over by thread ${threadTitle}.`,
      reason: { takenOverBy: threadTitle },
    });
  };
  const localOwner = (threadId: string) =>
    PreviewAutomationBroker.localTabOwnerKey(environmentId, threadId);
  const localThreadTitle = Effect.fn("ServerBrowser.localThreadTitle")(function* (
    threadId: ThreadId,
  ) {
    const shell = yield* orchestrator
      .getThreadShell(threadId)
      .pipe(Effect.orElseSucceed(() => null));
    if (!shell || shell.deletedAt !== null || shell.linkOrigin) return;
    const { title } = maskFilled({ title: shell.title }, filledIn(threadId));
    return title.replace(/https?:\/\/\S+/gi, "[URL]") || threadId;
  });
  const otherThreadTabs = async (request: PreviewAutomationRequest) => {
    const result: Array<{ threadId: ThreadId; threadTitle: string; tabId: PreviewTabId }> = [];
    if (request.agentSessionId !== localOwner(request.threadId)) return result;
    const owners = new Set(
      [...tabs.values()]
        .filter(
          (tab) =>
            tab.threadId !== request.threadId && tab.control.agentId === localOwner(tab.threadId),
        )
        .map((tab) => tab.threadId),
    );
    if (!owners.size || !(await runPromise(localThreadTitle(request.threadId)))) return result;
    for (const threadId of owners) {
      const threadTitle = await runPromise(localThreadTitle(threadId));
      if (!threadTitle) continue;
      for (const tab of tabs.values())
        if (tab.threadId === threadId && tab.control.agentId === localOwner(threadId))
          result.push({ threadId, threadTitle, tabId: PreviewTabId.make(tab.tabId) });
    }
    return result;
  };

  const takeOtherTab = async (
    request: PreviewAutomationRequest,
    authorize: () => Promise<void>,
    resourceAuthorization: () => Promise<void>,
    deadlineMs: number,
  ) => {
    const { threadId, agentSessionId, tabId } = request;
    if (!tabId || agentSessionId !== localOwner(threadId)) return;
    const tab = [...tabs.values()].find((candidate) => candidate.tabId === tabId);
    if (!tab || tab.desktop || tab.control.agentId !== localOwner(tab.threadId)) return;
    const from = tab.threadId;
    if (from === threadId || !(await runPromise(localThreadTitle(from)))) return;
    const threadTitle = await runPromise(localThreadTitle(threadId));
    if (!threadTitle) return;
    const nextLineage = await readThreadLineage(threadId);
    if (tab.control.controller !== null)
      throw new BrowserControlInterrupted({
        message: "A human controls this tab.",
        reason: "humanControl",
      });
    const oldKey = tabKey(from, tabId);
    const key = tabKey(threadId, tabId);
    return tab.control.system(async () => {
      await authorize();
      if (tab.control.controller !== null)
        throw new BrowserControlInterrupted({
          message: "A human controls this tab.",
          reason: "humanControl",
        });
      if (agentAtTabLimit(agentSessionId)) assertTabCapacity(agentSessionId);
      const moved = await runPromise(
        manager.transfer({
          from,
          threadId,
          tabId,
          automationOwner: agentSessionId,
          commit: () => {
            if (
              tabs.get(oldKey) !== tab ||
              tab.closing ||
              performance.now() >= deadlineMs ||
              !tab.control.transferAgent(agentSessionId)
            )
              return false;
            for (const viewer of tab.viewers) viewer.push({ _tag: "gone" });
            tab.viewers.clear();
            const former = transfers.get(tabId)?.former ?? new Set<string>();
            former.add(from);
            former.delete(threadId);
            transfers.set(tabId, { former, threadTitle });
            const filled = filledValues.get(oldKey);
            filledValues.delete(oldKey);
            if (filled) filledValues.set(key, { threadId, values: filled.values });
            tabAuthorizations.delete(oldKey);
            tabAuthorizations.set(key, resourceAuthorization);
            for (const [, hold] of siteHolds.heldBy(tabId)) hold.threadId = threadId;
            tabs.delete(oldKey);
            tab.threadId = threadId;
            tab.parentThreadId = nextLineage.parentThreadId;
            tab.rootThreadId = nextLineage.rootThreadId;
            tab.delegateSettledAt = null;
            tab.authorize = resourceAuthorization;
            tab.openerTabId = undefined;
            tabs.set(key, tab);
            reportLiveTabs();
            return true;
          },
        }),
      );
      return moved ? tab : undefined;
    });
  };

  const requireTab = async (request: PreviewAutomationRequest, deadlineMs: number) => {
    if (!request.agentSessionId)
      throw new BrowserControlInterrupted({
        message: "The agent session is missing. Reconnect the provider.",
      });
    const owned = [...tabs.values()].filter(
      (tab) => tab.threadId === request.threadId && tab.control.agentId === request.agentSessionId,
    );
    if (!request.tabIdExplicit && owned.length > 1)
      throw new BrowserControlInterrupted({
        message:
          "Multiple tabs belong to this agent session. Pass a tabId from preview_open or preview_status tabs.",
        reason: "tabRequired",
      });
    const tab =
      request.tabId === undefined
        ? latestThreadTab(request.threadId, request.agentSessionId)
        : await findAgentTab(request.threadId, request.tabId, deadlineMs);
    if (!tab) {
      throw new ServerBrowserPage.ServerBrowserOperationError({
        tag: "PreviewAutomationTabNotFoundError",
        message: "No server preview tab is open for this thread. Call preview_open first.",
      });
    }
    if (!READ_OPERATIONS.has(request.operation) && !tab.control.agentMayAct(request.agentSessionId))
      throw new BrowserControlInterrupted({
        message:
          "This tab belongs to another agent session. You can read it, but open your own tab to act.",
        reason: "agentMismatch",
      });
    return tab;
  };

  const markUsed = (request: PreviewAutomationRequest) => {
    const now = Date.now();
    for (const tab of tabs.values()) {
      if (
        tab.threadId === request.threadId &&
        (tab.control.agentId === request.agentSessionId || tab.tabId === request.tabId)
      ) {
        tab.usedAt = now;
        tab.delegateSettledAt = null;
      }
    }
  };

  // Deadlines here are performance.now() based, like the broker's.
  const siteActions = new SiteActionGate(livePacing, () => performance.now());
  /** Public pages get a person's input; local and dev pages stay instant. */
  const humanInput = (tab: ServerTab, deadlineMs: number) =>
    pageClass(tab.page.url()) === "public"
      ? {
          pacing: livePacing,
          from: tab.pointerAt,
          deadline: Date.now() + Math.max(0, deadlineMs - performance.now()),
        }
      : undefined;
  const isolatedScopes = new WeakMap<object, string>();
  /** One scope per cookie jar: a persistent profile per runtime, or one isolated context. */
  const siteHoldScope = (tab: ServerTab) => {
    if (!tab.isolatedContext) return `profile:${tab.profileId ?? DEFAULT_BROWSER_PROFILE_ID}`;
    const context = tab.page.context();
    let scope = isolatedScopes.get(context);
    if (scope === undefined) {
      scope = `isolated:${tab.threadId}:${tab.tabId}`;
      isolatedScopes.set(context, scope);
    }
    return scope;
  };
  // A profile's hold covers its desktop and server tabs; a thread's hold also covers its
  // other tabs, so a fresh incognito tab or a popup is no way around it.
  const siteHoldOf = (tab: ServerTab, url = tab.page.url()) =>
    siteHolds.get(siteHoldScope(tab), siteOf(url)) ??
    siteHolds.forThread(tab.threadId, siteOf(url));
  const publicSiteHold = ({ site, vendor, kind, url, since }: HeldSite) => ({
    site,
    vendor,
    kind,
    url,
    since,
  });

  /**
   * Waits for the tab's pending classification within the request's time. A check still being
   * read when the time runs out is no success: the request stops and the caller can try again.
   */
  /**
   * `beforeSend` refuses an expired request; after an action has run, the wait only reports a
   * hold, or a challenge still being passed, and otherwise lets the action succeed.
   */
  const classifiedBy = async (
    tab: ServerTab,
    deadlineMs: number,
    url = tab.page.url(),
    beforeSend = true,
  ) => {
    // A hold that exists already is the answer, whatever is still being read.
    for (;;) {
      const held = siteHoldOf(tab, url);
      if (held) throw siteHoldError(held);
      const left = deadlineMs - performance.now();
      if (!siteHolds.classifyingOn(tab.tabId)) {
        // Nothing to wait for still leaves nothing to send once the request has expired.
        if (left <= 0 && beforeSend)
          throw new DOMException("This browser request expired.", "TimeoutError");
        return;
      }
      if (left <= 0 && !beforeSend && !siteHolds.settlingOn(tab.tabId)) return;
      // Not a control change: the broker would replace this message with advice to retake a snapshot.
      if (left <= 0)
        throw new ServerBrowserPage.ServerBrowserOperationError({
          tag: "PreviewAutomationExecutionError",
          message:
            "The site's answer is still being checked for an anti-bot check. Try again shortly.",
        });
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        siteHolds.changed(),
        new Promise((resolve) => {
          // Timers take at most about 24.8 days; an unbounded wait ends on a change instead.
          timer = setTimeout(resolve, Math.min(left, 2 ** 31 - 1));
        }),
      ]).finally(() => clearTimeout(timer));
    }
  };

  /** One solver attempt on a challenged tab, only while the tab is its agent's to act on. */
  const solveChallenge = async (
    tab: ServerTab,
    site: string,
    attempt: number,
    signal: AbortSignal,
  ): Promise<ChallengeAttempt> => {
    const agentSessionId = tab.control.agentId;
    const mayAct = () =>
      !signal.aborted &&
      !tab.closing &&
      tab.control.controller === null &&
      siteOf(tab.page.url()) === site &&
      siteHoldOf(tab) === undefined;
    if (agentSessionId === null || !mayAct()) return "refused";
    const act: ChallengeAction = <A>(
      operation: PreviewAutomationRequest["operation"],
      input: Record<string, unknown>,
      timeoutMs = CHALLENGE_ACTION_TIMEOUT_MS,
    ) => {
      const deadlineMs = performance.now() + timeoutMs;
      const expired = () => new DOMException("This browser request expired.", "TimeoutError");
      const authorize = async () => {
        await tab.authorize();
        if (!mayAct() || tab.dialog) throw new BrowserControlInterrupted();
        if (performance.now() >= deadlineMs) throw expired();
      };
      const request: PreviewAutomationRequest = {
        requestId: `challenge-${NodeCrypto.randomUUID()}`,
        threadId: tab.threadId,
        tabId: PreviewTabId.make(tab.tabId),
        tabIdExplicit: true,
        agentSessionId,
        operation,
        input,
        timeoutMs,
        deadlineMs,
      };
      // The agent's own request waits in the tab's queue for this result, so an attempt runs
      // beside the queue; the fence keeps other agent actions off the page meanwhile.
      return Effect.tryPromise({
        try: (signal) =>
          tab.control.observe(() =>
            runTabOperation(tab, request, authorize, authorize, deadlineMs, signal),
          ),
        catch: ServerBrowserPage.toOperationError,
      }).pipe(
        Effect.timeoutOrElse({
          duration: timeoutMs,
          orElse: () => Effect.fail(ServerBrowserPage.toOperationError(expired(), timeoutMs)),
        }),
        Effect.map((result) => maskFilled(result, filledIn(tab.threadId)) as A),
      );
    };
    return runPromise(
      challengeSolver.solve(act).pipe(
        Effect.tap(({ solved, detail }) =>
          Effect.logInfo("Challenge solver attempt ended", {
            site,
            attempt,
            solved,
            ...(detail === undefined ? {} : { cause: detail }),
          }),
        ),
        Effect.map(({ solved }) => (solved ? "solved" : "failed")),
        Effect.catchCause((cause) =>
          Effect.logWarning("Challenge solver attempt failed", { site, attempt, cause }).pipe(
            Effect.as("failed" as const),
          ),
        ),
      ),
      { signal },
    );
  };

  const suspectCheck = (tab: ServerTab, url: string) => {
    const site = siteOf(url);
    return site === undefined
      ? { at: 0, done: () => {} }
      : siteHolds.receive(siteHoldScope(tab), tab.threadId, site, tab.tabId);
  };

  const raiseSiteHold = async (
    tab: ServerTab,
    verdict: NonNullable<ReturnType<typeof classifyAntiBotPage>>,
    url: string,
    receivedAt: number,
    status: number,
    resourceType: string,
  ) => {
    const site = siteOf(url);
    if (site === undefined || tab.closing) return;
    // A check met again, by any tab or answer the hold covers, moves the bar for release,
    // even when it came before a person's clear and raises nothing new.
    const metAt = Date.now();
    for (const covering of siteHolds.covering(siteHoldScope(tab), tab.threadId, site))
      covering.metAt = Math.max(covering.metAt, metAt);
    if (siteHolds.dismissed(siteHoldScope(tab), tab.threadId, site, receivedAt)) return;
    const hold: HeldSite = {
      site,
      ...verdict,
      url: ServerBrowserPage.withoutDataPayload(url).slice(0, 2048),
      since: new Date().toISOString(),
      threadId: tab.threadId,
      tabId: tab.tabId,
      metAt,
    };
    if (!siteHolds.create(siteHoldScope(tab), hold)) return;
    runFork(
      Effect.logInfo("Site hold raised", {
        site,
        vendor: hold.vendor,
        kind: hold.kind,
        url: new URL(url).origin,
        status,
        resourceType,
      }),
    );
    // Page watches run caller code on the page, so they stop with the agent.
    for (const covered of tabs.values())
      if (covered === tab || siteHoldOf(covered) === hold) stopTabWatches(covered, "revoked");
    const target = { threadId: tab.threadId, tabId: tab.tabId };
    await runPromise(
      manager.setSiteHold({ ...target, siteHold: publicSiteHold(hold) }).pipe(Effect.ignore),
    );
    await runPromise(manager.requestReveal({ ...target, force: true }).pipe(Effect.ignore));
  };

  /**
   * Refuses before anything reaches a held site: every authority check the action makes
   * right before it sends something also checks the hold. After the action, reports the hold it met.
   */
  const guardSiteHold = async <A>(
    tab: ServerTab,
    request: PreviewAutomationRequest,
    deadlineMs: number,
    authorities: readonly [() => Promise<void>, () => Promise<void>],
    run: (authorize: () => Promise<void>, resourceAuthorization: () => Promise<void>) => Promise<A>,
  ): Promise<A> => {
    if (!SITE_HOLD_OPERATIONS.has(request.operation)) return run(...authorities);
    const leavesPage = request.operation === "navigate" || request.operation === "readPage";
    let target = tab.page.url();
    try {
      if (request.operation === "navigate")
        target = resolveNavigationUrl(request.input as PreviewAutomationNavigateInput);
      else if (request.operation === "readPage")
        target = normalizePreviewUrl(decodeReadPage(request.input).url);
    } catch {
      // The operation reports its own input error.
    }
    const site = pageClass(target) === "public" ? siteOf(target) : undefined;
    const generation = tab.control.generation;
    // A check still being classified must not let the next action through. A page the
    // action leaves is not where it acts, so navigations check their target.
    // The request's deadline bounds the action; a watch's later reads, which reuse these
    // checks after the request answered, are bounded by the fence alone.
    let answered = false;
    const refuseHeld = async () => {
      await classifiedBy(
        tab,
        answered ? Number.POSITIVE_INFINITY : deadlineMs,
        leavesPage ? target : tab.page.url(),
      );
      const hold = siteHoldOf(tab, leavesPage ? target : tab.page.url());
      if (hold) throw siteHoldError(hold);
    };
    await refuseHeld();
    // Every send also stops once a person took the tab or the request ran out of time.
    // Authority is checked after the classification wait, which can be long; a
    // classification that began meanwhile is waited for and everything is checked again.
    const guarded = (authority: () => Promise<void>) => async () => {
      for (;;) {
        // A watch's later reads reuse this after the request answered; its deadline no longer applies.
        const until = answered ? Number.POSITIVE_INFINITY : deadlineMs;
        await classifiedBy(tab, until, leavesPage ? target : tab.page.url());
        await authority();
        if (
          generation !== tab.control.generation ||
          !tab.control.agentCanActNow(request.agentSessionId!)
        )
          throw new BrowserControlInterrupted({
            message: "A human took control of this tab.",
            reason: "humanControl",
          });
        if (performance.now() >= until)
          throw new DOMException("This browser request expired.", "TimeoutError");
        if (siteHolds.classifyingOn(tab.tabId)) continue;
        const hold = siteHoldOf(tab, leavesPage ? target : tab.page.url());
        if (hold) throw siteHoldError(hold);
        return;
      }
    };
    const act = () => run(guarded(authorities[0]), guarded(authorities[1]));
    const met = async () => {
      await classifiedBy(tab, deadlineMs, tab.page.url(), false).catch((cause: unknown) => {
        if (request.operation === "watchStart" && siteHoldOf(tab)) stopTabWatches(tab, "revoked");
        throw cause;
      });
      const hold = siteHoldOf(tab);
      if (hold) {
        // A watch that finished installing after the hold began stops too.
        if (request.operation === "watchStart") stopTabWatches(tab, "revoked");
        throw siteHoldError(hold);
      }
    };
    let result: A;
    try {
      // One agent action at a time per site and cookie jar, with a person's gap between them.
      result =
        site === undefined
          ? await act()
          : await siteActions.run(`${siteHoldScope(tab)}|${site}`, deadlineMs, async () => {
              // While this waited, a person may have taken the tab, another tab may have met
              // a check, or this page may have moved to another site.
              await guarded(async () => {})();
              if (!leavesPage && siteOf(tab.page.url()) !== site)
                throw new BrowserControlInterrupted({
                  message:
                    "The page moved to another site while this action waited. Read the page again.",
                });
              return act();
            });
    } catch (cause) {
      await met();
      throw cause;
    } finally {
      answered = true;
    }
    await met();
    return result;
  };

  /**
   * A human release clears the tab's hold only on a verified clean page; Clear hold
   * clears it either way. The hold stays set until classification ends.
   */
  const settleSiteHold = async (
    tab: ServerTab,
    how: "release" | "clear",
    authorize: () => Promise<void> = async () => {},
  ) => {
    for (const [scope, hold] of siteHolds.heldBy(tab.tabId)) {
      if (how === "clear") {
        // The person's override needs nothing from the page, which may be stuck in a dialog.
        await authorize();
        if (!siteHolds.clear(scope, hold, true)) continue;
        runFork(Effect.logInfo("Site hold cleared", { site: hold.site, verified: false }));
        await showRemainingHold(tab, hold);
        continue;
      }
      // The person's own tab gets a moment to finish classifying; any response still being
      // classified then keeps the hold, so a stalled body cannot hold the release up.
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        tab.siteHoldCheck,
        new Promise((resolve) => {
          timer = setTimeout(resolve, RELEASE_CLASSIFY_WAIT_MS);
        }),
      ]).finally(() => clearTimeout(timer));
      // Only a document on the held site that loaded after the check, with a status vendors
      // never give a check (2xx, 3xx), is verified clean; a navigation or control change
      // during the read makes the result stale.
      const generation = [tab.navigationGeneration, tab.control.generation] as const;
      // The page itself says which document is on screen: its navigation entry keeps the
      // status and start of the response that committed, through a 204 or a history change.
      const shown = (await tab.page
        .evaluate(
          `(() => {
            const entry = performance.getEntriesByType("navigation")[0];
            return entry && { status: entry.responseStatus, startedAt: performance.timeOrigin + entry.startTime };
          })()`,
        )
        .catch(() => undefined)) as
        | { readonly status: number; readonly startedAt: number }
        | undefined;
      // An unreadable page, a failed status or a document older than the check is not proof.
      const verified =
        shown !== undefined &&
        shown.status >= 200 &&
        shown.status < 400 &&
        shown.startedAt >= Date.parse(hold.since) &&
        // A check met again on a later document or by a same-site answer keeps the hold, and
        // so does a response another covered tab is still classifying.
        shown.startedAt > hold.metAt &&
        !siteHolds.classifyingUnder(scope, hold) &&
        siteOf(tab.page.url()) === hold.site &&
        generation[0] === tab.navigationGeneration &&
        generation[1] === tab.control.generation;
      // The person's access is checked again right before the hold goes; a response that
      // began classifying during the read keeps the hold.
      if (!verified) continue;
      await authorize();
      if (siteHolds.classifyingUnder(scope, hold) || shown.startedAt <= hold.metAt) continue;
      if (!siteHolds.clear(scope, hold)) continue;
      runFork(Effect.logInfo("Site hold cleared", { site: hold.site, verified }));
      await showRemainingHold(tab, hold);
    }
  };

  /** Another site this tab still holds keeps its banner. */
  const showRemainingHold = async (tab: ServerTab, hold: HeldSite) => {
    const [remaining] = siteHolds.heldBy(tab.tabId);
    await runPromise(
      manager
        .setSiteHold({
          threadId: ThreadId.make(hold.threadId),
          tabId: hold.tabId,
          siteHold: remaining ? publicSiteHold(remaining[1]) : undefined,
        })
        .pipe(Effect.ignore),
    );
  };

  const runOperation = async (
    request: PreviewAutomationRequest & {
      readonly [PreviewAutomationBroker.onEvaluationTarget]?: (tabId: string) => void;
    },
    authorize: () => Promise<void>,
    resourceAuthorization: () => Promise<void>,
    deadlineMs: number,
    signal: AbortSignal,
  ): Promise<unknown> => {
    await authorize();
    // A late stop still runs, or its recording or watch would go on.
    if (
      request.operation !== "recordingStop" &&
      request.operation !== "watchStop" &&
      performance.now() >= deadlineMs
    )
      throw new DOMException("This browser request expired.", "TimeoutError");
    if (
      request.tabId &&
      request.agentSessionId === localOwner(request.threadId) &&
      transfers.get(request.tabId)?.former.has(request.threadId) &&
      !READ_OPERATIONS.has(request.operation) &&
      request.operation !== "watchStop" &&
      request.operation !== "open"
    ) {
      throw takeoverError(request.tabId);
    }
    const input = request.input;
    switch (request.operation) {
      case "watchStop": {
        const input = decodeWatchStop(request.input);
        return watches.stop({
          ...input,
          threadId: request.threadId,
          ...(request.agentSessionId === undefined
            ? {}
            : { agentSessionId: request.agentSessionId }),
        });
      }
      case "status": {
        const requested =
          request.tabId === undefined
            ? undefined
            : tabs.get(tabKey(request.threadId, request.tabId));
        // An implicit tabId is the broker's remembered pick, which the user may have closed since.
        const tab =
          requested ??
          (request.tabIdExplicit
            ? undefined
            : latestThreadTab(request.threadId, request.agentSessionId));
        // The tool icon only needs the URL. A busy renderer can hold up title and viewport reads.
        if ((input as { urlOnly?: boolean } | undefined)?.urlOnly === true) {
          tab?.control.assertOpen();
          return { url: tab ? statusUrlOf(tab) : null };
        }
        // A tab waiting for its next page is still open. Without its id the broker would forget it.
        const waiting =
          !requested &&
          request.tabId !== undefined &&
          (await runPromise(readServerSession(request.threadId, request.tabId))) !== undefined;
        const current = await statusWithTitle(tab, request.agentSessionId);
        const status = waiting
          ? { ...(await statusWithTitle(undefined)), tabId: request.tabId, tabs: current.tabs }
          : current;
        const others = await otherThreadTabs(request);
        return others.length ? { ...status, otherThreadTabs: others } : status;
      }
      case "open": {
        if (!request.agentSessionId)
          throw new BrowserControlInterrupted({
            message: "The agent session is missing. Reconnect the provider.",
          });
        const open = input as PreviewAutomationOpenInput;
        const url = open.url === undefined ? undefined : normalizePreviewUrl(open.url);
        const reuse = open.reuseExistingTab ?? true;
        if (
          reuse &&
          !request.tabIdExplicit &&
          [...tabs.values()].filter(
            (tab) =>
              tab.threadId === request.threadId && tab.control.agentId === request.agentSessionId,
          ).length > 1
        )
          throw new BrowserControlInterrupted({
            message: "Multiple tabs are open. Pass tabId or reuseExistingTab=false.",
            reason: "tabRequired",
          });

        let found =
          reuse && request.tabId !== undefined
            ? await findAgentTab(
                request.threadId,
                request.tabId,
                deadlineMs,
                // Only a tab the agent named or owns gets reused, so do not wait for another.
                (snapshot) =>
                  request.tabIdExplicit || snapshot.automationOwner === request.agentSessionId,
                ensureTabUnlessStalled,
              )
            : reuse
              ? latestThreadTab(request.threadId, request.agentSessionId)
              : undefined;
        if (reuse && request.tabIdExplicit && !found)
          found = await takeOtherTab(request, authorize, resourceAuthorization, deadlineMs);
        if (reuse && request.tabIdExplicit && !found) {
          const { sessions } = await runPromise(
            manager.list({ threadId: ThreadId.make(request.threadId) }),
          );
          const desktop = sessions.some(
            (session) => session.tabId === request.tabId && session.runtime !== "server",
          );
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: desktop ? "PreviewAutomationExecutionError" : "PreviewAutomationTabNotFoundError",
            message: desktop
              ? "This tab belongs to the desktop runtime. This environment's server browser cannot control desktop tabs. Omit tabId to open a server tab instead."
              : "The requested server preview tab does not exist.",
          });
        }
        // Only an explicit tabId reuses a tab this session did not open; a tab
        // it last read (such as the user's) is not taken over implicitly.
        const existing =
          found && (request.tabIdExplicit || found.control.agentId === request.agentSessionId)
            ? found
            : undefined;
        const navigationTimeout = Math.min(request.timeoutMs, NAVIGATION_TIMEOUT_MS);
        const profileId = existing ? undefined : resolveOpenProfile(open.profileId);
        if (url) {
          const held = existing
            ? siteHoldOf(existing, url)
            : profileId === undefined || profileId === INCOGNITO_BROWSER_PROFILE_ID
              ? siteHolds.forThread(request.threadId, siteOf(url))
              : (siteHolds.get(`profile:${profileId}`, siteOf(url)) ??
                siteHolds.forThread(request.threadId, siteOf(url)));
          if (held) throw siteHoldError(held);
        }
        // Opening a public site is an action on it, so it waits its turn like the others.
        const site = url !== undefined && pageClass(url) === "public" ? siteOf(url) : undefined;
        const onSite = <A>(scope: string | undefined, run: () => Promise<A>) =>
          site === undefined || scope === undefined
            ? run()
            : siteActions.run(`${scope}|${site}`, deadlineMs, run);
        if (!existing) await authorize();
        const tab =
          existing ??
          (await onSite(
            // A fresh isolated tab has its own cookie jar.
            profileId === undefined || profileId === INCOGNITO_BROWSER_PROFILE_ID
              ? undefined
              : `profile:${profileId}`,
            async () => {
              await authorize();
              const opened = await runPromise(
                openTab(
                  {
                    threadId: request.threadId,
                    ...(url ? { url } : {}),
                    ...(profileId === undefined ? {} : { profileId }),
                    viewport: defaultViewport,
                    runtime: "server",
                    reveal: false,
                    automationOwner: request.agentSessionId!,
                    authorize: resourceAuthorization,
                  },
                  { reclaimIdleSlot: true },
                ),
              );
              // The site's turn lasts until the page loaded and any check on it is classified.
              await Promise.resolve(opened.initialNavigation).catch(Function.constVoid);
              // It never spends the time the open needs to clean up a failed tab.
              const turnEnds =
                performance.now() +
                Math.max(1, Math.min(navigationTimeout, deadlineMs - performance.now()) / 2);
              const turn = () => Math.max(1, turnEnds - performance.now());
              if (url)
                await opened.page
                  .waitForLoadState("load", { timeout: turn() })
                  .catch(Function.constVoid);
              await Promise.race([
                opened.siteHoldCheck,
                new Promise((resolve) => setTimeout(resolve, turn())),
              ]);
              return opened;
            },
          ));
        const showOnly = existing && request.tabIdExplicit && url === undefined;
        if (existing?.dialog && !showOnly)
          throw new BrowserControlInterrupted({
            message:
              "A browser dialog is pending. Read preview_status and use preview_dialog first.",
            reason: "dialogPending",
          });
        let started = false;
        const opening = tab.control.agent(
          request.agentSessionId,
          async () => {
            started = true;
            // A new tab's first page may already show a dialog; report it.
            if (tab.dialog && !showOnly && existing)
              throw new BrowserControlInterrupted({
                message:
                  "A browser dialog is pending. Read preview_status and use preview_dialog first.",
                reason: "dialogPending",
              });
            if (existing) {
              // Taken before the site wait, so a person who took and gave back the tab meanwhile counts.
              const generation = tab.control.generation;
              if (url)
                await onSite(siteHoldScope(tab), async () => {
                  if (
                    generation !== tab.control.generation ||
                    !tab.control.agentCanActNow(request.agentSessionId!)
                  )
                    throw new BrowserControlInterrupted({
                      message: "A human took control of this tab.",
                      reason: "humanControl",
                    });
                  // A hold may have been raised while this open waited for the tab; navigate
                  // checks it right before the request leaves.
                  // The site wait used part of the request's time.
                  const left = Math.max(1, Math.floor(deadlineMs - performance.now()));
                  await navigate(
                    tab,
                    url,
                    "load",
                    Math.min(navigationTimeout, left),
                    async () => {
                      await authorize();
                      // A person who took the tab and gave it back changed the page under it.
                      if (
                        generation !== tab.control.generation ||
                        !tab.control.agentCanActNow(request.agentSessionId!)
                      )
                        throw new BrowserControlInterrupted({
                          message: "A human took control of this tab.",
                          reason: "humanControl",
                        });
                      if (performance.now() >= deadlineMs)
                        throw new DOMException("This browser request expired.", "TimeoutError");
                    },
                    deadlineMs,
                  );
                });
            } else {
              // A failed open returns no tabId; a leftover hidden tab would block later reuse.
              await Promise.resolve(tab.initialNavigation)
                .then(async () => {
                  if (url && !tab.dialog) {
                    const loaded = settleOnAuth(tab, () =>
                      tab.page
                        // Half of what is left, so a failed open still has time to close its tab.
                        .waitForLoadState("load", {
                          timeout: Math.max(
                            1,
                            Math.min(navigationTimeout, (deadlineMs - performance.now()) / 2),
                          ),
                        }),
                    );
                    await ServerBrowserPage.orDialog(tab.page, loaded, Function.constVoid).catch(
                      Function.constVoid,
                    );
                  }
                  assertNavigationSucceeded(tab);
                })
                .catch(async (cause: unknown) => {
                  // Playwright rejects downloads too; their tab must survive to save the file.
                  if (cause instanceof Error && cause.message.includes("Download is starting")) {
                    throw cause;
                  }
                  await runPromise(manager.close({ threadId: tab.threadId, tabId: tab.tabId }));
                  dropTab(tab, false);
                  throw cause;
                });
            }
            const reveal = open.open ?? open.show;
            if (reveal !== false) {
              await authorize();
              const { offscreen } = await runPromise(
                manager.requestReveal({
                  threadId: tab.threadId,
                  tabId: tab.tabId,
                  force: reveal === true,
                }),
              );
              // Fork: with no client subscribed to preview events, nobody can receive the reveal.
              const canReveal =
                tab.desktop !== null ||
                manager.hasEventSubscribers === undefined ||
                (await runPromise(manager.hasEventSubscribers));
              if (reveal === true && canReveal && !isVisible(tab, true)) {
                const remainingMs = Math.max(0, deadlineMs - performance.now());
                const { promise, resolve } = Promise.withResolvers<void>();
                tab.onViewerActive = resolve;
                const viewer = Effect.promise(() => promise);
                if (tab.desktop === null) {
                  await runPromise(
                    Effect.timeoutOption(viewer, Math.min(REVEAL_VIEWER_WAIT_MS, remainingMs)),
                  );
                } else {
                  await runPromise(
                    Effect.raceAllFirst([
                      viewer,
                      offscreen.pipe(
                        Effect.andThen(() => (tab.viewers.size === 0 ? Effect.void : Effect.never)),
                      ),
                      desktopChannel.awaitShown(
                        tab,
                        Math.min(REVEAL_DESKTOP_SHOWN_WAIT_MS, remainingMs),
                      ),
                    ]),
                  );
                }
                tab.onViewerActive = null;
              }
            }
            // A check still being classified is waited for only while the request has time.
            // The open has already happened, so expiry here reports only a hold, never a timeout.
            await classifiedBy(tab, deadlineMs - 100, tab.page.url(), false);
            const held = siteHoldOf(tab);
            if (held) throw siteHoldError(held);
            return statusWithTitle(tab, request.agentSessionId, reveal === true);
          },
          deadlineMs,
          authorize,
          Boolean(existing && url),
        );
        if (existing) return opening;
        // A fresh tab whose open expired before it could start returns no tabId; close it.
        // A refused open returns no tabId, so its tab is unclaimed unless a person took it.
        return opening.catch(async (cause: unknown) => {
          if (
            !started &&
            tab.control.controller === null &&
            // A tab holding a site's check stays for the person, as an agent's close leaves it.
            siteHolds.heldBy(tab.tabId).length === 0 &&
            // A check still being read may be about to hold this tab for the person.
            !siteHolds.verdictPendingOn(tab.tabId) &&
            tabs.get(tabKey(tab.threadId, tab.tabId)) === tab
          ) {
            await runPromise(manager.close({ threadId: tab.threadId, tabId: tab.tabId }));
            dropTab(tab, false);
          }
          throw cause;
        });
      }
      case "recordingStop": {
        if (
          !request.tabIdExplicit &&
          [...tabs.values()].filter(
            (candidate) =>
              candidate.threadId === request.threadId &&
              candidate.control.agentId === request.agentSessionId,
          ).length > 1
        )
          throw new BrowserControlInterrupted({
            message:
              "Multiple tabs belong to this agent session. Pass a tabId from preview_open or preview_status tabs.",
            reason: "tabRequired",
          });
        // A start that came first joins its tab's queue before this stop looks for it.
        const earlierStarts = [...startsFindingTab].filter(
          (start) =>
            start.request.agentSessionId === request.agentSessionId &&
            (!request.tabIdExplicit || start.request.tabId === request.tabId),
        );
        for (const start of earlierStarts) await start.found.catch(Function.constVoid);
        const recordings = [...tabs.values()].filter(
          (candidate) =>
            candidate.threadId === request.threadId &&
            candidate.control.agentMayAct(request.agentSessionId ?? "") &&
            (candidate.recording || candidate.pendingRecordingStarts > 0),
        );
        const targetTabId =
          request.tabId ?? latestThreadTab(request.threadId, request.agentSessionId)?.tabId;
        const tab =
          recordings.find((candidate) => candidate.tabId === targetTabId) ??
          (!request.tabIdExplicit && recordings.length === 1 ? recordings[0] : undefined);
        if (!tab) {
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: "PreviewAutomationRecordingNotActiveError",
            message: "No recording is active for this thread.",
          });
        }
        return tab.control.agent(
          request.agentSessionId ?? "",
          // A stop cannot act twice (a retry finds no recording); dropping a late one would
          // leave capture running, so it takes no deadline.
          () => stopRecording(tab, authorize),
          undefined,
          authorize,
        );
      }
    }
    if (
      request.operation === "watchStart" &&
      (!request.tabIdExplicit || !tabs.has(tabKey(request.threadId, request.tabId ?? "")))
    )
      throw new PreviewWatchError({ reason: "unknown" });
    const found = requireTab(request, deadlineMs);
    const start = { request, found };
    if (request.operation === "recordingStart") startsFindingTab.add(start);
    let tab: ServerTab;
    try {
      tab = await found;
    } finally {
      startsFindingTab.delete(start);
    }
    const checkOwner = () => {
      if (tab.threadId !== request.threadId) throw takeoverError(tab.tabId);
    };
    // The agent was told this request failed, so it must not act on a tab that came back since.
    if (performance.now() >= deadlineMs)
      throw new ServerBrowserPage.ServerBrowserOperationError({
        tag: "PreviewAutomationTimeoutError",
        message: "This browser request expired before its tab was ready.",
      });
    request[PreviewAutomationBroker.onEvaluationTarget]?.(tab.tabId);
    // Closing must unblock an action waiting on a dialog, without queueing behind it.
    if (request.operation === "close") {
      await authorize();
      checkOwner();
      if (tab.control.agentId === null)
        throw new BrowserControlInterrupted({
          message: "This tab has no agent owner. Ask the user to close it in the browser panel.",
          reason: "unclaimedTab",
        });
      if (tab.control.controller !== null)
        throw new BrowserControlInterrupted({
          message: "A human controls this tab.",
          reason: "humanControl",
        });
      // Closing ends the tab's hold, so only the user may close a tab that holds its site
      // or is still classifying or settling a check that may raise a hold.
      if (siteHolds.classifyingOn(tab.tabId)) {
        await classifiedBy(tab, deadlineMs, tab.page.url());
        await authorize();
        if (tab.control.controller !== null)
          throw new BrowserControlInterrupted({
            message: "A human controls this tab.",
            reason: "humanControl",
          });
      }
      if (siteHolds.verdictPendingOn(tab.tabId))
        throw new BrowserControlInterrupted({
          message:
            "The site's answer is still being checked for an anti-bot check. Try again shortly.",
        });
      checkOwner();
      const [held] = siteHolds.heldBy(tab.tabId);
      if (held) throw siteHoldError(held[1]);
      stopTabWatches(tab, "closed");
      await runPromise(manager.close({ threadId: tab.threadId, tabId: tab.tabId }));
      dropTab(tab, false);
      return {};
    }
    // A click can be waiting for its dialog. Resolve it outside the serial queue,
    // with the same owner check, so the operation can finish and control can drain.
    if (request.operation === "dialog") {
      await authorize();
      checkOwner();
      if (tab.control.controller !== null)
        throw new BrowserControlInterrupted({
          message: "A human controls this tab.",
          reason: "humanControl",
        });
      const response = input as PreviewAutomationDialogInput;
      if (tab.dialog?.type === "auth" && response.accept)
        throw new BrowserControlInterrupted({
          message: "Enter HTTP sign-in credentials in the Browser panel.",
          reason: "dialogPending",
        });
      const { dialogId, accept, promptText, authChallengeId } = response;
      await resolveDialog(tab, { dialogId, accept, promptText, authChallengeId });
      return statusWithTitle(tab, request.agentSessionId);
    }
    const agentSessionId = request.agentSessionId!;

    if (READ_OPERATIONS.has(request.operation) && !tab.control.agentCanActNow(agentSessionId)) {
      return tab.control.observe(async () => {
        await authorize();
        if (tab.dialog)
          throw new BrowserControlInterrupted({
            message: "A browser dialog is pending. Read preview_status.",
            reason: "dialogPending",
          });
        return runTabOperation(tab, request, authorize, resourceAuthorization, deadlineMs, signal);
      });
    }
    const acting = tab.control.agent(
      agentSessionId,
      async () => {
        if (tab.dialog)
          throw new BrowserControlInterrupted({
            message:
              "A browser dialog is pending. Read preview_status and use preview_dialog first.",
            reason: "dialogPending",
          });
        const generation = tab.control.generation;
        tab.agentOperating = !READ_OPERATIONS.has(request.operation);
        updateFileChooserInterception(tab);
        try {
          return await guardSiteHold(
            tab,
            request,
            deadlineMs,
            [authorize, resourceAuthorization],
            (guardedAuthorize, guardedResource) =>
              runTabOperation(tab, request, guardedAuthorize, guardedResource, deadlineMs, signal),
          );
        } finally {
          tab.agentOperating = false;
          updateFileChooserInterception(tab);
          if (generation !== tab.control.generation) ServerBrowserPage.invalidateRefs(tab.page);
        }
      },
      deadlineMs,
      authorize,
      request.operation === "navigate",
    );
    if (request.operation !== "recordingStart") return acting;
    tab.pendingRecordingStarts += 1;
    return acting.finally(() => {
      tab.pendingRecordingStarts -= 1;
    });
  };

  const fillInTab = async (
    tab: ServerTab,
    input: PreviewAutomationFillCredentialInput,
    authorize: () => Promise<void>,
  ) => {
    if (tab.desktop) throw serverBrowserOnly();
    return recordAction(tab, "fillCredential", () =>
      fillCredential({
        tabId: tab.tabId,
        vault,
        request: input,
        locate: (locator) => ServerBrowserPage.targetLocator(tab.page, { locator })!,
        beforeTyping: authorize,
        filledValues: filledValuesOf(tab).values,
      }),
    );
  };

  const runTabOperation = async (
    tab: ServerTab,
    request: PreviewAutomationRequest,
    authorize: () => Promise<void>,
    resourceAuthorization: () => Promise<void>,
    deadlineMs: number,
    signal: AbortSignal,
  ) => {
    await authorize();
    // One deadline for the whole action. Time spent queued behind other work, or waiting for a page
    // that wakes up, counts against it.
    const timeoutMs = Math.max(1, Math.floor(deadlineMs - performance.now()));
    const input: unknown = { ...(request.input as object), timeoutMs };
    switch (request.operation) {
      case "readPage": {
        const read = decodeReadPage(input);
        const generation = tab.control.generation;
        if (
          !request.tabIdExplicit ||
          tab.isolatedContext ||
          (tab.profileId ?? DEFAULT_BROWSER_PROFILE_ID) !== read.profileId ||
          read.profileId === INCOGNITO_BROWSER_PROFILE_ID
        )
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: "PreviewAutomationExecutionError",
            message: "Select an existing tab in the requested persistent browser profile.",
          });
        const held = siteHoldOf(tab, normalizePreviewUrl(read.url));
        if (held) throw siteHoldError(held);
        const response = await tab.page.goto(normalizePreviewUrl(read.url), {
          waitUntil: "domcontentloaded",
          timeout: Math.min(
            request.timeoutMs,
            Math.max(1, Math.floor(deadlineMs - performance.now())),
          ),
        });
        if (siteHolds.classifyingOn(tab.tabId)) {
          await classifiedBy(tab, deadlineMs, tab.page.url(), false);
        }
        // A human may reserve control while navigation is in flight.
        if (!tab.control.agentCanActNow(request.agentSessionId!))
          throw new BrowserControlInterrupted({
            message: "Browser control changed during the read.",
          });
        const html = await tab.page.content();
        if (
          generation !== tab.control.generation ||
          !tab.control.agentCanActNow(request.agentSessionId!)
        )
          throw new BrowserControlInterrupted({
            message: "Browser control changed during the read.",
          });
        if (Buffer.byteLength(html, "utf8") > 4 * 1024 * 1024)
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: "PreviewAutomationResultTooLargeError",
            message: "The session page exceeds the research extraction limit.",
          });
        return {
          tabId: tab.tabId,
          profileId: read.profileId,
          generation: tab.control.generation,
          finalUrl: tab.page.url(),
          httpStatus:
            tab.cleanDocument?.committed &&
            tab.cleanDocument.generation === tab.navigationGeneration
              ? tab.cleanDocument.status
              : (response?.status() ?? null),
          html,
        };
      }
      case "navigate": {
        const navigateInput = request.input as PreviewAutomationNavigateInput;
        await recordAction(tab, "navigate", () =>
          navigate(
            tab,
            resolveNavigationUrl(navigateInput),
            navigateInput.readiness ?? "load",
            // A per-site gap may have used part of the request's time.
            Math.min(
              navigateInput.timeoutMs ?? request.timeoutMs,
              Math.max(1, Math.floor(deadlineMs - performance.now())),
            ),
            authorize,
            deadlineMs,
          ),
        );
        return statusWithTitle(
          tab,
          request.agentSessionId,
          PreviewAutomationBroker.explicitReveal in navigateInput,
        );
      }
      case "resize": {
        const setting = resolvePreviewViewport(input as PreviewAutomationResizeInput);
        const from = fixedViewportSize(tab.setting);
        const to = fixedViewportSize(setting);
        const drawn = tab.desktopResize.promise;
        await runPromise(
          manager.resize(
            { threadId: tab.threadId, tabId: tab.tabId, viewport: setting },
            resourceAuthorization,
          ),
        );
        await authorize();
        await applySetting(tab, setting, authorize);
        if (!tab.desktop) {
          return {
            tabId: tab.tabId,
            setting,
            viewport: currentPageSize(tab) ?? UNATTACHED_FILL_VIEWPORT,
          };
        }
        const changed =
          tab.desktopResizeUndrawn || from?.width !== to?.width || from?.height !== to?.height;
        const remainingMs = () => Math.max(0, deadlineMs - performance.now());
        const within = <A>(promise: Promise<A>, ms: number) =>
          runPromise(
            Effect.promise(() => promise).pipe(
              Effect.timeoutOption(ms),
              Effect.map(Option.getOrNull),
            ),
          );
        // The desktop draws the new size after the session update; its page resize says it has.
        // Half the time left keeps room for the read, which runs even if nothing was drawn,
        // because a page can keep another size than the one asked for.
        let undrawn = false;
        if (changed) {
          // Electron resizes no hidden guest it does not paint; a pending capture makes the desktop paint it.
          let waiting = true;
          void (async () => {
            while (waiting && !tab.closing) {
              await tab.cdp.send("Page.captureScreenshot", DESKTOP_PAINT_CAPTURE);
            }
          })().catch(Function.constVoid);
          try {
            undrawn =
              (await within(
                drawn.then(() => true),
                Math.min(DESKTOP_RESIZE_WAIT_MS, remainingMs() / 2),
              )) === null;
          } finally {
            waiting = false;
          }
        }
        const changes = tab.desktopViewportChanges;
        const measured = await within(measureDesktopViewport(tab), remainingMs());
        // A window that does not paint, such as a minimized one, never draws the new size.
        // Fill asks for no size, so only a fixed one can be missed.
        tab.desktopResizeUndrawn =
          undrawn &&
          to !== null &&
          (measured?.width !== to.width || measured?.height !== to.height);
        if (tab.desktopResizeUndrawn) {
          throw new ServerBrowserPage.ServerBrowserOperationError({
            tag: "PreviewAutomationExecutionError",
            message:
              "The desktop did not draw the page at the new size. Show or restore the T3 Code window and try again.",
          });
        }
        // Only a read after the draw, with no page resize or load during it, measures this resize.
        return {
          tabId: tab.tabId,
          setting,
          ...(measured && tab.desktopViewportChanges === changes ? { viewport: measured } : {}),
        };
      }
      case "setColorScheme": {
        const { colorScheme } = input as PreviewAutomationSetColorSchemeInput;
        const snapshot = await runPromise(
          manager.adjust(
            { threadId: tab.threadId, tabId: tab.tabId, colorScheme },
            resourceAuthorization,
          ),
        );
        await authorize();
        await applyRendering(tab, snapshot, authorize);
        return { tabId: tab.tabId, colorScheme };
      }
      case "snapshot": {
        const snapshotInput = input as PreviewAutomationSnapshotInput | undefined;
        const rendering = {
          ...tab,
          renderScale: tab.desktop ? "display" : RENDER_SCALE,
          fullScreenshot: snapshotInput?.fullScreenshot,
          fullTree: snapshotInput?.fullTree,
          zoomFactor: previewViewportZoom(tab.page),
        } as const;
        const snapshot = await withScreencastsPaused<
          | PreviewAutomationSnapshot
          | PreviewAutomationSnapshotMetadata
          | PreviewAutomationSnapshotPixels
        >(
          tab,
          () =>
            snapshotInput?.pixelsRequired === false
              ? ServerBrowserPage.snapshotMetadata(rendering, authorize)
              : snapshotInput?.pageDetailsRequired === false
                ? ServerBrowserPage.snapshotPixels(rendering, authorize)
                : ServerBrowserPage.snapshot(rendering, authorize),
          authorize,
        );
        let complete = snapshot;
        // A screenshot-only snapshot has no page details to complete.
        if ("networkEntries" in snapshot) {
          // Any navigation the server heard start is recorded in full.
          if ((tab.desktop || tab.openerTabId !== undefined) && tab.navigationGeneration === 0) {
            await authorize();
            const earlier = await ServerBrowserPage.earlierRequests(tab.page, tab.networkEntries);
            if (earlier && tab.navigationGeneration === 0) tab.earlierRequests = earlier;
          }
          complete = {
            ...snapshot,
            networkEntries: [...tab.earlierRequests, ...snapshot.networkEntries].slice(
              -ServerBrowserPage.DIAGNOSTIC_BUFFER_LIMIT,
            ),
          };
        }
        const loadError = loadErrorOf(tab);
        return loadError ? { ...complete, url: loadError.url, loadError } : complete;
      }
      case "click": {
        // Time spent queued behind other work on this tab counts against the broker's deadline.
        const clickInput = {
          ...(input as PreviewAutomationClickInput),
          timeoutMs: Math.max(1, Math.floor(deadlineMs - performance.now())),
        };
        const pointer = pointerFor(tab, authorize);
        const human = humanInput(tab, deadlineMs);
        const point = await recordAction(tab, "click", () =>
          ServerBrowserPage.click(tab.page, clickInput, pointer, authorize, human),
        );
        if (pointer !== null || human !== undefined || clickInput.x !== undefined) {
          tab.pointerAt = point;
        }
        return undefined;
      }
      case "hover": {
        const hoverInput = {
          ...(input as PreviewAutomationHoverInput),
          timeoutMs: Math.max(1, Math.floor(deadlineMs - performance.now())),
        };
        const pointer = pointerFor(tab, authorize);
        const human = humanInput(tab, deadlineMs);
        const point = await recordAction(tab, "hover", () =>
          ServerBrowserPage.hover(tab.page, hoverInput, pointer, authorize, human),
        );
        if (pointer !== null || human !== undefined || hoverInput.x !== undefined) {
          tab.pointerAt = point;
        }
        return undefined;
      }
      case "select":
        return recordAction(tab, "select", () =>
          ServerBrowserPage.select(
            tab.page,
            {
              ...(input as PreviewAutomationSelectInput),
              timeoutMs: Math.max(1, Math.floor(deadlineMs - performance.now())),
            },
            authorize,
          ),
        );
      case "drag": {
        const point = await recordAction(tab, "drag", () =>
          ServerBrowserPage.drag(
            tab.page,
            {
              ...(input as PreviewAutomationDragInput),
              timeoutMs: Math.max(1, Math.floor(deadlineMs - performance.now())),
            },
            pointerFor(tab, authorize),
            authorize,
            humanInput(tab, deadlineMs),
          ),
        );
        if (point !== undefined) tab.pointerAt = point;
        return undefined;
      }
      case "upload":
        return recordAction(tab, "upload", () =>
          uploadFiles(tab, input as PreviewAutomationUploadInput, authorize),
        );
      case "type": {
        // As for click: typing stops at the broker's deadline instead of running on after the reply.
        const typeInput = {
          ...(input as PreviewAutomationTypeInput),
          timeoutMs: Math.max(1, Math.floor(deadlineMs - performance.now())),
        };
        // Paced typing runs for seconds; a person taking the tab stops it at the next key.
        const owned = async () => {
          await authorize();
          if (!tab.control.agentCanActNow(request.agentSessionId!))
            throw new BrowserControlInterrupted({
              message: "A human took control of this tab while it was typing.",
              reason: "humanControl",
            });
        };
        return recordAction(tab, "type", () =>
          ServerBrowserPage.type(tab.page, typeInput, owned, humanInput(tab, deadlineMs)),
        );
      }
      case "press":
        return recordAction(tab, "press", () =>
          ServerBrowserPage.press(
            tab.page,
            input as PreviewAutomationPressInput,
            authorize,
            timeoutMs,
          ),
        );
      case "scroll":
        return recordAction(tab, "scroll", () =>
          ServerBrowserPage.scroll(
            tab.page,
            input as PreviewAutomationScrollInput,
            authorize,
            humanInput(tab, deadlineMs),
            timeoutMs,
          ),
        );
      case "fillCredential":
        return fillInTab(tab, input as PreviewAutomationFillCredentialInput, authorize);
      case "saveSecret": {
        if (tab.desktop) throw saveSecretServerBrowserOnly();
        return recordAction(tab, "saveSecret", () =>
          saveSecret({
            tabId: PreviewTabId.make(tab.tabId),
            request: input as PreviewAutomationSaveSecretInput,
            protocolLogging,
            locate: (locator) => ServerBrowserPage.targetLocator(tab.page, { locator })!,
            beforeSave: authorize,
            save: (value) => runPromise(secrets.saveCaptured({ threadId: tab.threadId, value })),
          }),
        );
      }
      case "watchStart": {
        const input = decodeWatchStart({
          ...(request.input as object),
          tabId: tab.tabId,
        });
        if (tab.control.agentId !== request.agentSessionId)
          throw new PreviewWatchError({ reason: "ownership" });
        const generation = tab.control.generation;
        const navigation = tab.navigationGeneration;
        const fence = (): PreviewWatchError["reason"] | undefined => {
          if (tabs.get(tabKey(tab.threadId, tab.tabId)) !== tab || tab.closing) return "closed";
          if (tab.navigationGeneration !== navigation) return "navigation";
          if (
            tab.control.generation !== generation ||
            !tab.control.agentCanActNow(request.agentSessionId ?? "")
          )
            return "ownership";
          return undefined;
        };
        await resourceAuthorization();
        const cdp = await tab.page.context().newCDPSession(tab.page);
        const watchId = NodeCrypto.randomUUID();
        let cleanup: (() => Promise<void>) | undefined;
        const installed = Promise.withResolvers<void>();
        let cleanupTask: Promise<void> | undefined;
        const dispose = () =>
          (cleanupTask ??= (async () => {
            // A synchronous baseline can terminate before registration returns its disposer.
            await installed.promise;
            try {
              await cleanup?.();
            } finally {
              tab.watches.delete(watchId);
              await cdp.detach().catch(Function.constVoid);
            }
          })());
        let started: ReturnType<PageWatchStore["register"]>;
        try {
          started = watches.register(
            watchId,
            tab.threadId,
            {
              authorize: resourceAuthorization,
              fence,
              cleanup: dispose,
            },
            request.agentSessionId,
          );
        } catch (cause) {
          await cdp.detach().catch(Function.constVoid);
          throw cause;
        }
        tab.watches.add(watchId);
        try {
          try {
            cleanup = await installPageWatch({
              cdp,
              watchId,
              subscription: input.subscription,
              store: watches,
              authorize: resourceAuthorization,
            });
          } finally {
            installed.resolve();
          }
          await authorize();
          await watches.flush(watchId);
          return started;
        } catch (cause) {
          await watches.terminate(watchId, "subscription_failed").catch(Function.constVoid);
          await dispose().catch(Function.constVoid);
          throw cause;
        }
      }
      case "evaluate": {
        const evaluateInput = input as PreviewAutomationEvaluateInput;
        const world = evaluateInput.world ?? "main";
        const value = await ServerBrowserPage.evaluate(
          tab.page,
          tab.cdp,
          evaluateInput,
          // Time spent queued counts: the caller stops waiting at the request's deadline.
          Math.max(1, deadlineMs - performance.now()),
          authorize,
          world,
        );
        return { value, evaluatedIn: world };
      }
      case "waitFor":
        return ServerBrowserPage.waitFor(
          tab.page,
          input as PreviewAutomationWaitForInput,
          authorize,
        );
      case "recordingStart": {
        const recording = await startRecording(tab, authorize, resourceAuthorization, signal);
        return { tabId: tab.tabId, recording: true, startedAt: recording.startedAt };
      }
    }
  };

  // Grants are checked again as the result leaves.
  const authorizedOperation = async (
    request: PreviewAutomationRequest,
    authorize: () => Promise<void>,
    resourceAuthorization: () => Promise<void>,
    deadlineMs: number,
    signal: AbortSignal,
  ) => {
    const result = await runOperation(
      request,
      authorize,
      resourceAuthorization,
      deadlineMs,
      signal,
    );
    await authorize();
    return result;
  };

  const filledIn = (threadId: string) =>
    [...filledValues.values()]
      .filter((filled) => filled.threadId === threadId)
      .map((filled) => filled.values);
  const maskFilled = <A>(result: A, filled: ReadonlyArray<Set<string>>) => {
    const groups = [...new Set(filled)].filter((group) => group.size > 0);
    return maskFilledValues(
      result,
      groups.length === 1 ? groups[0]! : groups.flatMap((group) => [...group]),
    );
  };

  const handleRequest = Effect.fn("ServerBrowser.handleRequest")(
    function* (connectionId: string, request: PreviewAutomationRequest) {
      if (broker.requestAuthorization === undefined)
        return yield* new ServerBrowserPage.ServerBrowserOperationError({
          tag: "PreviewAutomationUnsupportedClientError",
          message: "Current preview invocation checks are unsupported.",
        });
      const authorization = yield* broker
        .requestAuthorization({
          clientId: SERVER_HOST_CLIENT_ID,
          connectionId,
          requestId: request.requestId,
        })
        .pipe(Effect.mapError(ServerBrowserPage.toOperationError));
      let answer: unknown;
      const perform = Effect.tryPromise({
        try: (signal) =>
          authorizedOperation(
            request,
            () => runPromise(authorization.dispatch),
            () =>
              runPromise(
                request.operation === "watchStart"
                  ? (authorization.watch ??
                      Effect.fail(
                        new OrchestratorMcpFailure({
                          code: "capability_denied",
                          message: "Watch continuation authority is unavailable.",
                        }),
                      ))
                  : authorization.resource,
              ),
            request.deadlineMs,
            signal,
          )
            .then((result) => (answer = result))
            .finally(() => markUsed(request)),
        catch: ServerBrowserPage.toOperationError,
      });
      if (request.operation !== "recordingStart") return yield* perform;
      // Running out of time aborts the start's signal, so it cannot record later.
      return yield* perform.pipe(
        Effect.timeoutOrElse({
          duration: request.timeoutMs,
          orElse: () =>
            answer === undefined
              ? Effect.fail(
                  new ServerBrowserPage.ServerBrowserOperationError({
                    tag: "PreviewAutomationTimeoutError",
                    message: "The recording start timed out.",
                    detail: { reason: "The start was cancelled and will not record." },
                  }),
                )
              : Effect.succeed(answer),
        }),
      );
    },
    (effect, connectionId, request) => {
      // A tab that closes during the request can still have its page text in the reply.
      const filled = filledIn(request.threadId);
      return effect.pipe(
        Effect.match({
          onSuccess: (result) => {
            // Piggyback the tab's current URL for action operations so handlers skip a follow-up status round trip.
            const reportPageUrl =
              request.operation !== "status" &&
              request.operation !== "open" &&
              request.operation !== "navigate" &&
              request.operation !== "snapshot" &&
              request.operation !== "recordingStop" &&
              request.operation !== "fillCredential" &&
              request.operation !== "saveSecret" &&
              request.operation !== "dialog" &&
              request.operation !== "close" &&
              request.operation !== "readPage" &&
              request.operation !== "watchStart" &&
              request.operation !== "watchStop";
            if (!reportPageUrl) return { ok: true as const, result };
            const resultTabId =
              request.operation !== "evaluate" &&
              typeof result === "object" &&
              result !== null &&
              "tabId" in result &&
              typeof result.tabId === "string"
                ? result.tabId
                : request.tabId;
            const tab =
              resultTabId === undefined
                ? latestThreadTab(request.threadId, request.agentSessionId)
                : tabs.get(tabKey(request.threadId, resultTabId));
            return {
              ok: true as const,
              result,
              pageUrl: tab ? statusUrlOf(tab, loadErrorOf(tab)) : null,
            };
          },
          onFailure: (error) => ({
            ok: false as const,
            error: {
              _tag: error.tag,
              message: error.message,
              ...(error.detail === undefined ? {} : { detail: error.detail }),
            },
          }),
        }),
        Effect.flatMap((outcome) =>
          broker.respond({
            clientId: SERVER_HOST_CLIENT_ID,
            connectionId,
            requestId: request.requestId,
            ...maskFilled(outcome, [...filled, ...filledIn(request.threadId)]),
          }),
        ),
        Effect.ignore,
      );
    },
  );

  const mirrorManagerEvent = ({ event, authorize = async () => {} }: PreviewManager.ServerEvent) =>
    Effect.promise(async () => {
      if (event.type === "opened" && event.snapshot.runtime === "server") {
        try {
          await ensureTab(event.snapshot, authorize);
        } catch {
          if (event.snapshot.automationOwner !== undefined)
            await runPromise(
              manager
                .close({ threadId: ThreadId.make(event.threadId), tabId: event.tabId })
                .pipe(Effect.ignore),
            );
        }
        return;
      }
      const key = tabKey(event.threadId, event.tabId);
      const tab = tabs.get(key);
      // A closed session is a closed page; a detached desktop page is not.
      if (event.type === "closed") heldControl.delete(key);
      if (event.type === "closed" && !tab && pendingTabs.has(key)) closedPendingTabs.add(key);
      if (event.type === "closed") {
        transfers.delete(event.tabId);
        tabAuthorizations.delete(key);
        filledValues.delete(key);
      }
      // A detached tab's session closing ends its holds too; nothing else could clear them.
      if (event.type === "closed" && !tab)
        for (const [scope, hold] of siteHolds.heldBy(event.tabId))
          if (hold.threadId === event.threadId) siteHolds.clear(scope, hold);
      if (!tab) return;
      if (event.type === "closed") {
        closedSessions.add(key);
        dropTab(tab, false);
        closedSessions.delete(key);
        return;
      }
      if (event.type === "resized") {
        const setting = event.snapshot.viewport ?? FILL_PREVIEW_VIEWPORT;
        // Desktop tabs record the setting at once, so status need not wait behind an agent action.
        if (tab.desktop) tab.setting = setting;
        await tab.control
          .system(async () => {
            await authorize();
            const applied = tab.desktop ? tab.desktopSetting : tab.setting;
            if (!viewportSettingsEqual(setting, applied))
              await applySetting(tab, setting, authorize);
            await applyRendering(tab, event.snapshot, authorize);
            const request = event.request;
            await authorize();
            if (request?.clear === "cookies") await tab.cdp.send("Network.clearBrowserCookies");
            await authorize();
            if (request?.clear === "cache") await tab.cdp.send("Network.clearBrowserCache");
            await authorize();
            if (request?.hardReload) {
              tab.pendingInitialRequestUrl = null;
              await leaveBusyPage(tab, tab.cdp);
              await tab.cdp.send("Page.reload", { ignoreCache: true });
            }
          })
          .catch((cause: unknown) =>
            runFork(Effect.logWarning("server preview could not apply a tab setting", { cause })),
          );
      }
    });

  const releaseViewerInput = async (viewer: ViewerState, session: CDPSession) => {
    for (const { key, code, keyCode } of viewer.pressedKeys.values()) {
      await session
        .send("Input.dispatchKeyEvent", {
          type: "keyUp",
          key,
          code,
          windowsVirtualKeyCode: keyCode,
        })
        .catch(Function.constVoid);
    }
    viewer.pressedKeys.clear();
    for (const [button, point] of viewer.pressedButtons) {
      await session
        .send("Input.dispatchMouseEvent", {
          type: "mouseReleased",
          button,
          ...point,
          buttons: 0,
          clickCount: 1,
        })
        .catch(Function.constVoid);
    }
    viewer.pressedButtons.clear();
    const press = viewer.selectPress;
    viewer.selectPress = null;
    if (press) releaseSelectHandle(viewer, session, press);
    withdrawSelectMenu(viewer);
  };

  const releaseSelectHandle = (viewer: ViewerState, session: CDPSession, objectId: string) => {
    if (objectId === viewer.selectPress || objectId === viewer.selectMenu?.objectId) return;
    void session.send("Runtime.releaseObject", { objectId }).catch(Function.constVoid);
  };

  const withdrawSelectMenu = (viewer: ViewerState) => {
    const offer = viewer.selectMenu;
    if (!offer) return;
    viewer.selectMenu = null;
    viewer.push({ _tag: "selectMenuClosed", id: offer.id });
    releaseSelectHandle(viewer, offer.session, offer.objectId);
  };

  // Chromium draws a select's popup outside the page, where the screencast never sees it, and on
  // a desktop host it is a native menu CDP cannot dismiss, so the press must not open it.
  const guardSelectPress = async (session: CDPSession, x: number, y: number) => {
    const { result } = await session.send("Runtime.evaluate", {
      expression: `(${GUARD_SELECT_AT_POINT_SCRIPT})(${x}, ${y}, ${SELECT_MENU_OPTION_LIMIT})`,
    });
    return result.objectId ?? null;
  };

  // Offered after the release, so options a page adds or replaces on mousedown or click count.
  const offerSelectMenu = async (session: CDPSession, viewer: ViewerState, objectId: string) => {
    const described = await session
      .send("Runtime.callFunctionOn", {
        objectId,
        functionDeclaration: OFFER_SELECT_MENU_SCRIPT,
        arguments: [{ value: SELECT_MENU_LABEL_LIMIT }, { value: SELECT_MENU_OPTION_LIMIT }],
        returnByValue: true,
      })
      .catch(() => null);
    const menu = described?.result.value as Omit<
      Extract<ServerBrowserViewerOutput, { _tag: "selectMenu" }>,
      "_tag" | "id"
    > | null;
    if (!menu) return;
    const previous = viewer.selectMenu;
    viewer.selectMenu = { id: NodeCrypto.randomUUID(), objectId, session };
    if (previous) releaseSelectHandle(viewer, previous.session, previous.objectId);
    viewer.push({ _tag: "selectMenu", id: viewer.selectMenu.id, ...menu });
  };

  const dispatchViewerInput = async (
    tab: ServerTab,
    session: CDPSession,
    viewer: ViewerState,
    raw: unknown,
    authorize: () => Promise<void>,
  ) => {
    await authorize();
    const message = asRecord(raw);
    if (!message) return;
    const modifiers = modifiersOf(message);
    switch (message.type) {
      case "mouse": {
        const action = message.action;
        const left = message.button === "left";
        if (left && action === "down") {
          const stale = viewer.selectPress;
          viewer.selectPress = null;
          if (stale) releaseSelectHandle(viewer, session, stale);
          if (!tab.dialog) {
            viewer.selectPress = await guardSelectPress(
              session,
              num(message.x),
              num(message.y),
            ).catch(() => null);
          }
        }
        const guarded = left && action === "down" ? viewer.selectPress : null;
        const type =
          action === "down" ? "mousePressed" : action === "up" ? "mouseReleased" : "mouseMoved";
        const button = ["none", "left", "middle", "right"].includes(String(message.button))
          ? (message.button as "none" | "left" | "middle" | "right")
          : "none";
        try {
          await session.send("Input.dispatchMouseEvent", {
            type,
            x: num(message.x),
            y: num(message.y),
            button,
            buttons: num(message.buttons),
            clickCount: num(message.clickCount, type === "mouseMoved" ? 0 : 1),
            modifiers,
            // A pressed button has the W3C default pressure, as a mouse in Chrome reports.
            ...(num(message.buttons) !== 0 || type === "mousePressed" ? { force: 0.5 } : {}),
          });
        } finally {
          if (guarded) {
            await session
              .send("Runtime.callFunctionOn", {
                objectId: guarded,
                functionDeclaration: "function () { this.stop(); }",
              })
              .catch(Function.constVoid);
          }
        }
        if (button !== "none") {
          if (action === "down")
            viewer.pressedButtons.set(button, { x: num(message.x), y: num(message.y) });
          else if (action === "up") viewer.pressedButtons.delete(button);
        }
        const press = left && action === "up" ? viewer.selectPress : null;
        if (press) {
          viewer.selectPress = null;
          await offerSelectMenu(session, viewer, press);
          releaseSelectHandle(viewer, session, press);
        }
        return;
      }
      case "wheel":
        // The offered options sit where the select was; a scroll moves it away from them.
        withdrawSelectMenu(viewer);
        await session.send("Input.dispatchMouseEvent", {
          type: "mouseWheel",
          x: num(message.x),
          y: num(message.y),
          deltaX: num(message.deltaX),
          deltaY: num(message.deltaY),
          modifiers,
        });
        return;
      case "key": {
        const key = typeof message.key === "string" ? message.key : "";
        const code = typeof message.code === "string" ? message.code : "";
        const text = typeof message.text === "string" ? message.text : undefined;
        if (message.action === "up") {
          await session.send("Input.dispatchKeyEvent", {
            type: "keyUp",
            key,
            code,
            modifiers,
            // Pages read keyup.keyCode too; Chrome sends the same code as on keydown.
            windowsVirtualKeyCode: num(
              message.keyCode,
              key.length === 1 ? key.toUpperCase().charCodeAt(0) : 0,
            ),
          });
          viewer.pressedKeys.delete(code || key);
          return;
        }
        const command = editingCommand(key, modifiers);
        const copying =
          !tab.desktop &&
          (command?.commands[0] === "copy" ||
            command?.commands[0] === "cut" ||
            (key === "Delete" && modifiers === 8));

        // Copy keys get disjoint millisecond windows so each frame's copy belongs to one key.
        if (copying)
          while (Date.now() <= tab.copyKeyedUntil) await sleepUntil(tab.copyKeyedUntil + 1);
        const since = Date.now();
        const keyCode = num(
          message.keyCode,
          key.length === 1 ? key.toUpperCase().charCodeAt(0) : 0,
        );
        await authorize();
        await session.send("Input.dispatchKeyEvent", {
          type: text ? "keyDown" : "rawKeyDown",
          key,
          code,
          modifiers,
          ...(text ? { text, unmodifiedText: text } : {}),
          ...command,
          windowsVirtualKeyCode: keyCode,
        });
        viewer.pressedKeys.set(code || key, { key, code, keyCode });
        if (!copying) return;
        const until = Date.now();
        tab.copyKeyedUntil = until;
        // A busy frame answers late; its read must not hold later input.
        const read = tab.copyReads.then(async () => {
          await authorize();
          const copied = await takeCopiedText(tab, since, until);
          await authorize();
          if (copied) viewer.push({ _tag: "clipboard", text: copied });
        });
        tab.copyReads = read.catch(Function.constVoid);
        return () => read;
      }
      case "text":
        if (typeof message.text === "string" && message.text.length > 0) {
          await session.send("Input.insertText", { text: graphemePrefix(message.text, 10_000) });
        }
        return;
      case "resize": {
        const width = Math.min(Math.round(num(message.width)), 3840);
        const height = Math.min(Math.round(num(message.height)), 2160);
        if (width < 100 || height < 100) return;
        viewer.requestedSize = { width, height, order: ++viewerResizeOrder };
        if (tab.setting._tag !== "fill") return;
        if (tab.desktop) {
          offerViewerSize(tab, { width, height });
          return;
        }
        const current = previewViewportSize(tab.page);
        if (current?.width === width && current.height === height) return;
        await resizeAgentViewport(
          tab.page,
          tab.cdp,
          { width, height },
          previewViewportZoom(tab.page),
        );
        await broadcastViewport(tab);
        return;
      }
      case "viewport": {
        const setting = decodeViewportSetting(message.setting);
        await runPromise(
          manager.resize(
            { threadId: tab.threadId, tabId: tab.tabId, viewport: setting },
            authorize,
          ),
        );
        await applySetting(tab, setting, authorize);
        return;
      }
      // A stalled navigation must not block a corrected URL or further viewer input; only the
      // bounded wait for a page script that never yields comes first.
      case "navigate":
        if (typeof message.url === "string") {
          const url = normalizePreviewUrl(message.url);
          tab.pendingInitialRequestUrl = null;
          await leaveBusyPage(tab, session);
          tab.control.trackUntilHandoff(
            settleOnAuth(tab, () => tab.page.goto(url, VIEWER_NAVIGATION_OPTIONS)),
          );
        }
        return;
      case "history":
        if (
          num(message.delta) < 0 &&
          !canGoBack(await tab.cdp.send("Page.getNavigationHistory").catch(() => null))
        )
          return;
        tab.pendingInitialRequestUrl = null;
        await leaveBusyPage(tab, session);
        tab.control.trackUntilHandoff(
          settleOnAuth(tab, () =>
            num(message.delta) < 0
              ? tab.page.goBack(VIEWER_NAVIGATION_OPTIONS)
              : tab.page.goForward(VIEWER_NAVIGATION_OPTIONS),
          ),
        );
        return;
      case "stopLoading": {
        const generation = tab.navigationGeneration;
        tab.stoppedGeneration = generation;
        await session.send("Page.stopLoading");
        // Stopping a committed document need not emit Playwright's load or requestfailed events.
        settleStoppedNavigation(tab, generation);
        return;
      }
      case "reload":
        tab.pendingInitialRequestUrl = null;
        if (tab.crash) {
          tab.control.trackUntilHandoff(
            tab.page.goto(tab.crashedUrl ?? tab.crash.url, VIEWER_NAVIGATION_OPTIONS),
          );
          return;
        }
        await leaveBusyPage(tab, session);
        if (message.ignoreCache === true) {
          await session.send("Page.reload", { ignoreCache: true });
          return;
        }
        tab.control.trackUntilHandoff(
          settleOnAuth(tab, () => tab.page.reload(VIEWER_NAVIGATION_OPTIONS)),
        );
        return;
      case "selectMenu": {
        const offer = viewer.selectMenu;
        if (!offer || message.id !== offer.id || typeof message.index !== "number") return;
        viewer.selectMenu = null;
        await session
          .send("Runtime.callFunctionOn", {
            objectId: offer.objectId,
            functionDeclaration: CHOOSE_SELECT_OPTION_SCRIPT,
            arguments: [{ value: message.index }],
            userGesture: true,
          })
          .catch(Function.constVoid);
        releaseSelectHandle(viewer, session, offer.objectId);
        return;
      }
      case "probe": {
        const x = num(message.x);
        const y = num(message.y);
        const result = await session.send("Runtime.evaluate", {
          expression: `(${EDITABLE_AT_POINT_SCRIPT})(${x}, ${y})`,
          returnByValue: true,
        });
        await authorize();
        viewer.push({ _tag: "probe", x, y, editable: result.result.value === true });
        return;
      }
    }
  };

  const attachViewer: ServerBrowser["Service"]["attachViewer"] = Effect.fn(
    "ServerBrowser.attachViewer",
  )(function* (input) {
    const authorize = input.authorize ?? (async () => {});
    const recheck = Effect.tryPromise({
      try: authorize,
      catch: (cause) => new ServerBrowserLaunchError({ cause }),
    });
    yield* recheck;
    const tab = yield* findTab(input.threadId, input.tabId);
    yield* recheck;
    const output = yield* Queue.make<ServerBrowserViewerOutput>({
      capacity: VIEWER_OUTPUT_LIMIT,
      strategy: "dropping",
    });
    const session = yield* Effect.acquireRelease(
      Effect.tryPromise({
        try: async () => {
          const session = await untilEnded(tab, tab.page.context().newCDPSession(tab.page));
          if (!session) throw new Error("The preview tab closed.");
          return session;
        },
        catch: (cause) =>
          tab.ended === "gone"
            ? new ServerBrowserTabNotFoundError({ threadId: input.threadId, tabId: input.tabId })
            : new ServerBrowserLaunchError({ cause }),
      }),
      (session) =>
        Effect.promise(() =>
          session
            .send("Page.stopScreencast")
            .catch(Function.constVoid)
            .then(() => session.detach())
            .catch(Function.constVoid),
        ),
    );
    yield* recheck;
    const quality = Math.min(100, Math.max(1, Math.round(input.quality)));
    // Chromium may drop the final frame during a burst; send a still when it settles.
    let framesInFlight = 0;
    let nextAckAt = 0;
    const ackTurn = () => {
      const ackAt = Math.max(Date.now(), nextAckAt);
      nextAckAt = ackAt + SCREENCAST_ACK_INTERVAL_MS;
      return sleepUntil(ackAt);
    };
    let mayHaveDropped = false;
    let motion = false;
    let slowStreak = 0;
    let fastStreak = 0;
    let downscaledAt = 0;
    const fullFrameSamples: Array<number> = [];
    const recordFullFrameBytes = (bytes: number) => {
      if (bytes <= 0) return;
      fullFrameSamples.push(bytes);
      if (fullFrameSamples.length > SCREENCAST_FULL_FRAME_WINDOW) fullFrameSamples.shift();
    };
    const medianFullFrameBytes = () => {
      if (fullFrameSamples.length === 0) return null;
      const sorted = [...fullFrameSamples].sort((a, b) => a - b);
      return sorted[Math.floor(sorted.length / 2)]!;
    };
    let lastFrameData: Buffer | null = null;
    let lastFrame: SentFrame | null = null;
    let receivedFrame: SentFrame | null = null;
    // A plain page can draw the same bytes at two sizes; the viewer still needs the second.
    const isDuplicateFrame = (data: Buffer, size: PageSize | null) =>
      data.byteLength > 0 &&
      lastFrameData !== null &&
      !sizesDiffer(size, lastFrame?.size) &&
      data.equals(lastFrameData);
    let screencastParams = Promise.resolve();
    let screencastScale = 1;
    let streamPaused = input.paused === true;
    let streamGeneration = 0;
    let settleTimer: ReturnType<typeof setTimeout> | null = null;
    let viewerClosed = false;
    let liveFrameGeneration = 0;
    let maxWidth = Math.max(1, Math.round(input.maxWidth));
    let maxHeight = Math.max(1, Math.round(input.maxHeight));
    const startScreencast = (scale: number) => {
      screencastScale = scale;
      screencastParams = screencastParams.then(async () => {
        if (tab.capturing > 0 || streamPaused || viewerClosed) return;
        await authorize();
        await session.send("Page.stopScreencast").catch(Function.constVoid);
        if (tab.capturing > 0 || streamPaused || viewerClosed) return;
        await authorize();
        await session
          .send("Page.startScreencast", {
            format: "jpeg",
            quality: screencastScale < 1 ? Math.min(quality, SCREENCAST_MOTION_QUALITY) : quality,
            maxWidth: Math.max(1, Math.round(maxWidth * screencastScale)),
            maxHeight: Math.max(1, Math.round(maxHeight * screencastScale)),
          })
          .catch(Function.constVoid);
      });
      return screencastParams;
    };
    // A failed recheck ends this viewer; the client reconnects with fresh access.
    const restartScreencast = (scale: number) =>
      void startScreencast(scale).catch(() => viewer.push({ _tag: "reconnect" }));
    const pushFrame = (data: Buffer, size: PageSize | null, ack: Effect.Effect<void>) => {
      if (isDuplicateFrame(data, size)) {
        runFork(ack);
        return "duplicate" as const;
      }
      const sent = { size, resized: sizesDiffer(size, lastFrame?.size) };
      const onReceived = () => {
        receivedFrame = sent;
      };
      if (Queue.offerUnsafe(output, { _tag: "frame", data, ack, onReceived })) {
        if (data.byteLength > 0) lastFrameData = data;
        lastFrame = sent;
        return "queued" as const;
      }
      runFork(ack);
      return "dropped" as const;
    };
    const scheduleSettle = () => {
      if (viewerClosed || streamPaused) return;
      if (settleTimer !== null) clearTimeout(settleTimer);
      settleTimer = setTimeout(() => {
        settleTimer = null;
        if (viewerClosed || streamPaused) return;
        if (framesInFlight > 0) {
          scheduleSettle();
          return;
        }
        slowStreak = 0;
        fastStreak = 0;
        if (!motion && !mayHaveDropped) return;
        mayHaveDropped = false;
        if (motion) {
          motion = false;
          restartScreencast(1);
        }
        void pushStill(true);
      }, SCREENCAST_SETTLE_MS);
    };
    // Full scale: a scaled capture would flash in every other viewer.
    const pushStill = async (crispRecovery: boolean) => {
      const requestedGeneration = liveFrameGeneration;
      const requestedStreamGeneration = streamGeneration;
      let captureGeneration = requestedGeneration;
      let size: PageSize | null = null;
      const data = await withCaptureLock(tab, async () => {
        if (
          viewerClosed ||
          streamPaused ||
          streamGeneration !== requestedStreamGeneration ||
          (!crispRecovery && liveFrameGeneration !== requestedGeneration)
        ) {
          return null;
        }
        await authorize();
        captureGeneration = liveFrameGeneration;
        size = tab.announcedSize;
        return ServerBrowserPage.captureViewport(session, {
          format: "jpeg",
          quality,
          timeoutMs: VIEWER_STILL_TIMEOUT_MS,
          ...(tab.dialog === null ? { maxWidth, maxHeight } : {}),
        });
      }).catch(() => null);
      if (viewerClosed || streamPaused || streamGeneration !== requestedStreamGeneration || !data) {
        return;
      }
      if (liveFrameGeneration !== captureGeneration) {
        if (crispRecovery) {
          if (settleTimer !== null) {
            mayHaveDropped = true;
          } else {
            void pushStill(true);
          }
        }
        return;
      }
      const buffer = Buffer.from(data, "base64");
      if (buffer.byteLength > 0) {
        if (crispRecovery) fullFrameSamples.length = 0;
        recordFullFrameBytes(buffer.byteLength);
      }
      if (pushFrame(buffer, size, Effect.void) === "dropped" && !crispRecovery) {
        mayHaveDropped = true;
        scheduleSettle();
      }
    };
    const refusedButtons = new Set<unknown>();
    let recovering = false;
    // A press aimed at a picture of another page size would land on something else. Its release
    // is refused with it, and moves and scrolls still pass, since they can make the page repaint.
    const refusesPress = (message: Record<string, unknown>, aimedAt: SentFrame | null) => {
      if (message.type !== "mouse") return false;
      if (message.action === "up") return refusedButtons.delete(message.button);
      if (message.action !== "down") return false;
      const current = currentPageSize(tab);
      // Chromium can draw the old content once at the new size, then always draws again.
      const transitional = aimedAt?.resized === true && aimedAt !== lastFrame;
      if (!transitional && !sizesDiffer(aimedAt?.size, current)) {
        refusedButtons.delete(message.button);
        return false;
      }
      refusedButtons.add(message.button);
      // Chromium can draw no frame after a resize, and an idle page never sends another.
      if (sizesDiffer(lastFrame?.size, current) && !recovering) {
        recovering = true;
        void pushStill(true).finally(() => {
          recovering = false;
        });
      }
      return true;
    };
    const viewer: ViewerState = {
      authorize,
      id: NodeCrypto.randomUUID(),
      sessionId: input.sessionId,
      canOperate: input.canOperate,
      pressedKeys: new Map(),
      pressedButtons: new Map(),
      selectPress: null,
      selectMenu: null,
      push: (next) => {
        // Dropped frames must still release Chromium.
        if (Queue.offerUnsafe(output, next)) return;
        if (next._tag === "frame") {
          runFork(next.ack);
          if (!viewerClosed && !streamPaused) {
            mayHaveDropped = true;
            if (settleTimer === null) scheduleSettle();
          }
        }
        // State a stalled viewer cannot miss compacts its backlog. It runs
        // synchronously so an older compaction can never land after a newer one.
        else if (
          [
            "gone",
            "reconnect",
            "control",
            "controlFailed",
            "viewport",
            "fileChooser",
            "selectMenu",
            "selectMenuClosed",
          ].includes(next._tag)
        ) {
          const dropped = runSyncExit(Queue.clear(output));
          if (dropped._tag === "Failure") return;
          const items = [...dropped.value, next];
          // Without its latest size and control the viewer cannot map input at all.
          const state = (["control", "viewport"] as const).flatMap(
            (tag) => items.findLast((item) => item._tag === tag) ?? [],
          );
          // Everything else is one-time; if it no longer fits, the oldest goes first.
          const rest = items.filter(
            (item) => item._tag !== "frame" && item._tag !== "control" && item._tag !== "viewport",
          );
          for (const item of [...rest.slice(state.length - VIEWER_OUTPUT_LIMIT), ...state])
            Queue.offerUnsafe(output, item);
          let droppedFrame = false;
          for (const item of dropped.value) {
            if (item._tag === "frame") {
              droppedFrame = true;
              lastFrameData = null;
              runFork(item.ack);
            }
          }
          if (droppedFrame && !viewerClosed && !streamPaused) {
            mayHaveDropped = true;
            if (settleTimer === null) scheduleSettle();
          }
        }
      },
      pause: () => {
        screencastParams = screencastParams.then(() =>
          session.send("Page.stopScreencast").then(Function.constVoid, Function.constVoid),
        );
        return screencastParams;
      },
      resume: () => startScreencast(screencastScale),
      paused: streamPaused,
      leaving: false,
      requestedSize: null,
    };
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        if (tab.threadId !== input.threadId) return viewer.push({ _tag: "gone" });
        const key = tabKey(tab.threadId, tab.tabId);
        const held = heldControl.get(key);
        if (
          held?.viewerId === tab.control.controller &&
          held?.sessionId === viewer.sessionId &&
          viewer.canOperate
        ) {
          viewer.id = held.viewerId;
          heldControl.delete(key);
        }
        tab.viewers.add(viewer);
        if (tab.ended) viewer.push({ _tag: tab.ended });
        syncPainting(tab);
        if (!viewer.paused) tab.onViewerActive?.();
        reportLiveTabs();
      }),
      () =>
        Effect.promise(async () => {
          viewer.leaving = true;
          const leaving = tab.control.disconnect(viewer.id, async () => {
            await releaseViewerInput(viewer, session);
            viewer.requestedSize = null;
            // Without an agent, a returning viewer controls the tab at once and would resize it back.
            if (!tab.desktop && tab.control.agentId !== null) await dropViewerSize(tab);
          });
          // This cleanup waits for the answer, so the viewers who can give it hear first.
          if (tab.dialog) {
            broadcastControl(tab);
            reportLiveTabs();
          }
          await leaving;
          tab.viewers.delete(viewer);
          syncPainting(tab);
          if (tab.desktop && !tab.closing) await applySetting(tab, tab.setting);
          resumeHumanControl(tab);
          broadcastControl(tab);
          reportLiveTabs();
        }),
    );
    if (input.canOperate && tab.control.agentId === null && tab.control.controller === null) {
      yield* Effect.tryPromise({
        try: () =>
          untilEnded(
            tab,
            settleOnDialog(tab, tab.control.take(viewer.id, authorize)).catch((cause) => {
              // A tab that closes first refuses control; the viewer still attaches to hear that it ended.
              if (!tab.ended) throw cause;
            }),
          ),
        catch: (cause) => new ServerBrowserLaunchError({ cause }),
      });
    } else resumeHumanControl(tab);
    broadcastControl(tab);
    pushFileChooser(tab);
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        viewerClosed = true;
        if (settleTimer !== null) clearTimeout(settleTimer);
        settleTimer = null;
      }),
    );
    session.on("Page.screencastFrame", (frame) => {
      if (viewerClosed || streamPaused) {
        void session
          .send("Page.screencastFrameAck", { sessionId: frame.sessionId })
          .catch(Function.constVoid);
        return;
      }
      const hadInFlight = framesInFlight > 0;
      framesInFlight += 1;
      const data = Buffer.from(frame.data, "base64");
      const { deviceWidth, deviceHeight } = frame.metadata;
      // A desktop's metadata ignores its page zoom, so its frames take the size last measured.
      const size = tab.desktop
        ? currentPageSize(tab)
        : deviceWidth && deviceHeight
          ? { width: deviceWidth, height: deviceHeight }
          : null;
      const ack = Effect.promise(() =>
        ackTurn().then(() => {
          framesInFlight -= 1;
          return session
            .send("Page.screencastFrameAck", { sessionId: frame.sessionId })
            .catch(Function.constVoid);
        }),
      );
      liveFrameGeneration += 1;
      // Set before the duplicate return: Chromium may drop the changed frame behind a duplicate.
      if (hadInFlight) mayHaveDropped = true;
      if (isDuplicateFrame(data, size)) {
        runFork(ack);
        if (!motion || settleTimer === null) scheduleSettle();
        return;
      }
      if (screencastScale >= 1 && data.byteLength > 0) {
        recordFullFrameBytes(data.byteLength);
      }
      if (pushFrame(data, size, ack) === "dropped") mayHaveDropped = true;
      scheduleSettle();
    });
    void broadcastViewport(tab).catch(Function.constVoid);
    if (!streamPaused) {
      const generationBeforeStart = liveFrameGeneration;
      yield* Effect.tryPromise({
        try: () => untilEnded(tab, startScreencast(1)),
        catch: (cause) => new ServerBrowserLaunchError({ cause }),
      });
      // An idle page does not repaint for a new screencast, so the viewer
      // starts from a still unless a live frame beat it.
      if (!viewerClosed && !streamPaused && liveFrameGeneration === generationBeforeStart) {
        yield* Effect.forkScoped(Effect.promise(() => pushStill(false)));
      }
    }
    const setPaused: ServerBrowserViewer["setPaused"] = Effect.fn("ServerBrowser.setPaused")(
      (paused: boolean) =>
        Effect.promise(async () => {
          if (viewerClosed || streamPaused === paused) return;
          streamPaused = paused;
          viewer.paused = paused;
          syncPainting(tab);
          if (!paused) tab.onViewerActive?.();
          streamGeneration += 1;
          const currentStreamGeneration = streamGeneration;
          if (paused) {
            if (settleTimer !== null) {
              clearTimeout(settleTimer);
              settleTimer = null;
            }
            motion = false;
            mayHaveDropped = false;
            slowStreak = 0;
            fastStreak = 0;
            downscaledAt = 0;
            fullFrameSamples.length = 0;
            screencastScale = 1;
            lastFrameData = null;
            const stopping = viewer.pause();
            const releasing =
              tab.control.controller === viewer.id
                ? tab.control
                    .human(viewer.id, () => releaseViewerInput(viewer, session), authorize)
                    .catch(Function.constVoid)
                : Promise.resolve();
            await Promise.all([stopping, releasing]);
            return;
          }
          lastFrameData = null;
          const generationBeforeStart = liveFrameGeneration;
          await startScreencast(1).catch(() => viewer.push({ _tag: "reconnect" }));
          if (
            !viewerClosed &&
            !streamPaused &&
            streamGeneration === currentStreamGeneration &&
            liveFrameGeneration === generationBeforeStart
          ) {
            void pushStill(false);
          }
        }),
    );
    const setFrameCap: ServerBrowserViewer["setFrameCap"] = Effect.fn("ServerBrowser.setFrameCap")(
      (nextWidth: number, nextHeight: number) =>
        Effect.promise(async () => {
          nextWidth = Math.max(1, Math.round(nextWidth));
          nextHeight = Math.max(1, Math.round(nextHeight));
          if (viewerClosed || (nextWidth === maxWidth && nextHeight === maxHeight)) return;
          maxWidth = nextWidth;
          maxHeight = nextHeight;
          if (!motion) fullFrameSamples.length = 0;
          if (streamPaused) return;
          const currentStreamGeneration = streamGeneration;
          const generationBeforeStart = liveFrameGeneration;
          await startScreencast(screencastScale);
          if (
            !viewerClosed &&
            !streamPaused &&
            streamGeneration === currentStreamGeneration &&
            liveFrameGeneration === generationBeforeStart
          ) {
            void pushStill(false);
          }
        }),
    );
    const prepareInput = Effect.fnUntraced(function* (raw: unknown) {
      const message = normalizeViewerInput(raw);
      // Read before the input queues, while it is still the picture the viewer aimed at.
      const aimedAt = receivedFrame;
      if (tab.threadId !== input.threadId || !viewer.canOperate || !message) return Effect.void;
      const lane =
        message.type === "dialog"
          ? "dialog"
          : message.type === "takeControl" || message.type === "releaseControl"
            ? "control"
            : "action";
      const release = tab.control.reserveInput(Buffer.byteLength(encodeInputJson(message)), lane);
      if (release === null) return yield* new BrowserInputOverloaded({});
      const controlGeneration = lane === "control" ? tab.control.generation : null;
      const inputAdmission =
        lane === "control"
          ? null
          : {
              dialog: message.type === "dialog" ? tab.dialog : null,
              controller: tab.control.controller,
              generation: tab.control.generation,
            };
      const assertCurrentInput = () => {
        if (
          !inputAdmission ||
          inputAdmission.controller !== viewer.id ||
          tab.control.controller !== viewer.id ||
          tab.control.generation !== inputAdmission.generation ||
          (message.type === "dialog" &&
            (!inputAdmission.dialog || tab.dialog !== inputAdmission.dialog))
        ) {
          throw new BrowserControlInterrupted();
        }
      };
      // The promise owns the reservation even if its observing Effect is
      // interrupted: native work and queued closures may still be draining.
      const work = (async () => {
        try {
          if (lane === "action") {
            const authorizeInput = async () => {
              await authorize();
              assertCurrentInput();
            };
            const dispatch = async (input: Record<string, unknown>) => {
              await dispatchViewerInput(tab, session, viewer, input, authorizeInput);
            };
            if (
              message.type === "mouse" &&
              message.action === "move" &&
              message.button === "none" &&
              message.buttons === 0
            ) {
              await tab.control.humanLatest(
                viewer.id,
                `hover:${modifiersOf(message)}`,
                message,
                dispatch,
              );
            } else if (message.type === "wheel") {
              // Keep reversals separate so scrolling at an edge behaves as if unmerged.
              await tab.control.humanLatest(
                viewer.id,
                `wheel:${num(message.x)}:${num(message.y)}:${modifiersOf(message)}:${Math.sign(num(message.deltaX))}:${Math.sign(num(message.deltaY))}`,
                message,
                dispatch,
                (waiting, next) => ({
                  ...next,
                  deltaX: num(waiting.deltaX) + num(next.deltaX),
                  deltaY: num(waiting.deltaY) + num(next.deltaY),
                }),
              );
            } else {
              const copyRead = await tab.control.human(
                viewer.id,
                async () =>
                  refusesPress(message, aimedAt)
                    ? undefined
                    : dispatchViewerInput(tab, session, viewer, message, authorize),
                async () => {
                  await authorize();
                  assertCurrentInput();
                  await authorize();
                },
              );
              await copyRead?.();
            }
            return;
          }
          await authorize();
          if (controlGeneration !== null && tab.control.generation !== controlGeneration)
            throw new BrowserControlInterrupted();
          if (inputAdmission) assertCurrentInput();
          if (message.type === "takeControl") {
            const taking = tab.control.take(viewer.id, authorize, () => broadcastControl(tab));
            await taking;
            pushFileChooser(tab);
          } else if (message.type === "releaseControl") {
            const releasing = tab.control.release(viewer.id, async () => {
              await releaseViewerInput(viewer, session);
              viewer.requestedSize = null;
              await dropViewerSize(tab);
            });
            broadcastControl(tab);
            await releasing;
            // The release answers once its hold is verified or kept.
            await settleSiteHold(tab, "release").catch(Function.constVoid);
          } else if (
            message.type === "dialog" &&
            tab.control.controller === viewer.id &&
            typeof message.accept === "boolean"
          ) {
            await authorize();
            assertCurrentInput();
            await resolveDialog(tab, {
              accept: message.accept,
              ...(typeof message.dialogId === "string" ? { dialogId: message.dialogId } : {}),
              ...(typeof message.promptText === "string" ? { promptText: message.promptText } : {}),
              ...(typeof message.authChallengeId === "string"
                ? { authChallengeId: message.authChallengeId }
                : {}),
              ...(typeof message.username === "string" ? { username: message.username } : {}),
              ...(typeof message.password === "string" ? { password: message.password } : {}),
            });
          } else {
            const copyRead = await tab.control.human(
              viewer.id,
              () => dispatchViewerInput(tab, session, viewer, message, authorize),
              authorize,
            );
            await copyRead?.();
          }
        } catch {
          if (message.type === "takeControl" || message.type === "releaseControl")
            viewer.push({
              _tag: "controlFailed",
              action: message.type === "takeControl" ? "take" : "release",
            });
          broadcastControl(tab);
        } finally {
          release();
        }
      })();
      return Effect.promise(() => work);
    });
    const reportDelivery: NonNullable<ServerBrowserViewer["reportDelivery"]> = (sample) => {
      if (viewerClosed || streamPaused) return;
      if (sample === null) {
        slowStreak = 0;
        fastStreak = 0;
        return;
      }
      const { bytes, transferMs } = sample;
      if (!Number.isFinite(bytes) || bytes <= 0 || !Number.isFinite(transferMs) || transferMs < 0) {
        return;
      }
      if (!motion) {
        const baselineBytes = medianFullFrameBytes() ?? bytes;
        const predictedFullMs = (baselineBytes * transferMs) / bytes;
        if (predictedFullMs > SCREENCAST_DOWNSCALE_THRESHOLD_MS) {
          slowStreak += 1;
          if (slowStreak >= SCREENCAST_DOWNSCALE_STREAK) {
            motion = true;
            downscaledAt = Date.now();
            slowStreak = 0;
            fastStreak = 0;
            restartScreencast(0.5);
            scheduleSettle();
          }
        } else {
          slowStreak = 0;
        }
        return;
      }
      const baselineBytes = medianFullFrameBytes();
      if (baselineBytes === null) return;
      const predictedFullMs = (baselineBytes * transferMs) / bytes;
      if (predictedFullMs < SCREENCAST_RECOVER_THRESHOLD_MS) {
        fastStreak += 1;
        if (
          fastStreak >= SCREENCAST_RECOVER_STREAK &&
          Date.now() - downscaledAt >= SCREENCAST_DOWNSCALE_MIN_DWELL_MS
        ) {
          motion = false;
          mayHaveDropped = true;
          slowStreak = 0;
          fastStreak = 0;
          restartScreencast(1);
          scheduleSettle();
        }
      } else {
        fastStreak = 0;
      }
    };
    return {
      output,
      setPaused,
      setFrameCap,
      reportDelivery,
      isDownscaled: () => motion,
      input: (raw: unknown) => prepareInput(raw).pipe(Effect.flatten),
      enqueueInput: (raw: unknown) =>
        prepareInput(raw).pipe(
          Effect.flatMap((work) => work.pipe(Effect.forkScoped, Effect.asVoid)),
        ),
    } satisfies ServerBrowserViewer;
  });

  // Subscribe before forking: a forked stream subscribes only once it runs, so a tab opened
  // right after startup would publish its `opened` event to no one and never load.
  const managerEvents = yield* manager.subscribeServerEvents;
  yield* Stream.fromSubscription(managerEvents).pipe(
    Stream.runForEach(mirrorManagerEvent),
    Effect.forkScoped,
  );
  const markDelegateSettled = (threadId: ThreadId) => {
    const settledAt = Date.now();
    for (const pending of pendingTabs.values()) {
      if (pending.threadId === threadId) pending.delegateSettledAt = settledAt;
    }
    for (const tab of tabs.values()) {
      if (tab.threadId === threadId && tab.working === 0 && tab.delegateSettledAt === null) {
        tab.delegateSettledAt = settledAt;
      }
    }
  };
  yield* orchestrator.streamDomainEvents.pipe(
    Stream.runForEach((event) =>
      Effect.gen(function* () {
        if (event.type === "thread.deleted" || event.type === "thread.archived") {
          watches.terminateThread(event.threadId, "thread_deleted");
          return;
        }
        if (event.type === "thread.unsettled") {
          for (const pending of pendingTabs.values()) {
            if (pending.threadId === event.threadId) {
              pending.settled = false;
              pending.delegateSettledAt = null;
            }
          }
          for (const tab of tabs.values()) {
            if (tab.threadId === event.threadId) tab.delegateSettledAt = null;
          }
          return;
        }
        if (event.type !== "thread.settled") return;
        if (isResumableDelegate(event.payload)) {
          const parentThreadId = event.payload.lineage.parentThreadId;
          const parentEnded =
            parentThreadId !== null &&
            isThreadEnded(
              yield* orchestrator
                .getThreadShell(parentThreadId)
                .pipe(Effect.orElseSucceed(() => null)),
            );
          if (!parentEnded) {
            markDelegateSettled(event.threadId);
            return;
          }
        }
        for (const pending of pendingTabs.values()) {
          if (pending.threadId === event.threadId) pending.settled = true;
        }
        for (const tab of tabs.values()) {
          if (tab.desktop !== null || !isReclaimableAgentTab(tab)) continue;
          if (
            tab.threadId === event.threadId ||
            (tab.delegateSettledAt !== null &&
              (tab.parentThreadId === event.threadId || tab.rootThreadId === event.threadId))
          ) {
            dropTab(tab, true);
          }
        }
      }),
    ),
    Effect.forkScoped,
  );
  // Whoever runs the server learns the fix before anyone opens a tab.
  if (
    !PreviewBrowserHost.sandboxDisabled(yield* HostProcess.Environment) &&
    (yield* PreviewBrowserHost.sandboxBlocked)
  ) {
    yield* Effect.logWarning(
      `This host blocks the sandbox T3's browser runs in, so browser tabs and HTML previews will not start. Run \`${setupCommand}\` once to allow it.`,
    );
  }

  yield* desktopChannel.detached.pipe(
    Stream.runForEach((key) =>
      Effect.sync(() => {
        const id = tabKey(key.threadId, key.tabId);
        const crashed = crashedPages.get(id);
        if (crashed) Deferred.doneUnsafe(crashed, Effect.void);
        crashedPages.delete(id);
        const tab = tabs.get(id);
        if (tab?.desktop) dropTab(tab, false);
      }),
    ),
    Effect.forkScoped,
  );
  // The desktop keeps the tabs an agent uses focused until its turn ends, not just per command.
  yield* Stream.fromSubscription(agentTurns).pipe(
    Stream.runForEach((change) => desktopChannel.turn(change.threadId, change.active)),
    Effect.forkScoped,
  );
  // Reconnect returned pages immediately so all clients keep receiving URL and title changes.
  yield* desktopChannel.attached.pipe(
    Stream.runForEach((key) =>
      Effect.gen(function* () {
        if (tabs.has(tabKey(key.threadId, key.tabId))) return;
        const { sessions } = yield* manager.list({ threadId: ThreadId.make(key.threadId) });
        const snapshot = sessions.find(
          (session) => session.tabId === key.tabId && session.runtime === "server",
        );
        if (snapshot) yield* Effect.promise(() => ensureTab(snapshot).catch(Function.constVoid));
      }).pipe(Effect.ignore),
    ),
    Effect.forkScoped,
  );
  yield* Effect.sync(() => {
    closeIdleAgentTabs();
    stopUnwatchedTabs();
  }).pipe(Effect.repeat(Schedule.spaced(IDLE_SWEEP_INTERVAL)), Effect.forkScoped);
  const hostSession = broker
    .connect(
      {
        clientId: SERVER_HOST_CLIENT_ID,
        environmentId,
        supportedOperations: [...PREVIEW_AUTOMATION_SERVER_OPERATIONS],
      },
      { preferred: true },
    )
    .pipe(
      Effect.flatMap((events) =>
        events.pipe(
          Stream.runForEach((event) => {
            if (event.type === "connected") {
              hostConnectionId = event.connectionId;
              return Effect.sync(reportLiveTabs);
            }
            return handleRequest(event.connectionId, event.request).pipe(
              Effect.forkScoped,
              Effect.asVoid,
            );
          }),
        ),
      ),
    );
  // The broker disconnects timed-out hosts, including slow first installs. Reconnect.
  yield* hostSession.pipe(
    Effect.exit,
    Effect.andThen(Effect.sleep(HOST_RECONNECT_DELAY)),
    Effect.forever,
    Effect.forkScoped,
  );
  yield* Effect.addFinalizer(() =>
    Effect.promise(async () => {
      await contexts.close();
    }),
  );

  const clearProfile = (profileId: string) =>
    Effect.tryPromise({
      try: async () => {
        await cookieMirror.discard(profileId);
        await contexts.clearProfile(profileId);
      },
      catch: (cause) => new PreviewClearProfileError({ profileId, cause }),
    });

  const loginCookies = new ServerLoginCookies(cookieMirror, {
    find: (profileId) => availableProfiles().find((profile) => profile.id === profileId),
  });
  const isOrchestratorMcpFailure = Schema.is(OrchestratorMcpFailure);
  // Causes may quote cookie values, so only refusals keep their own message.
  const loginCookieCall = <A>(run: () => Promise<A>) =>
    Effect.tryPromise({
      try: run,
      catch: (cause) =>
        isOrchestratorMcpFailure(cause)
          ? cause
          : new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The browser could not read or write this profile's cookies.",
            }),
    });

  return ServerBrowser.of({
    readWatch: Effect.fn("ServerBrowser.readWatch")(function* (input, authorizeReader) {
      const context = yield* Effect.context<Effect.Services<typeof authorizeReader>>();
      const filled = filledIn(input.threadId);
      return yield* Effect.tryPromise({
        try: (signal) =>
          watches.read(
            input,
            async () => {
              const result = await Effect.runPromiseWith(context)(Effect.result(authorizeReader));
              if (result._tag === "Failure") throw result.failure;
            },
            signal,
          ),
        catch: (cause) =>
          isWatchReadFailure(cause)
            ? cause
            : new PreviewWatchError({ reason: "subscription_failed" }),
      }).pipe(Effect.map((result) => maskFilled(result, [...filled, ...filledIn(input.threadId)])));
    }),
    maskFilled: (threadId, result) => maskFilled(result, filledIn(threadId)),
    mirrorResets: Stream.fromPubSub(mirrorResets),
    mirrorCookies: Effect.fn("ServerBrowser.mirrorCookies")((batch) =>
      Effect.tryPromise({
        try: async () => {
          if (catalogRead._tag === "Failure")
            throw new Error("Mirrored profile catalog unavailable.");
          if (batch.mutations.length > 0) {
            const context = await cookieMirror.apply(batch);
            if (context) mirroredContexts.set(context, batch.profile.id);
          }
          await catalog.put(batch.profile);
          mirroredProfiles.set(batch.profile.id, batch.profile);
        },
        catch: () => new CookieMirrorError({ reason: "unavailable" }),
      }),
    ),
    authorizeViewer: Effect.fn("ServerBrowser.authorizeViewer")(function* (resource) {
      const current = yield* manager.list({ threadId: resource.threadId });
      if (
        resource.environmentId !== environmentId ||
        resource.serverEpoch !== current.serverEpoch ||
        !current.sessions.some(
          (session) => session.tabId === resource.tabId && session.runtime === "server",
        )
      )
        return yield* new ServerBrowserTabNotFoundError({
          threadId: resource.threadId,
          tabId: resource.tabId,
        });
    }),
    attachViewer,
    clearProfile,
    loginCookies: {
      check: (profileId) => loginCookieCall(async () => loginCookies.check(profileId)),
      export: (input) => loginCookieCall(() => loginCookies.export(input)),
      import: (input) => loginCookieCall(() => loginCookies.import(input)),
    },
    profileReporter,
    openDownload,
    inspectDownload: Effect.fn("ServerBrowser.inspectDownload")((resource, authorize) =>
      nativeDownload(resource, authorize).pipe(Effect.asVoid),
    ),
    readDownloadBlock: Effect.fn("ServerBrowser.readDownloadBlock")((resource, offset, authorize) =>
      nativeDownload(resource, authorize, offset),
    ),
    answerFileChooser,
  });
});

export const layer = Layer.effect(ServerBrowser, make);
