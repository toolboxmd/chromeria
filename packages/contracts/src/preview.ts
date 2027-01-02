import * as Schema from "effect/Schema";
import {
  EnvironmentId,
  NonNegativeInt,
  PositiveInt,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { BROWSER_PROFILE_MAX_COUNT, BrowserProfile, BrowserProfileId } from "./browserProfile.ts";

export const PREVIEW_URL_MAX_LENGTH = 2_048;
export const CONFIGURED_LOCAL_SERVER_URLS_MAX_ITEMS = 32;

const Url = TrimmedNonEmptyString.check(Schema.isMaxLength(PREVIEW_URL_MAX_LENGTH));

export const ConfiguredLocalServerUrls = Schema.Array(Url).check(
  Schema.isMaxLength(CONFIGURED_LOCAL_SERVER_URLS_MAX_ITEMS),
);
export const PREVIEW_TITLE_MAX_LENGTH = 512;
export const truncatePreviewTitle = (title: string) => {
  const cut = title.slice(0, PREVIEW_TITLE_MAX_LENGTH).replace(/[\uD800-\uDBFF]$/u, "");
  // Regional indicators pair from the start of a run, so an odd run before the cut splits a flag.
  const indicators = /\p{RI}+$/u.exec(cut)?.[0].length ?? 0;
  return indicators % 4 === 2 && /^\p{RI}/u.test(title.slice(cut.length)) ? cut.slice(0, -2) : cut;
};

const Title = Schema.String.check(Schema.isMaxLength(PREVIEW_TITLE_MAX_LENGTH));

export const HtmlPreviewColor = Schema.String.check(
  Schema.isMaxLength(96),
  Schema.isPattern(
    /^(?:#[\da-f]{3,8}|[a-z]+|(?:rgba?|hsla?|oklch|oklab|lch|lab|hwb|color)\([a-z\d.,%+ /-]+\))$/i,
  ),
);
export const HtmlPreviewTheme = Schema.Struct({
  appearance: Schema.Literals(["dark", "light"]),
  colors: Schema.Record(
    Schema.String.check(Schema.isPattern(/^--[a-z0-9-]{1,40}$/)),
    HtmlPreviewColor,
  ).check(Schema.makeFilter((colors) => Object.keys(colors).length <= 48)),
});
export type HtmlPreviewTheme = typeof HtmlPreviewTheme.Type;

export const PreviewTabId = TrimmedNonEmptyString.check(Schema.isMaxLength(128));
export type PreviewTabId = typeof PreviewTabId.Type;

/** Server epoch plus tab identity fence viewers from a later process or opening. */
const closedViewerInput = <F extends Schema.Struct.Fields>(fields: F) =>
  Schema.StructWithRest(Schema.Struct(fields), [Schema.Record(Schema.String, Schema.Unknown)])
    .check(
      Schema.makeFilter(
        (value) =>
          Object.keys(value).every((key) => Object.hasOwn(fields, key)) ||
          "Unknown preview viewer option.",
      ),
    )
    .pipe(Schema.decodeTo(Schema.Struct(fields)));
export const PreviewViewerResource = closedViewerInput({
  type: Schema.Literal("preview"),
  environmentId: EnvironmentId,
  threadId: ThreadId,
  tabId: PreviewTabId,
  serverEpoch: TrimmedNonEmptyString.check(Schema.isMaxLength(128)),
});
export type PreviewViewerResource = typeof PreviewViewerResource.Type;
export const PreviewViewerOpenInput = closedViewerInput({
  viewerId: Schema.optionalKey(Schema.String.check(Schema.isPattern(/^[0-9a-f-]{36}$/))),
  resource: PreviewViewerResource,
  operation: Schema.Literals(["view", "control"]),
});
export type PreviewViewerOpenInput = typeof PreviewViewerOpenInput.Type;
export const PreviewViewerCloseInput = closedViewerInput({
  viewerId: Schema.String.check(Schema.isPattern(/^[0-9a-f-]{36}$/)),
});
export const PreviewViewerAccess = Schema.Struct({
  viewerId: Schema.String.check(Schema.isPattern(/^[0-9a-f-]{36}$/)),
  ticket: TrimmedNonEmptyString.check(Schema.isMaxLength(4096)),
  expiresAt: Schema.String.check(Schema.isMaxLength(64)),
  streamBasePath: Schema.Literal("/api/preview-stream"),
});
export type PreviewViewerAccess = typeof PreviewViewerAccess.Type;
export const PreviewViewerProtocol = Schema.Struct({
  version: Schema.Literal(1),
  purpose: Schema.Literal("preview-viewer"),
});
export class PreviewViewerUnavailableError extends Schema.TaggedError<PreviewViewerUnavailableError>()(
  "PreviewViewerUnavailableError",
  { reason: Schema.Literals(["unsupported", "denied", "unavailable"]) },
) {
  override get message() {
    return this.reason === "unsupported"
      ? "This environment does not support resource-bound browser viewing."
      : this.reason === "denied"
        ? "This browser viewer is no longer permitted."
        : "This exact browser opening is unavailable.";
  }
}

export const PREVIEW_VIEWPORT_MIN_DIMENSION = 240;
export const PREVIEW_VIEWPORT_MAX_DIMENSION = 3840;
export const PREVIEW_VIEWPORT_MAX_AREA = 3840 * 2160;

const PreviewViewportDimension = Schema.Int.check(
  Schema.isBetween({
    minimum: PREVIEW_VIEWPORT_MIN_DIMENSION,
    maximum: PREVIEW_VIEWPORT_MAX_DIMENSION,
  }),
);

const viewportAreaFilter = Schema.makeFilter(
  ({ width, height }: { readonly width: number; readonly height: number }) =>
    width * height <= PREVIEW_VIEWPORT_MAX_AREA ||
    `Viewport area must not exceed ${PREVIEW_VIEWPORT_MAX_AREA} pixels.`,
);

export const PreviewViewportSize = Schema.Struct({
  width: PreviewViewportDimension,
  height: PreviewViewportDimension,
}).check(viewportAreaFilter);
export type PreviewViewportSize = typeof PreviewViewportSize.Type;

/** Fill mode can measure below selectable minimum sizes; validate measurements separately. */
export const PreviewRenderedViewportSize = Schema.Struct({
  width: Schema.Int.check(Schema.isGreaterThan(0)),
  height: Schema.Int.check(Schema.isGreaterThan(0)),
});
export type PreviewRenderedViewportSize = typeof PreviewRenderedViewportSize.Type;

export const PREVIEW_VIEWPORT_PRESET_IDS = [
  "iphone-se",
  "iphone-xr",
  "iphone-12-pro",
  "iphone-14-pro-max",
  "pixel-7",
  "samsung-galaxy-s8-plus",
  "samsung-galaxy-s20-ultra",
  "ipad-mini",
  "ipad-air",
  "ipad-pro",
  "surface-pro-7",
  "surface-duo",
  "galaxy-z-fold-5",
  "asus-zenbook-fold",
  "samsung-galaxy-a51-71",
  "nest-hub",
  "nest-hub-max",
] as const;

export const PreviewViewportPresetId = Schema.Literals(PREVIEW_VIEWPORT_PRESET_IDS);
export type PreviewViewportPresetId = typeof PreviewViewportPresetId.Type;

const LEGACY_PREVIEW_VIEWPORT_PRESET_IDS = [
  "desktop-1920x1080",
  "desktop-1440x900",
  "laptop-1366x768",
  "laptop-1280x800",
  "ipad-pro-11",
  "iphone-15-pro",
  "pixel-8",
  "galaxy-s24",
] as const;

const StoredPreviewViewportPresetId = Schema.Literals([
  ...PREVIEW_VIEWPORT_PRESET_IDS,
  ...LEGACY_PREVIEW_VIEWPORT_PRESET_IDS,
]);

export const PreviewViewportSetting = Schema.Union([
  Schema.TaggedStruct("fill", {}),
  Schema.TaggedStruct("freeform", {
    ...PreviewViewportSize.fields,
  }).check(viewportAreaFilter),
  Schema.TaggedStruct("preset", {
    ...PreviewViewportSize.fields,
    presetId: StoredPreviewViewportPresetId,
  }).check(viewportAreaFilter),
]);
export type PreviewViewportSetting = typeof PreviewViewportSetting.Type;

export const FILL_PREVIEW_VIEWPORT = {
  _tag: "fill",
} as const satisfies PreviewViewportSetting;

/** Shared steps keep settings aligned with desktop Chromium zoom controls. */
export const PREVIEW_ZOOM_LEVELS = [
  0.25, 0.33, 0.5, 0.67, 0.75, 0.8, 0.9, 1.0, 1.1, 1.25, 1.5, 1.75, 2.0, 2.5, 3.0, 4.0, 5.0,
] as const;

export const PreviewZoomFactor = Schema.Literals(PREVIEW_ZOOM_LEVELS);
export type PreviewZoomFactor = typeof PreviewZoomFactor.Type;

export const DEFAULT_PREVIEW_ZOOM_FACTOR: PreviewZoomFactor = 1.0;

export const PreviewAppearancePreference = Schema.Literals(["system", "light", "dark"]);
export type PreviewAppearancePreference = typeof PreviewAppearancePreference.Type;

export const DEFAULT_PREVIEW_APPEARANCE: PreviewAppearancePreference = "system";

const PreviewFileDownload = Schema.Struct({ id: Schema.String, fileName: Schema.String });

export const PreviewNavStatus = Schema.Union([
  Schema.TaggedStruct("Idle", {}),
  Schema.TaggedStruct("Loading", {
    url: Url,
    title: Title,
  }),
  Schema.TaggedStruct("Success", {
    url: Url,
    title: Title,
  }),
  Schema.TaggedStruct("LoadFailed", {
    url: Url,
    title: Title,
    code: Schema.Int,
    description: Schema.String,
    download: Schema.optional(PreviewFileDownload),
  }),
]);
export type PreviewNavStatus = typeof PreviewNavStatus.Type;

export const PreviewRuntime = Schema.Literals(["desktop", "server"]);
export type PreviewRuntime = typeof PreviewRuntime.Type;

/** Sent as a `hostSetup` message, then as the JSON reason for close code 4503 (shortened to fit 123 bytes). */
export const PreviewStreamHostSetup = Schema.Struct({
  need: Schema.Literals(["sandbox", "libraries"]),
  command: Schema.String,
});
export type PreviewStreamHostSetup = typeof PreviewStreamHostSetup.Type;
export const PREVIEW_STREAM_HOST_SETUP_CLOSE_CODE = 4503;
/** The server's browser cannot start (not installed, still installing, unsupported). Preceded by an `unavailable` message with its reason. */
export const PREVIEW_STREAM_UNAVAILABLE_CLOSE_CODE = 4500;

export const PreviewSiteHoldVendor = Schema.Literals([
  "datadome",
  "cloudflare",
  "akamai",
  "human",
  "imperva",
]);
export type PreviewSiteHoldVendor = typeof PreviewSiteHoldVendor.Type;

/** Agent actions on one site in one browser profile stop until a human passes the check. */
export const PreviewSiteHold = Schema.Struct({
  site: Schema.String,
  vendor: PreviewSiteHoldVendor,
  /** A challenge can be passed by hand; a block cannot be passed now. */
  kind: Schema.Literals(["challenge", "blocked"]),
  url: Url,
  since: Schema.String,
});
export type PreviewSiteHold = typeof PreviewSiteHold.Type;

export const PreviewSessionSnapshot = Schema.Struct({
  threadId: TrimmedNonEmptyString,
  tabId: PreviewTabId,
  navStatus: PreviewNavStatus,
  canGoBack: Schema.Boolean,
  canGoForward: Schema.Boolean,
  viewport: Schema.optional(PreviewViewportSetting),
  colorScheme: Schema.optional(PreviewAppearancePreference),
  zoomFactor: Schema.optional(PreviewZoomFactor),
  /** Fixed at open; Electron cannot change a webview partition after attach without losing page state. */
  profileId: Schema.optional(BrowserProfileId),
  runtime: Schema.optional(PreviewRuntime),
  /** The server runs this tab in headless Chromium, so the desktop streams it like other clients. */
  headless: Schema.optional(Schema.Boolean),
  automationOwner: Schema.optional(Schema.String),
  /** The page lives in the server browser, so every client streams it and the desktop never hosts it. */
  serverPage: Schema.optional(Schema.Boolean),
  reveal: Schema.optional(Schema.Boolean),
  revealRequest: Schema.optional(Schema.Struct({ id: Schema.String, force: Schema.Boolean })),
  /** The tab whose page opened this one as a popup; clients return to it when the popup closes. */
  openerTabId: Schema.optional(PreviewTabId),
  siteHold: Schema.optional(PreviewSiteHold),
  updatedAt: Schema.String,
});
export type PreviewSessionSnapshot = typeof PreviewSessionSnapshot.Type;

export const PreviewOpenInput = Schema.Struct({
  threadId: ThreadId,
  url: Schema.optional(Url),
  viewport: Schema.optional(PreviewViewportSetting),
  profileId: Schema.optional(BrowserProfileId),
  runtime: Schema.optional(PreviewRuntime),
  colorScheme: Schema.optional(PreviewAppearancePreference),
  zoomFactor: Schema.optional(PreviewZoomFactor),
  reveal: Schema.optional(Schema.Boolean),
});
export type PreviewOpenInput = typeof PreviewOpenInput.Type;

export const PreviewReportStatusInput = Schema.Struct({
  threadId: ThreadId,
  tabId: PreviewTabId,
  navStatus: PreviewNavStatus,
  canGoBack: Schema.Boolean,
  canGoForward: Schema.Boolean,
});
export type PreviewReportStatusInput = typeof PreviewReportStatusInput.Type;

/** A reply to one reveal, independent of the page's navigation and visibility reports. */
export const PreviewReportOffscreenInput = Schema.Struct({
  threadId: ThreadId,
  tabId: PreviewTabId,
  offscreenRevealId: TrimmedNonEmptyString,
});
export type PreviewReportOffscreenInput = typeof PreviewReportOffscreenInput.Type;

export const PreviewResizeInput = Schema.Struct({
  threadId: ThreadId,
  tabId: PreviewTabId,
  viewport: PreviewViewportSetting,
});
export type PreviewResizeInput = typeof PreviewResizeInput.Type;

/** Requires no tab control, unlike page input. */
export const PreviewAdjustInput = Schema.Struct({
  threadId: ThreadId,
  tabId: PreviewTabId,
  colorScheme: Schema.optional(PreviewAppearancePreference),
  zoomFactor: Schema.optional(PreviewZoomFactor),
  hardReload: Schema.optional(Schema.Boolean),
  /** `siteHold` is the human saying the site's check is done; agents may act on it again. */
  clear: Schema.optional(Schema.Literals(["cookies", "cache", "siteHold"])),
});
export type PreviewAdjustInput = typeof PreviewAdjustInput.Type;

export const PreviewCloseInput = Schema.Struct({
  threadId: ThreadId,
  tabId: Schema.optional(PreviewTabId),
});
export type PreviewCloseInput = typeof PreviewCloseInput.Type;

export const BROWSER_RECORDING_FRAME_RATES = [30, 60] as const;
export const BrowserRecordingFrameRate = Schema.Literals(BROWSER_RECORDING_FRAME_RATES);
export type BrowserRecordingFrameRate = typeof BrowserRecordingFrameRate.Type;
export const DEFAULT_BROWSER_RECORDING_FRAME_RATE: BrowserRecordingFrameRate = 30;

export const PreviewReportProfilesInput = Schema.Struct({
  profiles: Schema.Array(BrowserProfile).check(Schema.isMaxLength(BROWSER_PROFILE_MAX_COUNT)),
  defaultProfileId: BrowserProfileId,
  /** Optional so older clients keep reporting; omitting it keeps the last reported rate. */
  recordingFrameRate: Schema.optional(BrowserRecordingFrameRate),
  /** The size new agent tabs open at; omitting it keeps the last reported one. */
  defaultViewport: Schema.optional(PreviewViewportSetting),
});
export type PreviewReportProfilesInput = typeof PreviewReportProfilesInput.Type;

export const PreviewClearProfileInput = Schema.Struct({
  profileId: BrowserProfileId,
});
export type PreviewClearProfileInput = typeof PreviewClearProfileInput.Type;

export const PreviewListInput = Schema.Struct({
  threadId: ThreadId,
});
export type PreviewListInput = typeof PreviewListInput.Type;

export const PreviewListResult = Schema.Struct({
  sessions: Schema.Array(PreviewSessionSnapshot),
  /** Identifies the current server process so revision resets are safe. */
  serverEpoch: TrimmedNonEmptyString,
  revision: NonNegativeInt,
});
export type PreviewListResult = typeof PreviewListResult.Type;

const PreviewEventBaseSchema = Schema.Struct({
  threadId: TrimmedNonEmptyString,
  tabId: PreviewTabId,
  createdAt: Schema.String,
  serverEpoch: TrimmedNonEmptyString,
  /** Monotonic server state revision shared with PreviewListResult. */
  revision: PositiveInt,
});

const PreviewOpenedEvent = Schema.Struct({
  ...PreviewEventBaseSchema.fields,
  type: Schema.Literal("opened"),
  snapshot: PreviewSessionSnapshot,
});

const PreviewNavigatedEvent = Schema.Struct({
  ...PreviewEventBaseSchema.fields,
  type: Schema.Literal("navigated"),
  snapshot: PreviewSessionSnapshot,
});

const PreviewResizedEvent = Schema.Struct({
  ...PreviewEventBaseSchema.fields,
  type: Schema.Literal("resized"),
  snapshot: PreviewSessionSnapshot,
  request: Schema.optional(
    Schema.Struct({
      hardReload: Schema.optional(Schema.Boolean),
      clear: Schema.optional(Schema.Literals(["cookies", "cache"])),
    }),
  ),
});

const PreviewFailedEvent = Schema.Struct({
  ...PreviewEventBaseSchema.fields,
  type: Schema.Literal("failed"),
  url: Url,
  title: Title,
  code: Schema.Int,
  description: Schema.String,
  download: Schema.optional(PreviewFileDownload),
  // Optional so clients still accept failures from servers that predate them.
  canGoBack: Schema.optional(Schema.Boolean),
  canGoForward: Schema.optional(Schema.Boolean),
});

const PreviewClosedEvent = Schema.Struct({
  ...PreviewEventBaseSchema.fields,
  type: Schema.Literal("closed"),
});

export const PreviewEvent = Schema.Union([
  PreviewOpenedEvent,
  PreviewNavigatedEvent,
  PreviewResizedEvent,
  PreviewFailedEvent,
  PreviewClosedEvent,
]);
export type PreviewEvent = typeof PreviewEvent.Type;

const LocalServerPort = Schema.Int.check(Schema.isGreaterThan(0)).check(Schema.isLessThan(65536));

export const DiscoveredLocalServer = Schema.Struct({
  host: TrimmedNonEmptyString,
  port: LocalServerPort,
  url: Url,
  processName: Schema.NullOr(TrimmedNonEmptyString),
  pid: Schema.NullOr(Schema.Int.check(Schema.isGreaterThan(0))),
  terminal: Schema.NullOr(
    Schema.Struct({
      threadId: ThreadId,
      terminalId: TrimmedNonEmptyString,
    }),
  ),
  /** Started by the thread's agent. Older servers omit it. */
  agent: Schema.optionalKey(Schema.NullOr(Schema.Struct({ threadId: ThreadId }))),
});
export type DiscoveredLocalServer = typeof DiscoveredLocalServer.Type;

export const PreviewStopLocalServerInput = Schema.Struct({
  pid: PositiveInt,
  port: LocalServerPort,
});
export type PreviewStopLocalServerInput = typeof PreviewStopLocalServerInput.Type;

export class PreviewStopLocalServerError extends Schema.TaggedError<PreviewStopLocalServerError>()(
  "PreviewStopLocalServerError",
  {
    reason: Schema.Literals(["not-found", "shared-group", "unsupported", "signal-failed"]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message() {
    switch (this.reason) {
      case "not-found":
        return "This server is no longer running.";
      case "shared-group":
        return "This server shares a process group with T3 Code, an agent, or a terminal shell, so it can't be stopped on its own.";
      case "unsupported":
        return "Stopping servers is not supported on this environment's platform.";
      case "signal-failed":
        return "The server's processes could not be signaled.";
    }
  }
}

export const DiscoveredLocalServerList = Schema.Struct({
  servers: Schema.Array(DiscoveredLocalServer),
  scannedAt: Schema.String,
  configuredUrlProbing: Schema.optional(Schema.Literal(true)),
});
export type DiscoveredLocalServerList = typeof DiscoveredLocalServerList.Type;

export class PreviewSessionLookupError extends Schema.TaggedError<PreviewSessionLookupError>()(
  "PreviewSessionLookupError",
  {
    threadId: Schema.String,
    tabId: Schema.String,
  },
) {
  override get message() {
    return `Unknown preview session: thread=${this.threadId}, tab=${this.tabId}`;
  }
}

export class PreviewInvalidUrlError extends Schema.TaggedError<PreviewInvalidUrlError>()(
  "PreviewInvalidUrlError",
  {
    inputLength: Schema.Number,
    reason: Schema.Literals(["empty", "parse", "unsupported-protocol", "unexpected"]),
    protocol: Schema.optional(Schema.String),
    cause: Schema.Defect(),
  },
) {
  override get message() {
    const protocol = this.protocol === undefined ? "" : `: ${this.protocol}`;
    return `Invalid preview URL (${this.reason}${protocol}; input length ${this.inputLength}). Use an http(s) URL or a schemeless host such as localhost:5173. With preview_open, omit url when creating a new tab to open a blank tab.`;
  }
}

export class PreviewControlRequiredError extends Schema.TaggedError<PreviewControlRequiredError>()(
  "PreviewControlRequiredError",
  { tabId: Schema.String },
) {
  override get message() {
    return "Take control of the server browser and use its viewer controls.";
  }
}

export class PreviewClearProfileError extends Schema.TaggedError<PreviewClearProfileError>()(
  "PreviewClearProfileError",
  { profileId: Schema.String, cause: Schema.Defect() },
) {
  override get message() {
    return "The environment could not delete this browser profile's data.";
  }
}

export const PreviewError = Schema.Union([
  PreviewSessionLookupError,
  PreviewInvalidUrlError,
  PreviewControlRequiredError,
]);
export type PreviewError = typeof PreviewError.Type;

const PreviewInputCoordinate = Schema.Number.check(
  Schema.isFinite(),
  Schema.isBetween({ minimum: -100_000, maximum: 100_000 }),
);
const PreviewInputModifiers = Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 15 }));
/** Exact existing browser viewer protocol, also used at resource relay ingress. */
export const PreviewStreamInput = Schema.Union([
  closedViewerInput({ type: Schema.Literal("takeControl") }),
  closedViewerInput({ type: Schema.Literal("releaseControl") }),
  closedViewerInput({
    type: Schema.Literal("dialog"),
    /** The dialog the person saw; another may have opened since. */
    dialogId: Schema.optional(Schema.String.check(Schema.isMaxLength(256))),
    accept: Schema.Boolean,
    promptText: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(16_384))),
    // An HTTP auth challenge's answer: the user's own credentials, never an agent's.
    authChallengeId: Schema.optional(Schema.String.check(Schema.isMaxLength(256))),
    username: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(16_384))),
    password: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(16_384))),
  }),
  closedViewerInput({ type: Schema.Literal("viewport"), setting: PreviewViewportSetting }),
  closedViewerInput({
    type: Schema.Literal("mouse"),
    action: Schema.Literals(["move", "down", "up"]),
    x: PreviewInputCoordinate,
    y: PreviewInputCoordinate,
    button: Schema.Literals(["none", "left", "middle", "right"]),
    buttons: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 31 })),
    // CDP uses an integer count, including fourth and later rapid clicks.
    clickCount: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 2_147_483_647 })),
    modifiers: PreviewInputModifiers,
  }),
  closedViewerInput({
    type: Schema.Literal("wheel"),
    x: PreviewInputCoordinate,
    y: PreviewInputCoordinate,
    // Coalesced wheel displacement is not a page coordinate.
    deltaX: Schema.Number.check(Schema.isFinite()),
    deltaY: Schema.Number.check(Schema.isFinite()),
    modifiers: PreviewInputModifiers,
  }),
  closedViewerInput({
    type: Schema.Literal("key"),
    action: Schema.Literals(["down", "up"]),
    key: Schema.String.check(Schema.isMaxLength(256)),
    code: Schema.String.check(Schema.isMaxLength(256)),
    keyCode: Schema.optionalKey(
      Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 65_535 })),
    ),
    text: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(16_384))),
    modifiers: PreviewInputModifiers,
  }),
  closedViewerInput({
    type: Schema.Literal("text"),
    text: Schema.String.check(Schema.isMaxLength(10_000)),
  }),
  closedViewerInput({
    type: Schema.Literal("resize"),
    width: Schema.Int.check(Schema.isBetween({ minimum: 100, maximum: 3840 })),
    height: Schema.Int.check(Schema.isBetween({ minimum: 100, maximum: 2160 })),
  }),
  closedViewerInput({ type: Schema.Literal("navigate"), url: Url }),
  closedViewerInput({ type: Schema.Literal("history"), delta: Schema.Literals([-1, 1]) }),
  closedViewerInput({
    type: Schema.Literal("reload"),
    ignoreCache: Schema.optionalKey(Schema.Boolean),
  }),
  closedViewerInput({ type: Schema.Literal("stopLoading") }),
  closedViewerInput({
    type: Schema.Literal("probe"),
    x: PreviewInputCoordinate,
    y: PreviewInputCoordinate,
  }),
  closedViewerInput({
    type: Schema.Literal("selectMenu"),
    id: Schema.String.check(Schema.isMaxLength(256)),
    index: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 10_000 })),
  }),
]);
export type PreviewStreamInput = typeof PreviewStreamInput.Type;
