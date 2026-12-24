import type { EnvironmentAuthorizationError } from "@t3tools/contracts/auth";
import type { EnvironmentId, NodeId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { InboundMessage } from "@t3tools/contracts/inboundMessage";
import type {
  OrchestrationV2RemoteTaskChild,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type {
  OutboundMessageError,
  OutboundMailFields,
  OutboundMessage,
} from "@t3tools/contracts/outboundMessage";
import type { VoiceCallReceipt } from "@t3tools/contracts/promachosVoice";

import { formatSubagentDisplayTitle } from "../state/subagentDisplay.ts";
import { notificationChildThreadId, notificationSubagentId } from "../state/threadExecution.ts";
import { subagentChildTarget } from "../state/threadRelationships.ts";

export type PromachosTurnItemDisposition = "keep" | "notice" | "hide";

export type PromachosNoticeTone = "completed" | "failed" | "warning" | "running" | "neutral";

export interface PromachosNoticeTarget {
  readonly threadId?: ThreadId | undefined;
  readonly environmentId?: EnvironmentId | null | undefined;
  readonly subagentId?: NodeId | undefined;
  readonly taskIds?: ReadonlyArray<NodeId> | undefined;
  readonly remoteChild?: OrchestrationV2RemoteTaskChild | undefined;
}

export interface PromachosNotice {
  readonly label: string;
  readonly tone: PromachosNoticeTone;
  /** Set when the notice reports work another agent does, so it shows that agent. */
  readonly agent?: true | undefined;
  readonly target?: PromachosNoticeTarget | undefined;
  readonly voiceCallReceipt?: VoiceCallReceipt | undefined;
}

/** The approved 2C agent mark: soft visor-and-headphones robot head with a small status dot. */
export const PROMACHOS_AGENT_ICON = {
  size: 18,
  viewBox: "0 0 24 24",
  ears: [
    { x: 1.5, y: 9.5, width: 2.2, height: 5, rx: 1.1 },
    { x: 20.3, y: 9.5, width: 2.2, height: 5, rx: 1.1 },
  ],
  head: { x: 4, y: 5.5, width: 16, height: 13, rx: 5.2, fillOpacity: 0.14, strokeWidth: 1.5 },
  visor: { x: 6.8, y: 9, width: 10.4, height: 6, rx: 3 },
  eyes: [
    { x: 9.1, y: 10.6, width: 1.8, height: 2.8, rx: 0.9 },
    { x: 13.1, y: 10.6, width: 1.8, height: 2.8, rx: 0.9 },
  ],
  dot: { cx: 19.5, cy: 18, r: 3, strokeWidth: 2 },
  tones: {
    completed: "#22c55e",
    warning: "#f59e0b",
    failed: "#ef4444",
  },
} as const;

/**
 * Exhaustive classification of every V2 turn item for Promachos mode.
 * Adding a new turn item variant forces a deliberate choice here instead of silent dropping.
 */
export function promachosTurnItemDisposition(
  item: OrchestrationV2TurnItem,
): PromachosTurnItemDisposition {
  switch (item.type) {
    case "outbound_message":
    case "inbound_message":
    case "user_message":
    case "assistant_message":
    case "proposed_plan":
    case "secret_request":
    case "feedback_request":
    case "handoff_request":
    case "link_request":
    case "error":
    case "run_interrupt_result":
    case "thread_created":
      return "keep";
    case "system_notice":
      if (item.voiceCallReceipt !== undefined) return "notice";
      if (item.mcpSignIn !== undefined && item.providerThreadId !== null) return "keep";
      return item.level === "warning" || item.level === "error" ? "notice" : "hide";
    case "compaction":
      return item.status === "failed" ? "keep" : "hide";
    case "notification":
      // A shell command's exit is technical detail, like the command row itself.
      return item.source.kind === "command" ? "hide" : "notice";
    case "handoff":
    case "fork":
    case "subagent":
      return "notice";
    case "reasoning":
    case "todo_list":
    case "user_input_request":
    case "file_change":
    case "command_execution":
    case "file_search":
    case "web_search":
    case "approval_request":
    case "checkpoint":
    case "run_interrupt_request":
    case "dynamic_tool":
      return "hide";
    default: {
      const exhaustive: never = item;
      return exhaustive;
    }
  }
}

/** Normalizes raw notice text into a concise single-line label for Promachos status rows. */
export function cleanPromachosNoticeLabel(raw: string): string {
  const collapsed = raw.replace(/\s+/gu, " ").trim();
  if (!collapsed) return "";
  const delegated = /^Delegated task\s+"([^"]+)"(?:\s+(.+))?$/iu.exec(collapsed);
  if (delegated !== null) {
    const title = formatSubagentDisplayTitle(delegated[1]!.trim());
    const rest = delegated[2]?.trim();
    return rest ? `${title} · ${rest}` : title;
  }
  return formatSubagentDisplayTitle(collapsed);
}

/** Builds structured notice presentation and optional child-thread target for a notice turn item. */
export function promachosNoticeForTurnItem(
  item: OrchestrationV2TurnItem,
  fallbackLabel?: string,
): PromachosNotice | null {
  switch (item.type) {
    case "notification": {
      const label = cleanPromachosNoticeLabel(item.summary || fallbackLabel || "");
      if (!label) return null;
      const tone: PromachosNoticeTone =
        item.outcome === "completed"
          ? "completed"
          : item.outcome === "failed"
            ? "failed"
            : item.outcome === "cancelled"
              ? "warning"
              : "neutral";
      const agent =
        item.source.kind === "subagent" || item.source.kind === "delegated_task"
          ? { agent: true as const }
          : {};
      // Multi-task Run group / aggregate notices must not link to one arbitrary member.
      if (item.source.kind === "delegated_task" && item.source.taskIds.length > 1) {
        return { label, tone, ...agent };
      }
      const childThreadId = notificationChildThreadId(item.source);
      const subagentId = notificationSubagentId(item.source);
      const taskIds =
        item.source.kind === "delegated_task" && item.source.taskIds.length === 1
          ? item.source.taskIds
          : undefined;
      const target: PromachosNoticeTarget | undefined =
        childThreadId !== undefined || subagentId !== undefined || taskIds !== undefined
          ? {
              ...(childThreadId !== undefined ? { threadId: childThreadId } : {}),
              ...(subagentId !== undefined ? { subagentId } : {}),
              ...(taskIds !== undefined ? { taskIds } : {}),
            }
          : undefined;
      return target === undefined ? { label, tone, ...agent } : { label, tone, ...agent, target };
    }
    case "subagent": {
      const label = cleanPromachosNoticeLabel(item.title || fallbackLabel || "");
      if (!label) return null;
      const tone: PromachosNoticeTone =
        item.status === "completed"
          ? "completed"
          : item.status === "failed"
            ? "failed"
            : item.status === "interrupted" || item.status === "cancelled"
              ? "warning"
              : item.status === "pending" || item.status === "running" || item.status === "waiting"
                ? "running"
                : "neutral";
      const child = subagentChildTarget(item);
      const target: PromachosNoticeTarget = {
        ...(child !== null ? { threadId: child.threadId, environmentId: child.environmentId } : {}),
        subagentId: item.subagentId,
        ...(item.remoteChild !== undefined ? { remoteChild: item.remoteChild } : {}),
      };
      return { label, tone, agent: true, target };
    }
    case "system_notice": {
      if (item.voiceCallReceipt !== undefined) {
        const title = item.voiceCallReceipt.title.trim() || "Voice chat";
        const safeSeconds = Math.max(0, Math.floor(item.voiceCallReceipt.durationSeconds));
        const duration = `${String(Math.floor(safeSeconds / 60)).padStart(2, "0")}:${String(safeSeconds % 60).padStart(2, "0")}`;
        return {
          label: `${title} · ${duration}`,
          tone: "neutral",
          voiceCallReceipt: item.voiceCallReceipt,
        };
      }
      const label = cleanPromachosNoticeLabel(item.message || fallbackLabel || "");
      if (!label) return null;
      const tone: PromachosNoticeTone =
        item.level === "error" ? "failed" : item.level === "warning" ? "warning" : "neutral";
      return { label, tone };
    }
    case "fork": {
      const label = cleanPromachosNoticeLabel(item.title || fallbackLabel || "");
      if (!label) return null;
      const relatedThreadId =
        item.source.type === "run" ? item.source.threadId : item.targetThreadId;
      return relatedThreadId !== item.threadId
        ? { label, tone: "neutral", target: { threadId: relatedThreadId } }
        : { label, tone: "neutral" };
    }
    case "handoff": {
      const label = cleanPromachosNoticeLabel(item.title || fallbackLabel || "");
      if (!label) return null;
      return { label, tone: "neutral" };
    }
    default: {
      const label = cleanPromachosNoticeLabel(fallbackLabel || "");
      return label ? { label, tone: "neutral" } : null;
    }
  }
}

/** Finds the single parent subagent record matching a Promachos notice target, if unambiguous. */
export function findPromachosNoticeSubagent<
  T extends Pick<OrchestrationV2Subagent, "id" | "childThreadId" | "remoteChild">,
>(target: PromachosNoticeTarget | undefined, subagents: ReadonlyArray<T> | undefined): T | null {
  if (target === undefined || subagents === undefined) return null;
  if (target.taskIds !== undefined && target.taskIds.length > 1) return null;
  const singleTaskId =
    target.subagentId ?? (target.taskIds?.length === 1 ? target.taskIds[0] : undefined);
  if (singleTaskId !== undefined) {
    return subagents.find((candidate) => candidate.id === singleTaskId) ?? null;
  }
  if (target.threadId !== undefined) {
    return subagents.find((candidate) => candidate.childThreadId === target.threadId) ?? null;
  }
  return null;
}

/** Resolves a Promachos notice's clickable child thread from direct fields or parent subagents. */
export function resolvePromachosNoticeTarget(
  target: PromachosNoticeTarget | undefined,
  subagents:
    | ReadonlyArray<Pick<OrchestrationV2Subagent, "id" | "childThreadId" | "remoteChild">>
    | undefined,
): { readonly threadId: ThreadId; readonly environmentId: EnvironmentId | null } | null {
  if (target === undefined) return null;
  if (target.taskIds !== undefined && target.taskIds.length > 1) return null;
  const matched = findPromachosNoticeSubagent(target, subagents);
  if (matched !== null) {
    const resolved = subagentChildTarget(matched);
    if (resolved !== null) return resolved;
  }
  if (target.threadId !== undefined) {
    return { threadId: target.threadId, environmentId: target.environmentId ?? null };
  }
  return null;
}

/** Structural equality for PromachosNotice so timeline row memoization preserves live updates. */
export function isPromachosNoticeEqual(
  a: PromachosNotice | undefined,
  b: PromachosNotice | undefined,
): boolean {
  if (a === b) return true;
  if (a === undefined || b === undefined) return false;
  if (a.label !== b.label || a.tone !== b.tone || a.agent !== b.agent) return false;
  if (a.voiceCallReceipt !== b.voiceCallReceipt) {
    if (
      a.voiceCallReceipt === undefined ||
      b.voiceCallReceipt === undefined ||
      a.voiceCallReceipt.callId !== b.voiceCallReceipt.callId ||
      a.voiceCallReceipt.title !== b.voiceCallReceipt.title ||
      a.voiceCallReceipt.durationSeconds !== b.voiceCallReceipt.durationSeconds
    ) {
      return false;
    }
  }
  const at = a.target;
  const bt = b.target;
  if (at === bt) return true;
  if (at === undefined || bt === undefined) return false;
  if (
    at.threadId !== bt.threadId ||
    at.environmentId !== bt.environmentId ||
    at.subagentId !== bt.subagentId
  ) {
    return false;
  }
  const aTasks = at.taskIds;
  const bTasks = bt.taskIds;
  if (aTasks !== bTasks) {
    if (
      aTasks === undefined ||
      bTasks === undefined ||
      aTasks.length !== bTasks.length ||
      aTasks.some((id, index) => id !== bTasks[index])
    ) {
      return false;
    }
  }
  if (at.remoteChild !== bt.remoteChild) {
    if (
      at.remoteChild === undefined ||
      bt.remoteChild === undefined ||
      JSON.stringify(at.remoteChild) !== JSON.stringify(bt.remoteChild)
    ) {
      return false;
    }
  }
  return true;
}

// A pause this long starts a new group under its own time line.
const TIME_GAP_MS = 60 * 60 * 1000;

/** Whether a row at `atMs` starts a new group: after a long pause, or on a new local calendar day. */
export function promachosStartsTimeGroup(lastAtMs: number, atMs: number): boolean {
  if (atMs - lastAtMs >= TIME_GAP_MS) return true;
  if (!Number.isFinite(lastAtMs)) return false;
  // oxlint-disable-next-line effecttsgo/global-date -- the device's local calendar, outside any Effect.
  return new Date(lastAtMs).toDateString() !== new Date(atMs).toDateString();
}

const inboundDateFormatCache = new Map<string, Intl.DateTimeFormat>();

export function formatInboundReceivedAt(receivedAt: string | null, locale: string): string | null {
  if (receivedAt === null) return null;
  const parsedMs = Date.parse(receivedAt);
  if (Number.isNaN(parsedMs)) return receivedAt;
  // Key by local offset at the timestamp so mid-session timezone switches never serve a stale formatter.
  // oxlint-disable-next-line effecttsgo/global-date -- device local timezone offset outside any Effect
  const offset = new Date(parsedMs).getTimezoneOffset();
  const key = `${locale}\0${offset}`;
  let formatter = inboundDateFormatCache.get(key);
  if (formatter === undefined) {
    if (inboundDateFormatCache.size >= 32) inboundDateFormatCache.clear();
    formatter = new Intl.DateTimeFormat(locale, {
      dateStyle: "medium",
      timeStyle: "short",
    });
    inboundDateFormatCache.set(key, formatter);
  }
  return formatter.format(parsedMs);
}

export function inboundMessageDisplay(
  message: InboundMessage,
  labels?: { mail: string; status: string },
) {
  const sender = message.envelope.from.trim();
  const subject = message.envelope.subject.trim();
  const label = labels?.status ?? "Received";
  return {
    label,
    sender,
    subject,
    headerDetail: subject ? `${sender} · ${subject}` : sender,
    summary: [labels?.mail ?? "Mail", label, sender, ...(subject ? [subject] : [])].join(" · "),
    attachmentCount: message.envelope.attachments.length,
  };
}

export function outboundMessageDisplay(
  message: OutboundMessage,
  labels?: { mail: string; status: string },
) {
  const { status, envelope } = message;
  const editable = status === "draft" || status === "failed";
  const collapsed = status === "sent" || status === "discarded" || status === "replaced";
  const label = labels?.status ?? status.charAt(0).toUpperCase() + status.slice(1);
  return {
    editable,
    collapsed,
    label,
    summary: [labels?.mail ?? "Mail", label, envelope.to].join(" · "),
    error: status === "failed" ? message.error : null,
  };
}

function outboundMailFields(message: OutboundMessage): OutboundMailFields {
  const { to, subject, body, attachments } = message.envelope;
  return { to, subject, body, attachmentIds: attachments.map((file) => file.id) };
}

function sameMailFields(a: OutboundMailFields, b: OutboundMailFields): boolean {
  return (
    a.to === b.to &&
    a.subject === b.subject &&
    a.body === b.body &&
    a.attachmentIds.length === b.attachmentIds.length &&
    a.attachmentIds.every((id, index) => id === b.attachmentIds[index])
  );
}

export type OutboundMailFailureKind = OutboundMessageError["code"] | "unauthorized";

export interface OutboundMailFailure {
  readonly kind: OutboundMailFailureKind;
  readonly message: string;
}

function outboundMailFailure(
  error: OutboundMessageError | EnvironmentAuthorizationError | { readonly message?: string },
): OutboundMailFailure {
  if ("_tag" in error && error._tag === "OutboundMessageError") {
    return { kind: error.code, message: error.message };
  }
  if ("_tag" in error && error._tag === "EnvironmentAuthorizationError") {
    return { kind: "unauthorized", message: error.message };
  }
  return { kind: "unavailable", message: error.message ?? "" };
}

export type OutboundMailResult =
  | { readonly ok: true; readonly message: OutboundMessage }
  | { readonly ok: false; readonly failure: OutboundMailFailure };

/** The card's RPCs; each resolves with the server's current card or rejects with its error. */
export interface OutboundMailTransport {
  readonly edit: (revision: number, fields: OutboundMailFields) => Promise<OutboundMessage>;
  readonly send: (revision: number, fields: OutboundMailFields) => Promise<OutboundMessage>;
  readonly chip: (revision: number, chip: string) => Promise<OutboundMessage>;
}

export interface OutboundMailDraftState {
  /** Newest server copy seen from the watch stream or an RPC answer. */
  readonly message: OutboundMessage;
  /** What the card shows: unsaved local edits over the server copy. */
  readonly fields: OutboundMailFields;
  readonly unsaved: boolean;
  readonly saving: boolean;
  readonly pending: "send" | "chip" | null;
  /** Another device saved first; the local edits stay and the next save goes over its revision. */
  readonly conflict: boolean;
  readonly failure: OutboundMailFailure | null;
}

export interface OutboundMailDraft {
  readonly state: () => OutboundMailDraftState;
  readonly receive: (message: OutboundMessage) => void;
  readonly edit: (fields: OutboundMailFields) => void;
  readonly send: (shown?: OutboundMailFields) => Promise<OutboundMailResult | null>;
  readonly chip: (chip: string) => Promise<OutboundMailResult | null>;
  readonly dispose: () => void;
}

/**
 * Autosaves one mail card: edits coalesce for `saveDelayMs`, every RPC runs one at a time with
 * the revision the edits were made on, and a conflict keeps the user's unsaved text on screen.
 */
export function createOutboundMailDraft(options: {
  readonly initial: OutboundMessage;
  readonly transport: OutboundMailTransport;
  readonly onChange: (state: OutboundMailDraftState) => void;
  readonly saveDelayMs?: number;
  readonly schedule?: (run: () => void, delayMs: number) => () => void;
}): OutboundMailDraft {
  const schedule =
    options.schedule ??
    ((run: () => void, delayMs: number) => {
      // oxlint-disable-next-line effecttsgo/global-timers -- Card autosave runs in the client, outside an Effect runtime.
      const handle = setTimeout(run, delayMs);
      return () => clearTimeout(handle);
    });
  const saveDelayMs = options.saveDelayMs ?? 600;
  let message = options.initial;
  let local: OutboundMailFields | null = null;
  let base = message.revision;
  let saving = false;
  let pending: OutboundMailDraftState["pending"] = null;
  let conflict = false;
  let failure: OutboundMailFailure | null = null;
  let cancelTimer: (() => void) | null = null;
  let saveQueued = false;
  let queue: Promise<unknown> = Promise.resolve();
  let disposed = false;

  const state = (): OutboundMailDraftState => ({
    message,
    fields: local ?? outboundMailFields(message),
    unsaved: local !== null,
    saving,
    pending,
    conflict,
    failure,
  });
  const changed = () => {
    if (!disposed) options.onChange(state());
  };
  const editable = () => message.status === "draft" || message.status === "failed";
  const adopt = (next: OutboundMessage) => {
    if (next.revision < message.revision) return;
    message = next;
    if (local === null) base = next.revision;
    else if (!editable() || sameMailFields(local, outboundMailFields(next))) {
      local = null;
      conflict = false;
      base = next.revision;
    }
  };
  const settle = (request: Promise<OutboundMessage>): Promise<OutboundMailResult> =>
    request.then(
      (message) => ({ ok: true, message }),
      (error: unknown) => ({
        ok: false,
        failure: outboundMailFailure(
          typeof error === "object" && error !== null ? (error as { message?: string }) : {},
        ),
      }),
    );
  const serially = <A>(run: () => Promise<A>): Promise<A> => {
    const next = queue.then(run);
    queue = next.catch(() => undefined);
    return next;
  };
  const save = async () => {
    saveQueued = false;
    if (local === null || !editable()) return;
    const sent = local;
    saving = true;
    changed();
    const result = await settle(options.transport.edit(base, sent));
    saving = false;
    if (result.ok) {
      failure = null;
      conflict = false;
      adopt(result.message);
      if (local !== null) {
        base = result.message.revision;
        if (!sameMailFields(local, sent)) startTimer();
        else local = null;
      }
    } else if (result.failure.kind === "conflict") {
      conflict = local !== null;
      base = message.revision;
    } else {
      failure = result.failure;
    }
    changed();
    return result;
  };
  const startTimer = () => {
    cancelTimer?.();
    cancelTimer = schedule(() => {
      cancelTimer = null;
      if (saveQueued || disposed) return;
      saveQueued = true;
      void serially(save);
    }, saveDelayMs);
  };
  const act = (
    kind: "send" | "chip",
    run: (revision: number, fields: OutboundMailFields) => Promise<OutboundMessage>,
  ) => {
    if (pending !== null || !editable()) return Promise.resolve(null);
    cancelTimer?.();
    cancelTimer = null;
    pending = kind;
    failure = null;
    changed();
    return serially(async () => {
      const flushed = kind === "chip" && local !== null ? await save() : undefined;
      const result =
        flushed && !flushed.ok
          ? flushed
          : await settle(run(message.revision, local ?? outboundMailFields(message)));
      pending = null;
      if (result.ok) {
        local = null;
        conflict = false;
        adopt(result.message);
      } else {
        failure = result.failure;
      }
      changed();
      return result;
    });
  };

  return {
    state,
    receive: (next) => {
      const before = message.revision;
      adopt(next);
      if (message.revision !== before) changed();
    },
    edit: (fields) => {
      if (!editable() || pending !== null) return;
      local = sameMailFields(fields, outboundMailFields(message)) ? null : fields;
      if (local === null) base = message.revision;
      changed();
      startTimer();
    },
    send: (shown) =>
      act("send", (revision, fields) => options.transport.send(revision, shown ?? fields)),
    chip: (chip) => act("chip", (revision) => options.transport.chip(revision, chip)),
    dispose: () => {
      disposed = true;
      cancelTimer?.();
    },
  };
}
