import { MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2LatestVisibleMessageSummary,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { isKeepWarmPingMessage } from "@t3tools/contracts/threadIdleMode";
import { assistantCitationsToPlainText } from "@t3tools/shared/assistantCitations";
import { isAttachmentOnlyBootstrapPrompt } from "@t3tools/shared/composerContextReferences";
import {
  completedReplyNeedsRunFacts,
  isFailedSendToUserToolItem,
  isRunActionTurnItem,
  NON_ACTION_TURN_ITEM_TYPES,
  presentAssistantReply,
  type PresentAssistantReplyOptions,
} from "@t3tools/shared/noReply";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

import { nonPlaceholderMessageCondition } from "../orchestration-v2/messageSearchIndex.ts";

/** One list row shows one line; this covers a wide sidebar and keeps each shell small. */
export const CONVERSATION_PREVIEW_MAX_CHARS = 64;
// Markdown is stripped from at most this much of the stored text.
const PREVIEW_SOURCE_CHARS = 1_000;
const encodeThreadIds = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));
// Recent candidate messages fetched per thread before scanning older history for hidden wakes.
const PREVIEW_CANDIDATE_BATCH_SIZE = 8;
// Upper bound on candidate pages per thread so long silent-wake histories stay bounded.
export const MAX_PREVIEW_CANDIDATE_PAGES = 8;

type PreviewCandidateClassification =
  | { readonly kind: "hidden" }
  | { readonly kind: "noReplyNote" }
  | { readonly kind: "text"; readonly text: string };

function classifyPreviewMessage(
  message: Pick<OrchestrationV2ConversationMessage, "role" | "text">,
  options?: Omit<PresentAssistantReplyOptions, "streaming">,
): PreviewCandidateClassification {
  if (message.role !== "assistant") {
    return { kind: "text", text: message.text };
  }
  const presented = presentAssistantReply(message.text, {
    streaming: false,
    ...options,
  });
  if (presented.kind === "hidden") return { kind: "hidden" };
  if (presented.kind === "noReplyNote") return { kind: "noReplyNote" };
  return { kind: "text", text: presented.text };
}

function truncatePreviewSource(text: string): string {
  // Characters, as SQLite's substr counts them.
  return Array.from(text.slice(0, PREVIEW_SOURCE_CHARS * 2))
    .slice(0, PREVIEW_SOURCE_CHARS)
    .join("");
}

function buildPreviewSummary(
  candidate: {
    readonly id: MessageId;
    readonly role: OrchestrationV2ConversationMessage["role"];
    readonly updatedAt: DateTime.Utc;
  },
  classified: Exclude<PreviewCandidateClassification, { readonly kind: "hidden" }>,
): OrchestrationV2LatestVisibleMessageSummary | null {
  if (classified.kind === "noReplyNote") {
    return {
      id: candidate.id,
      role: candidate.role,
      text: "",
      noReply: true,
      updatedAt: candidate.updatedAt,
    };
  }
  const text = conversationPreviewText(truncatePreviewSource(classified.text));
  return text === null
    ? null
    : { id: candidate.id, role: candidate.role, text, updatedAt: candidate.updatedAt };
}

export interface SqlReplyRunFacts {
  readonly runsWithUser: ReadonlySet<string>;
  readonly runsWithActionItem: ReadonlySet<string>;
  readonly runsWithFailedSendToUser: ReadonlySet<string>;
  readonly attachedAssistantMessageIds: ReadonlySet<string>;
}

const decodeJsonPayload = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

const EMPTY_REPLY_RUN_FACTS: SqlReplyRunFacts = {
  runsWithUser: new Set(),
  runsWithActionItem: new Set(),
  runsWithFailedSendToUser: new Set(),
  attachedAssistantMessageIds: new Set(),
};

const SKIPPED_NON_ACTION_TYPES = [...NON_ACTION_TURN_ITEM_TYPES].filter(
  (type) => type !== "user_message" && type !== "assistant_message",
);

/**
 * Loads run facts needed by `presentAssistantReply` for exact markers,
 * evaluating `isFailedSendToUserToolItem` and `isRunActionTurnItem` in JS so SQL never duplicates tool/output parsing.
 */
export const loadReplyRunFactsFromSql = Effect.fn("ConversationPreview.loadReplyRunFactsFromSql")(
  function* (
    sql: SqlClient.SqlClient,
    runIds: ReadonlyArray<string>,
    assistantMessageIds: ReadonlyArray<string>,
  ) {
    const uniqueRunIds = [...new Set(runIds)];
    const uniqueMessageIds = [...new Set(assistantMessageIds)];
    if (uniqueRunIds.length === 0) return EMPTY_REPLY_RUN_FACTS;

    const [userMessageRuns, turnItemRows] = yield* Effect.all([
      sql<{ readonly run_id: string }>`
        SELECT DISTINCT run_id
        FROM orchestration_v2_projection_messages
        WHERE run_id IN ${sql.in(uniqueRunIds)}
          AND role = 'user'
          AND json_valid(payload_json)
          AND COALESCE(json_extract(payload_json, '$.createdBy'), 'user') = 'user'
          AND json_extract(payload_json, '$.scheduledTaskId') IS NULL
          AND json_extract(payload_json, '$.senderThreadId') IS NULL
          AND json_extract(payload_json, '$.idleCompaction') IS NULL
      `,
      sql<{
        readonly run_id: string | null;
        readonly type: string;
        readonly status: string;
        readonly payload_json: string;
      }>`
        SELECT run_id, type, status, payload_json
        FROM orchestration_v2_projection_turn_items
        WHERE run_id IN ${sql.in(uniqueRunIds)}
          AND type NOT IN ${sql.in(SKIPPED_NON_ACTION_TYPES)}
          AND json_valid(payload_json)
      `,
    ]);

    const runsWithUser = new Set(userMessageRuns.map((row) => row.run_id));
    const runsWithActionItem = new Set<string>();
    const runsWithFailedSendToUser = new Set<string>();
    const attachedAssistantMessageIds = new Set<string>();
    const messageIdSet = new Set(uniqueMessageIds);

    for (const row of turnItemRows) {
      if (row.run_id === null) continue;
      if (
        row.type !== "user_message" &&
        row.type !== "dynamic_tool" &&
        row.type !== "command_execution" &&
        row.type !== "assistant_message"
      ) {
        runsWithActionItem.add(row.run_id);
        continue;
      }
      const decoded = decodeJsonPayload(row.payload_json);
      if (Option.isNone(decoded) || !Predicate.isObject(decoded.value)) continue;
      const payload = decoded.value;
      if (row.type === "user_message") {
        if (
          (payload.createdBy === undefined || payload.createdBy === "user") &&
          payload.scheduledTaskId === undefined &&
          payload.senderThreadId === undefined &&
          payload.idleCompaction === undefined
        ) {
          runsWithUser.add(row.run_id);
        }
      } else if (row.type === "command_execution") {
        if (isRunActionTurnItem({ type: "command_execution", input: payload.input })) {
          runsWithActionItem.add(row.run_id);
        }
      } else if (row.type === "dynamic_tool") {
        if (
          isFailedSendToUserToolItem({
            type: "dynamic_tool",
            toolName: typeof payload.toolName === "string" ? payload.toolName : null,
            status: row.status,
            output: payload.output,
          })
        ) {
          runsWithFailedSendToUser.add(row.run_id);
        } else {
          runsWithActionItem.add(row.run_id);
        }
      } else if (row.type === "assistant_message") {
        const messageId = typeof payload.messageId === "string" ? payload.messageId : null;
        if (
          messageId !== null &&
          messageIdSet.has(messageId) &&
          Array.isArray(payload.attachments) &&
          payload.attachments.length > 0
        ) {
          attachedAssistantMessageIds.add(messageId);
        }
      }
    }

    return {
      runsWithUser,
      runsWithActionItem,
      runsWithFailedSendToUser,
      attachedAssistantMessageIds,
    } satisfies SqlReplyRunFacts;
  },
);

// A rolled-back run left the conversation; a queued or unstarted cancelled one never reached it,
// and a keep-warm ping's reply is not conversation.
function leftConversation(
  run: Pick<OrchestrationV2Run, "status" | "startedAt" | "userMessageId">,
): boolean {
  return (
    isKeepWarmPingMessage({ id: run.userMessageId }) ||
    run.status === "rolled_back" ||
    run.status === "queued" ||
    (run.status === "cancelled" && run.startedAt === null)
  );
}

export function conversationPreviewFromProjection(
  projection: Pick<OrchestrationV2ThreadProjection, "thread" | "messages" | "runs"> & {
    readonly turnItems?: OrchestrationV2ThreadProjection["turnItems"] | undefined;
  },
): OrchestrationV2LatestVisibleMessageSummary | null {
  // As in search's predicate: no list shows a subagent thread.
  if (projection.thread.lineage.relationshipToParent === "subagent") return null;
  const { messages, runs, turnItems } = projection;
  const leftRunIds = new Set(runs.filter(leftConversation).map((run) => run.id));
  const runsWithUser = new Set<string>();
  const runsWithActionItem = new Set<string>();
  const runsWithFailedSendToUser = new Set<string>();
  const attachedAssistantMessageIds = new Set<string>();
  for (const message of messages) {
    if (
      message.runId !== null &&
      message.role === "user" &&
      message.createdBy === "user" &&
      message.scheduledTaskId === undefined &&
      message.senderThreadId === undefined &&
      message.idleCompaction === undefined
    ) {
      runsWithUser.add(message.runId);
    }
  }
  if (turnItems !== undefined) {
    for (const item of turnItems) {
      if (item.runId !== null && item.type === "user_message" && item.createdBy === "user") {
        runsWithUser.add(item.runId);
      }
      if (item.runId !== null && isRunActionTurnItem(item)) {
        runsWithActionItem.add(item.runId);
      }
      if (item.runId !== null && isFailedSendToUserToolItem(item)) {
        runsWithFailedSendToUser.add(item.runId);
      }
      if (item.type === "assistant_message" && (item.attachments?.length ?? 0) > 0) {
        attachedAssistantMessageIds.add(item.messageId);
      }
    }
  }

  let latest: OrchestrationV2ConversationMessage | null = null;
  let latestClassified: Exclude<
    PreviewCandidateClassification,
    { readonly kind: "hidden" }
  > | null = null;
  for (const message of messages) {
    if (message.streaming) continue;
    if (message.role !== "assistant" && !(message.role === "user" && message.createdBy === "user"))
      continue;
    if (isAttachmentOnlyBootstrapPrompt(message.text)) continue;
    if (message.runId !== null && leftRunIds.has(message.runId)) continue;
    const classified = classifyPreviewMessage(message, {
      runHasUser: message.runId === null ? undefined : runsWithUser.has(message.runId),
      runHasActionItem:
        message.runId === null || turnItems === undefined
          ? undefined
          : runsWithActionItem.has(message.runId),
      runHasFailedSendToUser: message.runId !== null && runsWithFailedSendToUser.has(message.runId),
      hasAttachments:
        (message.attachments?.length ?? 0) > 0 || attachedAssistantMessageIds.has(message.id),
    });
    if (classified.kind === "hidden") continue;
    if (
      latest === null ||
      DateTime.toEpochMillis(message.createdAt) > DateTime.toEpochMillis(latest.createdAt) ||
      (DateTime.toEpochMillis(message.createdAt) === DateTime.toEpochMillis(latest.createdAt) &&
        message.id > latest.id)
    ) {
      latest = message;
      latestClassified = classified;
    }
  }
  if (latest === null || latestClassified === null) return null;
  return buildPreviewSummary(latest, latestClassified);
}

type SqlPreviewCandidateRow = {
  readonly thread_id: ThreadId;
  readonly message_id: string;
  readonly run_id: string | null;
  readonly role: OrchestrationV2ConversationMessage["role"];
  readonly text: string | null;
  readonly has_attachments: number;
  readonly created_at: string;
  readonly updated_at: string;
};

/**
 * Builds one indexed keyset page of candidate preview messages for a thread.
 * Uses a SQLite row-value cursor so older pages seek `(thread_id, created_at, message_id)` directly.
 */
export function buildPreviewCandidatePageSql(
  sql: SqlClient.SqlClient,
  input: {
    readonly threadId: ThreadId;
    readonly beforeCreatedAt: string | null;
    readonly beforeMessageId: string | null;
  },
) {
  return sql<SqlPreviewCandidateRow>`
    SELECT
      message.thread_id,
      message.message_id,
      message.run_id,
      message.role,
      json_extract(message.payload_json, '$.text') AS text,
      CASE
        WHEN coalesce(json_array_length(json_extract(message.payload_json, '$.attachments')), 0) > 0
        THEN 1 ELSE 0
      END AS has_attachments,
      message.created_at,
      message.updated_at
    FROM orchestration_v2_projection_messages message
    WHERE message.thread_id = ${input.threadId}
      AND message.streaming = 0
      AND json_valid(message.payload_json)
      AND (
        message.role = 'assistant'
        OR (
          message.role = 'user'
          AND COALESCE(json_extract(message.payload_json, '$.createdBy'), 'user') = 'user'
        )
      )
      AND ${nonPlaceholderMessageCondition(sql, "message")}
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs run
        WHERE run.run_id = message.run_id
          AND (
            coalesce(json_extract(run.payload_json, '$.userMessageId'), '') LIKE 'keep-warm:%'
            OR run.status IN ('rolled_back', 'queued')
            OR (run.status = 'cancelled' AND json_extract(run.payload_json, '$.startedAt') IS NULL)
          )
      )
      ${
        input.beforeCreatedAt === null
          ? sql``
          : sql`AND (message.created_at, message.message_id) < (${input.beforeCreatedAt}, ${input.beforeMessageId})`
      }
    ORDER BY message.created_at DESC, message.message_id DESC
    LIMIT ${PREVIEW_CANDIDATE_BATCH_SIZE}
  `;
}

/**
 * Loads the newest visible preview message per thread from SQLite using bounded indexed keyset
 * pages of full candidate messages, classifying replies exclusively in JS via `presentAssistantReply`.
 */
export const loadLatestConversationPreviewsFromSql = Effect.fn(
  "ConversationPreview.loadLatestFromSql",
)(function* (sql: SqlClient.SqlClient, threadIds: ReadonlyArray<ThreadId>) {
  const resolved = new Map<ThreadId, OrchestrationV2LatestVisibleMessageSummary | null>();
  if (threadIds.length === 0) return resolved;

  type PendingCursor = {
    readonly threadId: ThreadId;
    readonly beforeCreatedAt: string | null;
    readonly beforeMessageId: string | null;
  };

  const subagents = yield* sql<{ thread_id: ThreadId }>`
    SELECT thread_id FROM orchestration_v2_projection_threads
    WHERE thread_id IN (SELECT value FROM json_each(${encodeThreadIds(threadIds)}))
      AND json_valid(payload_json)
      AND json_extract(payload_json, '$.lineage.relationshipToParent') = 'subagent'
  `;
  for (const row of subagents) resolved.set(row.thread_id, null);
  let pending: Array<PendingCursor> = [...new Set(threadIds)]
    .filter((id) => !resolved.has(id))
    .map((threadId) => ({
      threadId,
      beforeCreatedAt: null,
      beforeMessageId: null,
    }));

  for (let page = 0; page < MAX_PREVIEW_CANDIDATE_PAGES && pending.length > 0; page += 1) {
    const byThread = new Map<ThreadId, SqlPreviewCandidateRow[]>();
    // Each arm has its own indexed LIMIT. Stay below SQLite's compound SELECT limit.
    for (let start = 0; start < pending.length; start += 64) {
      const queries = pending
        .slice(start, start + 64)
        .map((entry) => sql`SELECT * FROM (${buildPreviewCandidatePageSql(sql, entry)})`);
      const rows = yield* sql<SqlPreviewCandidateRow>`${sql.join(" UNION ALL ", false)(queries)}`;
      for (const row of rows) {
        const batch = byThread.get(row.thread_id);
        if (batch) batch.push(row);
        else byThread.set(row.thread_id, [row]);
      }
    }
    const batches = pending.map(({ threadId }) => ({
      threadId,
      rows: byThread.get(threadId) ?? [],
    }));

    const candidateRunIds: string[] = [];
    const candidateMessageIds: string[] = [];
    for (const batch of batches) {
      for (const row of batch.rows) {
        if (row.role === "assistant" && completedReplyNeedsRunFacts(row.text ?? "")) {
          if (row.run_id !== null) candidateRunIds.push(row.run_id);
          candidateMessageIds.push(row.message_id);
        }
      }
    }

    const runFacts =
      candidateRunIds.length > 0
        ? yield* loadReplyRunFactsFromSql(sql, candidateRunIds, candidateMessageIds)
        : EMPTY_REPLY_RUN_FACTS;

    const nextPending: Array<PendingCursor> = [];
    const hasMorePageBudget = page + 1 < MAX_PREVIEW_CANDIDATE_PAGES;
    for (const batch of batches) {
      let matched = false;
      for (const row of batch.rows) {
        const text = row.text ?? "";
        const classified = classifyPreviewMessage(
          { role: row.role, text },
          {
            runHasUser: row.run_id === null ? undefined : runFacts.runsWithUser.has(row.run_id),
            runHasActionItem:
              row.run_id === null ? undefined : runFacts.runsWithActionItem.has(row.run_id),
            runHasFailedSendToUser:
              row.run_id !== null && runFacts.runsWithFailedSendToUser.has(row.run_id),
            hasAttachments:
              row.has_attachments === 1 || runFacts.attachedAssistantMessageIds.has(row.message_id),
          },
        );
        if (classified.kind === "hidden") continue;
        resolved.set(
          batch.threadId,
          buildPreviewSummary(
            {
              id: MessageId.make(row.message_id),
              role: row.role,
              updatedAt: DateTime.makeUnsafe(row.updated_at),
            },
            classified,
          ),
        );
        matched = true;
        break;
      }
      if (!matched) {
        const lastRow = batch.rows[batch.rows.length - 1];
        if (
          hasMorePageBudget &&
          batch.rows.length === PREVIEW_CANDIDATE_BATCH_SIZE &&
          lastRow !== undefined
        ) {
          nextPending.push({
            threadId: batch.threadId,
            beforeCreatedAt: lastRow.created_at,
            beforeMessageId: lastRow.message_id,
          });
        } else {
          resolved.set(batch.threadId, null);
        }
      }
    }
    pending = nextPending;
  }

  return resolved;
});

// A link target may hold one level of parentheses, as in `https://x.dev/a_(b)`.
const LINK_TARGET = String.raw`\((?:[^()\s]|\([^()\s]*\))*(?:\s+"[^"]*")?\)`;
const IMAGE = new RegExp(String.raw`!\[([^\]]*)\]` + LINK_TARGET, "g");
const LINK = new RegExp(String.raw`\[([^\]]*)\]` + LINK_TARGET, "g");
const REFERENCE_LINK = /!?\[([^\]]*)\]\[[^\]]*\]/g;
const ESCAPABLE = /[!-/:-@[-`{-~]/;
// Any indent: a fence nested in a list item is indented by the item.
const FENCE = /^\s*(`{3,}|~{3,})/;
const LIST_ITEM = /^\s*(?:[-*+]|\d+[.)])\s+/;
const indentOf = (line: string) => /^[ \t]*/.exec(line)![0].replaceAll("\t", "    ").length;
// Private-use marks around the index of a kept piece, so prose rules never touch it.
const KEPT = /\uE000(\d+)\uE001/g;

/**
 * Inline syntax off one line of prose. Code spans, backslash-escaped characters and HTML comments
 * are found first, in one scan: kept pieces come back as written, comments go, and only the rest
 * meets the emphasis and link rules. `state.inComment` carries a comment across lines.
 */
function stripInline(line: string, state: { inComment: boolean }): string {
  const kept: string[] = [];
  const keep = (value: string) => `\uE000${kept.push(value) - 1}\uE001`;
  let prose = "";
  let index = 0;
  while (index < line.length) {
    if (state.inComment) {
      const end = line.indexOf("-->", index);
      if (end === -1) break;
      prose += " ";
      index = end + 3;
      state.inComment = false;
      continue;
    }
    const char = line[index]!;
    if (char === "\\" && ESCAPABLE.test(line[index + 1] ?? "")) {
      prose += keep(line[index + 1]!);
      index += 2;
      continue;
    }
    if (line.startsWith("<!--", index)) {
      state.inComment = true;
      index += 4;
      continue;
    }
    if (char !== "`") {
      prose += char;
      index += 1;
      continue;
    }
    let length = 0;
    while (line[index + length] === "`") length += 1;
    // A span closes at the next backtick run of exactly the same length.
    let close = index + length;
    for (;;) {
      close = line.indexOf("`".repeat(length), close);
      if (close === -1 || (line[close - 1] !== "`" && line[close + length] !== "`")) break;
      while (line[close] === "`") close += 1;
    }
    if (close === -1) {
      prose += "`".repeat(length);
      index += length;
      continue;
    }
    const code = line.slice(index + length, close);
    prose += keep(/^ .*\S.* $/.test(code) ? code.slice(1, -1) : code);
    index = close + length;
  }
  return (
    prose
      .replace(IMAGE, "$1")
      .replace(LINK, "$1")
      .replace(REFERENCE_LINK, "$1")
      // Underscores stay: in replies they name files and identifiers far more often than emphasis.
      // Only paired markers that do not touch a slash: globs such as `src/**/*.ts` are not emphasis.
      .replace(/(?<![\w*~/])(\*\*|~~)(?=[^\s/])(.+?)(?<=[^\s/])\1(?![\w*~/])/g, "$2")
      .replace(/(?<![\w*/])\*(?=[^\s/*])((?:(?!\*).)+?)(?<=[^\s/*])\*(?![\w*/])/g, "$1")
      .replace(KEPT, (_match, keptIndex: string) => kept[Number(keptIndex)]!)
  );
}

/** Up to `limit` blockquote markers off a line, and how many there were. */
function unquote(line: string, limit = Number.POSITIVE_INFINITY) {
  let depth = 0;
  let rest = line;
  for (
    let marker = /^ {0,3}> ?/.exec(rest);
    marker && depth < limit;
    marker = /^ {0,3}> ?/.exec(rest)
  ) {
    rest = rest.slice(marker[0].length);
    depth += 1;
  }
  return { depth, rest };
}

/** A line's text without its heading or list marker; the quote marker is already off. */
function stripBlock(line: string): string {
  const heading = /^\s{0,3}#{1,6}(?:\s+(.*?))?(?:\s+#+)?\s*$/.exec(line);
  if (heading) return heading[1] ?? "";
  return line.replace(/^\s*(?:[-*+]\s+(?:\[[ xX]\]\s+)?|\d+[.)]\s+)/, "");
}

/** One line of plain text from a message's Markdown, capped; null when nothing readable is left. */
export function conversationPreviewText(markdown: string): string | null {
  const lines: string[] = [];
  let fence: { readonly marker: string; readonly depth: number } | null = null;
  const state = { inComment: false };
  // An indented code block starts after a blank line, outside a list, whose lines indent alike.
  let afterBlank = true;
  // The column a list item's content starts at; its indented code sits 4 columns further in.
  let listIndent: number | null = null;
  let inIndentedCode = false;
  // Private-use characters show nothing and would collide with the kept-piece marks.
  const text = assistantCitationsToPlainText(markdown).replace(/[\uE000\uE001]/g, "");
  for (const raw of text.split("\n")) {
    if (fence !== null) {
      const quoted = unquote(raw, fence.depth);
      // A fence inside a quote ends with the quote.
      if (quoted.depth === fence.depth) {
        const marker = /^\s*(`{3,}|~{3,})\s*$/.exec(quoted.rest)?.[1];
        if (
          marker !== undefined &&
          marker[0] === fence.marker[0] &&
          marker.length >= fence.marker.length
        )
          fence = null;
        else lines.push(quoted.rest);
        continue;
      }
      fence = null;
    }
    const quoted = unquote(raw);
    const opening = state.inComment ? undefined : FENCE.exec(quoted.rest)?.[1];
    if (opening !== undefined) {
      fence = { marker: opening, depth: quoted.depth };
      continue;
    }
    const line = quoted.rest;
    const blank = line.trim().length === 0;
    if (!state.inComment && !blank) {
      inIndentedCode = indentOf(line) >= (listIndent ?? 0) + 4 && (afterBlank || inIndentedCode);
      if (!inIndentedCode) {
        const item = LIST_ITEM.exec(line);
        if (item) listIndent = item[0].length;
        else if (afterBlank && indentOf(line) === 0) listIndent = null;
      }
    }
    afterBlank = blank;
    if (inIndentedCode) {
      if (!blank) lines.push(line.trim());
      continue;
    }
    // Reference definitions, rules and table delimiter rows have no words.
    if (!state.inComment) {
      if (/^\s{0,3}\[[^\]]+\]:\s*\S/.test(line)) continue;
      if (/^\s*(?:[-*_]\s*){3,}$/.test(line)) continue;
      if (/^\s*\|?(?:\s*:?-+:?\s*\|)+\s*:?-*:?\s*$/.test(line)) continue;
    }
    lines.push(stripInline(state.inComment ? line : stripBlock(line), state));
  }
  const plain = lines.join(" ").replace(/\s+/g, " ").trim();
  if (plain.length === 0) return null;
  const chars = Array.from(plain);
  return chars.length <= CONVERSATION_PREVIEW_MAX_CHARS
    ? plain
    : `${chars
        .slice(0, CONVERSATION_PREVIEW_MAX_CHARS - 1)
        .join("")
        .trimEnd()}…`;
}
