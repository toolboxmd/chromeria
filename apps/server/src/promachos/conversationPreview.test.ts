import { assert, it as effectIt } from "@effect/vitest";
import { MessageId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";
import { describe, expect, it } from "vite-plus/test";

import { serializeComposerFileLink } from "@t3tools/shared/composerTrigger";
import { NO_REPLY_MARKER } from "@t3tools/shared/noReply";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  buildPreviewCandidatePageSql,
  CONVERSATION_PREVIEW_MAX_CHARS,
  conversationPreviewFromProjection,
  conversationPreviewText,
  loadLatestConversationPreviewsFromSql,
  MAX_PREVIEW_CANDIDATE_PAGES,
} from "./conversationPreview.ts";

describe("conversationPreviewText", () => {
  it.each([
    ["plain text", "Hello there", "Hello there"],
    [
      "headings and paragraphs",
      "# Plan\n\nFirst step.\nSecond step.",
      "Plan First step. Second step.",
    ],
    [
      "emphasis and inline code",
      "**Bold**, *soft*, ~~gone~~ and `vp i`",
      "Bold, soft, gone and vp i",
    ],
    ["snake_case words", "Set my_var_name in config_file", "Set my_var_name in config_file"],
    [
      "underscores as written",
      "Edit __init__.py, _not emphasis_",
      "Edit __init__.py, _not emphasis_",
    ],
    [
      "globs as written",
      "Run tests in src/**/*.test.ts and 2 * 3 * 4",
      "Run tests in src/**/*.test.ts and 2 * 3 * 4",
    ],
    ["nested emphasis", "***Done*** and **bold *both***", "Done and bold both"],
    [
      "two globs in one sentence",
      "Run src/**/*.test.ts and tests/**/*.spec.ts.",
      "Run src/**/*.test.ts and tests/**/*.spec.ts.",
    ],
    ["a glob before bold text", "Run src/**/*.ts, then **build**.", "Run src/**/*.ts, then build."],
    ["links and images", "See [the docs](https://x.dev) ![logo](a.png)", "See the docs logo"],
    [
      "a link target with parentheses",
      'See [the docs](https://x.dev/a_(b) "Docs")',
      "See the docs",
    ],
    ["code spans as written", "Run `foo__bar` and ``a*b*c``", "Run foo__bar and a*b*c"],
    ["a link inside a code span", "Write `[x](url)` here", "Write [x](url) here"],
    ["closing heading hashes", "## Done ##", "Done"],
    ["reference links", "See [the docs][ref].\n\n[ref]: https://example.com", "See the docs."],
    ["fenced code as written", "```sh\n# install\n**vp** i\n```", "# install **vp** i"],
    ["a fence inside a quote", "> ```sh\n> # install\n> **vp** i\n> ```", "# install **vp** i"],
    ["a comment inside a fence", "```html\n<!-- keep -->\n```", "<!-- keep -->"],
    ["a code span holding a shorter backtick run", "Use ``a`b__c`` here", "Use a`b__c here"],
    ["escaped characters", "\\*not emphasis\\* and 1\\. item", "*not emphasis* and 1. item"],
    [
      "a composer file mention",
      `Open ${serializeComposerFileLink("pkg/__init__.py")}`,
      "Open __init__.py",
    ],
    ["a comment across lines", "Before <!-- one\ntwo --> after", "Before after"],
    [
      "formatted text before a comment that spans lines",
      "**Ready**: run `vp i` <!-- draft note\nfor later -->",
      "Ready: run vp i",
    ],
    [
      "a comment opener inside a code span",
      "Use `<!--` to start a comment.",
      "Use <!-- to start a comment.",
    ],
    [
      "a fence inside a comment",
      ["<!--", "```md", "Hidden draft", "```", "-->", "Visible summary"].join("\n"),
      "Visible summary",
    ],
    [
      "a quoted fence keeps deeper markers",
      ["> ```sh", "> > out.txt", "> ```"].join("\n"),
      "> out.txt",
    ],
    [
      "a quoted fence ends with its quote",
      ["> ```sh", "> vp i", "", "**Setup complete.**"].join("\n"),
      "vp i Setup complete.",
    ],
    ["private-use characters", "Before \uE00042\uE001 after", "Before 42 after"],
    [
      "a fence nested in a list item",
      ["1. Create the module:", "", "   ```sh", "   touch __init__.py", "   ```"].join("\n"),
      "Create the module: touch __init__.py",
    ],
    [
      "an indented code block",
      ["Create the module:", "", "    touch __init__.py"].join("\n"),
      "Create the module: touch __init__.py",
    ],
    [
      "indented code inside a list step",
      ["1. Setup:", "", "       touch __init__.py", "2. Test."].join("\n"),
      "Setup: touch __init__.py Test.",
    ],
    [
      "list-like lines inside indented code",
      ["Add these paths:", "", "    - pkg/__main__.py", "    - pkg/__init__.py"].join("\n"),
      "Add these paths: - pkg/__main__.py - pkg/__init__.py",
    ],
    [
      "a nested list item, not code",
      ["- **First**", "    - **Second**"].join("\n"),
      "First Second",
    ],
    ["lists and quotes", "> Quoted\n- [ ] todo\n1. first\n* second", "Quoted todo first second"],
    ["code fences keep their code", "```ts\nconst a = 1;\n```", "const a = 1;"],
    ["tables and rules", "| a | b |\n| --- | --- |\n| 1 | 2 |\n\n---", "| a | b | | 1 | 2 |"],
    ["comments", "<!-- hidden -->Shown", "Shown"],
  ])("strips Markdown from %s", (_name, input, expected) => {
    expect(conversationPreviewText(input)).toBe(expected);
  });

  it.each([
    ["empty text", ""],
    ["only whitespace", " \n\t "],
    ["only a fence and a rule", "```\n```\n***"],
  ])("has no preview for %s", (_name, input) => {
    expect(conversationPreviewText(input)).toBeNull();
  });

  it("caps the line by characters, not UTF-16 units", () => {
    const exact = "a".repeat(CONVERSATION_PREVIEW_MAX_CHARS);
    expect(conversationPreviewText(exact)).toBe(exact);
    const long = "😀".repeat(CONVERSATION_PREVIEW_MAX_CHARS + 5);
    expect(conversationPreviewText(long)).toBe(
      `${"😀".repeat(CONVERSATION_PREVIEW_MAX_CHARS - 1)}…`,
    );
  });
});

describe("no-reply marker in JS and SQL conversation previews", () => {
  const threadId = ThreadId.make("thread-preview-no-reply");
  const t = (sec: number) =>
    DateTime.makeUnsafe(`2026-12-10T10:00:${String(sec).padStart(2, "0")}.000Z`);

  type PreviewTestMessage = {
    readonly id: string;
    readonly runId?: string | null;
    readonly role: "user" | "assistant";
    readonly text: string;
    readonly sec: number;
    readonly attachments?: ReadonlyArray<{
      readonly type: "image";
      readonly id: string;
      readonly name: string;
      readonly mimeType: string;
      readonly sizeBytes: number;
    }>;
  };

  type PreviewTestTool = {
    readonly id: string;
    readonly runId: string;
    readonly toolName: string;
    readonly status: "completed" | "failed" | "cancelled";
    readonly output?: unknown;
  };

  const makeProjection = (
    messages: ReadonlyArray<PreviewTestMessage>,
    tools: ReadonlyArray<PreviewTestTool> = [],
  ): Pick<OrchestrationV2ThreadProjection, "thread" | "messages" | "runs" | "turnItems"> => ({
    thread: {
      id: threadId,
      projectId: ProjectId.make("proj-1"),
      title: "Preview parity",
      providerInstanceId: ProviderInstanceId.make("codex"),
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: { parentThreadId: null, rootThreadId: threadId, relationshipToParent: null },
      forkedFrom: null,
      createdBy: "user",
      creationSource: "web",
      createdAt: t(0),
      updatedAt: t(5),
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
    runs: [] as ReadonlyArray<OrchestrationV2Run>,
    turnItems: tools.map((tool, index) => ({
      id: tool.id,
      threadId,
      runId: RunId.make(tool.runId),
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: index + 1,
      status: tool.status,
      title: null,
      startedAt: t(1),
      completedAt: t(1),
      updatedAt: t(1),
      type: "dynamic_tool",
      toolName: tool.toolName,
      input: {},
      ...(tool.output === undefined ? {} : { output: tool.output }),
    })) as unknown as OrchestrationV2ThreadProjection["turnItems"],
    messages: messages.map((msg): OrchestrationV2ConversationMessage => ({
      id: MessageId.make(msg.id),
      threadId,
      runId:
        msg.runId === undefined
          ? RunId.make(`run-${msg.id}`)
          : msg.runId
            ? RunId.make(msg.runId)
            : null,
      nodeId: null,
      role: msg.role,
      createdBy: msg.role === "user" ? "user" : "agent",
      creationSource: "web",
      text: msg.text,
      attachments: (msg.attachments ?? []) as OrchestrationV2ConversationMessage["attachments"],
      streaming: false,
      createdAt: t(msg.sec),
      updatedAt: t(msg.sec),
    })),
  });

  const querySqlPreview = (
    messages: ReadonlyArray<PreviewTestMessage>,
    tools: ReadonlyArray<PreviewTestTool> = [],
  ) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`
        INSERT INTO orchestration_v2_projection_threads (
          thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
          created_at, updated_at, archived_at, deleted_at, payload_json
        ) VALUES (
          ${threadId}, 'proj-1', 'Preview parity', 'codex', 'full-access', 'default',
          '2026-12-10T10:00:00.000Z', '2026-12-10T10:00:05.000Z', NULL, NULL,
          ${JSON.stringify({ lineage: { relationshipToParent: null } })}
        )
      `;
      for (const msg of messages) {
        const iso = `2026-12-10T10:00:${String(msg.sec).padStart(2, "0")}.000Z`;
        const runId = msg.runId === undefined ? `run-${msg.id}` : msg.runId;
        yield* sql`
          INSERT INTO orchestration_v2_projection_messages (
            message_id, thread_id, run_id, role, streaming, created_at, updated_at, payload_json
          ) VALUES (
            ${msg.id}, ${threadId}, ${runId}, ${msg.role}, 0, ${iso}, ${iso},
            ${JSON.stringify({
              text: msg.text,
              createdBy: msg.role === "user" ? "user" : "agent",
              attachments: msg.attachments ?? [],
            })}
          )
        `;
      }
      for (const [index, tool] of tools.entries()) {
        yield* sql`
          INSERT INTO orchestration_v2_projection_turn_items (
            turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json
          ) VALUES (
            ${tool.id}, ${threadId}, ${tool.runId}, ${index + 1}, 'dynamic_tool', ${tool.status},
            '2026-12-10T10:00:01.000Z',
            ${JSON.stringify({
              type: "dynamic_tool",
              toolName: tool.toolName,
              ...(tool.output === undefined ? {} : { output: tool.output }),
            })}
          )
        `;
      }
      const previews = yield* loadLatestConversationPreviewsFromSql(sql, [threadId]);
      return previews.get(threadId) ?? null;
    }).pipe(Effect.provide(SqlitePersistence.layerMemory));

  effectIt.effect(
    "skips complete exact-marker assistant messages (even past 1000 leading spaces) before truncating in both JS and SQL",
    () =>
      Effect.gen(function* () {
        const messages = [
          { id: "m1", role: "user" as const, text: "Check the nightly build", sec: 1 },
          { id: "m2", role: "assistant" as const, text: "Build passed cleanly.", sec: 2 },
          { id: "m3", role: "assistant" as const, text: `  ${NO_REPLY_MARKER}\n`, sec: 3 },
          {
            id: "m4",
            role: "assistant" as const,
            text: `${" ".repeat(1200)}${NO_REPLY_MARKER}`,
            sec: 4,
          },
        ];
        const jsPreview = conversationPreviewFromProjection(makeProjection(messages));
        const sqlPreview = yield* querySqlPreview(messages);
        assert.deepStrictEqual(jsPreview, {
          id: MessageId.make("m2"),
          role: "assistant",
          text: "Build passed cleanly.",
          updatedAt: t(2),
        });
        assert.deepStrictEqual(sqlPreview, jsPreview);
      }),
  );

  effectIt.effect(
    "strips standalone first/last-line markers (even past 1000 newlines), keeps two marker lines, and keeps protected markers as No reply in JS and SQL",
    () =>
      Effect.gen(function* () {
        const longLeadingMarker = [
          {
            id: "m1",
            role: "assistant" as const,
            text: `${NO_REPLY_MARKER}${"\n".repeat(1_050)}Build failed.`,
            sec: 1,
          },
        ];
        const jsLong = conversationPreviewFromProjection(makeProjection(longLeadingMarker));
        const sqlLong = yield* querySqlPreview(longLeadingMarker);
        assert.strictEqual(jsLong?.text, "Build failed.");
        assert.deepStrictEqual(sqlLong, jsLong);

        const twoMarkers = [
          {
            id: "m1",
            role: "assistant" as const,
            text: `${NO_REPLY_MARKER}\n${NO_REPLY_MARKER}`,
            sec: 1,
          },
        ];
        const jsTwo = conversationPreviewFromProjection(makeProjection(twoMarkers));
        const sqlTwo = yield* querySqlPreview(twoMarkers);
        assert.strictEqual(jsTwo?.text, `${NO_REPLY_MARKER} ${NO_REPLY_MARKER}`);
        assert.deepStrictEqual(sqlTwo, jsTwo);

        const midMarkerAtTruncationBoundary = [
          {
            id: "m1",
            role: "assistant" as const,
            text: `A${" ".repeat(986)}\n${NO_REPLY_MARKER}\nB`,
            sec: 1,
          },
        ];
        const jsMid = conversationPreviewFromProjection(
          makeProjection(midMarkerAtTruncationBoundary),
        );
        const sqlMid = yield* querySqlPreview(midMarkerAtTruncationBoundary);
        assert.strictEqual(jsMid?.text, `A ${NO_REPLY_MARKER}`);
        assert.deepStrictEqual(sqlMid, jsMid);

        // Exceeds one SQL candidate batch (8 rows) of consecutive hidden wakes.
        const manyHiddenWakes: Array<PreviewTestMessage> = [
          { id: "m0", role: "assistant", text: "Older real reply.", sec: 1 },
          ...Array.from({ length: 10 }, (_, idx) => ({
            id: `w${idx + 1}`,
            role: "assistant" as const,
            text: NO_REPLY_MARKER,
            sec: idx + 2,
          })),
        ];
        const jsPaged = conversationPreviewFromProjection(makeProjection(manyHiddenWakes));
        const sqlPaged = yield* querySqlPreview(manyHiddenWakes);
        assert.strictEqual(jsPaged?.id, MessageId.make("m0"));
        assert.strictEqual(jsPaged?.text, "Older real reply.");
        assert.deepStrictEqual(sqlPaged, jsPaged);

        const userProtectedMessages = [
          { id: "u1", runId: "run-user", role: "user" as const, text: "Any alerts left?", sec: 1 },
          {
            id: "a1",
            runId: "run-user",
            role: "assistant" as const,
            text: NO_REPLY_MARKER,
            sec: 2,
          },
          {
            id: "a2",
            runId: "run-wake",
            role: "assistant" as const,
            text: NO_REPLY_MARKER,
            sec: 3,
          },
        ];
        const jsUserProtected = conversationPreviewFromProjection(
          makeProjection(userProtectedMessages),
        );
        const sqlUserProtected = yield* querySqlPreview(userProtectedMessages);
        assert.strictEqual(jsUserProtected?.id, MessageId.make("a1"));
        assert.strictEqual(jsUserProtected?.noReply, true);
        assert.strictEqual(jsUserProtected?.text, "");
        assert.deepStrictEqual(sqlUserProtected, jsUserProtected);

        const blankUserReply: PreviewTestMessage[] = [
          { id: "u1", runId: "run-user", role: "user", text: "Any alerts left?", sec: 1 },
          { id: "a1", runId: "run-user", role: "assistant", text: "\n", sec: 2 },
        ];
        const jsBlankUser = conversationPreviewFromProjection(makeProjection(blankUserReply));
        const sqlBlankUser = yield* querySqlPreview(blankUserReply);
        assert.strictEqual(jsBlankUser?.id, MessageId.make("u1"));
        assert.strictEqual(jsBlankUser?.text, "Any alerts left?");
        assert.deepStrictEqual(sqlBlankUser, jsBlankUser);

        // Provider-labelled failed send_to_user ("t3-code · send_to_user complete").
        const failedSendMessages = [
          { id: "a1", runId: "run-old", role: "assistant" as const, text: "Old reply.", sec: 1 },
          {
            id: "a2",
            runId: "run-fail",
            role: "assistant" as const,
            text: NO_REPLY_MARKER,
            sec: 2,
          },
        ];
        const failedSendTools: ReadonlyArray<PreviewTestTool> = [
          {
            id: "t-fail",
            runId: "run-fail",
            toolName: "t3-code · send_to_user complete",
            status: "failed",
          },
        ];
        const jsFailedSend = conversationPreviewFromProjection(
          makeProjection(failedSendMessages, failedSendTools),
        );
        const sqlFailedSend = yield* querySqlPreview(failedSendMessages, failedSendTools);
        assert.strictEqual(jsFailedSend?.id, MessageId.make("a2"));
        assert.strictEqual(jsFailedSend?.noReply, true);
        assert.deepStrictEqual(sqlFailedSend, jsFailedSend);

        // Completed send_to_user whose nested MCP text block contains {"error":"delivery failed"}.
        const nestedErrorTools: ReadonlyArray<PreviewTestTool> = [
          {
            id: "t-nested-err",
            runId: "run-fail",
            toolName: "send_to_user",
            status: "completed",
            output: {
              content: [{ type: "text", text: JSON.stringify({ error: "delivery failed" }) }],
            },
          },
        ];
        const jsNestedErr = conversationPreviewFromProjection(
          makeProjection(failedSendMessages, nestedErrorTools),
        );
        const sqlNestedErr = yield* querySqlPreview(failedSendMessages, nestedErrorTools);
        assert.strictEqual(jsNestedErr?.id, MessageId.make("a2"));
        assert.strictEqual(jsNestedErr?.noReply, true);
        assert.deepStrictEqual(sqlNestedErr, jsNestedErr);

        const attachedMessages: ReadonlyArray<PreviewTestMessage> = [
          { id: "a1", runId: "run-old", role: "assistant" as const, text: "Old reply.", sec: 1 },
          {
            id: "a2",
            runId: "run-att",
            role: "assistant" as const,
            text: NO_REPLY_MARKER,
            sec: 2,
            attachments: [
              {
                type: "image",
                id: "att-1",
                name: "chart.png",
                mimeType: "image/png",
                sizeBytes: 128,
              },
            ],
          },
        ];
        const jsAttached = conversationPreviewFromProjection(makeProjection(attachedMessages));
        const sqlAttached = yield* querySqlPreview(attachedMessages);
        assert.strictEqual(jsAttached?.id, MessageId.make("a2"));
        assert.strictEqual(jsAttached?.noReply, true);
        assert.deepStrictEqual(sqlAttached, jsAttached);

        const userMarkerMessages = [
          { id: "u1", role: "user" as const, text: NO_REPLY_MARKER, sec: 1 },
        ];
        const jsUser = conversationPreviewFromProjection(makeProjection(userMarkerMessages));
        const sqlUser = yield* querySqlPreview(userMarkerMessages);
        assert.strictEqual(jsUser?.text, NO_REPLY_MARKER);
        assert.deepStrictEqual(sqlUser, jsUser);

        // User-started run with a delegated action item hides exact [[no-reply]] in both JS and SQL.
        const delegatedMessages = [
          {
            id: "u-del",
            runId: "run-del",
            role: "user" as const,
            text: "Check the page in the background",
            sec: 1,
          },
          {
            id: "a-del",
            runId: "run-del",
            role: "assistant" as const,
            text: NO_REPLY_MARKER,
            sec: 2,
          },
        ];
        const delegatedTools: ReadonlyArray<PreviewTestTool> = [
          {
            id: "ti-del-tool",
            runId: "run-del",
            toolName: "mcp__t3-code__delegate_task",
            status: "completed",
          },
        ];
        const jsDelegated = conversationPreviewFromProjection(
          makeProjection(delegatedMessages, delegatedTools),
        );
        const sqlDelegated = yield* querySqlPreview(delegatedMessages, delegatedTools);
        assert.strictEqual(jsDelegated?.id, MessageId.make("u-del"));
        assert.strictEqual(jsDelegated?.text, "Check the page in the background");
        assert.deepStrictEqual(sqlDelegated, jsDelegated);

        // Exceeding MAX_PREVIEW_CANDIDATE_PAGES stops scanning and falls back to an empty preview.
        const beyondPageCap: Array<PreviewTestMessage> = [
          { id: "m0", role: "assistant", text: "Ancient reply past cap.", sec: 1 },
          ...Array.from({ length: MAX_PREVIEW_CANDIDATE_PAGES * 8 + 4 }, (_, idx) => ({
            id: `cap-${String(idx + 1).padStart(3, "0")}`,
            role: "assistant" as const,
            text: NO_REPLY_MARKER,
            sec: idx + 2,
          })),
        ];
        const sqlBeyondCap = yield* querySqlPreview(beyondPageCap);
        assert.isNull(sqlBeyondCap);
      }),
  );

  effectIt.effect(
    "seeks the (thread_id, created_at, message_id) index on both first and keyset-paged SQL preview queries",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const child = ThreadId.make("hidden-child");
        const other = ThreadId.make("other");
        yield* sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,created_at,updated_at,payload_json)
          VALUES (${child}, 'p','child','codex','full-access','default','','','{"lineage":{"relationshipToParent":"subagent"}}')`;
        for (const id of [child, other, threadId]) {
          yield* sql`INSERT INTO orchestration_v2_projection_messages
            (message_id,thread_id,role,streaming,created_at,updated_at,payload_json)
            VALUES (${id},${id},'assistant',0,'2026-12-10T10:00:00.000Z','2026-12-10T10:00:00.000Z','{"text":"reply"}')`;
        }
        const queries: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
        const observe: Statement.Transformer = (statement) => {
          const compiled = statement.compile();
          if (compiled[0].includes("FROM orchestration_v2_projection_messages"))
            queries.push(compiled);
          return Effect.succeed(statement);
        };
        const previews = yield* loadLatestConversationPreviewsFromSql(sql, [
          child,
          other,
          threadId,
        ]).pipe(Effect.provideService(Statement.CurrentTransformer, observe));
        assert.equal(previews.get(child), null);
        assert.equal(previews.get(other)?.id, MessageId.make(other));
        assert.equal(previews.get(threadId)?.id, MessageId.make(threadId));
        assert.lengthOf(queries, 1);
        assert.notInclude(queries[0]![1], child);
        for (const cursor of [
          {
            beforeCreatedAt: null,
            beforeMessageId: null,
            expectedSearch:
              "SEARCH message USING INDEX orchestration_v2_projection_messages_thread_created_idx (thread_id=?)",
          },
          {
            beforeCreatedAt: "2026-12-10T10:00:08.000Z",
            beforeMessageId: "w8",
            expectedSearch:
              "SEARCH message USING INDEX orchestration_v2_projection_messages_thread_created_idx (thread_id=? AND (created_at,message_id)<(?,?))",
          },
        ]) {
          const plan = yield* sql<{ readonly detail: string }>`
            EXPLAIN QUERY PLAN ${buildPreviewCandidatePageSql(sql, {
              threadId,
              beforeCreatedAt: cursor.beforeCreatedAt,
              beforeMessageId: cursor.beforeMessageId,
            })}
          `;
          const details = plan.map((row) => row.detail);
          assert.isTrue(
            details.some((detail) => detail.includes(cursor.expectedSearch)),
            details.join("\n"),
          );
          assert.isFalse(
            details.some((detail) => detail.includes("TEMP B-TREE")),
            details.join("\n"),
          );
        }
      }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
});
