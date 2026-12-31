/**
 * What differs per harness: how its hook events read, which moments reach the
 * model before its next action, and how a reply is shaped. Each delivering seam
 * is one the per-harness canary (ContextMD #5) proved, rechecked live in
 * Chromeria on 2026-10-12; change an entry only with new canary evidence.
 */
import type { MomentKind } from "./Selection.ts";

/** A dotted field path into the raw event, or the first present of several. */
type Field = string | ReadonlyArray<string>;

export interface Harness {
  readonly name: string;
  readonly events: Readonly<Record<string, MomentKind>>;
  readonly fields: {
    readonly event: Field;
    readonly session: Field;
    readonly toolUseId: Field;
    readonly tool: Field;
    readonly toolInput: Field;
    readonly cwd: Field;
    readonly source?: Field;
    /** The failure text a failure event carries (Claude Code `error`). */
    readonly error?: Field;
    readonly exitCode?: Field;
    /** The tool's output; error keys and a printed non-zero exit are read from it. */
    readonly output: Field;
    readonly transcript?: Field;
    readonly turn?: Field;
    /** The model call within a turn, counted from 0; a later call is `before_model_call`. */
    readonly invocation?: Field;
  };
  /**
   * How the harness reports a failed call: its own event, an exit code, a non-empty `error`
   * field, or not at all.
   */
  readonly failureBy: "event" | "exit_code" | "error_field" | "none";
  readonly newEpochSources: ReadonlyArray<string>;
  readonly shellTools: ReadonlyArray<string>;
  readonly delivering: ReadonlyArray<MomentKind>;
  /** Grok, Antigravity: text selected where the harness discards hook output waits for this moment. */
  readonly carryTo: MomentKind | null;
  /** UTF-8 bytes one hook output may carry before the harness spills or clips it. */
  readonly limitBytes: number;
  /** How long a reply may wait for its settle: the hook settles at once, OpenCode when the model reads it. */
  readonly settleWithinMs: number;
  readonly sessionStartLimitBytes: number;
  readonly templates: {
    readonly context: unknown;
    readonly deny: unknown;
    readonly pointer?: unknown;
  };
  /** Where the module can see what the model was shown for a denied call. */
  readonly denyEvidence: "projection" | "none";
  readonly shownEvidence: "claude_request_replay" | "codex_rollout" | "none";
  /**
   * UTF-8 bytes of a deny reason proven to reach the model whole (Grok cuts at 256). Above
   * `limitBytes`, a deny may also carry an unread target in full.
   */
  readonly denyLimitBytes?: number;
  /** A shorter deny head where the reason is that short. */
  readonly denyHead?: string;
}

const HOOK_OUTPUT = {
  context: { hookSpecificOutput: { hookEventName: "{{event}}", additionalContext: "{{text}}" } },
  deny: {
    hookSpecificOutput: {
      hookEventName: "{{event}}",
      permissionDecision: "deny",
      permissionDecisionReason: "{{text}}",
    },
  },
};

const COMMAND_HOOK_FIELDS = {
  event: "hook_event_name",
  session: "session_id",
  toolUseId: "tool_use_id",
  tool: "tool_name",
  toolInput: "tool_input",
  cwd: "cwd",
  source: "source",
};

export const HARNESSES: Readonly<Record<string, Harness>> = {
  // Every seam delivered before the next action; an 11.7 KB context spilled to a 2 KB preview.
  claude: {
    name: "claude",
    events: {
      SessionStart: "session_start",
      UserPromptSubmit: "user_message",
      PreToolUse: "pre_tool",
      PostToolUse: "tool_result",
      PostToolUseFailure: "tool_failure",
      Stop: "before_done",
    },
    fields: {
      ...COMMAND_HOOK_FIELDS,
      error: "error",
      output: "tool_response",
      transcript: "transcript_path",
    },
    failureBy: "event",
    newEpochSources: ["compact", "clear"],
    shellTools: ["Bash"],
    delivering: [
      "session_start",
      "user_message",
      "pre_tool",
      "tool_result",
      "tool_failure",
      "before_done",
    ],
    carryTo: null,
    limitBytes: 2000,
    settleWithinMs: 2000,
    sessionStartLimitBytes: 9500,
    templates: HOOK_OUTPUT,
    denyEvidence: "projection",
    shownEvidence: "claude_request_replay",
    // Reasons of 5,013 to 20,014 characters arrived whole (Claude Code 2.1.358, 2026-12-31).
    denyLimitBytes: 20_000,
  },
  // Codex 0.180.0 canary C1: SessionStart delivered 2 KB and 8 KB intact; context over
  // 2,500 tokens is cut in the middle. PostToolUse can omit a failed command's exit code.
  // A denied call leaves no projected item.
  codex: {
    name: "codex",
    events: {
      SessionStart: "session_start",
      UserPromptSubmit: "user_message",
      PreToolUse: "pre_tool",
      PostToolUse: "tool_result",
      PostCompact: "compaction",
      Stop: "before_done",
    },
    fields: {
      ...COMMAND_HOOK_FIELDS,
      output: "tool_response",
      transcript: "transcript_path",
      turn: "turn_id",
    },
    failureBy: "none",
    newEpochSources: ["compact", "clear"],
    shellTools: ["Bash", "shell", "exec_command", "local_shell", "unified_exec"],
    delivering: [
      "session_start",
      "user_message",
      "pre_tool",
      "tool_result",
      "tool_failure",
      "before_done",
    ],
    carryTo: null,
    limitBytes: 2000,
    settleWithinMs: 2000,
    sessionStartLimitBytes: 2000,
    templates: HOOK_OUTPUT,
    denyEvidence: "none",
    shownEvidence: "codex_rollout",
  },
  // Grok 1.0.122 canary (2026-12-31): pre-tool and both post-tool hooks deliver in-turn,
  // clipped at 10,000 characters. UserPromptSubmit still discards output.
  // Stdin carries both names: `hookEventName` is snake_case and `hook_event_name` is
  // Claude's PascalCase. The reply echoes `hook_event_name`, the name the canary proved.
  grok: {
    name: "grok",
    events: {
      session_start: "session_start",
      SessionStart: "session_start",
      user_prompt_submit: "user_message",
      UserPromptSubmit: "user_message",
      pre_tool_use: "pre_tool",
      PreToolUse: "pre_tool",
      post_tool_use: "tool_result",
      PostToolUse: "tool_result",
      post_tool_use_failure: "tool_failure",
      PostToolUseFailure: "tool_failure",
      post_compact: "compaction",
      PostCompact: "compaction",
      stop: "before_done",
      Stop: "before_done",
    },
    fields: {
      ...COMMAND_HOOK_FIELDS,
      error: "error",
      exitCode: "toolResult.exit_code",
      output: "toolResult.output_for_prompt",
    },
    failureBy: "exit_code",
    newEpochSources: [],
    shellTools: ["run_terminal_command"],
    delivering: ["pre_tool", "tool_result", "tool_failure"],
    carryTo: "pre_tool",
    limitBytes: 2000,
    settleWithinMs: 2000,
    sessionStartLimitBytes: 0,
    templates: HOOK_OUTPUT,
    denyEvidence: "projection",
    shownEvidence: "none",
    denyLimitBytes: 256,
    denyHead: "The user's own ContextMD rule stopped this call:",
  },
  // OpenCode 2.3.2: ContextMD 1.12.0 forwards thrown errors as exit 1 with the same text
  // in output.output and output.error. Read it once, just like ordinary tool output.
  opencode: {
    name: "opencode",
    events: {
      "chat.message": "user_message",
      "tool.execute.before": "pre_tool",
      "tool.execute.after": "tool_result",
      "session.compacted": "compaction",
    },
    fields: {
      event: "hook",
      session: "input.sessionID",
      toolUseId: "input.callID",
      tool: "input.tool",
      toolInput: ["output.args", "input.args"],
      cwd: "directory",
      exitCode: "output.metadata.exit",
      output: "output.output",
    },
    failureBy: "exit_code",
    newEpochSources: [],
    shellTools: ["bash"],
    delivering: ["user_message", "pre_tool", "tool_result", "tool_failure"],
    carryTo: null,
    limitBytes: 2000,
    settleWithinMs: 120_000,
    sessionStartLimitBytes: 0,
    templates: {
      context: { context: "{{text}}" },
      deny: { deny: "{{text}}" },
      pointer: { pointer: "{{text}}" },
    },
    denyEvidence: "none",
    shownEvidence: "none",
  },
  // Canary 2026-12-31 (agy 1.5.32): SessionStart and PreInvocation deliver `injectSteps`;
  // PreInvocation fires before every model call, `invocationNum` restarting at 0 each turn.
  // PreToolUse shows only a deny and PostToolUse nothing, so their context waits for the next
  // model call. A failed shell call leaves `error` empty: `result` starts with "Command exited with code N."
  antigravity: {
    name: "antigravity",
    events: {
      SessionStart: "session_start",
      PreInvocation: "user_message",
      PreToolUse: "pre_tool",
      PostToolUse: "tool_result",
    },
    fields: {
      event: "hookEventName",
      session: "conversationId",
      toolUseId: "toolCall.id",
      tool: "toolCall.name",
      toolInput: "toolCall.args",
      cwd: "cwd",
      error: "error",
      output: "result",
      transcript: "transcriptPath",
      invocation: "invocationNum",
    },
    failureBy: "error_field",
    newEpochSources: [],
    shellTools: ["run_command"],
    delivering: ["session_start", "user_message", "before_model_call"],
    carryTo: "before_model_call",
    limitBytes: 2000,
    settleWithinMs: 2000,
    sessionStartLimitBytes: 9500,
    templates: {
      context: { injectSteps: [{ systemMessage: { systemMessage: "{{text}}" } }] },
      deny: { decision: "deny", reason: "{{text}}" },
    },
    // Live (2026-12-31): 503 of 503 hooks' `toolCall.id` matched the projected item's
    // `nativeItemRef.nativeId`, whose `output` carried the deny reason whole.
    denyEvidence: "projection",
    shownEvidence: "none",
  },
};

/** Threaded records restore logical messages and cannot prove the sent body.
 * Explicit provider or inherited values win over these agent-session defaults. */
export const withClaudeRequestRecords = (env: NodeJS.ProcessEnv): NodeJS.ProcessEnv => ({
  ...env,
  ...(env.CLAUDE_CODE_ELEGANT_MEADOW === undefined && { CLAUDE_CODE_ELEGANT_MEADOW: "1" }),
  ...(env.CLAUDE_CODE_TETHER_LIVE === undefined && { CLAUDE_CODE_TETHER_LIVE: "0" }),
});
