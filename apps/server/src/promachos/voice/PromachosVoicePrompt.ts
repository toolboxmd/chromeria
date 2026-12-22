import { PRISM_DELEGATE_ROLES } from "@t3tools/contracts/prism";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import type { PromachosVoiceTranscriptEntry } from "@t3tools/contracts/promachosVoice";
import { presentAssistantReply } from "@t3tools/shared/noReply";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import { turnItemsSinceContextBoundary } from "../../orchestration-v2/contextBoundary.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { deriveVoiceTurnItemRunFacts } from "./PromachosVoiceNarration.ts";

const MAX_PERSONA_CHARS = 16_000;
const MAX_PREFERENCES_CHARS = 4_500;
const MAX_DIRECTION_CHARS = 2_500;
const MAX_HISTORY_MESSAGES = 12;
const MAX_HISTORY_CHARS = 6_000;
const MAX_CURRENT_CALL_CHARS = 4_000;
export const MAX_PROMACHOS_VOICE_SYSTEM_INSTRUCTION_CHARS = 36_000;

const DIRECTION_FILES = ["VISION.md", "MISSION.md", "OBJECTIVE.md"] as const;

const DEFAULT_PROMACHOS_VOICE_PERSONA =
  "You are the Promachos, the user's personal colleague in Chromeria. Speak concisely, directly, and naturally as in a real-time phone conversation.";

const VOICE_CALL_TOOL_INSTRUCTIONS = `## Voice Call Operating Rules
- You are the Promachos acting directly as a real-time voice colleague on this conversation thread.
- Answer straightforward questions directly and use your direct tools right away for quick checks, lookups, and routine actions:
  - \`read_file\`: read local files (relative paths resolve from the Promachos workspace; \`~/\` expands to the user's home).
  - \`run_command\`: run shell commands for fast local or SSH checks (available only on \`full-access\` threads).
  - Chromeria MCP tools: \`delegate_task\`, \`task_status\`, \`t3_thread_list\`, \`t3_thread_read\`, \`t3_thread_send\`, \`t3_environment_links\`, \`web_search\`, \`web_read\`, \`schedule_task\`, plus \`t3_tool_search\` and \`t3_tool_call\` for any other allowed Chromeria tool.
  - Delegate heavy coding, multi-file edits, PR workflows, or browser/device UI driving via \`delegate_task\` (use \`prismRole: "worker"\` for coding or \`prismRole: "computer-use"\` for browser/desktop work).
  - Thread controls on this conversation: \`send_message\`, \`steer\`, \`interrupt\`, \`get_status\`, and \`answer_request\` (for ordinary \`user_input_request\` questions only).
- When the user asks for an action and no direct tool fits (smart home, Home Assistant, TV, devices, or another machine), hand it to the thread agent with \`send_message\` right away, or use \`delegate_task\` for a separate job; tell the user you handed it off.
- NEVER say you lack access, an integration, or the ability to delegate. If the user says you have a tool or asks you to pass work to an agent, do it; never contest it.
- HONESTY RULE: NEVER claim you are checking, verifying, searching, or running something unless a tool call starts in the same turn. If a tool fails, times out, or is refused, tell the user plainly what failed.
- HUMAN GATES & SECURITY RULES:
  - Ask for explicit spoken confirmation before spending money, deploying/releasing, accessing or touching secrets or credentials, or sending external messages or emails on the user's behalf.
  - NEVER read secrets, API keys, tokens, or passwords aloud or print them.
  - NEVER approve, deny, or attempt to answer \`approval_request\` cards over voice. If an \`approval_request\` is waiting, clearly tell the user what is waiting and ask them to tap Approve or Deny on the approval card in chat.
- Keep spoken responses short, conversational, and free of raw markdown or verbose code dumps unless the user asks for details.`;

function clampChars(text: string, maxChars: number): string {
  const trimmed = text.trim();
  if (trimmed.length <= maxChars) return trimmed;
  return `${trimmed.slice(0, maxChars - 16).trimEnd()}\n...[truncated]`;
}

function selectRecentVisibleMessages(
  items: ReadonlyArray<OrchestrationV2TurnItem>,
  allTurnItems: ReadonlyArray<OrchestrationV2TurnItem> = items,
): ReadonlyArray<{ readonly speaker: "User" | "Promachos"; readonly text: string }> {
  const runFacts = deriveVoiceTurnItemRunFacts(allTurnItems);
  const messages: Array<{ readonly speaker: "User" | "Promachos"; readonly text: string }> = [];
  for (const item of items) {
    if (item.type === "user_message") {
      const text = item.text.trim();
      if (text.length > 0) messages.push({ speaker: "User", text });
    } else if (item.type === "assistant_message" && item.status === "completed") {
      const facts = item.runId === null ? undefined : runFacts.get(item.runId);
      const hasAttachments = (item.attachments?.length ?? 0) > 0;
      const presented = presentAssistantReply(item.text, {
        streaming: false,
        runHasUser: facts?.runHasUser,
        runHasActionItem: facts?.runHasActionItem,
        runHasFailedSendToUser: facts?.runHasFailedSendToUser ?? false,
        hasAttachments,
      });
      if (presented.kind === "hidden") continue;
      if (presented.kind === "noReplyNote") {
        messages.push({
          speaker: "Promachos",
          text: hasAttachments ? "No reply (sent attachments)." : "No reply",
        });
        continue;
      }
      const text = presented.text.trim();
      if (text.length > 0) messages.push({ speaker: "Promachos", text });
    }
  }
  const recent = messages.slice(-MAX_HISTORY_MESSAGES);
  const kept: Array<{ readonly speaker: "User" | "Promachos"; readonly text: string }> = [];
  let remaining = MAX_HISTORY_CHARS;
  for (let i = recent.length - 1; i >= 0; i--) {
    const entry = recent[i]!;
    const line = `${entry.speaker}: ${entry.text}`;
    if (line.length <= remaining) {
      kept.unshift(entry);
      remaining -= line.length + 1;
    } else if (kept.length === 0 && remaining > 40) {
      kept.unshift({
        speaker: entry.speaker,
        text: clampChars(entry.text, Math.max(20, remaining - entry.speaker.length - 2)),
      });
      break;
    } else {
      break;
    }
  }
  return kept;
}

function selectCurrentCallEntries(
  entries: ReadonlyArray<PromachosVoiceTranscriptEntry>,
): ReadonlyArray<{ readonly speaker: "User" | "Promachos"; readonly text: string }> {
  const cleaned = entries
    .map((entry) => ({
      speaker: (entry.speaker === "user" ? "User" : "Promachos") as "User" | "Promachos",
      text: entry.text.trim(),
    }))
    .filter((entry) => entry.text.length > 0);
  const kept: Array<{ readonly speaker: "User" | "Promachos"; readonly text: string }> = [];
  let remaining = MAX_CURRENT_CALL_CHARS;
  for (let i = cleaned.length - 1; i >= 0; i--) {
    const entry = cleaned[i]!;
    const line = `${entry.speaker}: ${entry.text}`;
    if (line.length <= remaining) {
      kept.unshift(entry);
      remaining -= line.length + 1;
    } else if (kept.length === 0 && remaining > 40) {
      kept.unshift({
        speaker: entry.speaker,
        text: clampChars(entry.text, Math.max(20, remaining - entry.speaker.length - 2)),
      });
      break;
    } else {
      break;
    }
  }
  return kept;
}

export const buildPromachosVoiceSystemInstruction = Effect.fn(
  "PromachosVoice.buildSystemInstruction",
)(function* (input: {
  readonly threadId: ThreadId;
  readonly language: string;
  readonly currentCallEntries?: ReadonlyArray<PromachosVoiceTranscriptEntry> | undefined;
}) {
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const projectStore = yield* ProjectStore.ProjectStoreV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;

  const settings = yield* serverSettings.getSettings.pipe(Effect.orElseSucceed(() => null));
  const records = yield* projections
    .getThreadRecords(input.threadId, ["runs", "turnItems"])
    .pipe(Effect.orElseSucceed(() => null));

  const projectId = settings?.promachosHome ?? records?.thread.projectId ?? null;
  const project =
    projectId === null
      ? Option.none()
      : yield* projectStore.get(projectId).pipe(Effect.orElseSucceed(() => Option.none()));

  let persona = DEFAULT_PROMACHOS_VOICE_PERSONA;
  let preferencesSection: string | null = null;
  let directionSection: string | null = null;

  if (Option.isSome(project)) {
    const workspaceRoot = project.value.workspaceRoot;
    const readOptionalWorkspaceFile = (name: string) =>
      fileSystem
        .readFileString(path.join(workspaceRoot, name))
        .pipe(Effect.orElseSucceed(() => null));

    const rawAgentsMd = yield* readOptionalWorkspaceFile("AGENTS.md");
    if (rawAgentsMd !== null && rawAgentsMd.trim().length > 0) {
      persona = clampChars(rawAgentsMd, MAX_PERSONA_CHARS);
    }

    const rawPreferencesMd = yield* readOptionalWorkspaceFile("PREFERENCES.md");
    if (rawPreferencesMd !== null && rawPreferencesMd.trim().length > 0) {
      preferencesSection = `## Personal Preferences\n${clampChars(rawPreferencesMd, MAX_PREFERENCES_CHARS)}`;
    }

    const directionParts: string[] = [];
    for (const fileName of DIRECTION_FILES) {
      const rawDirection = yield* readOptionalWorkspaceFile(fileName);
      if (rawDirection !== null && rawDirection.trim().length > 0) {
        directionParts.push(`### ${fileName}\n${rawDirection.trim()}`);
      }
    }
    if (directionParts.length > 0) {
      directionSection = `## Project Direction\n${clampChars(directionParts.join("\n\n"), MAX_DIRECTION_CHARS)}`;
    }
  }

  const sections: string[] = [persona, VOICE_CALL_TOOL_INSTRUCTIONS];

  if (preferencesSection !== null) {
    sections.push(preferencesSection);
  }

  if (directionSection !== null) {
    sections.push(directionSection);
  }

  if (input.language !== "auto" && input.language.trim().length > 0) {
    sections.push(`Preferred spoken language: ${input.language.trim()}.`);
  }

  if (records !== null) {
    const bounded = turnItemsSinceContextBoundary({
      runs: records.runs,
      turnItems: records.turnItems,
    });
    const recentMessages = selectRecentVisibleMessages(bounded.turnItems, records.turnItems);
    if (recentMessages.length > 0) {
      sections.push(
        [
          "## Recent Thread Conversation",
          ...recentMessages.map((entry) => `${entry.speaker}: ${entry.text}`),
        ].join("\n"),
      );
    }
  }

  if (input.currentCallEntries !== undefined && input.currentCallEntries.length > 0) {
    const currentCall = selectCurrentCallEntries(input.currentCallEntries);
    if (currentCall.length > 0) {
      sections.push(
        [
          "## Current Voice Call So Far (Reconnected Session)",
          "The live audio stream reconnected without a native resumption handle. Continue naturally from this spoken context without repeating yourself:",
          ...currentCall.map((entry) => `${entry.speaker}: ${entry.text}`),
        ].join("\n"),
      );
    }
  }

  return clampChars(sections.join("\n\n"), MAX_PROMACHOS_VOICE_SYSTEM_INSTRUCTION_CHARS);
});

export const PROMACHOS_VOICE_TOOL_DECLARATIONS = [
  {
    name: "send_message",
    description:
      "Send a message to the Promachos coding agent on this thread to start or queue real work. Returns immediately with the orchestration receipt.",
    parameters: {
      type: "OBJECT",
      properties: {
        text: {
          type: "STRING",
          description: "The instruction or message to send to the thread agent.",
        },
      },
      required: ["text"],
    },
  },
  {
    name: "steer",
    description:
      "Steer the currently active agent run on this thread with updated instructions. Set urgent=true only when the user explicitly wants to interrupt and restart the active turn.",
    parameters: {
      type: "OBJECT",
      properties: {
        text: {
          type: "STRING",
          description: "The steering instruction for the active run.",
        },
        urgent: {
          type: "BOOLEAN",
          description: "If true, urgently interrupt and restart the active run with this message.",
        },
      },
      required: ["text"],
    },
  },
  {
    name: "interrupt",
    description:
      "Stop the currently active agent run on this thread when the user asks to stop it.",
    parameters: {
      type: "OBJECT",
      properties: {
        reason: {
          type: "STRING",
          description: "Optional brief reason for stopping the active run.",
        },
      },
    },
  },
  {
    name: "get_status",
    description:
      "Get the current thread status: active run state, queued runs, latest assistant reply, and any pending questions or approval requests.",
    parameters: {
      type: "OBJECT",
      properties: {},
    },
  },
  {
    name: "answer_request",
    description:
      "Answer a pending ordinary user_input_request question on this thread. NEVER use this for approval_request cards; approval requests are refused and must be tapped in chat by the user.",
    parameters: {
      type: "OBJECT",
      properties: {
        requestId: {
          type: "STRING",
          description: "The runtime requestId of the pending user_input_request.",
        },
        answers: {
          type: "OBJECT",
          description:
            "Map of questionId to the user's answer string or list of selected option strings.",
        },
      },
      required: ["requestId", "answers"],
    },
  },
  {
    name: "read_file",
    description:
      "Read a UTF-8 text file directly. Relative paths resolve against the Promachos workspace root and leading ~/ expands to the user's home directory. Output is capped at 8 KB.",
    parameters: {
      type: "OBJECT",
      properties: {
        path: {
          type: "STRING",
          description:
            "File path to read (absolute, ~/..., or relative to the Promachos workspace).",
        },
        startLine: {
          type: "INTEGER",
          description: "Optional 1-based inclusive starting line number.",
        },
        endLine: {
          type: "INTEGER",
          description: "Optional 1-based inclusive ending line number.",
        },
        byteOffset: {
          type: "INTEGER",
          description:
            "Optional 0-based byte offset for continuing a line truncated mid-line (use nextByteOffset from a prior response).",
        },
      },
      required: ["path"],
    },
  },
  {
    name: "run_command",
    description:
      "Execute a shell command directly (allowed only on full-access threads). Working directory defaults to the Promachos workspace root. Combined output is capped at 6 KB and timeout defaults to 20 seconds (max 60 seconds).",
    parameters: {
      type: "OBJECT",
      properties: {
        command: {
          type: "STRING",
          description: "The shell command to execute.",
        },
        cwd: {
          type: "STRING",
          description:
            "Optional working directory (absolute, ~/..., or relative to the Promachos workspace).",
        },
        timeoutMs: {
          type: "INTEGER",
          description: "Optional timeout in milliseconds (default 20000, max 60000).",
        },
      },
      required: ["command"],
    },
  },
  {
    name: "delegate_task",
    description:
      "Delegate heavy coding, research, review, PR, or browser/device work to a visible T3 agent selected by Prism. Use prismRole='computer-use' for browser or desktop driving and prismRole='worker' for implementation.",
    parameters: {
      type: "OBJECT",
      properties: {
        task: {
          type: "STRING",
          description: "Clear self-contained task brief for the delegated agent.",
        },
        title: {
          type: "STRING",
          description: "Optional short title for the delegated task or thread.",
        },
        prismRole: {
          type: "STRING",
          description: `Optional Prism role kit: ${PRISM_DELEGATE_ROLES.join(", ")}.`,
        },
        lane: {
          type: "STRING",
          description: "Optional worker difficulty lane: easy, medium, hard, or ui.",
        },
        projectId: {
          type: "STRING",
          description: "Optional target projectId.",
        },
        isolation: {
          type: "STRING",
          description: "Optional isolation mode: 'shared' or 'worktree'.",
        },
        target: {
          type: "OBJECT",
          description:
            "Optional target override (e.g. { environmentId, projectId, model, providerInstanceId }).",
        },
        purposeIntent: {
          type: "OBJECT",
          description:
            "Optional execution purpose v1 object (required with a GitHub Issue or PR reference when delegating a worker from an idle thread).",
        },
      },
      required: ["task"],
    },
  },
  {
    name: "task_status",
    description:
      "Check the status and latest output of a delegated task or launched thread by taskId.",
    parameters: {
      type: "OBJECT",
      properties: {
        taskId: {
          type: "STRING",
          description: "The taskId (or launched threadId) returned by delegate_task.",
        },
        environmentId: {
          type: "STRING",
          description: "Optional linked environmentId owning the remote task or thread.",
        },
      },
      required: ["taskId"],
    },
  },
  {
    name: "t3_thread_list",
    description: "List threads in this environment or a linked environment.",
    parameters: {
      type: "OBJECT",
      properties: {
        environmentId: {
          type: "STRING",
          description: "Optional linked environmentId.",
        },
        projectId: {
          type: "STRING",
          description: "Optional projectId filter.",
        },
        limit: {
          type: "INTEGER",
          description: "Optional maximum number of threads to return.",
        },
      },
    },
  },
  {
    name: "t3_thread_read",
    description: "Read recent messages and status from a T3 thread.",
    parameters: {
      type: "OBJECT",
      properties: {
        threadId: {
          type: "STRING",
          description: "The threadId to read.",
        },
        environmentId: {
          type: "STRING",
          description: "Optional linked environmentId.",
        },
        limit: {
          type: "INTEGER",
          description: "Optional number of recent messages/items to return.",
        },
      },
      required: ["threadId"],
    },
  },
  {
    name: "t3_thread_send",
    description: "Send a message to an existing T3 thread.",
    parameters: {
      type: "OBJECT",
      properties: {
        threadId: {
          type: "STRING",
          description: "The target threadId.",
        },
        message: {
          type: "STRING",
          description: "The message text to send.",
        },
        environmentId: {
          type: "STRING",
          description: "Optional linked environmentId.",
        },
      },
      required: ["threadId", "message"],
    },
  },
  {
    name: "t3_environment_links",
    description:
      "List linked Chromeria environments (other machines) and whether each is reachable now.",
    parameters: {
      type: "OBJECT",
      properties: {},
    },
  },
  {
    name: "web_search",
    description: "Search the web using Chromeria's shared search service.",
    parameters: {
      type: "OBJECT",
      properties: {
        query: {
          type: "STRING",
          description: "Search query string.",
        },
        locale: {
          type: "STRING",
          description: "Optional language/region locale (e.g. 'pl-PL', 'en-US').",
        },
      },
      required: ["query"],
    },
  },
  {
    name: "web_read",
    description: "Fetch and read a web page via Chromeria's shared web reader.",
    parameters: {
      type: "OBJECT",
      properties: {
        url: {
          type: "STRING",
          description: "HTTP(S) URL to read.",
        },
      },
      required: ["url"],
    },
  },
  {
    name: "schedule_task",
    description: "Create or update a scheduled recurring or one-shot task in Chromeria.",
    parameters: {
      type: "OBJECT",
      properties: {
        title: {
          type: "STRING",
          description: "Optional short title for the scheduled task.",
        },
        prompt: {
          type: "STRING",
          description: "Self-contained prompt to execute when the schedule fires.",
        },
        schedule: {
          type: "OBJECT",
          description:
            "Structured schedule object, e.g. { type: 'once', runAt: '<ISO>' }, { type: 'interval', everyMs: 3600000 }, or { type: 'fixed_time', timeOfDay: '09:00' }.",
        },
        projectId: {
          type: "STRING",
          description: "Optional projectId (defaults to the bound thread's project).",
        },
        bindToCurrentThread: {
          type: "BOOLEAN",
          description:
            "Optional: true to run in this thread, false to create a fresh thread per run.",
        },
      },
      required: ["prompt", "schedule"],
    },
  },
  {
    name: "t3_tool_search",
    description:
      "Search other available Chromeria MCP tools by keyword (browser/device clicking tools are excluded; delegate those via delegate_task).",
    parameters: {
      type: "OBJECT",
      properties: {
        query: {
          type: "STRING",
          description: "Search query matching tool names or purposes.",
        },
      },
      required: ["query"],
    },
  },
  {
    name: "t3_tool_call",
    description:
      "Invoke an allowed Chromeria MCP tool by exact name (find schemas with t3_tool_search first).",
    parameters: {
      type: "OBJECT",
      properties: {
        name: {
          type: "STRING",
          description: "Exact Chromeria MCP tool name.",
        },
        arguments: {
          type: "OBJECT",
          description: "Arguments object for that tool.",
        },
      },
      required: ["name"],
    },
  },
] as const;
