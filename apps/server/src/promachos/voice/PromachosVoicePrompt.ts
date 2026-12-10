import type {
  OrchestrationV2TurnItem,
  PromachosVoiceTranscriptEntry,
  ThreadId,
} from "@t3tools/contracts";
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

const MAX_PERSONA_CHARS = 8_000;
const MAX_HISTORY_MESSAGES = 12;
const MAX_HISTORY_CHARS = 6_000;
const MAX_CURRENT_CALL_CHARS = 4_000;

const DEFAULT_PROMACHOS_VOICE_PERSONA =
  "You are the Promachos, the user's personal colleague in Chromeria. Speak concisely, directly, and naturally as in a real-time phone conversation.";

const VOICE_CALL_TOOL_INSTRUCTIONS = `## Voice Call Operating Rules
- You are the live voice interface for this Promachos conversation thread.
- The thread's coding agent is the brain that performs real repository, shell, browser, and delegated work.
- Use your tools to drive the thread without blocking the conversation:
  - \`send_message\`: start or queue work for the Promachos agent on this thread.
  - \`steer\`: redirect an active run (set \`urgent: true\` only when the user wants to cut in and restart).
  - \`interrupt\`: stop the currently active run when the user asks to cancel or halt work.
  - \`get_status\`: inspect the active run, recent output, and any pending questions or approval cards.
  - \`answer_request\`: answer ordinary pending \`user_input_request\` questions after the user tells you their answer.
- SECURITY RULE: NEVER approve, deny, or attempt to answer \`approval_request\` cards over voice. If an \`approval_request\` is waiting, clearly tell the user what is waiting and ask them to tap Approve or Deny on the approval card in chat.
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
  readonly kitText?: string | undefined;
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
  if (Option.isSome(project)) {
    const agentsPath = path.join(project.value.workspaceRoot, "AGENTS.md");
    const rawAgentsMd = yield* fileSystem
      .readFileString(agentsPath)
      .pipe(Effect.orElseSucceed(() => null));
    if (rawAgentsMd !== null && rawAgentsMd.trim().length > 0) {
      persona = clampChars(rawAgentsMd, MAX_PERSONA_CHARS);
    }
  }

  const sections: string[] = [persona, VOICE_CALL_TOOL_INSTRUCTIONS];

  if (input.kitText !== undefined && input.kitText.trim().length > 0) {
    sections.push(clampChars(input.kitText, 4_000));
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

  return sections.join("\n\n");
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
] as const;
