// oxlint-disable effecttsgo/node-builtin-import -- seeds and reads attachment files synchronously to assert what intake stored
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ChatAttachmentId } from "@t3tools/contracts/chatAttachment";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { createPendingAttachmentId } from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import { ForkProviderlessMessages } from "../fork/ForkProviderlessMessages.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  OrchestratorCommandPreviouslyRejectedError,
  OrchestratorDispatchError,
} from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ThreadMessageIntake from "./ThreadMessageIntake.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const layerIntakeTest = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-fork-intake-",
}).pipe(
  Layer.provideMerge(DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer))),
  Layer.provideMerge(ServerSettings.layerTest()),
  // Delegated requests naming a project launch through these; no case here takes that path.
  Layer.merge(
    Layer.mergeAll(
      Layer.succeed(GitVcsDriver.GitVcsDriver, {} as GitVcsDriver.GitVcsDriver["Service"]),
      Layer.succeed(ProjectStore.ProjectStoreV2, {} as ProjectStore.ProjectStoreV2["Service"]),
      Layer.succeed(
        ThreadLaunch.ThreadLaunchService,
        {} as ThreadLaunch.ThreadLaunchService["Service"],
      ),
    ),
  ),
);

function makeIntakeRuntime(
  decorate: (
    threads: ThreadManagementService.ThreadManagementServiceShape,
  ) => Partial<ThreadManagementService.ThreadManagementServiceShape>,
) {
  const baseRuntime = ProviderReplayHarness.layerWithRegistry(
    { name: "thread-message-intake-fork" },
    ProviderAdapterRegistry.layerFromAdapters([]),
    { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false },
  );
  const decoratedThreads = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      return ThreadManagementService.ThreadManagementService.of({
        ...threads,
        ...decorate(threads),
      });
    }),
  ).pipe(Layer.provide(baseRuntime));
  return Layer.merge(baseRuntime, decoratedThreads);
}

it.effect.each(["thread.create", "delegated_task.request"] as const)(
  "refuses server-owned bare home identity on client dispatch: %s",
  (type) =>
    Effect.gen(function* () {
      const common = {
        commandId: CommandId.make("client-forged-bare-owner"),
        createdBy: "user" as const,
        creationSource: "web" as const,
        bare: { additions: [], nativeHomeOwnerThreadId: ThreadId.make("another-thread") },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test" },
        runtimeMode: "full-access" as const,
        interactionMode: "default" as const,
      };
      const command =
        type === "thread.create"
          ? {
              ...common,
              type,
              threadId: ThreadId.make("client-thread"),
              projectId: ProjectId.make("client-project"),
              title: "Forged bare owner",
              branch: null,
              worktreePath: null,
            }
          : {
              ...common,
              type,
              parentThreadId: ThreadId.make("parent-thread"),
              parentRunId: RunId.make("parent-run"),
              parentNodeId: NodeId.make("parent-node"),
              task: "Forge an owner",
            };
      const captured: OrchestrationV2ServerCommand[] = [];
      const error = yield* ThreadMessageIntake.dispatchCommand(command, {
        managesProviders: true,
      }).pipe(
        Effect.provide(
          makeIntakeRuntime(() => ({
            dispatch: (input) => {
              captured.push(input);
              return Effect.die("Client-owned home identity must never reach dispatch");
            },
          })),
        ),
        Effect.flip,
      );
      expect(error.message).toContain("Only the server resolves bare launch state");
      expect(captured).toEqual([]);
    }).pipe(Effect.provide(layerIntakeTest)),
);

it.effect.each([
  "mode",
  "ancestry",
  "ambiguous",
  "transcript-rejected",
  "transcript-ambiguous",
] as const)("attachment intake retains only uncertain claims for %s failures", (outcome) =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const id = ChatAttachmentId.make(createPendingAttachmentId()!);
    const targetId = ThreadId.make("ancestor-attachment-target");
    const senderId = ThreadId.make("ancestor-attachment-sender");
    const messageId = MessageId.make("ancestor-attachment-message");
    const bytes = new Uint8Array([1, 2, 3]);
    const pendingPath = NodePath.join(config.attachmentsDir, `${id}.png`);
    NodeFS.writeFileSync(pendingPath, bytes);
    const transcriptError =
      outcome === "transcript-rejected"
        ? new OrchestratorCommandPreviouslyRejectedError({
            commandId: CommandId.make("ancestor-attachment-command"),
            commandType: "message.dispatch",
            detail: "The Spectrum is retired.",
          })
        : new OrchestratorDispatchError({
            commandId: CommandId.make("ancestor-attachment-command"),
            commandType: "message.dispatch",
            cause: "The dispatch outcome is unknown.",
          });
    const error =
      outcome === "mode"
        ? new ThreadManagementService.ThreadManagementAncestorDeliveryModeError({
            threadId: targetId,
            senderThreadId: senderId,
            mode: "steer",
          })
        : outcome === "ancestry"
          ? new ThreadManagementService.ThreadManagementAncestryUnavailableError({
              threadId: targetId,
              senderThreadId: senderId,
              atThreadId: senderId,
            })
          : outcome.startsWith("transcript-")
            ? transcriptError
            : new ThreadManagementService.ThreadManagementDurableRunProjectionError({
                threadId: targetId,
                messageId,
              });
    const result = yield* (yield* ThreadMessageIntake.makeAttachmentSender)({
      retryable: false,
      projectId: ProjectId.make("ancestor-attachment-project"),
      threadId: targetId,
      senderThreadId: senderId,
      commandId: CommandId.make("ancestor-attachment-command"),
      messageId,
      text: "",
      mode: "auto",
      attachments: [
        {
          type: "image",
          id,
          name: "proof.png",
          mimeType: "image/png",
          sizeBytes: bytes.length,
        },
      ],
      createdBy: "agent",
      creationSource: "mcp",
    }).pipe(
      Effect.provide(
        makeIntakeRuntime(() => ({
          sendToThread: () => Effect.fail(error),
          dispatch: () => Effect.fail(transcriptError),
        })),
      ),
      Effect.provideService(ForkProviderlessMessages, {
        contains: () => Effect.succeed(outcome.startsWith("transcript-")),
      }),
      Effect.result,
    );
    expect(result._tag).toBe("Failure");
    expect(NodeFS.readFileSync(pendingPath)).toEqual(Buffer.from(bytes));
    const copies = NodeFS.readdirSync(config.attachmentsDir).filter((name) =>
      name.startsWith(`${targetId}-`),
    );
    const uncertain = outcome === "ambiguous" || outcome === "transcript-ambiguous";
    expect(copies).toHaveLength(uncertain ? 1 : 0);
    if (uncertain)
      expect(NodeFS.readFileSync(NodePath.join(config.attachmentsDir, copies[0]!))).toEqual(
        Buffer.from(bytes),
      );
  }).pipe(Effect.provide(layerIntakeTest)),
);
