import * as DocumentText from "../provider/DocumentText.ts";
// oxlint-disable effecttsgo/node-builtin-import -- seeds and reads attachment files synchronously to assert what intake stored
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  ChatAttachmentId,
  CommandId,
  GuestMessageId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  RuntimeRequestId,
  RunId,
  ThreadId,
  type OrchestrationV2Command,
  type OrchestrationV2ServerCommand,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import {
  createAttachmentId,
  createPendingAttachmentId,
  resolveAttachmentPath,
} from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  OrchestratorCommandPreviouslyRejectedError,
  OrchestratorDispatchError,
} from "./Orchestrator.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ThreadMessageIntake from "./ThreadMessageIntake.ts";
import { ForkProviderlessMessages } from "../fork/ForkProviderlessMessages.ts";

const dispatchCommand = (command: OrchestrationV2Command, sender = { managesProviders: true }) =>
  ThreadMessageIntake.dispatchCommand(command, sender);

const layerIntakeTest = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-question-intake-",
}).pipe(
  Layer.provideMerge(DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer))),
  Layer.provideMerge(ServerSettings.layerTest()),
  Layer.merge(
    Layer.mergeAll(
      Layer.mock(GitVcsDriver.GitVcsDriver)({}),
      Layer.mock(ProjectStore.ProjectStoreV2)({}),
      Layer.mock(ThreadLaunch.ThreadLaunchService)({}),
    ),
  ),
);

const layerFailingDispatchHandler =
  (captured: OrchestrationV2ServerCommand[]) => (command: OrchestrationV2ServerCommand) => {
    captured.push(command);
    return Effect.fail(
      new OrchestratorDispatchError({
        commandId: command.commandId,
        commandType: command.type,
        cause: "Stop after intake",
      }),
    );
  };

const noPendingRuntimeRequests: ThreadManagementService.ThreadManagementServiceShape["getThreadRecords"] =
  () =>
    Effect.succeed({ runtimeRequests: [] } as unknown as Effect.Success<
      ReturnType<ThreadManagementService.ThreadManagementServiceShape["getThreadRecords"]>
    >);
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
      const error = yield* dispatchCommand(command).pipe(
        Effect.provide(
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            dispatch: (input) => {
              captured.push(input);
              return Effect.die("Client-owned home identity must never reach dispatch");
            },
          }),
        ),
        Effect.flip,
      );
      expect(error.message).toContain("Only the server resolves bare launch state");
      expect(captured).toEqual([]);
    }).pipe(Effect.provide(layerIntakeTest)),
);

const layerFailingDispatch = (captured: OrchestrationV2ServerCommand[]) =>
  Layer.mock(ThreadManagementService.ThreadManagementService)({
    dispatch: layerFailingDispatchHandler(captured),
    getThreadRecords: noPendingRuntimeRequests,
  });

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
    const result = yield* ThreadMessageIntake.sendToThread({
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
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          sendToThread: () => Effect.fail(error),
          dispatch: () => Effect.fail(transcriptError),
        }),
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

it.effect("claims question uploads and passes readable paths through the V2 request command", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const id = ChatAttachmentId.make(createPendingAttachmentId()!);
    NodeFS.writeFileSync(
      NodePath.join(config.attachmentsDir, `${id}.png`),
      new Uint8Array([1, 2, 3]),
    );
    const captured: OrchestrationV2ServerCommand[] = [];
    yield* dispatchCommand({
      type: "runtime-request.respond",
      commandId: CommandId.make("answer-1"),
      threadId: ThreadId.make("thread-answer"),
      requestId: RuntimeRequestId.make("request-1"),
      answers: { q: ["Selected option"] },
      attachmentsByQuestionId: {
        q: [{ type: "image", id, name: "screen.png", mimeType: "image/png", sizeBytes: 3 }],
      },
    }).pipe(Effect.provide(layerFailingDispatch(captured)), Effect.result);
    expect(captured).toHaveLength(1);
    const command = captured[0]!;
    expect(command.type).toBe("runtime-request.respond");
    if (command.type !== "runtime-request.respond") return;
    const attachment = command.attachmentsByQuestionId?.q?.[0];
    expect(attachment).toBeDefined();
    const path = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment: attachment!,
    });
    expect(path).not.toBeNull();
    expect(NodeFS.readFileSync(path!)).toEqual(Buffer.from([1, 2, 3]));
    expect(command.answers?.q).toEqual([
      "Selected option",
      `Attached image "screen.png": ${JSON.stringify(path)}`,
    ]);
  }).pipe(Effect.provide(layerIntakeTest)),
);

it.effect("retains claimed copies when dispatch failure may have been accepted", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const pendingId = ChatAttachmentId.make(createPendingAttachmentId()!);
    NodeFS.writeFileSync(
      NodePath.join(config.attachmentsDir, `${pendingId}.png`),
      new Uint8Array([1, 2, 3]),
    );
    const captured: OrchestrationV2ServerCommand[] = [];
    const result = yield* dispatchCommand({
      type: "runtime-request.respond",
      commandId: CommandId.make("answer-ambiguous"),
      threadId: ThreadId.make("thread-ambiguous"),
      requestId: RuntimeRequestId.make("request-ambiguous"),
      answers: { q: ["one"] },
      attachmentsByQuestionId: {
        q: [
          {
            type: "image",
            id: pendingId,
            name: "screen.png",
            mimeType: "image/png",
            sizeBytes: 3,
          },
        ],
      },
    }).pipe(Effect.provide(layerFailingDispatch(captured)), Effect.result);
    expect(result._tag).toBe("Failure");
    expect(captured).toHaveLength(1);
    const threadFiles = NodeFS.readdirSync(config.attachmentsDir).filter((entry) =>
      entry.startsWith("thread-ambiguous-"),
    );
    expect(threadFiles).toHaveLength(1);
    expect(NodeFS.existsSync(NodePath.join(config.attachmentsDir, `${pendingId}.png`))).toBe(true);
  }).pipe(Effect.provide(layerIntakeTest)),
);

it.effect("sends a guest message with the guest's files, never ones the client names", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const guestFile = {
      type: "image" as const,
      id: ChatAttachmentId.make(createAttachmentId("thread-guest")!),
      name: "screen.png",
      mimeType: "image/png",
      sizeBytes: 3,
    };
    NodeFS.writeFileSync(
      NodePath.join(config.attachmentsDir, `${guestFile.id}.png`),
      new Uint8Array([1, 2, 3]),
    );
    const guestMessageId = GuestMessageId.make("guest-message:files");
    const captured: OrchestrationV2ServerCommand[] = [];
    const layerGuestShare = Layer.mock(ThreadManagementService.ThreadManagementService)({
      dispatch: layerFailingDispatchHandler(captured),
      // Only the share is read.
      getThreadSnapshotWindow: () =>
        Effect.succeed({
          projection: {
            thread: {
              guestShare: {
                messages: [{ id: guestMessageId, status: "pending", attachments: [guestFile] }],
              },
            },
          },
        } as unknown as Effect.Success<
          ReturnType<
            ThreadManagementService.ThreadManagementServiceShape["getThreadSnapshotWindow"]
          >
        >),
    });
    yield* dispatchCommand({
      type: "message.dispatch",
      commandId: CommandId.make("send-guest-message"),
      threadId: ThreadId.make("thread-guest"),
      messageId: MessageId.make("message-guest"),
      guestMessageId,
      text: "",
      attachments: [{ ...guestFile, id: ChatAttachmentId.make("thread-guest-owner-file") }],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    }).pipe(Effect.provide(layerGuestShare), Effect.result);
    const command = captured[0];
    if (command?.type !== "message.dispatch") throw new Error("Expected a message dispatch.");
    expect(command.attachments).toHaveLength(1);
    // The guest's file, which is already the thread's.
    expect(command.attachments).toEqual([guestFile]);
  }).pipe(Effect.provide(layerIntakeTest)),
);

it.effect("a queued /logout edit without provider management must keep an attachment", () =>
  Effect.gen(function* () {
    const threadId = ThreadId.make("thread-sign-out-edit");
    const image = {
      type: "image" as const,
      id: ChatAttachmentId.make(createAttachmentId(threadId)!),
      name: "shot.png",
      mimeType: "image/png",
      sizeBytes: 3,
    };
    const config = yield* ServerConfig.ServerConfig;
    NodeFS.writeFileSync(
      NodePath.join(config.attachmentsDir, `${image.id}.png`),
      new Uint8Array([1, 2, 3]),
    );
    const captured: OrchestrationV2ServerCommand[] = [];
    // The edit omits `attachments`, as an older client's does, so the queued ones stay.
    const edit = (run: string, managesProviders: boolean) =>
      dispatchCommand(
        {
          type: "queued-run.edit",
          commandId: CommandId.make(`edit-${run}-${managesProviders}`),
          threadId,
          runId: RunId.make(run),
          text: " /LOGOUT ",
        },
        { managesProviders },
      ).pipe(
        Effect.provide(
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            dispatch: layerFailingDispatchHandler(captured),
            hasReceipt: (commandId) => Effect.succeed(commandId === "edit-replayed-false"),
            getThreadRecords: () =>
              Effect.succeed({
                runs: ["attached", "bare"].map((id) => ({
                  id: RunId.make(id),
                  status: "queued",
                  userMessageId: MessageId.make(id),
                })),
              } as never),
            getMessagesById: (_threadId, [id]) =>
              Effect.succeed(
                new Map([[id, { attachments: id === "attached" ? [image] : [] }]]) as never,
              ),
          }),
        ),
        Effect.flip,
      );

    expect((yield* edit("bare", false))._tag).toBe("EnvironmentAuthorizationError");
    expect((yield* edit("started", false))._tag).toBe("EnvironmentAuthorizationError");
    expect(captured).toEqual([]);
    yield* edit("attached", false);
    yield* edit("bare", true);
    // A retry of an accepted edit reaches its receipt after its run left the queue.
    yield* edit("replayed", false);
    // The kept files are pinned, so an edit racing this one cannot strip them afterwards.
    expect(captured).toMatchObject([
      { runId: "attached", attachments: [image] },
      { runId: "bare" },
      { runId: "replayed" },
    ]);
    expect(captured[1]).not.toHaveProperty("attachments");
    expect(captured[2]).not.toHaveProperty("attachments");
  }).pipe(Effect.provide(layerIntakeTest)),
);
