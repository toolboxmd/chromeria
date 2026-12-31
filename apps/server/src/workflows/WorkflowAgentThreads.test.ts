import { EnvironmentId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { assert, it } from "@effect/vitest";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ThreadIssueService from "../orchestration-v2/ThreadIssueService.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkflowAgentThreads from "./WorkflowAgentThreads.ts";
import { WorkflowAgents } from "./WorkflowAgents.ts";
import { WorkflowForge } from "./WorkflowForge.ts";

it.effect(
  "passes the destination workspaceRoot to resolveNewThreadModelSelection when launching a workflow step",
  () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("proj-wf");
      const claude1 = ProviderInstanceId.make("claude-1");
      const claude2 = ProviderInstanceId.make("claude-2");
      const claude3 = ProviderInstanceId.make("claude-3");
      const readyBase: ServerProvider = {
        driver: ProviderDriverKind.make("claudeAgent"),
        instanceId: claude1,
        enabled: true,
        installed: true,
        version: "1.0.0",
        status: "ready",
        availability: "available",
        auth: { status: "authenticated" },
        checkedAt: "2026-12-09T00:00:00.000Z",
        models: [],
        slashCommands: [],
        skills: [],
      };
      const providersList: readonly ServerProvider[] = [
        {
          ...readyBase,
          instanceId: claude1,
          models: [{ slug: "ws-only", name: "WS Only", isCustom: true, capabilities: null }],
          usageLimits: {
            checkedAt: "2026-12-09T00:00:00.000Z",
            windows: [{ id: "5h", kind: "session", label: "5h", usedPercent: 100 }],
          },
        },
        {
          ...readyBase,
          instanceId: claude2,
          models: [{ slug: "other", name: "Other", isCustom: false, capabilities: null }],
          workspaceSnapshots: [
            {
              cwd: "/repo/wt",
              checkedAt: "2026-12-09T00:00:00.000Z",
              slashCommands: [],
              skills: [],
              models: [{ slug: "ws-only", name: "WS Only", isCustom: true, capabilities: null }],
            },
          ],
        },
        {
          ...readyBase,
          instanceId: claude3,
          models: [{ slug: "ws-only", name: "WS Only", isCustom: true, capabilities: null }],
        },
      ];

      const launchedModels: Array<ModelSelection> = [];
      const testLayer = WorkflowAgentThreads.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(ThreadManagement.ThreadManagementService)({}),
            Layer.mock(ThreadLaunch.ThreadLaunchService)({
              launch: (input) => {
                launchedModels.push(input.modelSelection);
                return Effect.succeed({
                  threadId: ThreadId.make("thread-1"),
                  projection: {
                    runs: [
                      {
                        id: RunId.make("run-1"),
                        userMessageId: input.initialMessage?.messageId,
                      },
                    ],
                  },
                } as never);
              },
            }),
            Layer.mock(ProjectService.ProjectService)({
              getById: () =>
                Effect.succeedSome({
                  id: projectId,
                  title: "WF",
                  workspaceRoot: "/repo/root",
                  defaultModelSelection: null,
                  scripts: [],
                  createdAt: "2026-12-09T00:00:00.000Z",
                  updatedAt: "2026-12-09T00:00:00.000Z",
                } as never),
            }),
            Layer.mock(ProviderRegistry.ProviderRegistry)({
              getProviders: Effect.succeed(providersList),
            }),
            ServerSettings.layerTest({
              defaultModelSelection: { instanceId: claude1, model: "ws-only" },
              providerInstances: {
                [claude1]: {
                  driver: ProviderDriverKind.make("claudeAgent"),
                  enabled: true,
                  config: {},
                },
                [claude2]: {
                  driver: ProviderDriverKind.make("claudeAgent"),
                  enabled: true,
                  config: {},
                },
                [claude3]: {
                  driver: ProviderDriverKind.make("claudeAgent"),
                  enabled: true,
                  config: {},
                },
              },
              prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
            }),
            Layer.mock(ServerEnvironment.ServerEnvironment)({
              getEnvironmentId: Effect.succeed(EnvironmentId.make("env-local")),
            }),
            Layer.mock(Digest.Digest)({
              digest: () => Effect.succeed(new Uint8Array([1, 2, 3])),
            }),
            Layer.mock(PeerLinks.PeerLinks)({ disabled: "Linked environments are off by policy." }),
            Layer.mock(PeerMcpClient.PeerMcpClient)({}),
            Layer.mock(ThreadIssueService.ThreadIssueService)({}),
            Layer.succeed(WorkflowForge, {} as never),
          ),
        ),
      );

      yield* Effect.gen(function* () {
        const agents = yield* WorkflowAgents;
        yield* agents.start({
          key: "wf/step/1",
          origin: { runId: "run-1", workflow: "wf", step: "step" },
          title: "wf: step",
          prompt: "Do work.",
          outputSchema: undefined,
          model: undefined,
          project: projectId,
          environment: undefined,
          thread: undefined,
          launch: { workspace: { type: "existing_worktree", worktreePath: "/repo/wt" } },
        });
      }).pipe(Effect.provide(testLayer));

      assert.deepStrictEqual(launchedModels, [{ instanceId: claude2, model: "ws-only" }]);
    }),
);
