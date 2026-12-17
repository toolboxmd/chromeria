import { pullRequestComposerContext } from "@t3tools/client-runtime/pull-request-agent-tasks";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { Atom } from "effect/reactivity";
import { beforeEach, expect, it, vi } from "vite-plus/test";

const { enqueueNewChat } = vi.hoisted(() => ({
  enqueueNewChat: vi.fn<typeof import("./threadOutbox.ts").enqueueNewChat>(async () => ({
    queued: true,
  })),
}));

vi.mock("../platform/native.ts", () => ({ randomUUID: () => "thread" }));
vi.mock("../features/notifications/pushRegistration.ts", () => ({
  armLiveActivityForLocalWork: () => {},
}));
vi.mock("../i18n/messages.ts", () => ({ m: String }));
vi.mock("./preferences.ts", () => ({
  readPreferences: () => ({ useLastProjectForNewThreads: false, lastThreadProject: null }),
  savePreferences: async () => {},
}));
vi.mock("./server.ts", () => ({ serverEnvironment: { configValueAtom: () => Atom.make(null) } }));
vi.mock("./threadOutbox.ts", () => ({ enqueueNewChat }));
vi.mock("./threads.ts", () => ({
  composerSettingsAtom: () =>
    Atom.make({ modelSelection: { instanceId: "codex", model: "gpt-5" } }),
  environmentProjects: {
    projectAtom: () =>
      Atom.make({ id: "project", title: "Project", workspaceRoot: "/repo", scripts: [] }),
  },
}));

import {
  buildModelOptions,
  findModelOption,
  optionDescriptors,
  withWorkspaceCatalogConfig,
} from "../features/modelPicker/modelOptions.ts";
import {
  beginNewChatFromPullRequest,
  defaultNewThreadModel,
  newChatDraftAtom,
  newChatSent,
  resetNewChat,
  sendNewChat,
  startNewChat,
  updateNewChat,
} from "./newChat.ts";
import { appAtomRegistry } from "./registry.ts";
import { addPullRequestContext } from "./reviewComments.ts";

const pullRequestReference = "https://github.com/acme/repo/pull/123";

beforeEach(() => {
  enqueueNewChat.mockClear();
  beginNewChatFromPullRequest({
    environmentId: EnvironmentId.make("env"),
    projectId: ProjectId.make("project"),
    pullRequestReference,
  });
});

const send = (overrides: { readonly isGitRepo?: boolean } = {}) => {
  const draft = appAtomRegistry.get(newChatDraftAtom);
  if (draft === null) throw new Error("no draft");
  return startNewChat({
    draft: { ...draft, threadId: ThreadId.make("thread") },
    text: "hello",
    attachments: [],
    currentBranch: "main",
    isGitRepo: overrides.isGitRepo ?? true,
    tracksGitRepositories: false,
  });
};

it("starts a pull request chat switched to the current checkout without the pull request", async () => {
  updateNewChat({ workspaceMode: "local" });
  await send();
  expect(enqueueNewChat.mock.calls[0]?.[0]).toMatchObject({ workspaceMode: "local" });
  expect(enqueueNewChat.mock.calls[0]?.[0].pullRequestReference).toBeUndefined();
});

it("keeps the pull request when the draft switches back to a new worktree", async () => {
  updateNewChat({ workspaceMode: "local" });
  updateNewChat({ workspaceMode: "worktree" });
  await send();
  expect(enqueueNewChat.mock.calls[0]?.[0]).toMatchObject({
    workspaceMode: "worktree",
    pullRequestReference,
  });
});

it("drops the pull request when the project cannot take a worktree", async () => {
  await send({ isGitRepo: false });
  expect(enqueueNewChat.mock.calls[0]?.[0]).toMatchObject({ workspaceMode: "local" });
  expect(enqueueNewChat.mock.calls[0]?.[0].pullRequestReference).toBeUndefined();
});

it("keeps the pull request chip for retry when the outbox could not be read", async () => {
  const ref = { environmentId: EnvironmentId.make("env"), threadId: ThreadId.make("thread") };
  const chip = pullRequestComposerContext(
    {
      number: 123,
      title: "Fix the build",
      url: pullRequestReference,
      headBranch: "fix-build",
      baseBranch: "main",
      state: "open",
      isDraft: false,
    },
    "pr-123",
  );
  addPullRequestContext(ref, chip);
  enqueueNewChat.mockResolvedValueOnce(null);

  expect((await send()).failure).toEqual(expect.any(String));
  expect((await send()).failure).toBeNull();
  expect(enqueueNewChat.mock.calls[1]?.[0].context?.records).toEqual([chip]);
});

it("holds an incoming share until the sent draft is reset, and releases it when the send throws", async () => {
  const sent = appAtomRegistry.get(newChatDraftAtom)!;
  const outbox = Promise.withResolvers<{ readonly queued: boolean }>();
  enqueueNewChat.mockReturnValueOnce(outbox.promise);
  const sending = sendNewChat(sent.threadId, async () => {
    await send();
    resetNewChat(sent);
  });
  const shareTarget = newChatSent(sent.threadId).then(() => appAtomRegistry.get(newChatDraftAtom));
  outbox.resolve({ queued: true });
  expect(await shareTarget).not.toBe(sent);
  await sending;

  const failing = sendNewChat(sent.threadId, () => Promise.reject(new Error("disk full")));
  await newChatSent(sent.threadId);
  await expect(failing).rejects.toThrow("disk full");
});

it("preserves a workspace-only project default and fails over through workspace-scoped backups", () => {
  const baseProvider = {
    driver: "claudeAgent",
    enabled: true,
    installed: true,
    version: "1.0.0",
    status: "ready",
    availability: "available",
    auth: { status: "authenticated" },
    checkedAt: "2026-12-09T00:00:00.000Z",
    slashCommands: [],
    skills: [],
  };
  const config = {
    providers: [
      {
        ...baseProvider,
        instanceId: "claude-1",
        models: [{ slug: "machine-model", name: "Machine", isCustom: false, capabilities: null }],
        workspaceSnapshots: [
          {
            cwd: "/repo/ws",
            checkedAt: "2026-12-09T00:00:00.000Z",
            slashCommands: [],
            skills: [],
            models: [{ slug: "ws-only", name: "WS Only", isCustom: true, capabilities: null }],
          },
        ],
        usageLimits: {
          checkedAt: "2026-12-09T00:00:00.000Z",
          windows: [{ id: "5h", kind: "session", label: "5h", usedPercent: 100 }],
        },
      },
      {
        ...baseProvider,
        instanceId: "claude-2",
        models: [{ slug: "machine-model", name: "Machine", isCustom: false, capabilities: null }],
        workspaceSnapshots: [
          {
            cwd: "/repo/ws",
            checkedAt: "2026-12-09T00:00:00.000Z",
            slashCommands: [],
            skills: [],
            models: [
              {
                slug: "ws-only",
                name: "WS Only",
                isCustom: true,
                capabilities: {
                  optionDescriptors: [
                    {
                      id: "effort",
                      label: "Effort",
                      type: "select",
                      defaultValue: "medium",
                      options: [
                        { id: "medium", label: "Medium" },
                        { id: "high", label: "High" },
                      ],
                    },
                  ],
                },
              },
            ],
          },
        ],
      },
    ],
    settings: {
      defaultModelSelection: { instanceId: "claude-1", model: "ws-only" },
      fallbackModelSelection: null,
      providerInstances: {
        "claude-1": { driver: "claudeAgent", enabled: true, config: {} },
        "claude-2": { driver: "claudeAgent", enabled: true, config: {} },
      },
      projectSettingsOverrides: {},
      prismInstanceFallbacks: { "claude-1": ["claude-2"] },
      customModels: {},
    },
  } as never;
  const project = {
    id: ProjectId.make("project"),
    title: "Project",
    workspaceRoot: "/repo/ws",
    scripts: [],
  } as never;

  const selection = defaultNewThreadModel(config, project);
  expect(selection).toEqual({
    instanceId: "claude-2",
    model: "ws-only",
  });

  // ModelPicker projects the same workspace catalog so the selected workspace-only backup has
  // a matching row and exposes its effort descriptor for editing.
  const effectiveConfig = withWorkspaceCatalogConfig(config, "/repo/ws");
  // Reference stability for modelOptionsCache: same reference on repeated calls and when no
  // workspace snapshot matches.
  expect(withWorkspaceCatalogConfig(config, "/repo/ws")).toBe(effectiveConfig);
  expect(withWorkspaceCatalogConfig(config, "/repo/unlisted")).toBe(config);
  const options = buildModelOptions(effectiveConfig, selection, ProjectId.make("project"));
  const current = findModelOption(effectiveConfig, options, selection);
  expect(current).not.toBeNull();
  expect(optionDescriptors(current, selection).map((descriptor) => descriptor.id)).toEqual([
    "effort",
  ]);
});
