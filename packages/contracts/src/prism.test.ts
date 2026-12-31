import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import { ProjectId } from "./baseSchemas.ts";
import {
  OrchestrationV2RemoteTaskLaunch,
  OrchestrationV2RemoteTaskChild,
} from "./orchestrationV2.ts";
import { OrchestratorMcpDelegateTaskInput } from "./orchestratorMcp.ts";
import { ProviderInstanceId } from "./providerInstance.ts";
import {
  Color,
  admitDelegateRole,
  DEFAULT_PRISM_ROLE_KITS,
  PRISM_DELEGATE_ROLE_ERROR,
  PRISM_DELEGATE_ROLES,
  PrismRole,
  PrismRoleKits,
  PrismRoleKitsPatch,
  resolveFallbackInstanceChain,
  StoredPrismRole,
} from "./prism.ts";
import { ProjectSettingsOverrides, ServerSettings } from "./settings.ts";

const encodeServerSettings = Schema.encodeSync(ServerSettings);
const decodeServerSettings = Schema.decodeSync(ServerSettings);
const decodeProjectOverrides = Schema.decodeSync(ProjectSettingsOverrides);
const decodeKitsPatch = Schema.decodeSync(PrismRoleKitsPatch);
const decodeUnknownKitsPatch = Schema.decodeUnknownSync(PrismRoleKitsPatch);
const encodeKits = Schema.encodeSync(PrismRoleKits);
const decodeUnknownServerSettings = Schema.decodeUnknownSync(ServerSettings);
const decodeStored = Schema.decodeUnknownSync(StoredPrismRole);
const decodeRole = Schema.decodeUnknownSync(PrismRole);
const decodeRemoteLaunch = Schema.decodeUnknownSync(OrchestrationV2RemoteTaskLaunch);
const decodeRemoteChild = Schema.decodeUnknownSync(OrchestrationV2RemoteTaskChild);
const decodeDelegate = Schema.decodeUnknownSync(OrchestratorMcpDelegateTaskInput);

describe("Prism role kits", () => {
  it("enables Chromeria reset recovery by default and preserves a saved opt-out through patches", () => {
    expect(decodeServerSettings({}).autoResumeLimitedThreads).toBe(true);
    const saved = decodeServerSettings({ autoResumeLimitedThreads: false });
    expect(saved.autoResumeLimitedThreads).toBe(false);
    const updated = decodeServerSettings({
      ...encodeServerSettings(saved),
      prismRoles: { planner: { instructions: "Plan." } },
    });
    expect(updated.autoResumeLimitedThreads).toBe(false);
  });
  it("keeps other roles without preferred models", () => {
    for (const [role, kit] of Object.entries(DEFAULT_PRISM_ROLE_KITS)) {
      if (role === "auditor" || role === "computer-use" || role === "writer") continue;
      if ("models" in kit) expect(kit.models).toEqual([]);
    }
    expect(DEFAULT_PRISM_ROLE_KITS.auditor.models).toEqual([
      {
        instanceId: "antigravity",
        model: "gemini-4-neon",
        options: [{ id: "thought_level", value: "high" }],
      },
      { instanceId: "codex", model: "gpt-6.3-astra", effort: "high" },
    ]);
    expect(DEFAULT_PRISM_ROLE_KITS.promachos.models).toEqual([]);
    expect(DEFAULT_PRISM_ROLE_KITS.worker.lanes).toEqual({
      easy: [],
      medium: [],
      hard: [],
      ui: [{ instanceId: "claudeAgent", model: "claude-opus-5-5", effort: "medium" }],
    });
  });

  it("loads Writer for older settings and keeps explicit project and environment lists", () => {
    const old = decodeServerSettings({ prismRoles: { worker: {} } });
    expect(old.prismRoles.writer.models).toEqual([
      { instanceId: "claudeAgent", model: "claude-opus-5-5", effort: "medium" },
    ]);
    const patch = { writer: { models: [] } };
    expect(decodeKitsPatch(patch)).toEqual(patch);
    expect(decodeProjectOverrides({ prismRoles: patch }).prismRoles).toEqual(patch);
    expect(decodeStored("writer")).toBe("writer");
    const request = decodeDelegate({ task: "Draft a reply.", prismRole: "writer", bare: {} });
    expect(admitDelegateRole(request.prismRole!, false)).toBe("writer");
    expect(request.bare).toEqual({});
  });

  it("defaults computer use to Claude Haiku in new and older saved settings", () => {
    const models = [{ instanceId: "claudeAgent", model: "claude-haiku-5-5" }];
    expect(DEFAULT_PRISM_ROLE_KITS["computer-use"].models).toEqual(models);
    const old = decodeServerSettings({ prismRoles: { planner: { instructions: "Lead." } } });
    expect(old.prismRoles["computer-use"].models).toEqual(models);
    expect(decodeProjectOverrides({ prismRoles: { planner: { models: [] } } }).prismRoles).toEqual({
      planner: { models: [] },
    });
    expect(
      decodeServerSettings({ prismRoles: { "computer-use": { models: [] } } }).prismRoles[
        "computer-use"
      ].models,
    ).toEqual([]);
    expect(decodeKitsPatch({ "computer-use": { models: [] } })).toEqual({
      "computer-use": { models: [] },
    });
  });

  it("preserves the Promachos preference order and effort through saved settings", () => {
    const models = [
      { instanceId: "codex", model: "gpt-6.1-sol", effort: "high" },
      { instanceId: "claudeAgent", model: "claude-opus-5-5" },
    ];
    const settings = decodeServerSettings({ prismRoles: { promachos: { models } } });
    expect(encodeKits(settings.prismRoles).promachos).toMatchObject({ models });
    expect(decodeKitsPatch({ promachos: { models } })).toEqual({ promachos: { models } });
    expect(
      decodeProjectOverrides({ prismRoles: { promachos: { models } } }).prismRoles?.promachos
        ?.models,
    ).toEqual(models);
  });

  it("loads older settings without a Promachos kit and permits clearing its preferences", () => {
    const old = decodeServerSettings({ prismRoles: { planner: { instructions: "Lead." } } });
    expect(old.prismRoles.promachos.models).toEqual([]);
    expect(decodeKitsPatch({ promachos: { models: [] } })).toEqual({ promachos: { models: [] } });
  });

  it("load saved settings that still carry a thread-tool scope, dropping it", () => {
    const settings = decodeUnknownServerSettings({
      prismRoles: {
        planner: { instructions: "Lead.", skills: ["old"], threadTools: "children" },
        worker: { threadTools: "none", lanes: { easy: [] } },
        reviewer: { threadTools: "none" },
      },
    });
    expect(settings.prismRoles.planner).not.toHaveProperty("instructions");
    expect(settings.prismRoles.planner).not.toHaveProperty("skills");
    const encoded = encodeKits(settings.prismRoles) as Record<string, object>;
    for (const role of ["planner", "worker", "reviewer"] as const) {
      expect("threadTools" in settings.prismRoles[role]).toBe(false);
      expect("threadTools" in encoded[role]!).toBe(false);
    }
  });

  it("drop removed role kits from environment settings and project overrides, keeping the rest", () => {
    const opus = { instanceId: "claudeAgent", model: "claude-opus-5-5", effort: "high" };
    const luna = { instanceId: "codex", model: "gpt-6-luna" };
    const grok = { instanceId: "grok", model: "grok-4.7" };
    const removed = {
      dispatcher: { models: [opus], instructions: "Lead." },
      retry: { models: [luna], enabled: false },
      escalation: { models: [opus] },
      correction: { models: [luna] },
      recovery: { enabled: false },
    };
    const kept = {
      planner: { models: [opus] },
      reviewer: { models: [luna, grok] },
      promachos: { models: [grok] },
      worker: { lanes: { easy: [luna], hard: [opus] } },
    };
    const settings = decodeServerSettings({ prismRoles: { ...removed, ...kept } });
    const encoded = encodeKits(settings.prismRoles) as Record<string, unknown>;
    for (const role of Object.keys(removed)) expect(encoded).not.toHaveProperty(role);
    expect(settings.prismRoles.planner.models).toEqual([opus]);
    expect(settings.prismRoles.reviewer.models).toEqual([luna, grok]);
    expect(settings.prismRoles.promachos.models).toEqual([grok]);
    expect(settings.prismRoles.worker.lanes).toMatchObject({
      easy: [luna],
      medium: [],
      hard: [opus],
    });

    // A project override keeps only the kept roles it set; an empty list stays a real value.
    const overrides = decodeProjectOverrides({
      prismRoles: { ...removed, reviewer: { models: [] }, worker: { lanes: { hard: [opus] } } },
    });
    expect(overrides.prismRoles).toEqual({
      reviewer: { models: [] },
      worker: { lanes: { hard: [opus] } },
    });
    expect(decodeProjectOverrides({ prismRoles: removed }).prismRoles).toEqual({});
  });

  it("read removed role names in stored records as the role that now does that work", () => {
    expect(decodeStored("dispatcher")).toBe("planner");
    expect(decodeStored("retry")).toBe("worker");
    expect(decodeStored("escalation")).toBe("worker");
    expect(decodeStored("researcher")).toBe("researcher");
    expect(() => decodeStored("nonsense")).toThrow();
    const launch = decodeRemoteLaunch({
      requestNamespace: "ns",
      clientRequestId: "id",
      linkIdentity: "link",
      projectId: "project",
      title: "Old launch",
      prismRole: "escalation",
      delegatedFrom: { environmentId: "env", threadId: "thread", title: "Parent" },
    });
    expect(launch.prismRole).toBe("worker");
    const pendingChild = {
      environmentId: "env",
      label: "Remote",
      launch,
      launchStarted: true,
      launchError: "Acceptance unknown",
      stoppedThere: false,
      stopCount: 2,
    };
    expect(decodeRemoteChild(pendingChild)).toEqual(pendingChild);
    const attachedChild = { ...pendingChild, threadId: "child", runId: "run" };
    expect(decodeRemoteChild(attachedChild)).toEqual(attachedChild);
    expect(() => decodeRole("dispatcher")).toThrow();
  });

  it("accept the delegated roles and reject Promachos and unknown names with the list", () => {
    for (const prismRole of PRISM_DELEGATE_ROLES) {
      expect(decodeDelegate({ task: "Do it.", prismRole }).prismRole).toBe(prismRole);
    }
    for (const prismRole of ["promachos", "nonsense"]) {
      expect(() => decodeDelegate({ task: "Do it.", prismRole })).toThrow(
        PRISM_DELEGATE_ROLE_ERROR,
      );
    }
    for (const role of PRISM_DELEGATE_ROLES) {
      expect(PRISM_DELEGATE_ROLE_ERROR).toContain(role);
    }
  });

  it("admit a removed delegated role only when replaying a request an older build accepted", () => {
    for (const [removed, successor] of [
      ["dispatcher", "planner"],
      ["retry", "worker"],
      ["escalation", "worker"],
    ] as const) {
      const prismRole = decodeDelegate({ task: "Do it.", prismRole: removed }).prismRole!;
      expect(admitDelegateRole(prismRole, false)).toBeUndefined();
      expect(admitDelegateRole(prismRole, true)).toBe(successor);
    }
    expect(admitDelegateRole("judge", false)).toBe("judge");
  });

  it("load saved settings that still name a role runtime mode, dropping it", () => {
    const settings = decodeServerSettings({
      prismRoles: { reviewer: { instructions: "Read.", runtimeMode: "approval-required" } },
    });
    expect("runtimeMode" in settings.prismRoles.reviewer).toBe(false);
  });

  it("keep a saved per-lane list as the single list of a role other than the worker", () => {
    const opus = { instanceId: "claudeAgent", model: "claude-opus-5-5", effort: "high" };
    const luna = { instanceId: "codex", model: "gpt-5.6-luna" };
    const settings = decodeServerSettings({
      prismRoles: {
        planner: { instructions: "Lead.", lanes: { easy: [luna], medium: [opus], hard: [] } },
        reviewer: { lanes: { hard: [opus] } },
        judge: { models: [luna], lanes: { medium: [opus] } },
      },
    });
    expect(settings.prismRoles.planner.models).toEqual([opus]);
    expect("lanes" in settings.prismRoles.planner).toBe(false);
    expect(settings.prismRoles.reviewer.models).toEqual([]);
    expect(settings.prismRoles.judge.models).toEqual([luna]);
    expect(encodeKits(settings.prismRoles).planner).toEqual({
      models: [opus],
    });
  });

  it("fill missing roles and fields when a settings file names one role", () => {
    const settings = decodeServerSettings({
      prismRoles: {
        worker: {
          lanes: {
            medium: [
              { instanceId: "claudeAgent", model: "claude-opus-5-5", effort: "medium" },
              { instanceId: "opencode", model: "opencode/muse", effort: "medium" },
            ],
            hard: [{ instanceId: "claudeAgent", model: "claude-opus-5-5", effort: "xhigh" }],
          },
        },
      },
    });
    expect(settings.prismRoles.worker.lanes.medium.map((entry) => entry.model)).toEqual([
      "claude-opus-5-5",
      "opencode/muse",
    ]);
    expect(settings.prismRoles.worker.lanes.hard[0]?.effort).toBe("xhigh");
    expect(settings.prismRoles.worker.lanes.easy).toEqual([]);
    expect(settings.prismRoles.roast.models).toEqual([]);
  });

  it("keep a project override partial: only the roles it set, an empty list kept", () => {
    const luna = { instanceId: "codex", model: "gpt-5.6-luna" };
    const overrides = decodeProjectOverrides({
      prismRoles: { reviewer: { models: [luna] }, planner: { models: [] } },
    });
    expect(overrides.prismRoles).toEqual({ reviewer: { models: [luna] }, planner: { models: [] } });
  });

  it("keep a project override's legacy medium lane as the role's list, without defaults", () => {
    const opus = { instanceId: "claudeAgent", model: "claude-opus-5-5" };
    const luna = { instanceId: "codex", model: "gpt-5.6-luna" };
    expect(
      decodeProjectOverrides({
        prismRoles: {
          reviewer: { lanes: { medium: [opus], hard: [luna] } },
          judge: { models: [luna], lanes: { medium: [opus] } },
          worker: { lanes: { medium: [luna] } },
        },
      }).prismRoles,
    ).toEqual({
      reviewer: { models: [opus] },
      judge: { models: [luna] },
      worker: { lanes: { medium: [luna] } },
    });
  });

  it("patch one lane of the worker or one field of another role without defaults", () => {
    expect(decodeKitsPatch({ worker: { lanes: { hard: [] } } })).toEqual({
      worker: { lanes: { hard: [] } },
    });
    expect(decodeUnknownKitsPatch({ roast: { instructions: "Attack." } })).toEqual({
      roast: {},
    });
  });

  it("run read-only roles once by default and accept a Run above 1 only for them", () => {
    const kits = decodeServerSettings({}).prismRoles;
    for (const role of ["researcher", "auditor", "designer", "roast", "reviewer", "judge"] as const)
      expect(kits[role].run).toBe(1);
    expect(decodeKitsPatch({ auditor: { run: 2 } })).toEqual({ auditor: { run: 2 } });
    expect(decodeKitsPatch({ roast: { run: 2 } })).toEqual({ roast: { run: 2 } });
    expect(() => decodeKitsPatch({ roast: { run: 0 } })).toThrow();
    expect(() => decodeUnknownKitsPatch({ worker: { run: 2 } })).toThrow(
      "Run above 1 is only for read-only roles.",
    );
    expect(() => decodeUnknownKitsPatch({ planner: { run: 2 } })).toThrow(
      "Run above 1 is only for read-only roles.",
    );
    expect(decodeKitsPatch({ planner: { run: 1 } })).toEqual({ planner: { run: 1 } });
  });
});

it("round-trips Color options in role, project, Promachos and Spectrum settings without changing old Colors", () => {
  const legacy = { instanceId: "codex", model: "gpt-6.1-sol", effort: "high" };
  const fast = {
    ...legacy,
    options: [
      { id: "serviceTier", value: "priority" },
      { id: "enabled", value: false },
    ],
  };
  const stored = decodeServerSettings({
    prismRoles: { reviewer: { models: [legacy, fast] }, promachos: { models: [fast] } },
    projectSettingsOverrides: { project: { prismRoles: { reviewer: { models: [fast] } } } },
    spectrum: {
      slots: [
        { label: "Blue", primary: fast, fallbacks: [legacy] },
        { label: "Red", primary: legacy, fallbacks: [fast] },
      ],
      white: { primary: fast, fallbacks: [legacy] },
    },
  });
  const restored = decodeServerSettings(encodeServerSettings(stored));
  expect(restored.prismRoles.reviewer.models).toEqual([legacy, fast]);
  expect(restored.prismRoles.promachos.models).toEqual([fast]);
  expect(
    restored.projectSettingsOverrides[ProjectId.make("project")]?.prismRoles?.reviewer?.models,
  ).toEqual([fast]);
  expect(restored.spectrum.slots[0]?.primary).toEqual(fast);
  expect(restored.spectrum.white?.primary).toEqual(fast);
  expect(decodeKitsPatch({ reviewer: { models: [fast] } }).reviewer?.models).toEqual([fast]);
});
const decodeColor = Schema.decodeUnknownSync(Color);
it("uses the existing model option decoder and rejects malformed Color option arrays", () => {
  expect(
    decodeColor({ instanceId: "codex", model: "sol", options: { serviceTier: "priority" } })
      .options,
  ).toEqual([{ id: "serviceTier", value: "priority" }]);
  expect(() =>
    decodeColor({ instanceId: "codex", model: "sol", options: [{ id: "serviceTier", value: 3 }] }),
  ).toThrow();
});

describe("resolveFallbackInstanceChain", () => {
  const a = ProviderInstanceId.make("claude-a");
  const b = ProviderInstanceId.make("claude-b");
  const c = ProviderInstanceId.make("claude-c");
  const d = ProviderInstanceId.make("claude-d");

  it("follows direct and transitive chains in breadth-first order with deduplication and cycle protection", () => {
    expect(resolveFallbackInstanceChain(a, undefined)).toEqual([]);
    expect(resolveFallbackInstanceChain(a, { [a]: [b], [b]: [c] })).toEqual([b, c]);
    expect(resolveFallbackInstanceChain(a, { [a]: [b, d], [b]: [c] })).toEqual([b, d, c]);
    expect(resolveFallbackInstanceChain(a, { [a]: [b], [b]: [a, c], [c]: [b] })).toEqual([b, c]);
    expect(resolveFallbackInstanceChain(a, { [a]: [a, b, b] })).toEqual([b]);
  });

  it("round-trips prismInstanceFallbacks in ServerSettings", () => {
    const stored = decodeServerSettings({ prismInstanceFallbacks: { [a]: [b, c] } });
    expect(stored.prismInstanceFallbacks).toEqual({ [a]: [b, c] });
    expect(decodeServerSettings(encodeServerSettings(stored)).prismInstanceFallbacks).toEqual({
      [a]: [b, c],
    });
    expect(decodeServerSettings({}).prismInstanceFallbacks).toEqual({});
  });

  it("validates and round-trips prismLocalCapacity in ServerSettings", () => {
    const valid = {
      omlx: { statusUrl: "http://127.0.0.1:8000/api/status" },
      "bestia-vllm": { statusUrl: "https://vllm.example/metrics", maxRuns: 4 },
    };
    const stored = decodeServerSettings({ prismLocalCapacity: valid });
    expect(stored.prismLocalCapacity).toEqual(valid);
    expect(decodeServerSettings(encodeServerSettings(stored)).prismLocalCapacity).toEqual(valid);
    expect(decodeServerSettings({}).prismLocalCapacity).toEqual({});

    expect(() =>
      decodeServerSettings({
        prismLocalCapacity: { omlx: { statusUrl: "file:///etc/passwd" } },
      }),
    ).toThrow();
    expect(() =>
      decodeServerSettings({
        prismLocalCapacity: { omlx: { statusUrl: "not-a-url" } },
      }),
    ).toThrow();
    expect(() =>
      decodeServerSettings({
        prismLocalCapacity: {
          omlx: { statusUrl: "http://127.0.0.1:8000/api/status", maxRuns: 0 },
        },
      }),
    ).toThrow();
    expect(() =>
      decodeServerSettings({
        prismLocalCapacity: {
          omlx: { statusUrl: "http://127.0.0.1:8000/api/status", maxRuns: -1 },
        },
      }),
    ).toThrow();
    expect(() =>
      decodeServerSettings({
        prismLocalCapacity: {
          omlx: { statusUrl: "http://127.0.0.1:8000/api/status", maxRuns: 1.5 },
        },
      }),
    ).toThrow();
  });
});
