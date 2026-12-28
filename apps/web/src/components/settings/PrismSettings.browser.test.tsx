import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_PRISM_ROLE_KITS,
  PRISM_ROLE_DESCRIPTIONS,
  PRISM_ROLE_LABELS,
} from "@t3tools/contracts/prism";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_UNIFIED_SETTINGS, type ServerSettingsPatch } from "@t3tools/contracts/settings";
import { applyServerSettingsPatch } from "@t3tools/shared/serverSettings";
import { expect, it, vi } from "vite-plus/test";

import { act, render } from "../../../test/render";

const color = (model: string) => ({ instanceId: ProviderInstanceId.make("codex"), model });
const envId = EnvironmentId.make("env-1");
const env2Id = EnvironmentId.make("env-2");

const mockState: {
  scope: unknown;
  settings: typeof DEFAULT_UNIFIED_SETTINGS;
  providers: Map<EnvironmentId, readonly ServerProvider[]>;
  updateSettings: ReturnType<typeof vi.fn>;
  publishLastSaved: () => void;
} = {
  scope: null,
  settings: DEFAULT_UNIFIED_SETTINGS,
  providers: new Map(),
  updateSettings: vi.fn(),
  publishLastSaved: () => {},
};

function setup(overrides?: {
  readonly prismInstanceFallbacks?: Record<string, readonly ProviderInstanceId[]>;
  readonly providers?: readonly ServerProvider[];
  readonly allEnvironments?: boolean;
}) {
  const providers = overrides?.providers ?? [];
  const makeSettings = (fallbacks: Record<string, readonly ProviderInstanceId[]>) => ({
    ...DEFAULT_UNIFIED_SETTINGS,
    providerInstances: Object.fromEntries(
      providers.map((provider) => [
        provider.instanceId,
        {
          driver: provider.driver,
          displayName: provider.displayName,
          enabled: provider.enabled,
          config: {},
        },
      ]),
    ),
    prismRoles: {
      ...DEFAULT_PRISM_ROLE_KITS,
      reviewer: {
        ...DEFAULT_PRISM_ROLE_KITS.reviewer,
        models: [color("reviewer-primary"), color("reviewer-fallback")],
      },
      judge: { ...DEFAULT_PRISM_ROLE_KITS.judge, models: [color("judge-primary")] },
      worker: {
        ...DEFAULT_PRISM_ROLE_KITS.worker,
        lanes: {
          ...DEFAULT_PRISM_ROLE_KITS.worker.lanes,
          medium: [color("worker-medium")],
          easy: [color("worker-easy-a"), color("worker-easy-b")],
        },
      },
    },
    prismInstanceFallbacks: fallbacks,
  });

  const applySettings = (nextSettings: typeof DEFAULT_UNIFIED_SETTINGS) => {
    const environment =
      providers.length > 0
        ? {
            environmentId: envId,
            label: "Local",
            connection: { phase: "connected" as const },
            serverConfig: { settings: nextSettings },
          }
        : null;
    const secondEnvironment = overrides?.allEnvironments
      ? {
          environmentId: env2Id,
          label: "Remote",
          connection: { phase: "connected" as const },
          serverConfig: { settings: makeSettings({}) },
        }
      : null;
    const environments = [environment, secondEnvironment].filter((item) => item !== null);
    mockState.settings = nextSettings;
    mockState.providers = environment ? new Map([[envId, providers]]) : new Map();
    mockState.scope =
      environment && secondEnvironment
        ? {
            scope: { kind: "all", environmentIds: [envId, env2Id] },
            search: {},
            environment: null,
            environments,
            target: { environmentId: envId, projectId: null, settings: nextSettings },
            connectedEnvironments: environments,
            targets: environments.map((env) => ({
              environmentId: env.environmentId,
              projectId: null,
              settings: env.serverConfig.settings,
            })),
          }
        : environment
          ? {
              scope: { kind: "environment", environmentId: envId, environmentIds: [envId] },
              search: {},
              environment,
              environments: [environment],
              target: { environmentId: envId, projectId: null, settings: nextSettings },
              connectedEnvironments: [environment],
              targets: [{ environmentId: envId, projectId: null, settings: nextSettings }],
            }
          : {
              scope: { kind: "all", environmentIds: [] },
              search: {},
              environment: null,
              environments: [],
              target: null,
              connectedEnvironments: [],
              targets: [],
            };
  };

  applySettings(makeSettings(overrides?.prismInstanceFallbacks ?? {}));
  let pendingObservation: typeof DEFAULT_UNIFIED_SETTINGS | null = null;
  mockState.publishLastSaved = () => {
    if (pendingObservation) {
      const next = pendingObservation;
      pendingObservation = null;
      applySettings(next);
    }
  };
  mockState.updateSettings = vi.fn(
    async ({ input }: { environmentId: EnvironmentId; input: { patch: ServerSettingsPatch } }) => {
      const next = applyServerSettingsPatch(mockState.settings, input.patch);
      pendingObservation = {
        ...mockState.settings,
        prismInstanceFallbacks: next.prismInstanceFallbacks,
      };
      return { _tag: "Success" as const, value: next };
    },
  );
}

vi.mock(import("./SettingsScopeContext"), async (original) => ({
  ...(await original()),
  useSettingsScope: (() => mockState.scope) as never,
}));
vi.mock(import("./useScopedSettings"), async (original) => ({
  ...(await original()),
  useScopedSettings: (() => mockState.settings) as never,
}));
vi.mock(import("./useScopedModelAvailability"), async (original) => ({
  ...(await original()),
  useScopedModelDisabledReason: (() => () => null) as never,
}));
vi.mock(import("../../state/environments"), async (original) => ({
  ...(await original()),
  useEnvironments: (() => ({
    environments: (mockState.scope as { environments: unknown[] })?.environments ?? [],
    isReady: true,
  })) as never,
  useEnvironmentProviders: (() => mockState.providers) as never,
}));
vi.mock(import("../../state/server"), async (original) => ({
  ...(await original()),
  EMPTY_SERVER_PROVIDERS: [],
  serverEnvironment: { updateSettings: {} } as never,
}));
vi.mock(import("../../state/use-atom-command"), async (original) => ({
  ...(await original()),
  useAtomCommand: (() => mockState.updateSettings) as never,
}));

import { PrismSettings } from "./PrismSettings";
import { prismSaveStore } from "./PrismSettings.state";

it("expands a role's Colors inline under its own row, one role at a time", async () => {
  setup();
  prismSaveStore.setState({ pendingWrite: null, saveError: null });
  await using screen = await render(<PrismSettings />);
  const { container } = screen;
  const item = (role: string) => container.querySelector<HTMLElement>(`#prism-${role}`)!;
  const toggle = (role: string) =>
    act(() => item(role).querySelector<HTMLElement>('[data-slot="collapsible-trigger"]')!.click());
  const colors = (role: string) => item(role).querySelectorAll("li").length;
  const occurrences = (text: string) => container.textContent!.split(text).length - 1;
  const titles = (role: "reviewer" | "worker") =>
    [...container.querySelectorAll("span, h3")].filter(
      (element) => element.textContent === PRISM_ROLE_LABELS[role],
    ).length;

  expect(container.querySelector("#prism-roles")).not.toBeNull();
  expect(container.querySelectorAll("li")).toHaveLength(0);
  expect(item("reviewer").textContent).toContain("reviewer-primary +1");

  await toggle("reviewer");
  expect(colors("reviewer")).toBe(2);
  expect(item("reviewer").querySelector('[aria-label="Run"]')).not.toBeNull();
  expect(container.querySelectorAll("li")).toHaveLength(2);
  expect(titles("reviewer")).toBe(1);
  expect(occurrences(PRISM_ROLE_DESCRIPTIONS.reviewer)).toBe(1);

  await toggle("judge");
  expect(colors("judge")).toBe(1);
  await vi.waitFor(() => expect(colors("reviewer")).toBe(0));

  await toggle("judge");
  await vi.waitFor(() => expect(container.querySelectorAll("li")).toHaveLength(0));

  await toggle("writer");
  expect(item("writer").textContent).toContain("claude-opus-5-5");
  expect(colors("writer")).toBe(1);
  expect(item("writer").querySelector('[aria-label="Run"]')).toBeNull();

  await toggle("worker");
  expect(colors("worker")).toBe(1);
  expect(titles("worker")).toBe(1);
  expect(occurrences(PRISM_ROLE_DESCRIPTIONS.worker)).toBe(1);
  const lanes = item("worker").querySelector<HTMLElement>('[aria-label="Worker lanes"]')!;
  await act(() =>
    [...lanes.querySelectorAll<HTMLElement>("button")]
      .find((button) => button.textContent === "Easy")!
      .click(),
  );
  expect(colors("worker")).toBe(2);
});

it("adds, reorders, and removes same-driver instance fallbacks", async () => {
  const claude1 = ProviderInstanceId.make("claudeAgent");
  const claude2 = ProviderInstanceId.make("claude-2");
  const claude3 = ProviderInstanceId.make("claude-3");
  const makeProvider = (instanceId: ProviderInstanceId, displayName: string): ServerProvider => ({
    instanceId,
    driver: ProviderDriverKind.make("claudeAgent"),
    displayName,
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-11-26T00:00:00Z",
    models: [],
    slashCommands: [],
    skills: [],
  });
  const providers = [
    makeProvider(claude1, "Claude Main"),
    makeProvider(claude2, "Claude Backup"),
    makeProvider(claude3, "Claude Third"),
  ];

  setup({ providers, prismInstanceFallbacks: { [claude1]: [claude2] } });
  prismSaveStore.setState({ pendingWrite: null, saveError: null });
  await using screen = await render(<PrismSettings />);
  const { container } = screen;
  const row = container.querySelector<HTMLElement>(`#prism-fallback-${claude1}`)!;
  expect(row).not.toBeNull();
  expect(row.textContent).toContain("Claude Backup");

  // Add Claude Third: RPC succeeds with { _tag: "Success", value }, keeping the editor locked
  // until the matching settings observation arrives, with no save error.
  await act(() =>
    row.querySelector<HTMLElement>('[aria-label="Add Claude Main fallback"]')!.click(),
  );
  await act(() => [...document.querySelectorAll<HTMLElement>('[role="option"]')][0]!.click());
  expect(mockState.updateSettings).toHaveBeenLastCalledWith({
    environmentId: envId,
    input: { patch: { prismInstanceFallbacks: { [claude1]: [claude2, claude3] } } },
  });
  await vi.waitFor(() => expect(prismSaveStore.getState().pendingWrite?.acknowledged).toBe(true));
  expect(container.querySelector('[role="alert"]')).toBeNull();
  expect(
    container.querySelector<HTMLButtonElement>('[aria-label="Remove Claude Main fallback 1"]')!
      .disabled,
  ).toBe(true);
  mockState.publishLastSaved();
  await act(() => screen.rerender(<PrismSettings />));
  await vi.waitFor(() => expect(prismSaveStore.getState().pendingWrite).toBeNull());
  expect(container.querySelector('[role="alert"]')).toBeNull();

  // Reorder (move 2nd up) after the acknowledged save unlocked the editor.
  const rowAfterAdd = container.querySelector<HTMLElement>(`#prism-fallback-${claude1}`)!;
  await act(() =>
    rowAfterAdd
      .querySelector<HTMLButtonElement>('[aria-label="Move Claude Main fallback 2 up"]')!
      .click(),
  );
  expect(mockState.updateSettings).toHaveBeenLastCalledWith({
    environmentId: envId,
    input: { patch: { prismInstanceFallbacks: { [claude1]: [claude3, claude2] } } },
  });
  await vi.waitFor(() => expect(prismSaveStore.getState().pendingWrite?.acknowledged).toBe(true));
  mockState.publishLastSaved();
  await act(() => screen.rerender(<PrismSettings />));
  await vi.waitFor(() => expect(prismSaveStore.getState().pendingWrite).toBeNull());
  expect(container.querySelector('[role="alert"]')).toBeNull();

  // Remove 1st fallback after the second acknowledged save unlocked the editor.
  const rowAfterReorder = container.querySelector<HTMLElement>(`#prism-fallback-${claude1}`)!;
  await act(() =>
    rowAfterReorder
      .querySelector<HTMLButtonElement>('[aria-label="Remove Claude Main fallback 1"]')!
      .click(),
  );
  expect(mockState.updateSettings).toHaveBeenLastCalledWith({
    environmentId: envId,
    input: { patch: { prismInstanceFallbacks: { [claude1]: [claude2] } } },
  });
  await vi.waitFor(() => expect(prismSaveStore.getState().pendingWrite?.acknowledged).toBe(true));
  mockState.publishLastSaved();
  await act(() => screen.rerender(<PrismSettings />));
  await vi.waitFor(() => expect(prismSaveStore.getState().pendingWrite).toBeNull());
  expect(container.querySelector('[role="alert"]')).toBeNull();

  // All-environments scope with multiple environments disables editing and shows guidance.
  setup({ providers, prismInstanceFallbacks: { [claude1]: [claude2] }, allEnvironments: true });
  await act(() => screen.rerender(<PrismSettings />));
  const section = container.querySelector<HTMLElement>("#prism-instance-fallbacks")!;
  expect(section.textContent).toContain(
    "Instance fallbacks apply per environment. Select a specific environment to edit them.",
  );
  expect(
    section.querySelector<HTMLButtonElement>('[aria-label="Remove Claude Main fallback 1"]')!
      .disabled,
  ).toBe(true);
});
