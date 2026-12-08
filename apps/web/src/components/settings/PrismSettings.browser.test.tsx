import {
  DEFAULT_PRISM_ROLE_KITS,
  DEFAULT_UNIFIED_SETTINGS,
  PRISM_ROLE_DESCRIPTIONS,
  PRISM_ROLE_LABELS,
  ProviderInstanceId,
} from "@t3tools/contracts";
import { expect, it, vi } from "vite-plus/test";

import { act, render } from "../../../test/render";

const color = (model: string) => ({ instanceId: ProviderInstanceId.make("codex"), model });

vi.mock(import("./SettingsScopeContext"), async (original) => ({
  ...(await original()),
  useSettingsScope: (() => ({
    scope: { kind: "all", environmentIds: [] },
    search: {},
    environment: null,
    environments: [],
    target: null,
    connectedEnvironments: [],
    targets: [],
  })) as never,
}));
vi.mock(import("./useScopedSettings"), async (original) => ({
  ...(await original()),
  useScopedSettings: (() => ({
    ...DEFAULT_UNIFIED_SETTINGS,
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
  })) as never,
}));
vi.mock(import("./useScopedModelAvailability"), async (original) => ({
  ...(await original()),
  useScopedModelDisabledReason: (() => () => null) as never,
}));
vi.mock(import("../../state/environments"), async (original) => ({
  ...(await original()),
  useEnvironments: (() => ({ environments: [], isReady: true })) as never,
  useEnvironmentProviders: (() => new Map()) as never,
}));
vi.mock(import("../../state/server"), async (original) => ({
  ...(await original()),
  EMPTY_SERVER_PROVIDERS: [],
  serverEnvironment: { updateSettings: {} } as never,
}));
vi.mock(import("../../state/use-atom-command"), async (original) => ({
  ...(await original()),
  useAtomCommand: (() => vi.fn()) as never,
}));

import { PrismSettings } from "./PrismSettings";

it("expands a role's Colors inline under its own row, one role at a time", async () => {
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
