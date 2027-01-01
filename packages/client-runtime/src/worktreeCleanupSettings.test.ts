import { ProjectId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_SERVER_SETTINGS, type ServerSettings } from "@t3tools/contracts/settings";
import { applyServerSettingsPatch } from "@t3tools/shared/serverSettings";
import { resolveWorktreeCleanup } from "@t3tools/shared/projectSettings";
import { expect, it } from "vite-plus/test";

import {
  environmentWorktreeCleanupPatch,
  projectWorktreeCleanupOverride,
} from "./worktreeCleanupSettings.ts";

it("changes one cleanup rule and keeps the others in effect", () => {
  const settings: ServerSettings = {
    ...DEFAULT_SERVER_SETTINGS,
    storageCleanup: { ...DEFAULT_SERVER_SETTINGS.storageCleanup, worktreeAfterDays: 3 },
    worktreeCleanup: {
      mode: "custom",
      rules: { ...resolveWorktreeCleanup(DEFAULT_SERVER_SETTINGS, null), worktreeAfterDays: 30 },
    },
  };

  // Another client changed a rule since these settings were read.
  const current: ServerSettings = {
    ...settings,
    worktreeCleanup: {
      mode: "custom",
      rules: { ...resolveWorktreeCleanup(settings, null), worktreeAfterDays: 7 },
    },
  };
  const saved = applyServerSettingsPatch(
    current,
    environmentWorktreeCleanupPatch(settings, { storageCleanup: { worktreeOnMerge: true } }),
  );
  expect(resolveWorktreeCleanup(saved, null)).toMatchObject({
    worktreeAfterDays: 7,
    worktreeOnMerge: true,
  });
  expect(
    projectWorktreeCleanupOverride(settings, ProjectId.make("project"), {
      mode: "custom",
      rules: { worktreeOnDelete: true },
    }),
  ).toMatchObject({ rules: { worktreeAfterDays: 30, worktreeOnDelete: true } });
});

it("keeps the machine's cleanup patterns out of the rules a change saves", () => {
  const projectId = ProjectId.make("project");
  const settings: ServerSettings = {
    ...DEFAULT_SERVER_SETTINGS,
    storageCleanup: {
      ...DEFAULT_SERVER_SETTINGS.storageCleanup,
      regenerableIgnoredPaths: ["machine-cache"],
    },
    worktreeCleanup: { mode: "off" },
  };
  const custom = { mode: "custom", rules: { worktreeOnMerge: true } } as const;

  expect(
    environmentWorktreeCleanupPatch(settings, { storageCleanup: { worktreeOnMerge: true } }),
  ).toMatchObject({ worktreeCleanup: { rules: { regenerableIgnoredPaths: [] } } });
  const first = projectWorktreeCleanupOverride(settings, projectId, custom);
  expect(first).toMatchObject({ rules: { regenerableIgnoredPaths: [], worktreeOnMerge: true } });
  // A later edit keeps the patterns the project added itself.
  const own = projectWorktreeCleanupOverride(settings, projectId, {
    mode: "custom",
    rules: { regenerableIgnoredPaths: ["project-cache"] },
  });
  expect(
    projectWorktreeCleanupOverride(
      { ...settings, projectSettingsOverrides: { [projectId]: { worktreeCleanup: own } } },
      projectId,
      custom,
    ),
  ).toMatchObject({ rules: { regenerableIgnoredPaths: ["project-cache"] } });
});
