# Fork carried-edit registry

Only the carried features below and the V2 data foundation belong to this integration stack.
Each JSON entry assigns actual carried edits one primary owner. Shared paths are
watched by other carried features; deferred features are excluded. Keyword matches
are evidence for review, not proof that a feature has been adopted upstream.

Every changed path in `git diff --no-renames <upstream-base> <source>` must match
exactly one feature's `newFiles` or `upstreamFiles`. A pattern ending in `/*`
matches every path below that directory recursively. `sharedFiles` is dependency
and watch metadata only; it never grants ownership. Existing upstream primary
assignments stay with their registered owner, including shared hooks.

The [fork maintenance guide](fork.md) explains absorption and proof. `prs` lists
PRs that introduced the current carried file set, or compare URLs. Add a later PR
only when that file set changes; this is not an exhaustive history of follow-ups.

## spectrum

```json
{
  "id": "spectrum",
  "purpose": "Run council and free Spectrum conversations with durable server-authored transcripts and exact-run barriers.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/176",
    "https://github.com/toolboxmd/chromeria/issues/396",
    "https://github.com/toolboxmd/chromeria/issues/401",
    "https://github.com/toolboxmd/chromeria/issues/404",
    "https://github.com/toolboxmd/chromeria/issues/515",
    "https://github.com/toolboxmd/chromeria/issues/1374"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/compare/fork/v2...feat/176-spectrum-v2",
    "https://github.com/toolboxmd/chromeria/pull/494",
    "https://github.com/toolboxmd/chromeria/pull/508",
    "https://github.com/toolboxmd/chromeria/pull/514",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/515-spectrum-acceptance",
    "https://github.com/toolboxmd/chromeria/compare/main...fix-1374-spectrum-spill"
  ],
  "newFiles": [
    "apps/mobile/src/features/settings/spectrumReportAction.tsx",
    "apps/server/src/fork/ForkCommandInterceptor.ts",
    "apps/server/src/fork/ForkProviderlessMessages.ts",
    "apps/server/src/spectrum/Controller.integration.test.ts",
    "apps/server/src/spectrum/Controller.ts",
    "apps/server/src/spectrum/Launch.integration.test.ts",
    "apps/server/src/spectrum/LaunchService.ts",
    "apps/server/src/spectrum/ReportService.integration.test.ts",
    "apps/server/src/spectrum/ReportService.ts",
    "apps/server/src/spectrum/RoundService.ts",
    "apps/server/src/spectrum/SchedulerAdapter.ts",
    "apps/server/src/spectrum/TranscriptService.test.ts",
    "apps/server/src/spectrum/TranscriptService.ts",
    "apps/server/src/spectrum/barrier.test.ts",
    "apps/server/src/spectrum/barrier.ts",
    "apps/server/src/spectrum/cancellationPlan.ts",
    "apps/server/src/spectrum/commandPlan.ts",
    "apps/server/src/spectrum/controllerTestkit.ts",
    "apps/server/src/spectrum/council.integration.test.ts",
    "apps/server/src/spectrum/delegatedTask.integration.test.ts",
    "apps/server/src/spectrum/delegatedTask.ts",
    "apps/server/src/spectrum/ending.test.ts",
    "apps/server/src/spectrum/ending.ts",
    "apps/server/src/spectrum/freeMode.ts",
    "apps/server/src/spectrum/freeMode.test.ts",
    "apps/server/src/spectrum/freeMode.integration.test.ts",
    "apps/server/src/spectrum/humanReportRpc.test.ts",
    "apps/server/src/spectrum/humanReportRpc.ts",
    "apps/server/src/spectrum/humanStopRpc.ts",
    "apps/server/src/spectrum/humanStopRpc.integration.test.ts",
    "apps/server/src/spectrum/launchAdmission.ts",
    "apps/server/src/spectrum/lifecycle.ts",
    "apps/server/src/spectrum/mcpInterrupt.ts",
    "apps/server/src/spectrum/mcpSend.integration.test.ts",
    "apps/server/src/spectrum/mcpScopes.test.ts",
    "apps/server/src/spectrum/mcpSend.ts",
    "apps/server/src/spectrum/mcpToolkit.ts",
    "apps/server/src/spectrum/registrationPlan.ts",
    "apps/server/src/spectrum/resumeScheduler.integration.test.ts",
    "apps/server/src/spectrum/resumeScheduler.ts",
    "apps/server/src/spectrum/reportPolicy.ts",
    "apps/server/src/spectrum/roundInput.test.ts",
    "apps/server/src/spectrum/roundInput.ts",
    "apps/server/src/spectrum/runtimeLayer.ts",
    "apps/server/src/spectrum/runtimeLayer.integration.test.ts",
    "apps/server/src/spectrum/spectrumPlan.test.ts",
    "apps/server/src/spectrum/spectrumPlan.ts",
    "apps/server/src/spectrum/startRefusal.test.ts",
    "apps/server/src/spectrum/startRefusal.ts",
    "apps/server/src/spectrum/state.ts",
    "apps/server/src/spectrum/store.test.ts",
    "apps/server/src/spectrum/store.ts",
    "apps/server/src/spectrum/testFixtures.ts",
    "apps/server/src/spectrum/transcript.test.ts",
    "apps/server/src/spectrum/transcript.ts",
    "apps/server/src/spectrum/wakes.integration.test.ts",
    "apps/server/src/spectrum/wakes.ts",
    "apps/web/src/components/settings/spectrumReportAction.tsx",
    "apps/web/src/spectrumStop.ts",
    "apps/web/src/spectrumStop.test.ts",
    "packages/client-runtime/src/spectrumReport.test.ts",
    "packages/client-runtime/src/spectrumReport.ts",
    "packages/client-runtime/src/spectrumStop.ts",
    "packages/client-runtime/src/spectrumStop.test.ts",
    "packages/contracts/src/spectrum.ts",
    "packages/contracts/src/spectrumRpc.test.ts",
    "packages/contracts/src/spectrumRpc.ts",
    "apps/server/src/spectrum/settings.integration.test.ts",
    "apps/server/src/spectrum/settings.test.ts",
    "apps/server/src/spectrum/settings.ts",
    "apps/web/src/components/settings/SpectrumSettings.logic.test.ts",
    "apps/web/src/components/settings/SpectrumSettings.logic.ts",
    "apps/web/src/components/settings/SpectrumSettings.tsx",
    "apps/web/src/components/settings/SpectrumSettings.browser.test.tsx",
    "packages/contracts/src/spectrumSettings.test.ts",
    "packages/contracts/src/spectrumSettings.ts",
    "apps/server/src/spectrum/registrationPlan.integration.test.ts",
    "apps/web/src/routes/_chat.settings.spectrum.tsx"
  ],
  "upstreamFiles": [
    "apps/server/src/attachmentStore.ts",
    "apps/server/src/attachmentStore.test.ts",
    "apps/mobile/src/features/threads/ThreadRouteScreen.tsx",
    "apps/mobile/src/state/use-thread-selection.ts",
    "packages/client-runtime/src/state/threadCommands.ts",
    "packages/shared/src/projectSettings.test.ts",
    "vite.config.ts"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/ThreadLaunchService.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "apps/mobile/src/features/settings/SettingsScheduledTasksRouteScreen.tsx",
    "apps/mobile/src/features/settings/scheduledTaskFork.tsx",
    "apps/server/src/childThreads/ForkCommitPlan.ts",
    "apps/server/src/childThreads/retirement.ts",
    "apps/server/src/fork/ForkDispatchPlans.ts",
    "apps/server/src/fork/commitSequence.test.ts",
    "apps/server/src/fork/commitSequence.ts",
    "apps/server/src/mcp/McpHttpServer.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/observability/RpcInstrumentation.ts",
    "apps/server/src/orchestration-v2/EventSink.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/server/testkit/ProviderReplayHarness.ts",
    "apps/server/src/prism/PrismService.ts",
    "apps/server/src/policy/managedSettings.ts",
    "apps/server/src/serverSettings.ts",
    "apps/server/src/serverSettings.test.ts",
    "apps/server/src/ws.ts",
    "docs/user/project-settings.md",
    "apps/web/src/components/settings/scheduledTaskFork.tsx",
    "apps/web/src/components/ChatView.tsx",
    "packages/client-runtime/package.json",
    "packages/client-runtime/src/operations/commands.ts",
    "packages/contracts/src/clientRpcPermissions.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/rpc.ts",
    "GLOSSARY.md",
    "apps/web/src/components/settings/ColorList.tsx",
    "apps/web/src/components/settings/SettingsSidebarNav.tsx",
    "apps/web/src/components/settings/settingsSearch.test.ts",
    "apps/web/src/components/settings/settingsSearch.ts",
    "apps/web/src/routeTree.gen.ts",
    "docs/map.md",
    "packages/shared/src/projectSettings.ts",
    "packages/contracts/src/settings.ts"
  ],
  "keywords": [
    "Spectrum",
    "fork_spectra",
    "spectrum.transcript.append",
    "server-authored transcript append"
  ]
}
```

## direction

```json
{
  "id": "direction",
  "purpose": "Keep the fork mission and completion criteria explicit.",
  "issues": ["https://github.com/toolboxmd/t3code/issues/5"],
  "prs": ["https://github.com/toolboxmd/t3code/pull/5"],
  "newFiles": ["MISSION.md", "OBJECTIVE.md", "VISION.md"],
  "upstreamFiles": [],
  "sharedFiles": [],
  "keywords": ["project direction", "VISION.md", "MISSION.md", "OBJECTIVE.md"]
}
```

## glossary

```json
{
  "id": "glossary",
  "purpose": "Keep Chromeria and its product family terminology consistent.",
  "issues": [
    "https://github.com/toolboxmd/t3code/issues/11",
    "https://github.com/toolboxmd/chromeria/issues/218"
  ],
  "prs": ["https://github.com/toolboxmd/t3code/pull/11"],
  "newFiles": ["GLOSSARY.md"],
  "upstreamFiles": [],
  "sharedFiles": ["AGENTS.md"],
  "keywords": ["Chromeria", "Luxin", "Drafter", "Prism"]
}
```

## branding

```json
{
  "id": "branding",
  "purpose": "Give desktop, web and the iOS app the Chromeria name, icons and independent identity.",
  "issues": [
    "https://github.com/toolboxmd/t3code/issues/12",
    "https://github.com/toolboxmd/t3code/issues/13",
    "https://github.com/toolboxmd/t3code/issues/14",
    "https://github.com/toolboxmd/chromeria/issues/205",
    "https://github.com/toolboxmd/chromeria/issues/653"
  ],
  "prs": [
    "https://github.com/toolboxmd/t3code/pull/12",
    "https://github.com/toolboxmd/t3code/pull/13",
    "https://github.com/toolboxmd/t3code/pull/14",
    "https://github.com/toolboxmd/chromeria/pull/209",
    "https://github.com/toolboxmd/chromeria/pull/662"
  ],
  "newFiles": [
    "apps/mobile/chromeria.ts",
    "apps/mobile/chromeria.test.ts",
    "apps/web/public/chromeria-mark.png",
    "assets/chromeria/chromeria-icon-1024.png",
    "assets/chromeria/chromeria-ios-1024.png",
    "assets/chromeria/chromeria-web-apple-touch-180.png",
    "assets/chromeria/chromeria-web-favicon-16x16.png",
    "assets/chromeria/chromeria-web-favicon-32x32.png",
    "assets/chromeria/chromeria-web-favicon.ico",
    "assets/chromeria/chromeria-web-icon-192x192.png",
    "assets/chromeria/chromeria-web-icon-512x512.png",
    "assets/chromeria/chromeria-windows.ico"
  ],
  "upstreamFiles": [
    "apps/web/src/components/chat/McpAppFrame.browser.test.tsx",
    "apps/mobile/app.config.ts",
    "apps/mobile/src/components/CompactBrandTitle.tsx",
    "apps/desktop/package.json",
    "apps/desktop/src/app/DesktopAppIdentity.test.ts",
    "apps/desktop/src/app/DesktopAppIdentity.ts",
    "apps/desktop/src/app/DesktopClerk.test.ts",
    "apps/desktop/src/app/DesktopEnvironment.ts",
    "apps/desktop/src/app/DesktopPreReadyPlatform.test.ts",
    "apps/desktop/src/app/DesktopUserData.test.ts",
    "apps/desktop/src/app/DesktopUserData.ts",
    "apps/web/index.html",
    "apps/web/public/manifest.webmanifest",
    "apps/web/src/branding.ts",
    "apps/web/src/bundledDev.test.ts",
    "apps/web/src/components/T3Wordmark.tsx",
    "apps/web/src/components/chat/MessagesTimeline.browser.test.tsx",
    "apps/web/src/components/chat/MessagesTimeline.tsx",
    "apps/web/src/components/settings/IntegrationsSettings.tsx",
    "apps/web/src/components/guest/GuestPage.browser.test.tsx",
    "apps/web/src/components/settings/ThemePreviewCircles.tsx",
    "apps/web/src/components/sidebar/SidebarChrome.tsx",
    "apps/web/src/lib/bootError.ts",
    "scripts/build-desktop-artifact.test.ts",
    "scripts/build-desktop-artifact.ts",
    "scripts/lib/brand-assets.ts",
    "t3.json"
  ],
  "sharedFiles": [],
  "keywords": [
    "branding",
    "productName",
    "appId",
    "wordmark",
    "favicon",
    "Chromeria",
    "auto-update",
    "bundleIdentifier",
    "appleTeamId"
  ]
}
```

## fork-maintenance

```json
{
  "id": "fork-maintenance",
  "purpose": "Keep the fork stack small, checked and rebasable on GitHub-hosted CI, including required upstream compatibility repairs.",
  "issues": [
    "https://github.com/toolboxmd/t3code/issues/6",
    "https://github.com/toolboxmd/t3code/issues/20",
    "https://github.com/toolboxmd/chromeria/issues/308",
    "https://github.com/toolboxmd/chromeria/issues/287",
    "https://github.com/toolboxmd/chromeria/issues/370",
    "https://github.com/toolboxmd/chromeria/issues/411",
    "https://github.com/toolboxmd/chromeria/issues/380",
    "https://github.com/toolboxmd/chromeria/issues/589",
    "https://github.com/toolboxmd/chromeria/issues/633",
    "https://github.com/toolboxmd/chromeria/issues/724",
    "https://github.com/toolboxmd/chromeria/issues/876",
    "https://github.com/toolboxmd/chromeria/issues/956",
    "https://github.com/toolboxmd/chromeria/issues/963",
    "https://github.com/toolboxmd/chromeria/issues/965",
    "https://github.com/toolboxmd/chromeria/issues/969",
    "https://github.com/toolboxmd/chromeria/issues/987",
    "https://github.com/toolboxmd/chromeria/issues/1041",
    "https://github.com/toolboxmd/chromeria/issues/1099",
    "https://github.com/toolboxmd/chromeria/issues/1103",
    "https://github.com/toolboxmd/chromeria/issues/1508",
    "https://github.com/toolboxmd/chromeria/issues/1655"
  ],
  "prs": [
    "https://github.com/toolboxmd/t3code/pull/9",
    "https://github.com/toolboxmd/t3code/pull/24",
    "https://github.com/toolboxmd/chromeria/pull/309",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/287-dev-runner-tailscale-serve",
    "https://github.com/toolboxmd/chromeria/pull/373",
    "https://github.com/toolboxmd/chromeria/pull/419",
    "https://github.com/toolboxmd/chromeria/pull/391",
    "https://github.com/toolboxmd/chromeria/pull/591",
    "https://github.com/toolboxmd/chromeria/pull/603",
    "https://github.com/toolboxmd/chromeria/pull/632",
    "https://github.com/toolboxmd/chromeria/pull/725",
    "https://github.com/toolboxmd/chromeria/pull/804",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/956-html-render-dialog-test-hang",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/963-desktop-cli-shim-flake",
    "https://github.com/toolboxmd/chromeria/pull/988",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/1099-knip-test-duration",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/1103-ci-test-duration",
    "https://github.com/toolboxmd/chromeria/compare/main...sweep/pass2-web-eager-bundle",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/1655-route-reorder-test"
  ],
  "newFiles": [
    ".github/workflows/fork.yml",
    ".github/workflows/merge-reviewed.yml",
    ".github/scripts/merge-reviewed.cjs",
    ".github/scripts/merge-reviewed.test.cjs",
    "docs/fork-features.md",
    "docs/fork.md",
    "scripts/fork-check.sh",
    "scripts/browser-doc-check.mjs",
    "scripts/browser-doc-check.test.ts",
    "scripts/fork-features.mjs",
    "scripts/fork-maintenance.test.ts",
    "scripts/fork-rebase.sh",
    "scripts/fork-upstream-edits.txt",
    "patches/vitest@5.1.2.patch",
    "scripts/lib/vitest-cache.test.ts",
    "apps/web/src/components/device/DeviceDiscovery.browser.test.tsx",
    "apps/server/src/forkWsRpc.ts",
    "apps/server/src/orchestration-v2/V1ImportBoundary.test.ts",
    "apps/server/src/device/DeviceInventory.test.ts",
    "scripts/fork-consolidate.mjs"
  ],
  "upstreamFiles": [
    "apps/web/src/components/CommandPaletteHost.tsx",
    "oxlint-plugin-t3code/legacy-mock-soup-allowlist.json",
    "apps/web/src/components/pullRequest/pullRequestDetail.logic.ts",
    "docs/user/browser.md",
    "apps/web/package.json",
    "apps/web/src/components/files/AttachmentFilePreview.browser.test.tsx",
    "apps/web/src/components/settings/EnvironmentRoutesList.browser.test.tsx",
    "apps/mobile/package.json",
    "apps/web/src/i18n/translations/de.json",
    "apps/web/src/i18n/translations/en.json",
    "apps/web/src/i18n/translations/es.json",
    "apps/web/src/i18n/translations/fr.json",
    "apps/web/src/i18n/translations/ja.json",
    "apps/web/src/i18n/translations/ko.json",
    "apps/web/src/i18n/translations/pl.json",
    "apps/web/src/i18n/translations/pt-BR.json",
    "apps/web/src/i18n/translations/ru.json",
    "apps/web/src/i18n/translations/sv.json",
    "apps/web/src/i18n/translations/zh.json",
    "apps/server/src/provider/AgentContextBudget.test.ts",
    "apps/server/src/provider/agentContextBudget.json",
    "apps/server/benchmarks/WireTransferBenchmarkReport.integration.ts",
    "apps/server/src/orchestration-v2/ThreadFind.ts",
    "apps/server/src/orchestration-v2/threadHistoryPaging.ts",
    "apps/web/src/components/device/DevicePanel.browser.test.tsx",
    ".github/workflows/ci.yml",
    ".github/workflows/pr-vouch.yml",
    ".github/workflows/mobile-fingerprint-check.yml",
    "AGENTS.md",
    "apps/server/src/auth/PairingGrantStore.test.ts",
    "apps/server/src/project/RepositoryIdentityResolver.test.ts",
    "packages/shared/src/composerContextLegacy.test.ts",
    "apps/server/src/testUtils/shardWeights.json",
    "apps/server/src/vcs/GitVcsDriverCore.test.ts",
    "knip.jsonc",
    "scripts/dev-runner.ts",
    "scripts/dev-runner.test.ts",
    "scripts/check-changed.ts",
    "scripts/check-changed.test.ts",
    "pnpm-lock.yaml",
    "pnpm-workspace.yaml",
    "packages/source-control-github/src/server/GitHubPullRequestApi.test.ts",
    "packages/source-control-github/src/server/GitHubPullRequestApi.ts",
    "packages/source-control-github/src/server/gitHubPullRequestJson.ts",
    "apps/web/src/components/pullRequest/PullRequestDetailPanel.tsx",
    "apps/web/src/components/pullRequest/usePullRequestActions.ts",
    "apps/web/src/components/device/DeviceSetup.test.ts",
    "apps/web/src/components/device/DeviceSetup.tsx",
    "apps/server/src/device/DeviceService.ts",
    "apps/web/src/components/device/DevicePanel.tsx",
    "packages/contracts/src/device.ts",
    "apps/server/src/storageCleanup.ts",
    "apps/server/src/storageCleanup.test.ts",
    "apps/server/src/orchestration-v2/ProjectionMaintenance.test.ts",
    "scripts/setup-worktree.ts",
    "apps/desktop/src/app/DesktopCliShim.ts",
    "apps/desktop/src/app/DesktopCliShim.test.ts",
    "packages/ssh/src/launcherTestHarness.ts",
    "scripts/scenarios/auto-machine-uses-destination-workspace.e2e.ts",
    "scripts/scenarios/dismissed-machine-clone-keeps-new-dialog.e2e.ts",
    "scripts/scenarios/github-closing-pr-after-first-page.e2e.ts",
    "scripts/scenarios/issues-retry-keeps-pending-environment.e2e.ts",
    "scripts/scenarios/machine-switch-keeps-selected-models.e2e.ts",
    "scripts/scenarios/machine-switch-reads-workspace-default.e2e.ts",
    "scripts/scenarios/mention-finds-older-linked-thread.e2e.ts",
    "scripts/scenarios/removed-environment-closes-its-toasts.e2e.ts",
    "scripts/scenarios/removing-environment-clears-permission-notice.e2e.ts",
    "scripts/scenarios/second-server.test.ts",
    "scripts/scenarios/second-server.ts"
  ],
  "sharedFiles": [],
  "keywords": [
    "fork",
    "rebase",
    "upstream",
    "blacksmith",
    "ELECTRON_RUN_AS_NODE",
    "TMPDIR",
    "vitest",
    "JavaScriptRepresentable",
    "expo-modules-jsi"
  ]
}
```

## claude-steer-queue

```json
{
  "id": "claude-steer-queue",
  "purpose": "Queue routine agent steers into Claude instead of cancelling running tools and reporting that as a user refusal.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/280"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/282"],
  "newFiles": [
    "apps/server/testkit/fixtures/claude_queued_steer/claude_transcript.ndjson",
    "apps/server/testkit/fixtures/claude_queued_steer/input.ts",
    "apps/server/testkit/fixtures/claude_queued_steer/output.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/orchestration-v2/ClaudeAutomaticDelivery.integration.test.ts",
    "apps/server/src/orchestration-v2/CommandPolicy.test.ts",
    "apps/server/src/orchestration-v2/CommandPolicy.ts",
    "apps/server/testkit/fixtures/shared.ts"
  ],
  "sharedFiles": [
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/testkit/fixtures/index.ts",
    "packages/client-runtime/src/operations/commands.ts"
  ],
  "keywords": ["activeSteeringInterruptsTools", "steeringCancelsRunningTools", "queue_after_active"]
}
```

## urgent-steering-interruption

```json
{
  "id": "urgent-steering-interruption",
  "purpose": "Use Stop's native scope for urgent agent restart or human Steer, while routine Claude updates queue and interruption context names the requester.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/285",
    "https://github.com/toolboxmd/chromeria/issues/298"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/300",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/298-restart-retry-receipt"
  ],
  "newFiles": [
    "apps/server/src/orchestration-v2/Adapters/OpenCode2AdapterV2.fork.test.ts",
    "apps/server/testkit/fixtures/message_steering/grok_transcript.ndjson",
    "apps/server/src/orchestration-v2/SteeringInterruption.ts",
    "apps/server/src/orchestration-v2/SteeringInterruption.test.ts",
    "apps/server/src/orchestration-v2/UrgentRestart.integration.test.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/orchestration-v2/runExecutionRouting.test.ts",
    "apps/server/src/orchestration-v2/SelectionRestart.integration.test.ts",
    "apps/server/src/orchestration-v2/ProviderTurnControlService.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.test.ts",
    "apps/server/src/orchestration-v2/SteeringCompletion.integration.test.ts",
    "docs/user/composer.md",
    "packages/provider-opencode/src/server/v2/adapter.ts",
    "apps/server/src/orchestration-v2/Adapters/OpenCode2Adapter.test.ts",
    "packages/provider-cursor/src/testing.ts"
  ],
  "sharedFiles": [
    "packages/provider-opencode/src/server/adapter.test.ts",
    "packages/provider-opencode/src/server/adapter.ts",
    "apps/server/src/orchestration-v2/Adapters/CodexAdapter.ts",
    "apps/server/src/orchestration-v2/Adapters/CodexAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.test.ts",
    "packages/provider-grok/src/testing.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/mcp/toolkits/thread/handlers.ts",
    "apps/server/src/mcp/toolkits/thread/tools.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "packages/provider-acp/src/server/adapter.ts",
    "packages/provider-grok/src/server/adapter.ts",
    "apps/server/src/orchestration-v2/ClaudeAutomaticDelivery.integration.test.ts",
    "apps/server/src/orchestration-v2/CommandPolicy.test.ts",
    "apps/server/src/orchestration-v2/CommandPolicy.ts",
    "apps/server/src/orchestration-v2/EffectOutbox.ts",
    "apps/server/src/orchestration-v2/EffectWorker.test.ts",
    "apps/server/src/orchestration-v2/EffectWorker.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.test.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts",
    "apps/server/src/ws.ts",
    "docs/map.md",
    "packages/contracts/src/orchestrationV2.ts",
    "apps/server/src/orchestration-v2/ProviderTurnControlService.test.ts",
    "packages/provider-core/src/server/ProviderAdapter.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.bare.test.ts"
  ],
  "keywords": [
    "SteeringInterruption",
    "requestedBy",
    "interruption",
    "backgroundWork",
    "restart_active",
    "replacementFollows"
  ]
}
```

## query-interrupt-retry

```json
{
  "id": "query-interrupt-retry",
  "purpose": "Read an environment query again when the server answers it with an interrupt it did not choose, instead of showing the interrupt as an error.",
  "issues": ["https://github.com/toolboxmd/t3code/issues/52"],
  "prs": ["https://github.com/toolboxmd/t3code/pull/54"],
  "newFiles": [],
  "upstreamFiles": [
    "packages/client-runtime/src/state/runtime.test.ts",
    "packages/client-runtime/src/state/runtime.ts"
  ],
  "sharedFiles": [],
  "keywords": ["createEnvironmentQueryAtomFamily", "retryInterruptedRead", "hasInterruptsOnly"]
}
```

## provider-auto-update

```json
{
  "id": "provider-auto-update",
  "purpose": "Keep upstream's per-environment automatic provider CLI updates (#55152, same `autoUpdateProviders` setting) installing regardless of provider activity and as soon as a release appears (#638), through a hook in its sweep.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/159",
    "https://github.com/toolboxmd/chromeria/issues/266",
    "https://github.com/toolboxmd/chromeria/issues/263",
    "https://github.com/toolboxmd/chromeria/issues/276",
    "https://github.com/toolboxmd/chromeria/issues/638"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/160"],
  "newFiles": [
    "apps/web/src/components/settings/ProviderUpdateSettingsRows.tsx",
    "apps/web/src/components/settings/providerUpdateSettingsSearch.test.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/provider/ProviderAutoUpdate.ts",
    "packages/provider-grok/src/server/driver.test.ts",
    "packages/provider-core/src/server/maintenanceResolver.test.ts",
    "apps/server/src/server.ts",
    "apps/server/src/ws.ts",
    "apps/web/src/components/settings/ProviderSettingsPanel.tsx",
    "apps/web/src/components/settings/ProviderSettingsPanel.environment.browser.test.tsx",
    "apps/web/src/components/settings/settingsSearch.ts",
    "docs/user/updating.md"
  ],
  "sharedFiles": ["packages/contracts/src/settings.ts", "apps/server/src/serverSettings.test.ts"],
  "keywords": ["autoUpdateProviders", "auto-update providers", "automatic provider updates"]
}
```

## data-foundation

```json
{
  "id": "data-foundation",
  "purpose": "Isolate the Chromeria V2 database, retain passive legacy tables and deferred settings data and provide fork-origin PR lookup.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/167"],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/fork/v2...port/167-foundation"],
  "newFiles": [
    "apps/server/src/orchestration-v2/forkProjectionCompaction.test.ts",
    "apps/server/src/orchestration-v2/forkProjectionCompaction.ts",
    "apps/server/src/persistence/forkV1Snapshot.testFixtures.ts",
    "apps/server/src/pullRequest/forkRepositoryIdentity.ts",
    "apps/server/src/persistence/forkThreadRecoveryIndexes.test.ts",
    "apps/server/src/persistence/forkThreadRecoveryIndexes.ts",
    "apps/server/src/persistence/forkV1Migrations.test.ts",
    "apps/server/src/persistence/forkV1Migrations.ts",
    "apps/server/src/ws.fork.test.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/entrypoint.test.ts",
    "apps/server/src/git/GitManager.ts",
    "apps/server/src/orchestration-v2/ProjectionMaintenance.ts",
    "apps/server/src/cli/doctor.ts",
    "apps/server/src/persistence/DatabaseMaintenance.ts",
    "apps/server/src/persistence/DatabaseStorage.test.ts",
    "apps/server/src/persistence/DatabaseStorage.ts",
    "apps/server/src/orchestration-v2/ProjectionRecovery.test.ts",
    "apps/server/src/persistence/Migrations.ts",
    "apps/server/src/persistence/initializeV2Database.test.ts",
    "apps/server/src/config.ts",
    "apps/server/src/orchestration-v2/ThreadPullRequestService.test.ts",
    "apps/server/src/orchestration-v2/ThreadPullRequestService.ts",
    "apps/server/src/pullRequest/PullRequestService.test.ts",
    "apps/server/src/pullRequest/PullRequestService.ts",
    "apps/server/src/serverRuntimeStartup.ts",
    "apps/server/src/serverSettings.test.ts",
    "packages/contracts/src/settings.ts",
    "apps/server/src/persistence/Migrations/066_RepairClientSettlementTimestamps.test.ts",
    "apps/server/src/serverRuntimeStartup.test.ts",
    "apps/server/testkit/WsRpcTestLayers.ts",
    "scripts/smoke-desktop-app.ts",
    "apps/server/src/cli/doctor.test.ts",
    "apps/server/src/cloud/bootService.test.ts"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/web/src/components/chat/MessagesTimeline.logic.test.ts",
    "apps/web/src/session-logic.ts",
    "packages/client-runtime/src/work-log/presentation.ts",
    "packages/client-runtime/src/work-log/threadFeed.ts",
    "packages/client-runtime/src/work-log/threadFeed.test.ts"
  ],
  "keywords": [
    "chromeria-v2.sqlite",
    "reconcileShells",
    "repositoryIdentity",
    "identity.origin",
    "prismRoles",
    "wightModes"
  ]
}
```

## issues-browse

```json
{
  "id": "issues-browse",
  "purpose": "List GitHub Issues of all project repositories beside PRs, with filters, parent tree and a side panel.",
  "issues": [
    "https://github.com/toolboxmd/t3code/issues/27",
    "https://github.com/toolboxmd/t3code/issues/42",
    "https://github.com/toolboxmd/chromeria/issues/171",
    "https://github.com/toolboxmd/chromeria/issues/1037"
  ],
  "prs": [
    "https://github.com/toolboxmd/t3code/pull/32",
    "https://github.com/toolboxmd/chromeria/compare/fork/v2...feat/171-issues-v2"
  ],
  "newFiles": [
    "apps/server/src/issues/IssueService.live.test.ts",
    "apps/server/src/issues/IssueService.test.ts",
    "apps/server/src/issues/IssueService.ts",
    "apps/server/src/issues/gitHubIssues.test.ts",
    "apps/server/src/issues/gitHubIssues.ts",
    "apps/server/src/issues/issueRpcAuthorization.test.ts",
    "apps/server/src/issues/issueRpcHandlers.ts",
    "apps/web/src/components/issues/IssueDetailPanel.tsx",
    "apps/web/src/components/issues/IssueFiltersMenu.tsx",
    "apps/web/src/components/issues/IssuesView.tsx",
    "apps/web/src/components/issues/ListModeToggle.tsx",
    "apps/web/src/components/issues/issueList.logic.test.ts",
    "apps/web/src/components/issues/issueList.logic.ts",
    "apps/web/src/components/issues/issuePaletteItems.tsx",
    "apps/web/src/components/issues/issuePaletteStore.ts",
    "apps/web/src/components/issues/issuePresentation.tsx",
    "apps/web/src/components/pullRequest/pullRequestFilterSearch.logic.test.ts",
    "apps/web/src/components/pullRequest/pullRequestFilterSearch.logic.ts",
    "apps/web/src/state/githubIssues.ts",
    "packages/client-runtime/src/state/issueCommandPermissions.test.ts",
    "packages/contracts/src/issues.test.ts",
    "packages/contracts/src/issues.ts",
    "apps/server/src/issues/IssueGitHubApi.ts",
    "apps/server/src/issues/IssueGitHubApi.test.ts",
    "apps/server/src/issues/gitHubDocuments.ts",
    "scripts/scenarios/issue-list-pages.ts",
    "scripts/scenarios/issues-view-counts-every-page.e2e.ts",
    "scripts/scenarios/issues-view-empty-list-states-its-total.e2e.ts",
    "scripts/scenarios/issues-view-failed-page-keeps-rows.e2e.ts",
    "scripts/scenarios/issues-view-failed-thread-read-marks-counts.e2e.ts",
    "scripts/scenarios/issues-view-week-flow-failed-refresh-claims-no-total.e2e.ts",
    "scripts/scenarios/issues-view-week-flow-holds-through-slow-server.e2e.ts",
    "scripts/scenarios/issues-view-week-flow-keeps-open-total.e2e.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/auth/RpcAuthorization.ts",
    "apps/server/src/observability/RpcInstrumentation.ts",
    "apps/web/src/components/CommandPalette.browser.test.tsx",
    "apps/web/src/components/CommandPalette.composition.browser.test.tsx",
    "apps/web/src/components/CommandPalette.tsx",
    "apps/web/src/components/pullRequest/PullRequestListFilters.tsx",
    "apps/web/src/routes/_chat.pull-requests.tsx",
    "apps/web/src/state/pullRequests.ts",
    "docs/user/source-control.md",
    "packages/contracts/src/clientRpcPermissions.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/rpc.ts",
    "packages/source-control-github/package.json",
    "apps/server/src/sourceControl/builtInDrivers.ts",
    "apps/web/src/components/chat/RightPanelSurfaceContent.tsx",
    "apps/web/src/components/pullRequest/PullRequestsColumn.tsx",
    "apps/web/src/components/pullRequest/usePullRequestListView.ts",
    "apps/web/src/components/chat/rightPanelSurfacePreload.ts"
  ],
  "sharedFiles": [
    "apps/server/src/server.ts",
    "apps/server/src/ws.ts",
    "apps/web/src/components/sidebar/SidebarChrome.tsx"
  ],
  "keywords": [
    "issues",
    "sub-issue",
    "subIssues",
    "is:issue",
    "WsRpcGroup",
    "RPC_REQUIRED_SCOPES",
    "pull-requests route",
    "command palette",
    "GitHubApi",
    "readGraphQlPages",
    "source-control:write"
  ]
}
```

## issues-links

```json
{
  "id": "issues-links",
  "purpose": "Link GitHub Issues to threads, show them beside PRs and start a linked thread from an Issue.",
  "issues": [
    "https://github.com/toolboxmd/t3code/issues/28",
    "https://github.com/toolboxmd/chromeria/issues/171",
    "https://github.com/toolboxmd/chromeria/issues/314"
  ],
  "prs": [
    "https://github.com/toolboxmd/t3code/pull/34",
    "https://github.com/toolboxmd/chromeria/compare/fork/v2...feat/171-issues-v2"
  ],
  "newFiles": [
    "apps/server/src/issueLinks/IssueLinks.carryover.test.ts",
    "apps/server/src/issueLinks/IssueLinks.test.ts",
    "apps/server/src/issueLinks/IssueLinks.testFixtures.ts",
    "apps/server/src/issueLinks/IssueLinks.ts",
    "apps/server/src/issueLinks/closingReferences.test.ts",
    "apps/server/src/issueLinks/closingReferences.ts",
    "apps/server/src/issueLinks/rpcHandlers.ts",
    "apps/server/src/issueLinks/rpcScopes.ts",
    "apps/server/src/issueLinks/threadIssueLinks.ts",
    "apps/server/src/mcp/toolkits/issueLinks/handlers.ts",
    "apps/server/src/mcp/toolkits/issueLinks/tools.ts",
    "apps/web/src/components/issues/ThreadIssueLinks.tsx",
    "apps/web/src/components/issues/ThreadIssuePanel.tsx",
    "apps/web/src/components/issues/ThreadLinksPanel.tsx",
    "apps/web/src/components/issues/issueLinks.logic.test.ts",
    "apps/web/src/components/issues/issueLinks.logic.ts",
    "apps/web/src/components/issues/useStartThreadFromIssue.ts",
    "apps/web/src/components/issues/useThreadIssueLinks.ts",
    "apps/web/src/components/threadDescendants.logic.test.ts",
    "apps/web/src/components/threadDescendants.logic.ts",
    "apps/web/src/state/issueLinks.ts",
    "apps/web/src/state/threadDescendants.ts",
    "packages/contracts/src/issueLinks.test.ts",
    "packages/contracts/src/issueLinks.ts"
  ],
  "upstreamFiles": [
    "apps/mobile/src/features/threads/useLinkedPullRequestActions.ts",
    "apps/server/src/environment/ServerEnvironment.ts",
    "apps/server/src/mcp/McpHttpServer.ts",
    "apps/server/src/mcp/toolkits/issues/handlers.ts",
    "apps/server/src/mcp/toolkits/issues/tools.ts",
    "apps/web/src/components/ChatView.tsx",
    "apps/web/src/components/RightPanelTabs.tsx",
    "apps/web/src/components/pullRequest/ThreadPullRequestsPanel.tsx",
    "apps/web/src/reopenClosedView.test.ts",
    "apps/web/src/reopenClosedView.ts",
    "apps/web/src/rightPanelStore.test.ts",
    "apps/web/src/rightPanelStore.ts",
    "packages/client-runtime/src/pullRequestLinkInput.test.ts",
    "packages/client-runtime/src/pullRequestLinkInput.ts",
    "packages/client-runtime/src/rpc/client.ts",
    "packages/contracts/src/environment.ts"
  ],
  "sharedFiles": [
    "apps/server/src/auth/RpcAuthorization.ts",
    "apps/server/src/observability/RpcInstrumentation.ts",
    "apps/server/src/server.ts",
    "apps/server/src/ws.ts",
    "apps/web/src/components/CommandPalette.tsx",
    "packages/contracts/package.json",
    "packages/contracts/src/rpc.ts"
  ],
  "keywords": [
    "issue link",
    "fork_thread_issue_links",
    "link_issue",
    "closingIssuesReferences",
    "WsRpcGroup",
    "RPC_REQUIRED_SCOPES",
    "ThreadPullRequestsPanel",
    "pullRequestsAvailable",
    "capabilities",
    "Linked pull requests",
    "parentThreadId",
    "relationshipToParent",
    "orchestration_v2_projection_threads",
    "McpToolAccess"
  ]
}
```

## issues-status

```json
{
  "id": "issues-status",
  "purpose": "Compute each Issue's status and whose move it is from GitHub, labels, links and thread activity; group and filter the Issues view by it, and wire linked threads and Start thread.",
  "issues": [
    "https://github.com/toolboxmd/t3code/issues/29",
    "https://github.com/toolboxmd/chromeria/issues/171",
    "https://github.com/toolboxmd/chromeria/issues/1009"
  ],
  "prs": [
    "https://github.com/toolboxmd/t3code/pull/36",
    "https://github.com/toolboxmd/chromeria/compare/fork/v2...feat/171-issues-v2"
  ],
  "newFiles": [
    "apps/server/src/issues/reviewMark.test.ts",
    "apps/web/src/components/issues/issuePaletteThreads.logic.test.ts",
    "apps/web/src/components/issues/issuePaletteThreads.logic.ts",
    "apps/web/src/components/issues/issuePaletteThreads.ts",
    "apps/web/src/components/issues/issueStatus.logic.test.ts",
    "apps/web/src/components/issues/issueStatus.logic.ts",
    "apps/web/src/components/issues/useIssueRowThreads.ts",
    "packages/contracts/src/issueStatus.test.ts",
    "packages/contracts/src/issueStatus.ts",
    "scripts/scenarios/issues-view-groups-by-whose-move.e2e.ts",
    "scripts/scenarios/issues-view-pending-request-is-your-move.e2e.ts",
    "scripts/scenarios/issues-view-row-link-stays-reachable-on-narrow-rows.e2e.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/environment/ServerEnvironment.ts",
    "apps/web/src/components/CommandPalette.tsx",
    "apps/web/src/components/sidebar/SidebarChrome.tsx",
    "apps/web/src/routes/_chat.pull-requests.tsx",
    "docs/user/source-control.md",
    "packages/contracts/src/environment.ts"
  ],
  "keywords": [
    "review/independent",
    "closedByPullRequestsReferences",
    "issueDependenciesSummary",
    "blockedBy",
    "statusCheckRollup",
    "needs-user",
    "statuses",
    "pull-requests route",
    "pendingBackgroundTasks"
  ]
}
```

## issues-open-links

```json
{
  "id": "issues-open-links",
  "purpose": "Open GitHub /issues/N links and an Issue's pull requests in the app: the PR panel for pull requests, the Issues panel for Issues, the browser otherwise.",
  "issues": [
    "https://github.com/toolboxmd/t3code/issues/40",
    "https://github.com/toolboxmd/chromeria/issues/171"
  ],
  "prs": [
    "https://github.com/toolboxmd/t3code/pull/41",
    "https://github.com/toolboxmd/chromeria/compare/fork/v2...feat/171-issues-v2"
  ],
  "newFiles": [
    "apps/web/src/components/issues/issueLinkOpening.logic.test.ts",
    "apps/web/src/components/issues/issueLinkOpening.logic.ts",
    "apps/web/src/components/issues/useOpenIssueOrPullRequestLink.ts"
  ],
  "upstreamFiles": [
    "apps/web/src/components/files/BrowserDocumentFrame.tsx",
    "apps/web/src/components/ChatMarkdown.tsx",
    "apps/web/src/lib/openPullRequestLink.ts",
    "apps/web/src/components/files/BrowserDocumentFrame.browser.test.tsx"
  ],
  "sharedFiles": [
    "apps/web/src/reopenClosedView.ts",
    "apps/web/src/rightPanelStore.ts",
    "docs/user/source-control.md"
  ],
  "keywords": [
    "pullRequestCandidateUrlFromReferenceAutolink",
    "useOpenChangeRequestLink",
    "PullRequestLinkPreview",
    "MarkdownAnchor",
    "isPullRequestNotFound"
  ]
}
```

## Thread people

Child creation paths are owned by child-threads and shared with thread-people.

```json
{
  "id": "thread-people",
  "purpose": "Label devices, filter threads by person and share threads, as views without access control.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/121",
    "https://github.com/toolboxmd/chromeria/issues/170"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/131",
    "https://github.com/toolboxmd/chromeria/pull/180",
    "https://github.com/toolboxmd/chromeria/pull/632"
  ],
  "newFiles": [
    "apps/server/src/mcp/toolkits/thread/handlers.threadPeople.test.ts",
    "apps/server/src/orchestration-v2/ThreadPeople.test.ts",
    "apps/server/src/orchestration-v2/ThreadPeople.ts",
    "apps/server/src/persistence/forkThreadPeopleSchema.ts",
    "apps/web/src/components/people/ClientPersonSelect.tsx",
    "apps/web/src/components/people/PersonPicker.tsx",
    "apps/web/src/components/people/SharedThreadLabel.tsx",
    "apps/web/src/components/people/ThreadSharingControl.tsx",
    "apps/web/src/components/people/personView.test.ts",
    "apps/web/src/components/people/personView.ts",
    "apps/web/src/components/people/threadSharing.ts",
    "apps/web/src/components/people/usePersonView.ts",
    "docs/user/people.md",
    "packages/contracts/src/people.ts"
  ],
  "upstreamFiles": [
    "packages/client-runtime/src/environmentAccess.ts",
    "apps/server/src/auth/EnvironmentAuth.test.ts",
    "apps/server/src/auth/EnvironmentAuth.ts",
    "apps/server/src/auth/SessionStore.test.ts",
    "apps/server/src/auth/SessionStore.ts",
    "apps/server/src/auth/http.ts",
    "apps/server/src/mcp/toolkits/project/handlers.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/testkit/OrchestratorScenario.ts",
    "apps/server/src/persistence/AuthSessions.ts",
    "apps/server/src/persistence/Sqlite.ts",
    "apps/web/src/components/Sidebar.tsx",
    "apps/web/src/components/chat/ChatHeader.tsx",
    "apps/web/src/components/settings/ConnectionsSettings.tsx",
    "apps/web/src/environments/primary/auth.ts",
    "apps/web/test/environmentHttpTest.ts",
    "docs/README.md",
    "packages/contracts/src/auth.ts",
    "packages/contracts/src/environmentHttp.ts",
    "apps/web/src/components/settings/AccessClientsSettings.tsx",
    "apps/web/src/components/sidebar/SidebarDraftBlock.tsx",
    "apps/web/src/components/sidebar/SidebarThreadRow.tsx",
    "packages/client-runtime/src/state/auth.test.ts",
    "packages/client-runtime/src/state/auth.ts"
  ],
  "sharedFiles": [
    "packages/contracts/package.json",
    "apps/server/src/ws.ts",
    "apps/server/src/orchestration-v2/V1ImportBoundary.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/toolkits/thread/handlers.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.ts",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/provider-core/src/server/subagentProjection.ts"
  ],
  "keywords": ["thread ownership", "coOwners", "person picker", "thread.share"]
}
```

## child-threads

```json
{
  "id": "child-threads",
  "purpose": "Create native children in any project, handle descendant requests, preserve durable subtree Stop and restart outcomes, offer parked delegated completions on explicit resume, retain upstream held-queue semantics until queue resume, and expose guarded agent queue resume.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/168",
    "https://github.com/toolboxmd/chromeria/issues/269",
    "https://github.com/toolboxmd/chromeria/issues/264",
    "https://github.com/toolboxmd/chromeria/issues/422",
    "https://github.com/toolboxmd/chromeria/issues/255",
    "https://github.com/toolboxmd/chromeria/issues/652",
    "https://github.com/toolboxmd/chromeria/issues/866",
    "https://github.com/toolboxmd/chromeria/issues/906"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/181",
    "https://github.com/toolboxmd/chromeria/pull/279",
    "https://github.com/toolboxmd/chromeria/pull/301",
    "https://github.com/toolboxmd/chromeria/pull/431",
    "https://github.com/toolboxmd/chromeria/pull/413",
    "https://github.com/toolboxmd/chromeria/pull/762"
  ],
  "newFiles": [
    "apps/server/src/orchestration-v2/ThreadLaunchService.fork.test.ts",
    "packages/client-runtime/src/state/restartCutPresentation.ts",
    "packages/client-runtime/src/state/restartCutPresentation.test.ts",
    "apps/server/src/childThreads/ForkCommitPlan.ts",
    "apps/server/src/childThreads/crossProject.test.ts",
    "apps/server/src/childThreads/delegatedIntake.ts",
    "apps/server/src/childThreads/delegatedFollowups.ts",
    "apps/server/src/childThreads/delegatedFollowupQueries.ts",
    "apps/server/src/childThreads/pendingRequests.test.ts",
    "apps/server/src/childThreads/pendingRequests.ts",
    "apps/server/src/childThreads/providerStop.test.ts",
    "apps/server/src/childThreads/requestWake.test.ts",
    "apps/server/src/childThreads/requestWake.startup.test.ts",
    "apps/server/src/childThreads/requestWake.ts",
    "apps/server/src/childThreads/retirement.test.ts",
    "apps/server/src/childThreads/retirement.ts",
    "apps/server/src/childThreads/stopDescendants.ts",
    "apps/server/src/childThreads/workspaceAccess.ts",
    "apps/server/src/orchestration-v2/DelegatedTaskQuestions.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ancestorDelivery.test.ts",
    "apps/server/src/fork/ForkDispatchPlans.ts",
    "apps/server/src/fork/commitSequence.ts",
    "apps/server/src/fork/commitSequence.test.ts",
    "apps/server/src/mcp/QueueResume.integration.test.ts",
    "apps/server/src/orchestration-v2/RestartRecovery.integration.test.ts",
    "packages/shared/src/restartCut.ts",
    "apps/server/src/restartContinuation/RestartCut.test.ts",
    "apps/server/src/restartContinuation/EventSinkRestartCut.test.ts",
    "apps/server/src/restartContinuation/UnresolvedRestartCuts.test.ts",
    "apps/server/src/restartContinuation/RestartPersistence.test.ts",
    "apps/server/src/childThreads/PendingRequestIngress.ts",
    "apps/server/src/childThreads/PendingRequestService.ts",
    "apps/server/src/childThreads/pendingResponseAdmission.ts",
    "apps/server/src/childThreads/requestWake.noRequests.test.ts",
    "apps/server/src/childThreads/childRequestContext.ts",
    "apps/web/src/components/chat/useChildRequestNotice.ts",
    "apps/mobile/src/features/threads/useChildRequestNotice.ts",
    "apps/server/src/orchestration-v2/EffectWorker.fork.test.ts",
    "apps/server/src/orchestration-v2/ThreadMessageIntake.fork.test.ts",
    "apps/server/src/orchestration-v2/FoundationPersistence.fork.test.ts",
    "apps/server/stories/CaptainFork.story.ts"
  ],
  "upstreamFiles": [
    "packages/provider-core/src/server/notification.ts",
    "apps/server/src/orchestration-v2/WireProjection.ts",
    "packages/client-runtime/src/state/subagentRuntime.test.ts",
    "apps/server/stories/DelegatedTasks.story.ts",
    "apps/server/stories/ProviderSwitch.story.ts",
    "apps/server/stories/QueueAndHolds.story.ts",
    "apps/server/stories/SteeringAndStop.story.ts",
    "apps/server/stories/ThreadFork.story.ts",
    "apps/server/stories/ThreadLifecycle.story.ts",
    "apps/server/testkit/story/ThreadCommands.ts",
    "apps/server/src/workflows/WorkflowAgentThreads.ts",
    "apps/server/src/workflows/WorkflowAgentLinks.ts",
    "packages/client-runtime/src/userMessage.ts",
    "packages/client-runtime/src/userMessage.test.ts",
    "apps/mobile/src/features/threads/ThreadFeed.tsx",
    "apps/mobile/src/features/threads/ThreadQueueControl.tsx",
    "apps/web/src/components/chat/QueuedRunsControl.tsx",
    "packages/contracts/src/composerContext.ts",
    "packages/provider-core/src/server/IdAllocator.ts",
    "apps/server/src/orchestration-v2/BackgroundWorkStop.integration.test.ts",
    "packages/client-runtime/src/state/threadDetail.ts",
    "apps/server/src/mcp/OrchestratorMcpService.activity.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/threadAccess.ts",
    "apps/server/src/mcp/toolkits/attachment/tools.ts",
    "apps/server/src/mcp/toolkits/core.test.ts",
    "apps/server/src/mcp/toolkits/thread/handlers.test.ts",
    "apps/server/src/mcp/toolkits/thread/handlers.ts",
    "apps/server/src/mcp/toolkits/thread/tools.ts",
    "apps/server/src/orchestration-v2/EffectOutbox.ts",
    "apps/server/src/orchestration-v2/DelegatedTaskQuestionReactor.ts",
    "apps/server/src/orchestration-v2/EffectWorker.test.ts",
    "apps/server/src/orchestration-v2/EffectWorker.ts",
    "apps/server/src/orchestration-v2/EventSink.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.ts",
    "apps/server/src/orchestration-v2/ThreadMessageIntake.test.ts",
    "apps/server/src/orchestration-v2/ThreadMessageIntake.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "apps/server/src/orchestration-v2/ThreadStop.test.ts",
    "apps/server/src/orchestration-v2/ProviderContinuationService.ts",
    "apps/server/src/orchestration-v2/NotificationMailbox.ts",
    "apps/server/src/orchestration-v2/ProviderContinuationService.test.ts",
    "apps/server/testkit/ProviderReplayHarness.ts",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/provider-core/src/server/subagentProjection.ts",
    "apps/server/src/orchestration-v2/RestartContinuation.test.ts",
    "apps/server/src/orchestration-v2/RestartContinuation.ts",
    "apps/server/src/orchestration-v2/SubagentProjection.test.ts",
    "packages/client-runtime/src/work-log/presentation.ts",
    "apps/server/src/orchestration-v2/Orchestrator.control-reads.test.ts",
    "apps/server/src/orchestration-v2/http.test.ts",
    "apps/server/src/mcp/advertisedJsonSchema.test.ts",
    "packages/contracts/src/orchestrationV2ShellWire.ts"
  ],
  "sharedFiles": [
    "apps/server/src/ws.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/ProviderRuntimeRecoveryService.ts",
    "apps/server/src/orchestration-v2/ProviderTurnControlService.test.ts",
    "apps/server/src/peer/RemoteDelegation.test.ts",
    "packages/client-runtime/src/t3ToolSummary.ts",
    "packages/shared/src/t3McpToolPresentation.ts"
  ],
  "keywords": [
    "delegate_task",
    "delegated_task.request",
    "forkRetirement",
    "forkResumedRetirements",
    "subagent_result",
    "restartCut",
    "restartContinuationOfRunId",
    "continueRestartedRun",
    "t3_queue_resume"
  ]
}
```

## child-follow-up-wake

```json
{
  "id": "child-follow-up-wake",
  "purpose": "Deliver each finished requested follow-up once and rearm its parent wake while reusing the original delegated task and preserving its first result; exclude Monitor wakes. Upstream #17696 (c572cb71d2, already absorbed) fixes #13490 by creating fresh tasks, so it does not replace this adaptation. Retire when upstream preserves the same task identity and first result with equivalent per-run delivery, or the fork adopts its fresh-task lifecycle and the retained regressions pass.",
  "issues": [
    "https://github.com/pingdotgg/t3code/issues/13490",
    "https://github.com/toolboxmd/chromeria/issues/212",
    "https://github.com/toolboxmd/chromeria/issues/214"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/213",
    "https://github.com/toolboxmd/chromeria/pull/492"
  ],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/src/orchestration-v2/DelegatedCompletionDelivery.test.ts",
    "apps/server/src/orchestration-v2/ThreadDeletion.ts"
  ],
  "sharedFiles": [
    "apps/server/src/childThreads/delegatedFollowups.ts",
    "apps/server/src/childThreads/delegatedFollowupQueries.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/delegatedTaskContinuation.test.ts",
    "packages/shared/src/forkToolInstructions.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "packages/contracts/src/orchestrationV2.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts"
  ],
  "keywords": [
    "13490",
    "17696",
    "recordSubagentFollowup",
    "finalizeAppOwnedSubagent",
    "priorResultTransfers",
    "follow-up turn",
    "disposedBy"
  ]
}
```

## grok-background-command-end

```json
{
  "id": "grok-background-command-end",
  "purpose": "Finish Grok replies independently of background shells, track command ends on standalone and shared session methods, and keep command prose out of subagent identity (#435). Carries upstream #17144's command-end recognition plus fork Monitor wake reports, assertions and module-local fixture prompts. When #17144 merges, preserve these fork changes.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/435",
    "https://github.com/toolboxmd/chromeria/issues/215",
    "https://github.com/pingdotgg/t3code/issues/15888",
    "https://github.com/pingdotgg/t3code/pull/17144"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/216",
    "https://github.com/toolboxmd/chromeria/compare/main...fix/222-terminal-runs"
  ],
  "newFiles": [
    "apps/server/src/orchestration-v2/Adapters/AcpAdapterV2.fork.test.ts",
    "apps/server/testkit/fixtures/grok_background_bash_killed/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_background_bash_killed/input.ts",
    "apps/server/testkit/fixtures/grok_background_bash_killed/output.ts",
    "apps/server/testkit/fixtures/grok_background_bash_polled/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_background_bash_polled/input.ts",
    "apps/server/testkit/fixtures/grok_background_bash_polled/output.ts",
    "apps/server/testkit/fixtures/grok_background_bash_unpolled/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_background_bash_unpolled/input.ts",
    "apps/server/testkit/fixtures/grok_background_bash_unpolled/output.ts"
  ],
  "upstreamFiles": [
    "packages/provider-acp/src/server/runtimeModel.test.ts",
    "packages/provider-acp/src/testing.ts",
    "packages/provider-acp/src/server/runtimeModel.ts",
    "packages/provider-acp/src/server/posixProcessTree.ts",
    "apps/server/src/orchestration-v2/Adapters/AcpAdapter.testkit.ts",
    "packages/provider-grok/src/testing.ts",
    "apps/server/src/orchestration-v2/Adapters/AcpAdapter.test.ts",
    "packages/provider-acp/src/server/adapter.ts",
    "packages/provider-acp/src/server/capabilities.ts",
    "apps/server/testkit/fixtures/index.ts",
    "apps/server/testkit/fixtures/grok_background_bash/input.ts",
    "apps/server/testkit/fixtures/grok_background_bash/output.ts",
    "apps/server/testkit/fixtures/grok_background_bash_fast_wake/input.ts",
    "packages/provider-grok/src/server/xaiAcpExtension.test.ts",
    "packages/provider-grok/src/server/xaiAcpExtension.ts"
  ],
  "sharedFiles": [
    "packages/provider-grok/src/server/adapter.ts",
    "apps/server/testkit/fixtures/shared.ts"
  ],
  "keywords": [
    "17144",
    "15888",
    "435",
    "endReportedOutOfBand",
    "XAI_TASK_ID_RE",
    "KillTask",
    "isXAiNonBlockingBackgroundTool"
  ]
}
```

## grok-reasoning-effort

```json
{
  "id": "grok-reasoning-effort",
  "purpose": "Run Grok ACP threads at the selected reasoning effort. Upstream pingdotgg/t3code#19573 now applies the effort itself, so this owner keeps the fork's GrokAdapterV2 behavior tests and is primary for the other fork edits in the Grok adapter and its upstream test.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/215",
    "https://github.com/pingdotgg/t3code/issues/15251",
    "https://github.com/pingdotgg/t3code/pull/15319"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/216"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/src/orchestration-v2/Adapters/GrokAdapterV2.test.ts",
    "packages/provider-grok/src/server/adapter.test.ts",
    "packages/provider-grok/src/server/adapter.ts"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/Adapters/AcpAdapter.test.ts",
    "packages/provider-acp/src/server/adapter.ts"
  ],
  "keywords": ["15319", "15251", "reasoning_effort", "reasoningEffort"]
}
```

## grok-acp-provider

```json
{
  "id": "grok-acp-provider",
  "purpose": "Keep the Grok CLI ACP provider (driver `grok`) that upstream pingdotgg/t3code#46363 retired when it renamed the Cursor SDK provider to Grok Build: the provider package, its server, client and usage wiring, replay fixtures and tests. Prism routes roles to it. Adopts upstream's Cursor rename and session driver checks. Drop this owner only after the user retires the Grok CLI provider.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1088"],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/base/1088...candidate/1088"],
  "newFiles": [
    "apps/mobile/assets/context-chip-icons/provider-grok.png",
    "apps/server/scripts/record-grok-acp-replay-fixture.ts",
    "apps/server/src/orchestration-v2/Adapters/GrokAdapterV2.testkit.ts",
    "apps/server/replays/Grok.replay.test.ts",
    "apps/server/testkit/fixtures/grok_auto_blocked_command/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_auto_blocked_command/input.ts",
    "apps/server/testkit/fixtures/grok_auto_blocked_command/output.ts",
    "apps/server/testkit/fixtures/grok_background_bash/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_background_bash_fast_wake/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_background_bash_fast_wake/output.ts",
    "apps/server/testkit/fixtures/grok_background_subagent/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_background_subagent/input.ts",
    "apps/server/testkit/fixtures/grok_background_subagent/output.ts",
    "apps/server/testkit/fixtures/grok_monitor/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_monitor/input.ts",
    "apps/server/testkit/fixtures/grok_monitor/output.ts",
    "apps/server/testkit/fixtures/grok_prompt_error/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_prompt_error/input.ts",
    "apps/server/testkit/fixtures/grok_prompt_error/output.ts",
    "apps/server/testkit/fixtures/grok_subagent_lineage/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/grok_subagent_lineage/input.ts",
    "apps/server/testkit/fixtures/grok_subagent_lineage/output.ts",
    "apps/server/testkit/fixtures/multi_turn/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/plan_questions/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/queued_turn/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/simple/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/todo_list/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/tool_call_read_only/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/tool_call_read_only_on_request/grok_transcript.ndjson",
    "apps/server/testkit/fixtures/turn_interrupt/grok_transcript.ndjson",
    "apps/server/src/provider/GrokProvider.test.ts",
    "apps/server/src/provider/testFixtures/grok-text-mock-agent.mjs",
    "apps/server/src/textGeneration/GrokTextGeneration.test.ts",
    "packages/provider-grok/src/client.ts",
    "packages/provider-grok/src/server.ts",
    "packages/provider-grok/src/server/acpSupport.test.ts",
    "packages/provider-grok/src/server/driver.ts",
    "packages/provider-grok/src/server/probeEnvironment.ts",
    "packages/provider-grok/src/server/skills.test.ts",
    "packages/provider-grok/src/server/skills.ts",
    "packages/provider-grok/src/server/status.ts",
    "packages/provider-grok/src/server/testFixtures/grok-model-selection-agent.mjs",
    "packages/provider-grok/src/server/textGeneration.ts",
    "packages/provider-grok/src/server/usage.test.ts",
    "packages/provider-grok/src/server/usage.ts",
    "packages/provider-grok/src/server/usageLimits.ts",
    "packages/provider-grok/src/settings.ts",
    "packages/provider-grok/tsconfig.json"
  ],
  "upstreamFiles": [
    "packages/client-runtime/src/providerSettingsForm.ts",
    "packages/client-runtime/src/providerInstanceSettings.ts",
    "apps/mobile/scripts/sync-context-chip-icons.mjs",
    "apps/mobile/src/lib/contextChipIcons.generated.ts",
    "apps/server/src/orchestration-v2/ProviderAdapterRegistry.ts",
    "apps/server/testkit/ProviderReplayFixtures.ts",
    "apps/server/testkit/fixtures/tool_call_read_only_on_request/output.ts",
    "apps/server/src/policy/ManagedPolicy.ts",
    "apps/server/src/policy/managedProviders.ts",
    "apps/server/src/provider/ProviderInstanceRegistry.ts",
    "apps/server/src/provider/builtInDrivers.ts",
    "apps/server/src/provider/model-manifest.json",
    "apps/server/src/settingsSecrets.ts",
    "apps/server/src/usage/UsageService.ts",
    "apps/server/src/usage/cliproxyApi.ts",
    "apps/server/src/usage/grokTranscriptUsage.test.ts",
    "apps/server/src/usage/grokTranscriptUsage.ts",
    "apps/server/src/usage/usageTestFormats.ts",
    "packages/client-runtime/src/customModelEditor.ts",
    "packages/client-runtime/src/providerClients.ts",
    "packages/contracts/src/model.ts",
    "packages/contracts/src/settings.test.ts",
    "packages/provider-testing/src/fakeCli.ts",
    "scripts/knip-check.ts",
    "scripts/release-smoke.ts",
    "scripts/scenarios/start-app.ts"
  ],
  "sharedFiles": [
    "packages/provider-grok/src/server/adapter.ts",
    "packages/provider-acp/src/server/adapter.ts"
  ],
  "keywords": ["grok", "provider-grok", "GrokDriver", "xai"]
}
```

## prism-toolkit

```json
{
  "id": "prism-toolkit",
  "purpose": "Route upstream delegation and top-level launches through one Prism service and coordinate persisted same-provider/model recovery with immutable per-run outcomes, indexed admitted continuation sources and current recovery intent. Recover event changes only for their thread and parent; retain startup catch-up and the shared scheduler for unresolved recovery. Own Chromeria autoResumeLimitedThreads=true; Wight consumes it and saved false overrides remain respected. A confirmed reset redemption also clears the usage-limit block of every other connected instance with the same driver, email and workspace, and the redeem result names each machine.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/169",
    "https://github.com/toolboxmd/chromeria/issues/210",
    "https://github.com/toolboxmd/chromeria/issues/424",
    "https://github.com/toolboxmd/chromeria/issues/579",
    "https://github.com/toolboxmd/chromeria/issues/1001",
    "https://github.com/toolboxmd/chromeria/issues/1020",
    "https://github.com/toolboxmd/chromeria/issues/1214",
    "https://github.com/toolboxmd/chromeria/issues/1390",
    "https://github.com/toolboxmd/chromeria/issues/1541"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/183",
    "https://github.com/toolboxmd/chromeria/pull/580",
    "https://github.com/toolboxmd/chromeria/pull/1002"
  ],
  "newFiles": [
    "apps/server/src/mcp/toolkits/project/handlers.fork.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.testkit.ts",
    "packages/provider-core/src/server/failure.network-recovery.test.ts",
    "packages/provider-cursor/src/server/adapter.network-recovery.test.ts",
    "apps/server/src/prism/LocalCapacity.test.ts",
    "apps/server/src/prism/LocalCapacity.ts",
    "apps/server/src/prism/PrismService.test.ts",
    "apps/server/src/prism/PrismService.ts",
    "apps/server/src/workflows/WorkflowAgentThreads.test.ts",
    "apps/server/src/prism/Recovery.integration.test.ts",
    "apps/server/src/prism/RecoveryCoordinator.test.ts",
    "apps/server/src/prism/RecoveryCoordinator.ts",
    "apps/server/src/prism/RecoveryHooks.ts",
    "apps/server/src/prism/executionAccounting.test.ts",
    "apps/server/src/prism/executionAccounting.ts",
    "apps/server/src/prism/RecoveryHistory.ts",
    "apps/server/src/prism/RecoveryHistory.integration.test.ts",
    "apps/server/src/prism/continuationAdmission.ts",
    "apps/server/src/prism/continuationProjection.ts",
    "apps/server/src/prism/recoveryOutcomePolicy.ts",
    "apps/server/src/prism/limitResume.ts",
    "apps/server/src/prism/recoveryProjection.ts",
    "apps/server/src/prism/RecoveryReactor.test.ts",
    "apps/server/src/prism/RecoveryReactor.ts",
    "apps/server/src/prism/RecoverySettings.test.ts",
    "apps/server/src/prism/RecoveryStore.test.ts",
    "apps/server/src/prism/RecoveryStore.ts",
    "apps/server/src/prism/ResetRedemptions.ts",
    "packages/client-runtime/src/state/redeemedReset.ts",
    "packages/client-runtime/src/state/redeemedReset.test.ts",
    "apps/web/src/state/redeemResetCredit.ts",
    "apps/mobile/src/state/redeem-reset-credit.ts",
    "apps/server/src/prism/recovery.testkit.ts",
    "apps/server/src/prism/recoveryAdmission.test.ts",
    "apps/server/src/prism/recoveryAdmission.ts",
    "apps/server/src/prism/recoveryPolicy.ts",
    "packages/contracts/src/prism.test.ts",
    "packages/contracts/src/prism.ts",
    "apps/server/src/mcp/OrchestratorMcpService.recovery.test.ts",
    "apps/server/src/orchestration-v2/ProviderRuntimeRecoverySharedSession.test.ts",
    "apps/server/src/prism/PrismCapacity.integration.test.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/mcp/toolkits/project/tools.ts",
    "apps/server/src/orchestration-v2/ThreadSettlementService.test.ts",
    "apps/server/src/orchestration-v2/ThreadSettlementService.ts",
    "apps/server/src/orchestration-v2/UsageLimitRecoveryWorker.test.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/web/src/components/usage/UsageLimits.tsx",
    "apps/web/src/components/usage/UsageLimitsPooled.tsx",
    "apps/mobile/src/features/usage/UsageLimitsSection.tsx",
    "docs/user/usage.md",
    "packages/shared/src/usageLimits.ts",
    "packages/shared/src/usageLimits.test.ts",
    "apps/web/src/hooks/useHandleNewThread.ts",
    "apps/web/src/hooks/useHandleNewThread.test.ts",
    "apps/web/src/lib/seedDraftModelSelection.ts",
    "apps/mobile-nitro/src/state/newChat.ts",
    "apps/mobile-nitro/src/state/newChat.test.ts",
    "apps/mobile-nitro/src/features/modelPicker/modelOptions.ts",
    "apps/mobile-nitro/src/features/modelPicker/ModelPicker.tsx"
  ],
  "sharedFiles": [
    "apps/server/src/mcp/toolkits/project/handlers.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.ts",
    "packages/contracts/package.json",
    "apps/server/src/mcp/OrchestratorMcpService.activity.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/toolkits/core.test.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/contracts/src/settings.ts"
  ],
  "keywords": [
    "Prism",
    "delegate_task",
    "t3_thread_launch",
    "prismRole",
    "forkPrismRetryOfRunId",
    "forkPrismContinuationSourceRunId",
    "readRecoveryState",
    "autoResumeLimitedThreads",
    "limitRecovery",
    "forkRetirement",
    "prismInstanceFallbacks"
  ]
}
```

## prism-settings

```json
{
  "id": "prism-settings",
  "purpose": "Keep scoped Prism kits for the delegated roles (Planner, Researcher, Designer, Worker lanes, Writer, Computer use, Roast, Reviewer, Judge) and the stored Promachos kit on its own page editable with ordered Color lists and saved settings replay. Removed role kits drop at decode; stored records that name a removed role read as its successor. Project overrides are partial role maps over the environment kits; each page resets only its own kits.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/169",
    "https://github.com/toolboxmd/chromeria/issues/625",
    "https://github.com/toolboxmd/chromeria/issues/395",
    "https://github.com/toolboxmd/chromeria/issues/397",
    "https://github.com/toolboxmd/chromeria/issues/399",
    "https://github.com/toolboxmd/chromeria/issues/400",
    "https://github.com/toolboxmd/chromeria/issues/1214",
    "https://github.com/toolboxmd/chromeria/issues/1258",
    "https://github.com/toolboxmd/chromeria/issues/1300"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/183",
    "https://github.com/toolboxmd/chromeria/pull/408",
    "https://github.com/toolboxmd/chromeria/pull/499",
    "https://github.com/toolboxmd/chromeria/pull/637"
  ],
  "newFiles": [
    "apps/server/src/prism/PrismRoleOverrides.test.ts",
    "apps/server/src/prism/modelOptions.ts",
    "apps/server/src/prism/PrismRoleOverrides.ts",
    "packages/shared/src/prismProjectOverrides.test.ts",
    "apps/web/src/components/settings/ColorList.tsx",
    "apps/web/src/components/settings/PromachosSettings.tsx",
    "apps/web/src/components/settings/PromachosSettings.logic.ts",
    "apps/web/src/components/settings/PromachosSettings.logic.test.ts",
    "apps/web/src/components/settings/usePrismSettingsSave.ts",
    "apps/web/src/components/settings/ColorPicker.logic.test.ts",
    "apps/web/src/components/settings/ColorPicker.browser.test.tsx",
    "apps/web/src/components/settings/ColorPicker.logic.ts",
    "apps/web/src/components/settings/ColorPicker.tsx",
    "apps/web/src/components/settings/PrismSettings.browser.test.tsx",
    "apps/web/src/components/settings/PrismSettings.list.browser.test.tsx",
    "apps/web/src/components/settings/PrismSettings.logic.test.ts",
    "apps/web/src/components/settings/PrismSettings.logic.ts",
    "apps/web/src/components/settings/PrismSettings.state.test.ts",
    "apps/web/src/components/settings/PrismSettings.state.ts",
    "apps/web/src/components/settings/PrismSettings.tsx",
    "apps/web/src/routes/_chat.settings.prism.tsx",
    "apps/web/src/routes/_chat.settings.promachos.tsx",
    "scripts/scenarios/prism-all-environments-names-offline-machine.e2e.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/serverSettings.ts",
    "apps/server/src/policy/managedSettings.ts",
    "apps/server/src/policy/fixtures/current.json",
    "apps/web/src/components/settings/settingsSearch.test.ts",
    "apps/web/src/components/settings/SettingsSidebarNav.tsx",
    "apps/web/src/routeTree.gen.ts",
    "packages/shared/src/projectSettings.ts"
  ],
  "sharedFiles": [
    "apps/server/src/serverSettings.test.ts",
    "packages/client-runtime/src/state/server.ts",
    "packages/shared/src/serverSettings.ts",
    "apps/web/src/components/settings/settingsSearch.ts",
    "packages/contracts/src/settings.ts",
    "packages/contracts/src/prism.ts",
    "packages/contracts/src/prism.test.ts"
  ],
  "keywords": [
    "prismRoles",
    "PrismSettings",
    "worker lanes",
    "prismRole",
    "Researcher",
    "Roast",
    "Judge",
    "prismInstanceFallbacks"
  ]
}
```

## run-groups

```json
{
  "id": "run-groups",
  "purpose": "Let one delegate_task call run several Colors of a read-only Prism role (Researcher, Designer, Roast, Reviewer, Judge) as one Run group: one command commits every member that can start, members share the caller's checkout, and the parent wakes once after every member is terminal. task_status and task_cancel take the groupId or a member; Run 1 keeps the single-task result. A group sent to a linked environment takes its Colors from there, runs in that project's checkout, and behaves as a local group except where the network forces it (#751). A wake sends exactly the results its reservation names (#1566): a member the parent already read drops out of a queued wake, and a newer result the queued wake cannot take in (any task's, when the wake holds a group) waits for its own wake while the queued one keeps the earlier result.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/402",
    "https://github.com/toolboxmd/chromeria/issues/511",
    "https://github.com/toolboxmd/chromeria/issues/751",
    "https://github.com/toolboxmd/chromeria/issues/1566"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/512"],
  "newFiles": [
    "apps/server/src/mcp/RunGroups.integration.test.ts",
    "apps/server/src/orchestration-v2/RunGroups.test.ts",
    "apps/server/src/orchestration-v2/RunGroups.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/toolkits/orchestrator/handlers.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/orchestration-v2/EffectOutbox.ts",
    "apps/server/src/orchestration-v2/DelegatedCompletionDelivery.test.ts",
    "apps/server/src/orchestration-v2/EventSink.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "apps/server/src/prism/PrismService.ts",
    "apps/server/src/serverSettings.test.ts",
    "apps/web/src/components/settings/PrismSettings.logic.test.ts",
    "apps/web/src/components/settings/PrismSettings.logic.ts",
    "apps/web/src/components/settings/PrismSettings.tsx",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/contracts/src/prism.test.ts",
    "packages/contracts/src/prism.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts"
  ],
  "keywords": ["Run group", "runGroupId", "delegated_task.group.request", "groupId"]
}
```

## tool-instructions

```json
{
  "id": "tool-instructions",
  "purpose": "Give every provider runtime consistent visible T3 delegation and Prism routing/recovery guidance.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/169",
    "https://github.com/toolboxmd/chromeria/issues/203",
    "https://github.com/toolboxmd/chromeria/issues/716",
    "https://github.com/toolboxmd/chromeria/issues/718",
    "https://github.com/toolboxmd/chromeria/issues/723"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/183"],
  "newFiles": [
    "apps/server/src/mcp/delegatedTaskContinuation.test.ts",
    "packages/shared/src/forkToolInstructions.ts",
    "apps/server/src/prism/ReplayInstructions.test.ts",
    "packages/provider-core/src/server/forkOrchestrationGuidance.test.ts",
    "apps/server/src/mcp/toolkits/orchestrator/forkToolGuidance.test.ts",
    "evals/mcp-tool-use/cases/thread-follow-ups.ndjson",
    "evals/mcp-tool-use/cases/thread-links.ndjson",
    "evals/mcp-tool-use/cases/prism.ndjson",
    "evals/mcp-tool-use/cases/computer-use.ndjson",
    "evals/mcp-tool-use/cases/no-reply.ndjson"
  ],
  "upstreamFiles": [
    "packages/provider-pi/src/server/mcpExtensionSource.test.ts",
    "packages/provider-pi/src/server/mcpExtensionSource.ts",
    "apps/server/src/mcp/toolkits/preview/tools.test.ts",
    "packages/shared/package.json",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "packages/provider-core/src/server/runtimeInstructions.ts",
    "packages/provider-core/src/server/runtimeInstructions.test.ts",
    "apps/server/testkit/fixtures/kiro_model_switch/kiro_transcript.ndjson",
    "apps/server/testkit/fixtures/kiro_unknown_model/kiro_transcript.ndjson",
    "apps/server/src/provider/CodexDeveloperInstructions.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts",
    "apps/server/testkit/ReplayRuntimeInstructions.ts",
    "apps/server/src/provider/CodexDeveloperInstructions.test.ts",
    "packages/provider-copilot/src/server/adapter.ts",
    "packages/provider-muse/src/server/adapter.ts"
  ],
  "sharedFiles": [
    "apps/server/src/mcp/toolkits/project/tools.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "evals/mcp-tool-use/run.ts"
  ],
  "keywords": [
    "t3_code_tool_use",
    "delegate_task",
    "t3_thread_launch",
    "Prism",
    "prismRole",
    "shell agent"
  ]
}
```

## prism-stream-clock

```json
{
  "id": "prism-stream-clock",
  "purpose": "Measure attempt-owned provider activity in memory and persist one idempotent healthy sample per finished provider turn across restarts, without importing v1 activities.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/172"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/184"],
  "newFiles": [
    "apps/server/src/prism/ProviderEventIngestor.ts",
    "apps/server/src/prism/StreamStatsStore.ts",
    "apps/server/src/prism/StreamStatsStore.test.ts",
    "apps/server/src/prism/streamClock.ts",
    "apps/server/src/prism/streamClock.test.ts",
    "apps/server/src/prism/streamClock.integration.test.ts"
  ],
  "upstreamFiles": ["apps/server/src/orchestration-v2/RunExecutionService.ts"],
  "sharedFiles": ["apps/server/src/orchestration-v2/runtimeLayer.ts"],
  "keywords": [
    "StreamClock",
    "StreamStatsStore",
    "fork_prism_stream_stats",
    "StreamClockAttempt",
    "StreamClockHooks"
  ]
}
```

## prism-stale-turn-detector

```json
{
  "id": "prism-stale-turn-detector",
  "purpose": "Send one advisory parent notice for a silent active child; exclude host suspension, open tools and retired or waiting work. V2 and Prism recovery retain terminal failure delivery.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/172",
    "https://github.com/toolboxmd/chromeria/issues/269"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/184",
    "https://github.com/toolboxmd/chromeria/pull/279"
  ],
  "newFiles": [
    "apps/server/src/prism/staleTurnDetector.ts",
    "apps/server/src/prism/staleTurnDetector.test.ts",
    "apps/server/src/prism/staleTurnMonitor.ts",
    "apps/server/src/prism/staleTurnMonitor.integration.test.ts"
  ],
  "upstreamFiles": ["packages/client-runtime/src/state/threadWorkflows.test.ts"],
  "sharedFiles": ["apps/server/src/orchestration-v2/runtimeLayer.ts"],
  "keywords": ["StaleTurnMonitor", "makeStaleTurnDetectorState", "queue_after_active", "silence"]
}
```

## wight-mode

```json
{
  "id": "wight-mode",
  "purpose": "Thread idle modes: Wight continues idle threads until their timer or instance quota pauses them, preserving retirement and stored effort; keep-warm pings an idle Claude thread every 55 minutes so its prompt cache survives, for up to 24 hours without a user message, and automatically while a Claude thread with no idle choice of its own waits on open delegated tasks. One variant per thread.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/173",
    "https://github.com/toolboxmd/chromeria/issues/928",
    "https://github.com/toolboxmd/chromeria/issues/1094"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/fork/v2...feat/173-wight-v2"],
  "newFiles": [
    "apps/mobile/src/features/threads/useThreadIdleModeMenu.ts",
    "apps/server/src/keepWarm/KeepWarmService.ts",
    "apps/server/src/keepWarm/keepWarm.integration.test.ts",
    "apps/server/src/keepWarm/keepWarm.test.ts",
    "apps/server/src/keepWarm/keepWarm.ts",
    "apps/server/src/wight/AdmissionHooks.ts",
    "apps/server/src/wight/WightService.ts",
    "apps/server/src/wight/admission.integration.test.ts",
    "apps/server/src/wight/admission.ts",
    "apps/server/src/wight/legacyWightModes.ts",
    "apps/server/src/wight/wightMode.test.ts",
    "apps/server/src/wight/wightMode.ts",
    "apps/web/src/components/chat/IdleModeControl.tsx",
    "apps/web/src/components/settings/WightLimitSetting.tsx",
    "packages/client-runtime/src/threadIdleMode.test.ts",
    "packages/client-runtime/src/threadIdleMode.ts",
    "packages/contracts/src/threadIdleMode.ts",
    "packages/contracts/src/wight.test.ts",
    "packages/contracts/src/wight.ts",
    "packages/shared/src/wightSettings.test.ts"
  ],
  "upstreamFiles": [
    "packages/client-runtime/src/work-log/threadFeed.test.ts",
    "apps/web/src/components/chat/MessagesTimeline.logic.test.ts",
    "apps/web/src/components/chat/MessagesTimeline.logic.ts",
    "apps/web/src/components/settings/ProviderInstanceDetail.tsx",
    "docs/user/thread-sidebar.md",
    "packages/contracts/src/providerInstance.ts",
    "packages/shared/src/serverSettings.ts"
  ],
  "sharedFiles": [
    "apps/mobile/src/features/promachos/promachosFeed.ts",
    "apps/mobile/src/features/threads/ThreadFeed.tsx",
    "apps/mobile/src/features/threads/ThreadHeader.tsx",
    "apps/mobile/src/features/threads/ThreadRouteScreen.tsx",
    "packages/client-runtime/src/work-log/threadFeed.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/mcp/toolkits/thread/handlers.ts",
    "apps/server/src/mcp/toolkits/thread/tools.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/server/src/serverSettings.test.ts",
    "apps/server/src/serverSettings.ts",
    "apps/web/src/components/chat/ChatHeader.tsx",
    "apps/web/src/components/chat/MessagesTimeline.tsx",
    "apps/web/src/components/promachos/promachosTimeline.ts",
    "packages/client-runtime/package.json",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/settings.ts"
  ],
  "keywords": [
    "KEEP_WARM",
    "Wight",
    "idleAdmission",
    "keepWarm",
    "threadIdleModes",
    "wightAdmission",
    "wightLimitPercent",
    "wightModes"
  ]
}
```

## promachos-mode

```json
{
  "id": "promachos-mode",
  "purpose": "Chat with the Promachos in bubbles from his persona home, using Prism for the initial launch.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/1339",
    "https://github.com/toolboxmd/chromeria/issues/1352",
    "https://github.com/toolboxmd/chromeria/issues/175",
    "https://github.com/toolboxmd/chromeria/issues/898",
    "https://github.com/toolboxmd/chromeria/issues/902",
    "https://github.com/toolboxmd/chromeria/issues/911",
    "https://github.com/toolboxmd/chromeria/issues/1259",
    "https://github.com/toolboxmd/chromeria/issues/1397",
    "https://github.com/toolboxmd/chromeria/issues/1421",
    "https://github.com/toolboxmd/chromeria/issues/1415"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/fork/v2...feat/175-promachos-v2"],
  "newFiles": [
    "apps/mobile/modules/t3-native-controls/android/src/main/res/drawable/t3_promachos.xml",
    "apps/mobile/src/features/layout/workspace/workspace-launch.test.ts",
    "apps/mobile/src/features/layout/workspace/workspace-launch.ts",
    "apps/mobile/src/features/home/thread-swipe-actions.logic.test.ts",
    "apps/mobile/src/features/home/thread-swipe-actions.logic.ts",
    "apps/mobile/src/features/home/thread-swipe-actions.test.tsx",
    "apps/mobile/src/features/promachos/*",
    "apps/server/src/promachos/PromachosClientCommands.test.ts",
    "apps/server/src/promachos/PromachosClientCommands.ts",
    "apps/server/src/promachos/conversationPreview.test.ts",
    "apps/server/src/promachos/conversationPreview.ts",
    "apps/server/src/promachos/noReplyVoice.test.ts",
    "apps/server/src/promachos/OutboundMailFiles.ts",
    "apps/server/src/promachos/OutboundMessages.ts",
    "apps/server/src/promachos/InboundMessages.ts",
    "apps/server/src/promachos/InboundMessages.test.ts",
    "packages/contracts/src/outboundMessage.ts",
    "packages/contracts/src/inboundMessage.ts",
    "evals/mcp-tool-use/cases/outbound-message.ndjson",
    "evals/mcp-tool-use/cases/inbound-message.ndjson",
    "apps/web/src/components/chat/MailCardParts.tsx",
    "apps/web/src/components/chat/InboundMessageCard.tsx",
    "apps/web/src/components/chat/OutboundMessageCard.tsx",
    "apps/web/src/components/chat/outboundMessageRpc.ts",
    "apps/web/src/components/files/PdfFirstPage.tsx",
    "apps/mobile/src/features/mail/MailCardParts.tsx",
    "apps/mobile/src/features/mail/InboundMailCard.tsx",
    "apps/mobile/src/features/mail/OutboundMailCard.tsx",
    "apps/mobile/src/features/mail/useOutboundMail.ts",
    "apps/mobile/src/features/threads/useScrollViewInputFocus.ts",
    "apps/mobile-nitro/src/features/mail/OutboundMailCard.tsx",
    "apps/mobile-nitro/src/state/outboundMail.ts",
    "apps/server/src/promachos/PromachosHome.test.ts",
    "apps/server/src/promachos/PromachosHome.ts",
    "apps/server/src/promachos/promachosThread.ts",
    "apps/server/src/promachos/PromachosLaunch.ts",
    "apps/server/src/promachos/PromachosLaunch.tests.ts",
    "apps/server/src/promachos/PromachosRpc.ts",
    "apps/web/src/components/promachos/promachosModelPicker.browser.test.tsx",
    "apps/web/src/components/promachos/PromachosChat.browser.test.tsx",
    "apps/web/src/components/promachos/PromachosChat.tsx",
    "apps/web/src/components/promachos/PromachosChrome.tsx",
    "apps/web/src/components/promachos/PromachosDrafts.tsx",
    "apps/web/src/components/promachos/PromachosModeSwitch.tsx",
    "apps/web/src/components/promachos/PromachosNewHome.tsx",
    "apps/web/src/components/promachos/PromachosSearch.browser.test.tsx",
    "apps/web/src/components/promachos/promachosTimeline.css",
    "apps/web/src/components/promachos/PromachosSearch.tsx",
    "apps/web/src/components/promachos/PromachosSidebar.tsx",
    "apps/web/src/components/promachos/PromachosSwipeRow.browser.test.tsx",
    "apps/web/src/components/promachos/PromachosSwipeRow.tsx",
    "apps/web/src/components/promachos/promachosSwipeWheel.test.ts",
    "apps/web/src/components/promachos/promachosSwipeWheel.ts",
    "apps/web/src/components/promachos/promachosBubbles.test.ts",
    "apps/web/src/components/promachos/promachosBubbles.ts",
    "apps/web/src/components/promachos/promachosDraftPlacement.browser.test.tsx",
    "apps/web/src/components/promachos/promachosMode.ts",
    "apps/web/src/captainOffer.ts",
    "apps/web/src/captainOffer.test.ts",
    "apps/web/src/components/promachos/promachosTimeline.test.ts",
    "apps/web/src/components/promachos/promachosTimeline.ts",
    "apps/web/src/components/promachos/promachosViewSwitch.test.ts",
    "apps/web/src/components/promachos/promachosViewSwitch.ts",
    "apps/web/src/components/promachos/useCodeSidebarRoute.ts",
    "apps/web/src/components/settings/PromachosHomeSettings.tsx",
    "docs/user/promachos-mode.md",
    "packages/client-runtime/src/promachos/*",
    "packages/contracts/src/promachosHome.ts",
    "packages/shared/src/noReply.test.ts",
    "packages/shared/src/noReply.ts",
    "apps/server/src/persistence/forkNoReplyBackfill.test.ts",
    "apps/server/src/persistence/forkNoReplyBackfill.ts"
  ],
  "upstreamFiles": [
    "apps/web/src/components/sidebar/SidebarSearchResults.tsx",
    "apps/server/benchmarks/transferBudgetV2.integration.test.ts",
    "apps/server/replays/OpenCode.replay.test.ts",
    "apps/server/testkit/story/ProviderEvents.ts",
    "packages/client-runtime/src/work-log/threadFeed.ts",
    "patches/react-native-keyboard-controller@1.23.0.patch",
    "apps/mobile/src/components/ui/Button.android.tsx",
    "apps/mobile/src/features/home/thread-swipe-actions.tsx",
    "apps/mobile/src/features/threads/UsageLimitRecoveryCard.tsx",
    "apps/server/src/auth/RpcAuthorization.test.ts",
    "apps/web/src/components/AppSidebarLayout.tsx",
    "apps/web/src/components/sidebar/SidebarThreadHeader.tsx",
    "apps/web/src/homeDraft.ts",
    "apps/web/src/routes/_chat.index.tsx",
    "apps/web/src/components/chat/ChatComposer.tsx",
    "apps/web/src/components/chat/ComposerPrimaryActions.tsx",
    "apps/web/src/components/chat/ComposerFooterControls.tsx",
    "apps/web/src/session-logic.ts",
    "apps/web/src/components/chat/TimelineV2EventRow.tsx",
    "apps/web/src/components/chat/composerFocusRedirect.ts",
    "packages/client-runtime/src/operations/commands.test.ts",
    "packages/client-runtime/src/operations/commands.ts",
    "apps/web/src/components/chat/TimelineAssistantRows.tsx",
    "apps/web/src/components/chat/TimelineUserMessageRow.tsx",
    "apps/web/src/components/chat/TimelineWorkGroupRows.tsx",
    "apps/web/src/components/chat/useComposerSend.ts",
    "apps/web/src/index.css",
    "apps/web/src/markdown/wordsHast.ts",
    "apps/mobile/modules/t3-native-controls/android/src/main/java/expo/modules/t3nativecontrols/T3WorkspaceNavigationModule.kt",
    "apps/mobile/modules/t3-native-controls/ios/T3SidebarTabBarView.swift",
    "apps/mobile/src/features/agent-awareness/notificationNavigation.ts",
    "apps/mobile/src/features/layout/AdaptiveWorkspaceLayout.tsx",
    "apps/mobile/src/features/layout/workspace/AndroidWorkspaceSidebar.android.tsx",
    "apps/mobile/src/features/layout/workspace/AndroidWorkspaceTabsProvider.tsx",
    "apps/mobile/src/features/layout/workspace/WorkspaceNativeTabs.ios.tsx",
    "apps/mobile/src/features/layout/workspace/WorkspaceRootScreen.android.tsx",
    "apps/mobile/src/features/layout/workspace/WorkspaceRootScreen.tsx",
    "apps/mobile/src/features/layout/workspace/WorkspaceTabsContext.tsx",
    "apps/mobile/src/features/layout/workspace/WorkspaceToolbar.tsx",
    "apps/mobile/src/features/layout/workspace/navigation-tab-order.test.ts",
    "apps/mobile/src/features/layout/workspace/navigation-tab-order.ts",
    "apps/mobile/src/features/layout/workspace/navigation-tabs.ts",
    "apps/mobile/src/features/layout/workspace/workspace-selection-store.test.ts",
    "apps/mobile/src/features/layout/workspace/workspace-selection-store.ts",
    "apps/mobile/src/features/layout/workspace/workspace-tab-navigation.test.ts",
    "apps/mobile/src/features/layout/workspace/workspace-tab-navigation.ts",
    "apps/mobile/src/features/layout/workspace/workspace-tabs-state.test.ts",
    "apps/mobile/src/features/layout/workspace/workspace-tabs-state.ts",
    "apps/mobile/src/features/threads/new-task-flow-provider.test.tsx",
    "apps/mobile/src/lib/rootNavigation.ts",
    "apps/mobile/src/components/ui/AppBar.test.tsx",
    "apps/mobile/src/components/ui/AppBar.tsx",
    "apps/mobile/src/components/ui/AppBar.types.ts",
    "apps/mobile/src/features/threads/DraftThreadHeader.tsx",
    "apps/mobile/src/features/threads/ThreadComposer.tsx",
    "apps/mobile/src/features/threads/ThreadInlineFilePreview.tsx",
    "apps/mobile/src/features/threads/ThreadHeader.tsx",
    "apps/mobile/src/Stack.tsx",
    "apps/mobile/src/features/layout/workspace/useWorkspaceCompose.ts",
    "apps/mobile/src/features/settings/SettingsRouteScreen.tsx",
    "apps/mobile/src/components/ComposerToolbar.tsx",
    "apps/mobile/src/features/threads/PendingUserInputCard.tsx",
    "apps/mobile/generated-uniwind-default-theme-variables.json",
    "apps/mobile/generated-uniwind-themes.css",
    "apps/mobile/src/features/threads/thread-route-state.ts",
    "packages/shared/src/mobileTheme.ts",
    "apps/mobile/src/state/recover-failed-thread-draft.ts",
    "apps/mobile/src/lib/filePreview.test.ts",
    "apps/mobile/src/native/useEnrichedLinkVariants.ts",
    "apps/mobile/src/native/EnrichedMarkdownText.tsx",
    "apps/mobile/src/native/SelectableMarkdownText.types.ts",
    "apps/mobile/src/native/SelectableMarkdownText.tsx",
    "apps/mobile/src/lib/assistantCitationSelection.ts",
    "packages/client-runtime/src/threadMessageJump.ts",
    "apps/mobile/src/features/settings/components/settings-page-targets.ts",
    "apps/mobile/src/features/settings/settings-search.ts",
    "apps/mobile/src/state/threadOutboxDelivery.permissions.test.ts",
    "apps/mobile/src/features/threads/FeedbackRequestCard.tsx",
    "apps/mobile/src/features/threads/HandoffRequestCard.tsx",
    "apps/mobile/src/features/threads/HtmlRenderWebView.tsx",
    "apps/mobile/src/features/threads/LinkRequestCard.tsx",
    "apps/mobile/src/features/threads/ProposedPlanCard.tsx",
    "apps/mobile/src/features/threads/ThreadGuestShareBar.tsx",
    "apps/mobile/src/features/threads/thread-context-divider.tsx",
    "apps/mobile/src/features/threads/thread-handoff-row.tsx",
    "apps/mobile/src/features/threads/thread-workflow-opening.tsx",
    "apps/mobile/src/features/threads/work-log-layout.tsx",
    "apps/mobile/src/features/threads/ThreadWorkspaceSheet.tsx",
    "apps/mobile/src/features/threads/worktree-setup-card.tsx",
    "apps/mobile/src/native/voiceTranscription.android.ts",
    "apps/mobile/src/native/voiceTranscription.android.test.ts",
    "apps/mobile-nitro/src/features/thread/Timeline.tsx",
    "packages/shared/src/threadFindText.test.ts",
    "packages/shared/src/threadFindText.ts",
    "apps/server/src/orchestration-v2/captain.ts"
  ],
  "sharedFiles": [
    "apps/server/src/childThreads/childRequestContext.ts",
    "apps/server/src/orchestration-v2/EventSink.ts",
    "packages/client-runtime/src/userMessage.ts",
    "packages/client-runtime/src/userMessage.test.ts",
    "packages/contracts/src/composerContext.ts",
    "apps/server/src/childThreads/ForkCommitPlan.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/toolkits/attachment/handlers.ts",
    "apps/server/src/mcp/toolkits/attachment/tools.ts",
    "apps/server/src/mcp/toolkits/core.test.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/SteeringCompletion.integration.test.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "apps/server/src/persistence/Sqlite.ts",
    "apps/server/src/provider/agentContextBudget.json",
    "apps/server/src/relay/AgentAwarenessRelay.test.ts",
    "apps/server/src/serverRuntimeStartup.ts",
    "apps/server/src/assets/AttachmentStaging.ts",
    "apps/server/testkit/WsRpcTestLayers.ts",
    "apps/mobile/src/features/threads/ThreadFeed.tsx",
    "apps/mobile/src/features/threads/ThreadDetailScreen.tsx",
    "apps/mobile/src/state/use-thread-composer-state.ts",
    "packages/client-runtime/src/work-log/threadFeed.test.ts",
    "apps/mobile/src/features/threads/new-task-flow-provider.tsx",
    "apps/mobile/src/lib/projectThreadStartTurn.ts",
    "apps/mobile/src/persistence/mobile-preferences.ts",
    "apps/mobile/src/state/thread-outbox-model.ts",
    "apps/mobile/src/state/threadOutboxDelivery.ts",
    "packages/client-runtime/package.json",
    "apps/server/src/observability/RpcInstrumentation.ts",
    "docs/README.md",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/ws.ts",
    "apps/web/src/components/ChatView.tsx",
    "apps/web/src/components/chat/MessagesTimeline.tsx",
    "apps/web/src/components/sidebar/SidebarChrome.tsx",
    "packages/contracts/src/clientRpcPermissions.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/rpc.ts",
    "packages/contracts/src/settings.ts",
    "apps/server/src/serverSettings.test.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.test.ts",
    "apps/server/src/orchestration-v2/WireProjection.test.ts",
    "apps/web/src/components/settings/PromachosSettings.tsx",
    "apps/web/src/components/settings/settingsSearch.ts",
    "apps/web/src/components/settings/settingsSearchFork.test.ts",
    "packages/client-runtime/src/state/server.ts",
    "apps/mobile/src/features/threads/McpAppWebView.tsx",
    "apps/mobile/src/features/threads/SecretRequestCard.tsx"
  ],
  "keywords": [
    "Promachos",
    "promachos",
    "outbound_message",
    "OutboundMessage",
    "inbound_message",
    "InboundMessage",
    "t3_inbound_message",
    "PROMACHOS_BUBBLE_MARKDOWN",
    "prismRole",
    "latestVisibleMessage"
  ]
}
```

## scheduled-tasks

```json
{
  "id": "scheduled-tasks",
  "purpose": "Extend upstream's single scheduler with outcome checks that keep one thread working until a pinned check passes, a one-shot trigger, fixed_time time zones, extra times, month days and minute spreading with catch-up after downtime (stored weekly and monthly triggers migrate to fixed_time before recovery), Prism roles, shell command tasks with failure alerts, each task's kept runs with their threads' state on its row, the Spectrum report completion fence, and the Chromeria v1 task import. Upstream PR pingdotgg/t3code#35192 shares monthDays and its last-day rule but forbids any weekdays with it and clears omitted month days; absorbing it needs reconciliation and equivalence proof, and its ten-minute missed-run skip cannot replace the fork's catch-up. On web and desktop the list is its own page, opened from a sidebar icon; old Settings links redirect there.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/174",
    "https://github.com/toolboxmd/chromeria/issues/707",
    "https://github.com/toolboxmd/chromeria/issues/719",
    "https://github.com/toolboxmd/chromeria/issues/920",
    "https://github.com/toolboxmd/chromeria/issues/951",
    "https://github.com/toolboxmd/chromeria/issues/955",
    "https://github.com/toolboxmd/chromeria/issues/959",
    "https://github.com/toolboxmd/chromeria/issues/1439"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/fork/v2...feat/174-scheduled-tasks-v2"],
  "newFiles": [
    "packages/client-runtime/src/state/server.fork.test.ts",
    "apps/mobile/src/features/settings/ScheduledTaskRuns.tsx",
    "apps/mobile/src/features/settings/scheduledTaskDraftFork.test.ts",
    "apps/mobile/src/features/settings/scheduledTaskFork.tsx",
    "apps/server/src/persistence/forkScheduledTaskRunsSchema.ts",
    "apps/server/src/scheduledTaskChecks/DispatchPolicy.ts",
    "apps/server/src/scheduledTaskChecks/ScheduledTaskChecks.integration.test.ts",
    "apps/server/src/scheduledTaskChecks/ScheduledTaskChecks.ts",
    "apps/server/src/scheduledTaskChecks/commandRunner.test.ts",
    "apps/server/src/scheduledTaskChecks/commandRunner.ts",
    "apps/server/src/scheduledTaskChecks/engine.test.ts",
    "apps/server/src/scheduledTaskChecks/engine.ts",
    "apps/server/src/scheduledTaskChecks/fixedTimeMigration.test.ts",
    "apps/server/src/scheduledTaskChecks/fixedTimeMigration.ts",
    "apps/server/src/scheduledTaskChecks/handoff.integration.test.ts",
    "apps/server/src/scheduledTaskChecks/handoff.test.ts",
    "apps/server/src/scheduledTaskChecks/handoff.ts",
    "apps/server/src/scheduledTaskChecks/runPrompt.ts",
    "apps/server/src/scheduledTaskChecks/runs.test.ts",
    "apps/server/src/scheduledTaskChecks/runs.ts",
    "apps/server/src/scheduledTaskChecks/schedules.test.ts",
    "apps/server/src/scheduledTaskChecks/schedules.ts",
    "apps/server/src/scheduledTaskChecks/spectra.testkit.ts",
    "apps/server/src/scheduledTaskChecks/spentOnce.test.ts",
    "apps/server/src/scheduledTaskChecks/spentOnce.ts",
    "apps/server/src/scheduledTaskChecks/state.ts",
    "apps/server/src/scheduledTaskChecks/store.ts",
    "apps/web/src/components/ScheduledCommandNotifications.browser.test.tsx",
    "apps/web/src/components/ScheduledCommandNotifications.tsx",
    "apps/web/src/components/settings/ScheduledTaskRuns.tsx",
    "apps/web/src/components/settings/scheduledTaskFork.logic.test.ts",
    "apps/web/src/components/settings/scheduledTaskFork.logic.ts",
    "apps/web/src/components/settings/scheduledTaskFork.tsx",
    "apps/web/src/components/settings/scheduledTasksPage.ts",
    "apps/web/src/routes/_chat.scheduled-tasks.tsx",
    "evals/mcp-tool-use/cases/scheduled-checks.ndjson",
    "packages/client-runtime/src/scheduledTaskFork.test.ts",
    "packages/client-runtime/src/scheduledTaskFork.ts",
    "packages/contracts/src/scheduledTaskChecks.test.ts",
    "packages/contracts/src/scheduledTaskChecks.ts",
    "packages/contracts/src/scheduledTaskRuns.ts"
  ],
  "upstreamFiles": [
    "apps/mobile-nitro/src/features/settings/scheduledTaskForm.ts",
    "apps/mobile/src/features/settings/SettingsScheduledTasksRouteScreen.tsx",
    "apps/mobile/src/features/settings/SettingsScheduledTasksRouteScreen.test.tsx",
    "apps/mobile/src/features/settings/scheduledTaskDraft.test.ts",
    "apps/mobile/src/features/settings/scheduledTaskDraft.ts",
    "apps/server/src/scheduledTasks/Schedule.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.ts",
    "apps/web/src/components/ThreadNotificationCoordinator.badge.browser.test.ts",
    "apps/web/src/components/ThreadNotificationCoordinator.tsx",
    "apps/web/src/components/chat/ThreadAutomationsPanel.tsx",
    "apps/web/src/components/settings/EnvironmentRow.tsx",
    "apps/web/src/components/settings/ScheduledTasksSettings.browser.test.tsx",
    "apps/web/src/components/settings/ScheduledTasksSettings.tsx",
    "apps/web/src/components/settings/scheduledTasksSettings.logic.test.ts",
    "apps/web/src/components/settings/scheduledTasksSettings.logic.ts",
    "apps/web/src/components/settings/settingsScopeNavigation.test.ts",
    "apps/web/src/components/sidebar/mainAppLocation.ts",
    "apps/web/src/routes/_chat.settings.scheduled-tasks.tsx",
    "docs/user/project-settings.md",
    "packages/client-runtime/package.json",
    "packages/client-runtime/src/state/server.ts",
    "packages/client-runtime/src/state/environmentServers.ts",
    "packages/contracts/src/scheduledTask.ts",
    "packages/client-runtime/src/scheduledTaskDraftRebase.ts"
  ],
  "sharedFiles": [
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/server/src/persistence/Sqlite.ts",
    "apps/web/src/components/chat/QueuedRunsControl.tsx",
    "apps/web/src/components/chat/TimelineUserMessageRow.tsx",
    "apps/web/src/components/settings/settingsSearch.ts",
    "apps/web/src/components/sidebar/SidebarChrome.tsx",
    "apps/web/src/routeTree.gen.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestratorMcp.ts"
  ],
  "keywords": [
    "outcomeCheck",
    "checkCommand",
    "ScheduledTaskDispatchPolicy",
    "fork_scheduled_task_checks",
    "scheduler.state-set",
    "reportsFence",
    "monthDays"
  ]
}
```

## settings-mark

```json
{
  "id": "settings-mark",
  "purpose": "Mark settings that Chromeria adds so the user can tell them from upstream T3 settings.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/199",
    "https://github.com/toolboxmd/chromeria/issues/690"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/200",
    "https://github.com/toolboxmd/chromeria/pull/691"
  ],
  "newFiles": [
    "apps/web/src/components/ChromeriaFeatureMark.tsx",
    "apps/web/src/components/settings/ForkPageHeadings.browser.test.tsx",
    "apps/web/src/components/settings/ForkSearchResultMarks.browser.test.tsx",
    "apps/web/src/components/settings/settingsSearchFork.test.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": ["apps/web/src/components/settings/SettingsSidebarNav.tsx"],
  "keywords": ["ChromeriaFeatureMark", "Chromeria feature"]
}
```

## thread-parent-crumbs

```json
{
  "id": "thread-parent-crumbs",
  "purpose": "Show a child thread's parent and siblings in its header.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/201"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/202"],
  "newFiles": [
    "apps/web/src/components/chat/ThreadParentCrumbs.tsx",
    "apps/web/src/components/chat/threadParentCrumbs.logic.test.ts",
    "apps/web/src/components/chat/threadParentCrumbs.logic.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": ["apps/web/src/components/chat/ChatHeader.tsx"],
  "keywords": ["ThreadParentCrumbs", "parent breadcrumb", "sibling threads"]
}
```

## contextmd-serving

Chromeria agent sessions enable Claude's native request recording and default to
whole requests. Explicit environment values win: `CLAUDE_CODE_ELEGANT_MEADOW=0`
turns recording off, and `CLAUDE_CODE_TETHER_LIVE=1` enables Message Threads;
either leaves context receipt unproven. Request variants remain in Claude's local
transcript. Receipt evidence in the serving log contains identities, times,
sources and reasons.

```json
{
  "id": "contextmd-serving",
  "purpose": "Serve ContextMD's stored rules and Great Library pointer to agents in Chromeria threads through thin harness hooks and native session boundaries, with serving state, settlement and the serving log in the environment.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/217",
    "https://github.com/toolboxmd/chromeria/issues/245",
    "https://github.com/toolboxmd/chromeria/issues/268",
    "https://github.com/toolboxmd/chromeria/issues/311",
    "https://github.com/toolboxmd/chromeria/issues/1472",
    "https://github.com/toolboxmd/chromeria/issues/1474",
    "https://github.com/toolboxmd/chromeria/issues/1551",
    "https://github.com/toolboxmd/contextmd/issues/34",
    "https://github.com/toolboxmd/contextmd/issues/82"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/220",
    "https://github.com/toolboxmd/chromeria/pull/313",
    "https://github.com/toolboxmd/chromeria/pull/327",
    "https://github.com/toolboxmd/chromeria/compare/main...feat/1474-stage-a3-serving-obs"
  ],
  "newFiles": [
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.fork.test.ts",
    "apps/server/src/contextmd/ContextmdRoute.test.ts",
    "apps/server/src/contextmd/ContextmdRoute.ts",
    "apps/server/src/contextmd/ContextmdServing.ts",
    "apps/server/src/contextmd/ContextmdServing.test.ts",
    "apps/server/src/contextmd/DatabaseCompaction.ts",
    "apps/server/src/contextmd/Embedder.canaries.generated.ts",
    "apps/server/src/contextmd/Embedder.canaries.ts",
    "apps/server/src/contextmd/Embedder.test.ts",
    "apps/server/src/contextmd/Embedder.ts",
    "apps/server/src/contextmd/KnowledgeCard.test.ts",
    "apps/server/src/contextmd/KnowledgeCard.ts",
    "apps/server/src/contextmd/KnowledgeConfig.test.ts",
    "apps/server/src/contextmd/KnowledgeConfig.ts",
    "apps/server/src/contextmd/KnowledgeDatabase.ts",
    "apps/server/src/contextmd/KnowledgeIndex.test.ts",
    "apps/server/src/contextmd/KnowledgeIndex.ts",
    "apps/server/src/contextmd/KnowledgeQuery.test.ts",
    "apps/server/src/contextmd/KnowledgeQuery.ts",
    "apps/server/src/contextmd/KnowledgeQueryText.ts",
    "apps/server/src/contextmd/KnowledgeRanking.ts",
    "apps/server/src/contextmd/KnowledgeRecord.test.ts",
    "apps/server/src/contextmd/KnowledgeRecord.ts",
    "apps/server/src/contextmd/KnowledgeReplay.test.ts",
    "apps/server/src/contextmd/HookCapture.ts",
    "apps/server/src/contextmd/ObsSink.ts",
    "apps/server/src/contextmd/ObsSink.test.ts",
    "apps/server/src/contextmd/PackedCandidates.ts",
    "apps/server/src/contextmd/PackedCandidates.test.ts",
    "apps/server/src/contextmd/Policy.ts",
    "apps/server/src/contextmd/Policy.test.ts",
    "apps/server/src/contextmd/Stage1.ts",
    "apps/server/src/contextmd/Stage1.deck.test.ts",
    "apps/server/src/contextmd/Stage1.deck.ts",
    "apps/server/src/contextmd/Unicode.tables.ts",
    "apps/server/src/contextmd/Unicode.test.ts",
    "apps/server/src/contextmd/Unicode.ts",
    "apps/server/src/contextmd/Harnesses.ts",
    "apps/server/src/contextmd/Harnesses.test.ts",
    "apps/server/src/contextmd/Library.test.ts",
    "apps/server/src/contextmd/Matcher.ts",
    "apps/server/src/contextmd/Reads.ts",
    "apps/server/src/contextmd/Select.test.ts",
    "apps/server/src/contextmd/Select.ts",
    "apps/server/src/contextmd/Selection.ts",
    "apps/server/src/contextmd/ServingState.test.ts",
    "apps/server/src/contextmd/ServingState.ts",
    "apps/server/src/contextmd/Shown.test.ts",
    "apps/server/src/contextmd/Shown.ts",
    "apps/server/src/contextmd/Store.ts",
    "apps/server/src/contextmd/library-corpus.json",
    "apps/server/src/contextmd/GreatLibrary.test.ts",
    "apps/server/src/contextmd/great-library-path-corpus.json",
    "apps/server/src/contextmd/Cue.test.ts",
    "apps/server/src/contextmd/Cue.ts"
  ],
  "upstreamFiles": [
    "SECURITY.md",
    "docs/internals/04_environment-auth.md",
    "apps/server/src/orchestration-v2/Adapters/AntigravityAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.test.ts",
    "apps/server/src/orchestration-v2/CheckpointRestoreSafety.test.ts",
    "apps/server/src/orchestration-v2/CheckpointRollbackService.test.ts",
    "apps/server/src/orchestration-v2/CheckpointRollbackService.taskFolder.test.ts",
    "apps/server/src/orchestration-v2/CheckpointRollbackService.ts",
    "packages/provider-core/src/server/ProviderAdapter.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.test.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts",
    "apps/server/src/orchestration-v2/restartSteerPrompt.ts",
    "apps/server/src/provider/acp/AcpJsonRpcConnection.test.ts",
    "packages/provider-acp/src/server/AcpSessionRuntime.ts"
  ],
  "sharedFiles": [
    "apps/server/src/server.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "apps/server/src/orchestration-v2/Adapters/AcpAdapter.test.ts",
    "packages/provider-acp/src/server/adapter.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.test.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/server/testkit/ProviderReplayHarness.ts"
  ],
  "keywords": [
    "contextmd",
    "ContextMD",
    "/contextmd/v1",
    "contextmd.sqlite",
    "contextmd-hook",
    "great_library"
  ]
}
```

## single-run-status

```json
{
  "id": "single-run-status",
  "purpose": "Read only the current run for provider turn-start and finalization status guards, preserving recovery reads for inherited background work. Drop when upstream uses equivalent filtered status reads.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/426"],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/main...perf/426-single-run-status"],
  "newFiles": [],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/ProviderTurnStartService.bare.test.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.test.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts"
  ],
  "keywords": ["isCurrentAttemptInStatus", "shouldFinalizeRun", "runIds"]
}
```

## bounded-stored-event-replay

```json
{
  "id": "bounded-stored-event-replay",
  "purpose": "Replay stored orchestration events from an explicit cursor through the paged event-store read, so a missing cursor cannot decode the whole log.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/256"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/267"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/testkit/story/Runner.ts",
    "apps/server/src/relay/AgentAwarenessRelay.test.ts",
    "apps/server/replays/AcpRegistry.replay.test.ts",
    "apps/server/src/orchestration-v2/EventSink.test.ts"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/EventSink.ts",
    "apps/server/src/orchestration-v2/FoundationPersistence.fork.test.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "apps/server/testkit/OrchestratorScenario.ts"
  ],
  "keywords": ["afterSequence", "catchUp", "streamStoredEvents"]
}
```

## feature-map

```json
{
  "id": "feature-map",
  "purpose": "Draw a project's docs/map.md in a right-panel Map tab, each part coloured planned, working, broken or done from GitHub, with live base parts, scoped Chromeria marks, working-thread icons and a gaps list.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/235",
    "https://github.com/toolboxmd/chromeria/issues/374"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/247",
    "https://github.com/toolboxmd/chromeria/compare/feat/374-holistic-map...feat/374-holistic-map-live"
  ],
  "newFiles": [
    "apps/server/src/issues/featureMap.test.ts",
    "apps/server/src/issues/featureMap.ts",
    "apps/web/src/components/featureMap/FeatureMapPanel.tsx",
    "apps/web/src/components/featureMap/featureMap.logic.test.ts",
    "apps/web/src/components/featureMap/featureMap.logic.ts",
    "apps/web/src/components/featureMap/featureMap.mermaid.browser.test.tsx",
    "apps/web/src/state/featureMap.ts",
    "packages/contracts/src/featureMap.test.ts",
    "packages/contracts/src/featureMap.ts",
    "docs/map.md"
  ],
  "upstreamFiles": ["apps/web/src/components/chat/MermaidDiagram.tsx"],
  "sharedFiles": [
    "apps/server/src/auth/RpcAuthorization.ts",
    "apps/server/src/environment/ServerEnvironment.ts",
    "apps/server/src/issues/IssueService.test.ts",
    "apps/server/src/issues/IssueService.ts",
    "apps/server/src/issues/issueRpcHandlers.ts",
    "apps/web/src/components/ChatView.tsx",
    "apps/web/src/components/RightPanelTabs.tsx",
    "apps/web/src/components/issues/issueStatus.logic.ts",
    "apps/web/src/components/issues/useIssueRowThreads.ts",
    "apps/web/src/rightPanelStore.test.ts",
    "apps/web/src/rightPanelStore.ts",
    "docs/user/source-control.md",
    "packages/contracts/src/environment.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/issues.test.ts",
    "packages/contracts/src/rpc.ts"
  ],
  "keywords": ["featureMap", "feature map", "docs/map.md", "primary ref", "context part"]
}
```

## secret-store-atomic-create

```json
{
  "id": "secret-store-atomic-create",
  "purpose": "ServerSecretStore.create writes the complete secret to a temporary file and hard-links it into place, so a creator that loses the race never reads a half-written secret. Drop when upstream makes create atomic.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/249"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/261"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/src/auth/ServerSecretStore.test.ts",
    "apps/server/src/auth/ServerSecretStore.ts"
  ],
  "sharedFiles": [],
  "keywords": ["getOrCreateRandom", "fileSystem.link", "half-written secret"]
}
```

## peer-links

```json
{
  "id": "peer-links",
  "purpose": "Port upstream server peer links and record-first remote delegation until absorption replaces the port. Authorize linked requests once at ingress through the OAuth peer-link session, link-mode narrowing and upstream linkOrigin, then keep accepted threads, queued turns, schedules, Spectrum rounds and human replies as ordinary destination work. Route every MCP toolkit group across links with permanent pairing-code sessions, target Prism launch intent and recovery-aware waits. Replay delegated lifecycle results durably, deliver child notices over the reciprocal link, keep idempotent request receipts with truthful unknown outcomes, stage attachment bytes on the destination and request remote secrets. Surface descendant questions and approvals through hop-by-hop ancestry, open source-owned browser and device viewers through relays, and keep destination delegated children out of default navigation but in scoped search. Place agents' unnamed worktree delegations on the least loaded eligible linked machine under Auto balance and its weights, with host load read through t3_environment_read.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/1440",
    "https://github.com/toolboxmd/chromeria/issues/164",
    "https://github.com/toolboxmd/chromeria/issues/302",
    "https://github.com/toolboxmd/chromeria/issues/367",
    "https://github.com/toolboxmd/chromeria/issues/380",
    "https://github.com/toolboxmd/chromeria/issues/381",
    "https://github.com/toolboxmd/chromeria/issues/382",
    "https://github.com/toolboxmd/chromeria/issues/369",
    "https://github.com/toolboxmd/chromeria/issues/383",
    "https://github.com/toolboxmd/chromeria/issues/379",
    "https://github.com/toolboxmd/chromeria/issues/386",
    "https://github.com/toolboxmd/chromeria/issues/384",
    "https://github.com/toolboxmd/chromeria/issues/487",
    "https://github.com/toolboxmd/chromeria/issues/773",
    "https://github.com/toolboxmd/chromeria/issues/1068",
    "https://github.com/toolboxmd/chromeria/issues/1260"
  ],
  "prs": [
    "https://github.com/pingdotgg/t3code/pull/16653",
    "https://github.com/pingdotgg/t3code/pull/16654",
    "https://github.com/pingdotgg/t3code/pull/16655",
    "https://github.com/pingdotgg/t3code/pull/16684",
    "https://github.com/pingdotgg/t3code/pull/16695",
    "https://github.com/pingdotgg/t3code/pull/16719",
    "https://github.com/toolboxmd/chromeria/pull/304",
    "https://github.com/toolboxmd/chromeria/pull/368",
    "https://github.com/toolboxmd/chromeria/pull/391",
    "https://github.com/toolboxmd/chromeria/pull/410",
    "https://github.com/toolboxmd/chromeria/pull/416",
    "https://github.com/toolboxmd/chromeria/pull/420",
    "https://github.com/toolboxmd/chromeria/pull/421",
    "https://github.com/toolboxmd/chromeria/pull/539",
    "https://github.com/toolboxmd/chromeria/pull/546",
    "https://github.com/toolboxmd/chromeria/pull/534",
    "https://github.com/toolboxmd/chromeria/pull/555",
    "https://github.com/toolboxmd/chromeria/pull/632",
    "https://github.com/toolboxmd/chromeria/pull/777",
    "https://github.com/pingdotgg/t3code/pull/34293"
  ],
  "newFiles": [
    "apps/server/src/mcp/toolkits/environment/handlers.fork.test.ts",
    "apps/server/src/device/DeviceHubProxy.fork.test.ts",
    "apps/server/src/project/ManagedProjectFolders.fork.test.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.fork.test.ts",
    "apps/mobile/src/features/threads/ToolResourcesBar.tsx",
    "apps/mobile/src/features/threads/ToolResourcesBar.test.tsx",
    "apps/web/src/components/chat/ToolResourceLinks.tsx",
    "apps/web/src/components/chat/ToolResourceLinks.browser.test.tsx",
    "apps/server/src/testUtils/loopbackHttpServer.ts",
    "packages/contracts/src/peerTask.ts",
    "packages/client-runtime/src/state/remoteTasks.ts",
    "packages/client-runtime/src/state/remoteTasks.test.ts",
    "apps/web/src/state/remoteTasks.ts",
    "apps/web/src/components/chat/RemoteTaskViewer.tsx",
    "apps/web/src/components/chat/useSubagentOpen.tsx",
    "apps/mobile/src/state/remote-tasks.ts",
    "apps/mobile/src/features/threads/backgroundWorkTarget.ts",
    "apps/mobile/src/features/threads/backgroundWorkTarget.test.ts",
    "apps/mobile/src/features/threads/RemoteTaskViewer.tsx",
    "apps/server/src/peer/*",
    "apps/server/src/persistence/forkPeerLinksSchema.test.ts",
    "apps/server/src/persistence/forkPeerLinksSchema.ts",
    "packages/contracts/src/peerLink.ts",
    "apps/server/src/mcp/McpRouting.ts",
    "apps/server/src/persistence/forkScheduledTaskOriginsSchema.ts",
    "apps/server/src/persistence/forkScheduledTaskOriginsSchema.test.ts",
    "apps/web/src/components/chat/V2LifecycleRow.remote.browser.test.tsx",
    "apps/web/src/state/entities.remoteRelationships.test.ts",
    "apps/server/src/assets/LinkedResourceAccess.ts",
    "apps/server/src/assets/AttachmentStaging.test.ts",
    "apps/server/src/assets/AttachmentStaging.ts",
    "apps/server/src/mcp/McpRequestReceipts.test.ts",
    "apps/server/src/mcp/McpRequestReceipts.ts",
    "apps/server/src/mcp/McpRequestRuntime.ts",
    "apps/server/src/mcp/McpToolEffects.ts",
    "apps/server/src/mcp/requestIdentity.ts",
    "apps/server/src/scheduledTasks/mutationReceipts.ts",
    "packages/contracts/src/mcpRequest.ts",
    "packages/contracts/src/peerAttachmentReference.ts",
    "packages/contracts/src/peerAttachments.ts",
    "apps/mobile/src/features/threads/RemotePendingRequest.test.tsx",
    "apps/mobile/src/features/threads/RemotePendingRequest.tsx",
    "apps/web/src/components/chat/RemotePendingRequest.browser.test.tsx",
    "apps/web/src/components/chat/RemotePendingRequest.tsx",
    "apps/server/src/device/AgentDeviceCommand.ts",
    "apps/server/src/device/AgentDeviceCommand.test.ts",
    "apps/server/src/device/DeviceCommands.registered.test.ts",
    "apps/server/src/device/testing/LegacyDeviceTools.fixture.ts",
    "apps/server/src/device/testing/LegacyDeviceHandlers.fixture.ts",
    "apps/mobile/src/features/home/HomeRouteScreen.search.test.tsx",
    "apps/mobile/src/features/browser/preview-stream-document.test.ts",
    "apps/mobile/src/features/browser/BrowserPreviewRouteScreen.test.tsx",
    "apps/mobile/src/features/browser/PreviewStreamWebView.test.tsx",
    "apps/mobile/src/features/browser/preview-stream.browser.test.ts",
    "apps/server/src/assets/NativeBrowserDownload.test.ts",
    "apps/server/src/http/ResourceWebSocketServer.test.ts",
    "apps/server/src/http/ResourceWebSocketServer.ts",
    "apps/server/src/preview/testing/BrowserExternal.fixture.ts",
    "packages/client-runtime/src/state/deviceHubAccess.test.ts",
    "packages/client-runtime/src/device/screenshot.test.ts",
    "apps/web/src/components/chat/ThreadRelationshipsControl.agents.browser.test.tsx",
    "packages/contracts/src/assets.test.ts",
    "apps/mobile/src/features/threads/RequestActionButton.tsx",
    "packages/client-runtime/src/state/subagentIconDriver.test.ts",
    "apps/web/src/components/device/deviceStreamSession.browser.test.ts",
    "apps/web/src/state/previewStream.browser.test.tsx",
    "packages/shared/src/loadBalancing.ts",
    "apps/web/src/hooks/useAutoBalance.ts",
    "packages/shared/src/loadBalancing.test.ts",
    "apps/mobile/src/features/devices/threadDevicePreviews.test.ts",
    "packages/contracts/src/preview.test.ts",
    "apps/web/src/previewMiniPlayerStore.test.ts",
    "apps/server/src/relay/agentAwarenessMainOracle.59b2d2480e5.json",
    "apps/server/src/orchestration-v2/ProjectionStore.fork.test.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/milestones/MilestoneEvents.test.ts",
    "apps/mobile/src/features/keyboard/CommandPalette.tsx",
    "apps/web/src/components/CommandPaletteThreadItems.tsx",
    "apps/web/src/components/CommandPalette.logic.ts",
    "apps/web/src/components/CommandPalette.logic.test.ts",
    "apps/mobile/src/features/threads/useThreadListSearchMatches.ts",
    "apps/server/src/mcp/McpGateway.test.ts",
    "packages/client-runtime/src/state/threadSearch.test.ts",
    "packages/client-runtime/src/state/threadSubagents.ts",
    "apps/server/src/workflows/WorkflowAgentLinks.test.ts",
    "apps/web/src/components/device/deviceStreamSession.ts",
    "apps/server/src/peer/PeerLinkRequests.test.ts",
    "packages/contracts/src/rpc.test.ts",
    "apps/server/src/mcp/delegatedTaskModes.ts",
    "apps/server/src/mcp/linkOrigin.test.ts",
    "apps/server/src/mcp/linkOrigin.ts",
    "apps/server/src/orchestration-v2/RemoteDelegatedTask.test.ts",
    "apps/server/src/peer/PeerForwarding.test.ts",
    "apps/server/src/peer/PeerForwarding.ts",
    "apps/server/src/peer/PeerLinks.test.ts",
    "apps/server/src/peer/PeerLinks.testkit.ts",
    "apps/server/src/peer/PeerLinks.ts",
    "apps/server/src/peer/PeerMcpClient.ts",
    "apps/server/src/peer/PeerMcpClient.test.ts",
    "apps/server/src/peer/PeerThreadRelay.test.ts",
    "apps/server/src/peer/handoff/ThreadHandoff.test.ts",
    "apps/server/src/peer/RemoteDelegation.test.ts",
    "apps/server/src/peer/RemoteDelegation.ts",
    "apps/server/src/peer/remoteQuestion.ts",
    "packages/client-runtime/src/state/threadSearch.ts",
    "packages/client-runtime/src/device/screenshot.ts",
    "apps/web/src/state/entities.ts",
    "packages/client-runtime/src/state/subagentRuntime.ts",
    "apps/server/src/auth/McpOAuth.ts",
    "apps/server/src/mcp/McpHttpServer.test.ts",
    "apps/server/src/http.test.ts",
    "apps/server/src/device/DeviceHubProxy.stream.test.ts",
    "apps/server/src/observability/OtlpEndpointCheck.test.ts",
    "apps/server/src/mcp/LaunchNotices.ts",
    "apps/server/src/mcp/McpInvocationContext.ts",
    "apps/server/src/mcp/McpToolAccess.test.ts",
    "apps/server/src/mcp/McpToolAccess.ts",
    "apps/server/src/mcp/TaskCancelNativeSubagent.integration.test.ts",
    "apps/server/src/mcp/WorktreeMcpService.ts",
    "apps/server/src/mcp/toolkits/attachment/handlers.ts",
    "apps/server/src/mcp/toolkits/orchestrator/handlers.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapterSupport.ts",
    "apps/server/src/orchestration-v2/ProviderRuntimeRecoveryService.ts",
    "apps/server/src/orchestration-v2/ProviderTurnControlService.test.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.test.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.test.ts",
    "apps/server/src/project/ProjectService.ts",
    "apps/server/src/project/ProjectSetupScriptRunner.test.ts",
    "packages/client-runtime/src/t3ToolSummary.ts",
    "packages/shared/src/t3McpToolPresentation.ts",
    "apps/server/src/htmlRender/HtmlRender.ts",
    "packages/shared/src/t3McpToolPresentation.test.ts",
    "apps/server/src/htmlRender/HtmlRender.test.ts",
    "apps/server/src/mcp/toolkits/html/handlers.ts",
    "apps/server/src/mcp/McpSessionRegistry.test.ts",
    "apps/server/src/mcp/McpSessionRegistry.testkit.ts",
    "apps/server/src/mcp/McpSessionRegistry.ts",
    "apps/server/src/mcp/toolkits/device/tools.ts",
    "apps/server/src/mcp/toolkits/environment/tools.ts",
    "apps/server/src/mcp/toolkits/html/tools.ts",
    "apps/server/src/mcp/toolkits/preview/tools.ts",
    "apps/server/src/mcp/toolkits/previewControls/tools.ts",
    "apps/server/src/mcp/toolkits/pullRequests/tools.ts",
    "apps/server/src/mcp/toolkits/worktree/tools.ts",
    "packages/contracts/src/assets.ts",
    "apps/mobile/src/features/threads/SubagentRow.tsx",
    "apps/mobile/src/features/threads/ThreadWorkflowGroup.tsx",
    "apps/mobile/src/features/threads/ThreadAgentsSheet.tsx",
    "apps/mobile/src/state/linkedThread.ts",
    "apps/mobile/src/features/threads/thread-subagent-group.tsx",
    "apps/mobile/src/features/threads/threadAgentsPresentation.test.ts",
    "apps/mobile/src/features/threads/threadAgentsPresentation.ts",
    "apps/mobile/src/features/threads/useSubagentStop.ts",
    "apps/web/src/components/chat/ThreadRelationshipsControl.browser.test.tsx",
    "apps/web/src/components/chat/ThreadRelationshipsControl.tsx",
    "apps/web/src/components/chat/ThreadRelationshipIcon.tsx",
    "apps/web/src/components/chat/SubagentTooltipContent.tsx",
    "apps/web/src/components/chat/V2ItemInspector.tsx",
    "apps/web/src/components/chat/V2LifecycleRow.tsx",
    "apps/web/src/components/ThreadContextChip.tsx",
    "apps/web/src/components/chat/AssistantCitationChip.tsx",
    "packages/client-runtime/src/state/threadExecution.test.ts",
    "packages/client-runtime/src/state/threadExecution.ts",
    "packages/client-runtime/src/state/threadRelationships.test.ts",
    "packages/client-runtime/src/state/presentation.test.ts",
    "packages/client-runtime/src/state/threadRelationships.ts",
    "apps/mobile/src/features/threads/thread-work-log.tsx",
    "apps/mobile/src/features/threads/ThreadBackgroundWorkSheet.tsx",
    "packages/client-runtime/src/work-log/itemDetail.test.ts",
    "packages/client-runtime/src/work-log/itemDetail.ts",
    "packages/shared/src/orchestrationV2PendingBackgroundWork.test.ts",
    "packages/shared/src/orchestrationV2PendingBackgroundWork.ts",
    "apps/server/src/assets/AttachmentUpload.ts",
    "apps/server/src/mcp/ThreadMetadataMcpService.ts",
    "apps/server/src/mcp/toolkits/attachment/input.ts",
    "apps/server/src/mcp/toolkits/device/handlers.ts",
    "apps/server/src/mcp/toolkits/environment/handlers.ts",
    "apps/server/src/mcp/toolkits/preview/handlers.test.ts",
    "apps/server/src/mcp/toolkits/previewControls/handlers.test.ts",
    "apps/server/src/mcp/toolkits/previewControls/handlers.ts",
    "apps/server/src/mcp/toolkits/pullRequests/handlers.test.ts",
    "apps/server/src/mcp/toolkits/pullRequests/handlers.ts",
    "apps/server/src/pullRequest/PullRequestWatchService.test.ts",
    "apps/server/src/pullRequest/PullRequestWatchService.ts",
    "apps/server/src/mcp/toolkits/worktree/handlers.ts",
    "apps/server/src/orchestration-v2/AttachmentClaims.ts",
    "apps/server/src/project/ManagedProjectFolders.test.ts",
    "apps/server/src/project/ManagedProjectFolders.ts",
    "apps/mobile/src/features/threads/ThreadDetailScreen.tsx",
    "packages/client-runtime/src/state/entities.test.ts",
    "packages/client-runtime/src/state/models.ts",
    "packages/client-runtime/src/state/threadShell.test.ts",
    "packages/client-runtime/src/state/threadShell.ts",
    "packages/shared/src/agentAwareness.test.ts",
    "packages/shared/src/agentAwareness.ts",
    "apps/server/src/orchestration-v2/WireProjection.test.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.test.ts",
    "packages/client-runtime/src/t3ToolSummary.test.ts",
    "apps/server/src/device/DeviceToolchain.ts",
    "apps/server/src/mcp/McpDeviceToolkit.test.ts",
    "apps/mobile/src/features/home/HomeRouteScreen.tsx",
    "apps/mobile/src/features/browser/BrowserPreviewRouteScreen.tsx",
    "apps/mobile/src/features/browser/PreviewStreamWebView.tsx",
    "apps/mobile/src/features/browser/preview-stream-document.ts",
    "apps/mobile/src/features/browser/preview-stream.browser.ts",
    "apps/mobile/src/features/devices/DevicePreviewRouteScreen.tsx",
    "apps/mobile/src/features/devices/threadDevicePreviews.ts",
    "apps/mobile/src/state/device.ts",
    "apps/mobile/src/state/preview.ts",
    "apps/mobile/src/state/preview.test.ts",
    "apps/web/src/previewStateStore.ts",
    "apps/server/src/assets/AssetAccess.ts",
    "apps/server/src/device/DeviceHubProxy.test.ts",
    "apps/server/src/device/DeviceHubProxy.ts",
    "apps/server/src/device/DeviceService.test.ts",
    "apps/server/src/http.ts",
    "apps/server/src/preview/Manager.ts",
    "apps/server/src/preview/ServerBrowserPage.test.ts",
    "apps/server/src/preview/ServerBrowserStream.ts",
    "apps/server/src/preview/SessionControl.test.ts",
    "apps/server/src/preview/SessionControl.ts",
    "apps/web/src/browser/ServerBrowserSurface.browser.test.tsx",
    "apps/web/src/browser/ServerBrowserSurface.tsx",
    "apps/web/src/browser/serverPictureInPicture.ts",
    "apps/web/src/components/device/DeviceStreamView.browser.test.tsx",
    "apps/web/src/components/device/DeviceStreamView.tsx",
    "apps/web/src/components/preview/PreviewPanel.tsx",
    "apps/web/src/components/preview/ThreadPreviewMiniPlayer.tsx",
    "apps/web/src/previewMiniPlayerStore.ts",
    "apps/web/src/state/device.ts",
    "apps/web/src/state/previewStream.ts",
    "packages/client-runtime/src/device/hubAccess.ts",
    "packages/client-runtime/src/device/stream.test.ts",
    "packages/client-runtime/src/device/stream.ts",
    "packages/client-runtime/src/preview/serverBrowserStream.test.ts",
    "packages/client-runtime/src/preview/serverBrowserStream.ts",
    "packages/client-runtime/src/state/assets.test.ts",
    "packages/client-runtime/src/state/assets.ts",
    "packages/client-runtime/src/state/device.ts",
    "packages/client-runtime/src/state/deviceHubAccess.ts",
    "packages/client-runtime/src/state/preview.ts",
    "packages/contracts/src/preview.ts",
    "packages/shared/src/toolOutput.test.ts",
    "packages/shared/src/toolOutput.ts",
    "apps/server/src/cli/thread.ts",
    "apps/web/src/components/chat/BackgroundWorkDetails.browser.test.tsx",
    "apps/web/src/components/chat/BackgroundWorkDetails.tsx",
    "apps/web/src/components/chat/ThreadSubagentsPanel.tsx",
    "apps/web/src/components/chat/ThreadActivityBanners.tsx",
    "apps/web/src/components/chat/TimelineWorkEntryRow.tsx",
    "apps/web/src/components/chat/timelineRowContext.ts",
    "apps/web/src/components/chat/useThreadLifecycle.tsx",
    "apps/mobile/vite.config.ts",
    "apps/web/src/components/chat/ThreadLineageWorkflowRow.tsx",
    "apps/web/src/components/chat/useThreadLifecycle.browser.test.tsx",
    "packages/client-runtime/src/load-balancing.ts",
    "apps/web/src/components/settings/LoadBalancingSettings.tsx",
    "apps/web/src/appInit.tsx",
    "docs/internals/05_remote.md",
    "apps/server/src/assets/AssetAccess.test.ts",
    "apps/server/src/relay/AgentAwarenessRelay.ts",
    "infra/relay/src/agentActivity/agentActivityPayloads.ts",
    "packages/client-runtime/src/state/threadDetail.test.ts",
    "apps/web/src/components/chat/CaptainThreadsPanel.tsx",
    "packages/client-runtime/src/state/captain.ts",
    "apps/server/src/peer/handoff/ThreadHandoff.ts"
  ],
  "sharedFiles": [
    "vite.config.ts",
    "apps/server/src/preview/ServerBrowserStream.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/forkWsRpc.ts",
    "apps/server/src/orchestration-v2/EventSink.ts",
    "apps/server/src/persistence/AuthSessions.ts",
    "apps/server/src/scheduledTaskChecks/store.ts",
    "apps/server/src/spectrum/LaunchService.ts",
    "apps/server/src/spectrum/RoundService.ts",
    "apps/server/src/spectrum/barrier.test.ts",
    "apps/server/src/spectrum/commandPlan.ts",
    "apps/server/src/spectrum/state.ts",
    "apps/server/src/spectrum/store.ts",
    "packages/client-runtime/src/state/threadDetail.ts",
    "packages/ssh/src/tunnel.test.ts",
    "apps/mobile/src/features/threads/ThreadDetailScreen.tsx",
    "packages/client-runtime/src/state/models.ts",
    "apps/server/src/orchestration-v2/EffectWorker.ts",
    "packages/client-runtime/package.json",
    "apps/server/src/childThreads/delegatedFollowups.ts",
    "apps/server/src/childThreads/delegatedFollowupQueries.ts",
    "apps/server/src/orchestration-v2/DelegatedTaskQuestions.ts",
    "packages/contracts/src/clientRpcPermissions.ts",
    "docs/user/remote-access.md",
    "apps/server/src/mcp/toolkits/orchestrator/tools.test.ts",
    "apps/server/src/auth/EnvironmentAuth.ts",
    "apps/server/src/auth/RpcAuthorization.ts",
    "apps/server/src/auth/SessionStore.ts",
    "apps/server/src/auth/SessionStore.test.ts",
    "apps/server/src/environment/ServerEnvironment.ts",
    "apps/server/src/mcp/McpHttpServer.ts",
    "apps/server/src/mcp/OrchestratorMcpService.activity.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/threadAccess.ts",
    "apps/server/src/mcp/toolkits/core.test.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/mcp/toolkits/project/handlers.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.ts",
    "apps/server/src/mcp/toolkits/project/tools.ts",
    "apps/server/src/observability/RpcInstrumentation.ts",
    "apps/server/src/orchestration-v2/DelegatedCompletionDelivery.test.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/server/src/prism/RecoveryCoordinator.ts",
    "apps/server/src/prism/RecoveryHistory.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts",
    "apps/server/src/relay/AgentAwarenessRelay.test.ts",
    "apps/server/src/server.ts",
    "apps/server/src/spectrum/mcpScopes.test.ts",
    "apps/server/src/spectrum/mcpToolkit.ts",
    "apps/server/src/ws.ts",
    "packages/contracts/src/auth.ts",
    "packages/contracts/src/environment.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/contracts/src/rpc.ts",
    "scripts/fork-features.mjs",
    "apps/server/src/persistence/Sqlite.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.ts",
    "packages/contracts/src/scheduledTask.ts",
    "apps/server/src/scheduledTaskChecks/state.ts",
    "apps/server/src/scheduledTaskChecks/engine.ts",
    "apps/server/src/scheduledTaskChecks/engine.test.ts",
    "apps/server/src/scheduledTaskChecks/ScheduledTaskChecks.ts",
    "apps/server/src/issueLinks/IssueLinks.ts",
    "apps/server/src/mcp/toolkits/attachment/tools.ts",
    "apps/server/src/mcp/toolkits/thread/handlers.ts",
    "apps/server/src/mcp/toolkits/thread/tools.ts",
    "apps/server/src/orchestration-v2/ThreadMessageIntake.ts",
    "apps/server/src/scheduledTaskChecks/DispatchPolicy.ts",
    "apps/server/src/orchestration-v2/DelegatedTaskQuestionReactor.ts",
    "apps/web/src/components/ChatView.tsx",
    "docs/user/thread-sidebar.md",
    "apps/mobile/src/features/threads/ThreadNavigationSidebar.tsx",
    "apps/mobile/src/features/threads/threadList.test.ts",
    "apps/web/src/components/Sidebar.logic.ts",
    "apps/web/src/components/Sidebar.logic.test.ts",
    "apps/web/src/components/Sidebar.tsx",
    "apps/mobile/src/features/home/HomeScreen.tsx",
    "apps/server/src/auth/RpcAuthorization.test.ts",
    "apps/web/src/components/chat/MessagesTimeline.tsx",
    "apps/web/src/rightPanelStore.test.ts",
    "apps/web/src/rightPanelStore.ts",
    "packages/contracts/src/environmentHttp.ts",
    "apps/server/src/mcp/PreviewAutomationBroker.ts",
    "apps/server/src/mcp/toolkits/preview/handlers.ts",
    "apps/server/src/preview/ServerBrowserPage.ts",
    "packages/contracts/src/previewAutomation.ts",
    "apps/server/src/device/DeviceService.ts",
    "apps/web/src/components/device/DevicePanel.tsx",
    "packages/contracts/src/device.ts"
  ],
  "keywords": [
    "peer_environment_links",
    "t3code-peer-link",
    "remoteChild",
    "RemoteDelegation",
    "RecoveryWait",
    "T3-Mode-Limit",
    "delegatedFrom"
  ]
}
```

## paired-session-renewal

```json
{
  "id": "paired-session-renewal",
  "purpose": "Keep paired desktop, web and mobile sessions active through rotating device-held renewal authority, with headless approval for existing devices.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/323",
    "https://github.com/toolboxmd/chromeria/issues/330",
    "https://github.com/toolboxmd/chromeria/issues/325"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/334",
    "https://github.com/toolboxmd/chromeria/pull/504",
    "https://github.com/toolboxmd/chromeria/pull/490"
  ],
  "newFiles": [
    "packages/client-runtime/testkit/SessionRenewal.ts",
    "packages/client-runtime/stories/SessionRenewalPairing.story.ts",
    "packages/client-runtime/src/connection/supervisor.fork.test.ts",
    "apps/desktop/src/app/DesktopRenewalStore.test.ts",
    "apps/desktop/src/app/DesktopRenewalStore.ts",
    "apps/mobile/src/connection/renewalStorage.ts",
    "apps/server/src/auth/BrowserRenewalCommitments.test.ts",
    "apps/server/src/auth/BrowserRenewalCommitments.ts",
    "apps/server/src/auth/forkCrossProcessRevocation.test.ts",
    "apps/server/src/auth/forkCrossProcessRevocation.ts",
    "apps/server/src/auth/SessionRenewal.test.ts",
    "apps/server/src/auth/SessionRenewal.ts",
    "apps/web/src/connection/renewalStorage.ts",
    "packages/client-runtime/src/authorization/renewal.test.ts",
    "packages/client-runtime/src/authorization/renewal.ts",
    "packages/client-runtime/src/connection/renewalRecordStore.ts",
    "packages/shared/src/sessionRenewal.ts"
  ],
  "upstreamFiles": [
    "apps/mobile/src/lib/protectedData.test.ts",
    "apps/desktop/src/ipc/DesktopIpcHandlers.ts",
    "apps/desktop/src/ipc/channels.ts",
    "apps/desktop/src/ipc/methods/connectionCatalog.ts",
    "apps/desktop/src/main.ts",
    "apps/desktop/src/preload.ts",
    "apps/mobile/src/lib/runtime.ts",
    "apps/server/src/auth/http.test.ts",
    "apps/server/src/cli/auth.ts",
    "apps/server/src/cli/browser.test.ts",
    "apps/server/src/cli/browser.ts",
    "apps/web/src/authBootstrap.test.ts",
    "apps/web/src/lib/runtime.test.ts",
    "apps/web/src/lib/runtime.ts",
    "apps/web/src/routes/__root.tsx",
    "apps/web/src/routes/_chat.tsx",
    "apps/web/src/routes/pair.tsx",
    "docs/user/remote-access.md",
    "packages/client-runtime/src/authorization/index.ts",
    "packages/client-runtime/src/authorization/remote.ts",
    "packages/client-runtime/src/connection/index.ts",
    "packages/client-runtime/src/connection/onboarding.ts",
    "packages/client-runtime/src/connection/resolver.ts",
    "packages/client-runtime/src/connection/supervisor.ts",
    "packages/contracts/src/ipc.ts",
    "apps/server/src/feedback/FeedbackReport.ts"
  ],
  "sharedFiles": [
    "apps/server/src/auth/EnvironmentAuth.ts",
    "apps/server/src/auth/SessionStore.test.ts",
    "apps/server/src/auth/SessionStore.ts",
    "apps/server/src/auth/http.ts",
    "apps/web/src/environments/primary/auth.ts",
    "apps/web/test/environmentHttpTest.ts",
    "packages/contracts/src/auth.ts",
    "packages/contracts/src/environmentHttp.ts",
    "packages/shared/package.json"
  ],
  "keywords": [
    "SessionRenewal",
    "renewal_commitment",
    "renewal-commitments",
    "awaitInvalidation",
    "data_version"
  ]
}
```

## thread-tool-policy

```json
{
  "id": "thread-tool-policy",
  "purpose": "Enforce opt-in exact tool allowlists and private per-thread HTTP MCP attachments independently of bare launch, rejecting harnesses and modes without native enforcement. Drop when upstream provides equivalent restrictions and durable private attachment configuration.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/552"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/559"],
  "newFiles": [
    "apps/server/src/mcp/toolkits/threadMcp/handlers.ts",
    "apps/server/src/mcp/toolkits/threadMcp/tools.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeToolAllowlist.test.ts",
    "apps/server/src/orchestration-v2/ThreadMcpConfig.test.ts",
    "apps/server/src/orchestration-v2/ThreadMcpConfig.ts",
    "packages/contracts/src/threadTools.test.ts",
    "packages/contracts/src/threadTools.ts",
    "packages/provider-core/src/server/toolPolicy.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/mcp/McpHttpServer.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/linkOrigin.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.ts",
    "apps/server/src/mcp/toolkits/project/tools.ts",
    "apps/server/src/mcp/toolkits/thread/handlers.ts",
    "apps/server/src/mcp/toolkits/thread/tools.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.ts",
    "apps/server/src/orchestration-v2/RuntimePolicy.test.ts",
    "apps/server/src/orchestration-v2/RuntimePolicy.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.ts",
    "apps/server/src/orchestration-v2/ThreadMessageIntake.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/server/src/peer/PeerForwarding.bare.test.ts",
    "apps/server/src/peer/PeerForwarding.ts",
    "apps/server/src/peer/RemoteDelegation.ts",
    "apps/server/src/server.ts",
    "apps/server/src/ws.ts",
    "docs/map.md",
    "docs/user/outside-agents.md",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/provider-core/package.json",
    "packages/provider-core/src/server/ProviderAdapter.ts"
  ],
  "keywords": ["ThreadMcpConfig", "ThreadTools", "t3_thread_mcp_configure", "tool allowlist"]
}
```

## bare-launch

```json
{
  "id": "bare-launch",
  "purpose": "Strip removable harness context, admit only named additions within caller permissions, and retain durable intent and honest native receipts across launch and recovery paths.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/289",
    "https://github.com/toolboxmd/chromeria/issues/320",
    "https://github.com/toolboxmd/chromeria/issues/319",
    "https://github.com/toolboxmd/chromeria/issues/1465"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/compare/main...feat/289-bare-launch",
    "https://github.com/toolboxmd/chromeria/pull/632",
    "https://github.com/toolboxmd/chromeria/pull/814"
  ],
  "newFiles": [
    "apps/server/testkit/DelegateLaunchesFixtures.ts",
    "apps/server/src/orchestration-v2/BareLaunch.testkit.ts",
    "packages/provider-opencode/src/server/adapter.fork.test.ts",
    "apps/server/src/orchestration-v2/Adapters/CodexAdapterV2.fork.test.ts",
    "apps/server/src/mcp/t3ToolNames.ts",
    "apps/server/src/orchestration-v2/BareLaunch.recovery.integration.test.ts",
    "apps/server/src/orchestration-v2/Adapters/BareAdapters.test.ts",
    "apps/server/src/orchestration-v2/BareLaunch.test.ts",
    "apps/server/src/orchestration-v2/BareLaunch.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.bare.test.ts",
    "apps/server/src/orchestration-v2/bareReadGrant.ts",
    "apps/server/src/persistence/forkScheduledTaskBareSchema.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.bare.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.fork.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.interval.fork.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.schedule.fork.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.webhook.fork.test.ts",
    "apps/server/src/scheduledTasks/bareState.ts",
    "packages/contracts/src/bareLaunch.test.ts",
    "packages/contracts/src/bareLaunch.ts",
    "packages/provider-core/src/server/BareProviderRuntime.ts",
    "packages/provider-core/src/server/bareLaunch.ts",
    "packages/provider-opencode/src/server/v2/bare.test.ts",
    "packages/provider-opencode/src/server/v2/bare.ts",
    "packages/provider-grok/src/server/GrokBareRuntime.test.ts",
    "packages/provider-grok/src/server/GrokBareRuntime.ts",
    "apps/mobile/src/features/threads/NewTaskBareRow.tsx",
    "apps/server/src/provider/providerBareSupport.test.ts",
    "apps/server/src/provider/providerBareSupport.ts",
    "apps/web/src/components/chat/ComposerBareControl.tsx",
    "apps/web/src/components/chat/ThreadBareBadge.tsx",
    "packages/client-runtime/src/bareLaunch.test.ts",
    "packages/client-runtime/src/bareLaunch.ts",
    "apps/server/src/orchestration-v2/Adapters/AntigravityBareAdapter.ts",
    "apps/server/src/orchestration-v2/Adapters/AntigravityBareAdapter.test.ts",
    "apps/server/src/provider/antigravityBareProfile.ts"
  ],
  "upstreamFiles": [
    "apps/server/benchmarks/WireTransferBenchmarkLayers.integration.ts",
    "apps/server/src/mcp/OrchestratorMcpService.schedules.test.ts",
    "apps/server/testkit/McpToolkitSupport.ts",
    "apps/server/testkit/ScheduledTaskHarness.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.test.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.ts",
    "apps/server/package.json",
    "apps/server/src/orchestration-v2/Adapters/CodexAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/CodexAdapter.ts",
    "apps/server/src/orchestration-v2/Adapters/CodexAdapterSupport.ts",
    "apps/server/src/orchestration-v2/ContextHandoffService.test.ts",
    "apps/server/src/orchestration-v2/ContextHandoffService.ts",
    "apps/server/src/orchestration-v2/ProviderSwitchService.ts",
    "apps/server/src/orchestration-v2/RuntimePolicy.test.ts",
    "apps/server/src/orchestration-v2/RuntimePolicy.ts",
    "apps/server/src/orchestration-v2/ThreadFork.execution.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.schedule.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.webhook.test.ts",
    "docs/user/outside-agents.md",
    "packages/provider-core/package.json",
    "packages/provider-core/src/server/failure.ts",
    "packages/provider-cursor/src/server/adapter.ts",
    "packages/provider-cursor/src/server/driver.ts",
    "packages/provider-core/src/server/lazyAdapter.ts",
    "packages/provider-core/src/server/lazyAdapter.test.ts",
    "packages/provider-cursor/src/server/capabilities.ts",
    "packages/provider-grok/package.json",
    "packages/provider-grok/src/server/acpSupport.ts",
    "packages/provider-opencode/src/server/OpenCodeRuntime.ts",
    "packages/provider-opencode/src/server/adapter.test.ts",
    "packages/provider-opencode/src/server/adapter.ts",
    "packages/provider-opencode/src/server/capabilities.ts",
    "packages/provider-opencode/src/server/driver.test.ts",
    "packages/provider-opencode/src/server/driver.ts",
    "apps/server/src/orchestration-v2/Adapters/OpenCode2Adapter.testkit.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.interval.test.ts",
    "apps/mobile/src/features/threads/ThreadSettingsSheet.tsx",
    "apps/mobile/src/features/threads/new-task-flow-provider.tsx",
    "apps/mobile/src/i18n/translations/de.json",
    "apps/mobile/src/i18n/translations/en.json",
    "apps/mobile/src/i18n/translations/es.json",
    "apps/mobile/src/i18n/translations/fr.json",
    "apps/mobile/src/i18n/translations/ja.json",
    "apps/mobile/src/i18n/translations/ko.json",
    "apps/mobile/src/i18n/translations/pl.json",
    "apps/mobile/src/i18n/translations/pt-BR.json",
    "apps/mobile/src/i18n/translations/ru.json",
    "apps/mobile/src/i18n/translations/sv.json",
    "apps/mobile/src/i18n/translations/zh.json",
    "apps/mobile/src/lib/projectThreadStartTurn.test.ts",
    "apps/mobile/src/lib/projectThreadStartTurn.ts",
    "apps/server/src/provider/ProviderRegistry.test.ts",
    "apps/server/src/provider/ProviderRegistry.ts",
    "apps/web/src/components/chat/ComposerControlsBar.tsx",
    "apps/web/src/components/chat/ComposerModelEffort.tsx",
    "packages/contracts/src/server.ts",
    "apps/mobile/src/state/threadOutboxDelivery.test.ts",
    "apps/mobile/src/state/use-composer-drafts.test.ts",
    "apps/mobile/src/state/use-composer-drafts.ts",
    "apps/server/src/orchestration-v2/Adapters/AntigravityAdapter.ts",
    "packages/provider-cursor/src/server/adapter.test.ts"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/ProviderTurnControlService.ts",
    "apps/server/src/orchestration-v2/Adapters/OpenCode2Adapter.test.ts",
    "packages/provider-opencode/src/server/v2/adapter.ts",
    "apps/server/src/peer/PeerForwarding.bare.test.ts",
    "GLOSSARY.md",
    "apps/server/src/mcp/OrchestratorMcpService.activity.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/TaskCancelNativeSubagent.integration.test.ts",
    "apps/server/src/mcp/delegatedTaskModes.ts",
    "apps/server/src/mcp/linkOrigin.test.ts",
    "apps/server/src/mcp/toolkits/core.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.ts",
    "apps/server/src/mcp/toolkits/project/tools.ts",
    "apps/server/src/mcp/toolkits/thread/handlers.ts",
    "apps/server/src/mcp/toolkits/thread/tools.ts",
    "apps/server/src/orchestration-v2/Adapters/AcpAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "apps/server/src/orchestration-v2/Adapters/GrokAdapterV2.test.ts",
    "apps/server/src/orchestration-v2/CheckpointRollbackService.test.ts",
    "apps/server/src/orchestration-v2/CheckpointRollbackService.ts",
    "apps/server/src/orchestration-v2/ClaudeAutomaticDelivery.integration.test.ts",
    "apps/server/src/orchestration-v2/DelegatedCompletionDelivery.test.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.test.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts",
    "apps/server/src/orchestration-v2/RestartContinuation.ts",
    "apps/server/src/orchestration-v2/RestartRecovery.integration.test.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.ts",
    "apps/server/src/orchestration-v2/ThreadMessageIntake.test.ts",
    "apps/server/src/orchestration-v2/ThreadMessageIntake.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.test.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/server/testkit/ProviderReplayHarness.ts",
    "apps/server/src/peer/PeerForwarding.test.ts",
    "apps/server/src/peer/PeerForwarding.ts",
    "apps/server/src/peer/RemoteDelegation.test.ts",
    "apps/server/src/peer/RemoteDelegation.ts",
    "apps/server/src/persistence/Sqlite.ts",
    "apps/server/src/prism/PrismService.test.ts",
    "apps/server/src/prism/PrismService.ts",
    "apps/server/src/promachos/PromachosLaunch.ts",
    "apps/server/src/provider/acp/AcpJsonRpcConnection.test.ts",
    "apps/server/src/scheduledTaskChecks/ScheduledTaskChecks.integration.test.ts",
    "apps/server/src/scheduledTaskChecks/ScheduledTaskChecks.ts",
    "apps/server/src/scheduledTaskChecks/engine.test.ts",
    "apps/server/src/scheduledTaskChecks/engine.ts",
    "apps/server/src/scheduledTaskChecks/state.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.ts",
    "apps/server/src/server.ts",
    "apps/server/src/spectrum/Controller.integration.test.ts",
    "apps/server/src/spectrum/Launch.integration.test.ts",
    "apps/server/src/spectrum/LaunchService.ts",
    "apps/server/src/spectrum/ReportService.integration.test.ts",
    "apps/server/src/spectrum/controllerTestkit.ts",
    "apps/server/src/spectrum/humanStopRpc.integration.test.ts",
    "apps/server/src/spectrum/mcpScopes.test.ts",
    "apps/server/src/spectrum/mcpSend.integration.test.ts",
    "apps/server/src/spectrum/mcpToolkit.ts",
    "apps/server/src/ws.ts",
    "docs/map.md",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/contracts/src/scheduledTask.ts",
    "packages/provider-acp/src/server/AcpSessionRuntime.ts",
    "packages/provider-acp/src/server/adapter.ts",
    "packages/provider-core/src/server/ProviderAdapter.ts",
    "packages/provider-grok/src/server/adapter.ts",
    "pnpm-lock.yaml",
    "apps/mobile/src/features/threads/ThreadRouteScreen.tsx",
    "apps/mobile/src/state/thread-outbox-model.ts",
    "apps/mobile/src/state/threadOutboxDelivery.ts",
    "apps/web/src/components/ChatView.tsx",
    "apps/web/src/components/chat/ChatHeader.tsx",
    "apps/web/src/components/chat/useComposerSend.ts",
    "packages/client-runtime/package.json",
    "packages/client-runtime/src/operations/commands.test.ts",
    "packages/client-runtime/src/operations/commands.ts",
    "apps/server/src/provider/AntigravityAuth.ts",
    "apps/server/src/provider/AntigravityAuth.test.ts",
    "apps/server/src/provider/Drivers/AntigravityDriver.ts",
    "apps/server/src/provider/Drivers/AntigravityDriver.test.ts",
    "apps/server/src/provider/antigravityAuthSupport.ts",
    "apps/server/src/provider/antigravityHelperProfile.ts"
  ],
  "keywords": [
    "BareLaunch",
    "bareReceipt",
    "bareReadGrant",
    "include_instructions",
    "systemPromptOverride"
  ]
}
```

## promachos-shelf

```json
{
  "id": "promachos-shelf",
  "purpose": "Keep Promachos home threads in a collapsed shelf of the main thread list across web, desktop and native mobile, and let Promachos mode settle and snooze conversations. Threads without a project stay in the normal sections.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/356",
    "https://github.com/toolboxmd/chromeria/issues/946"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/357",
    "https://github.com/toolboxmd/chromeria/pull/632"
  ],
  "newFiles": ["apps/mobile/src/state/promachos-home.ts"],
  "upstreamFiles": [
    "apps/mobile/src/features/home/HomeScreen.tsx",
    "apps/mobile/src/features/home/useThreadListActions.ts",
    "apps/mobile/src/features/home/useThreadListActions.test.ts",
    "apps/mobile/src/features/threads/ThreadArrangementSheet.tsx",
    "apps/mobile/src/features/threads/ThreadNavigationSidebar.tsx",
    "apps/mobile/src/features/threads/thread-list-items.tsx",
    "apps/mobile/src/features/threads/threadList.test.ts",
    "apps/mobile/src/features/threads/threadList.ts",
    "packages/client-runtime/src/state/threadOrder.ts",
    "apps/mobile/src/features/threads/threadOrderAvailability.test.ts",
    "apps/mobile/src/features/threads/use-thread-list-shelf-preferences.ts",
    "apps/mobile/src/lib/storage.test.ts",
    "apps/mobile/src/persistence/mobile-preferences.ts",
    "apps/mobile/src/state/thread-order.ts",
    "apps/mobile/src/state/thread-order.test.ts",
    "apps/web/src/components/Sidebar.drag.test.ts",
    "apps/web/src/components/Sidebar.drag.ts",
    "apps/web/src/components/Sidebar.logic.test.ts",
    "apps/web/src/components/Sidebar.logic.ts",
    "apps/mobile/src/features/threads/useThreadList.ts",
    "apps/web/src/components/sidebar/SidebarListMarkers.tsx",
    "apps/mobile/src/features/threads/useThreadList.test.tsx",
    "apps/web/src/hooks/useThreadActionMenu.ts",
    "packages/client-runtime/src/state/threadList.test.ts",
    "packages/client-runtime/src/state/threadList.ts",
    "packages/client-runtime/src/state/threadListLayout.ts",
    "packages/client-runtime/src/state/threadListLayout.test.ts",
    "packages/client-runtime/src/state/threadOrderHold.ts",
    "apps/web/src/hooks/useMoveToCaptain.ts",
    "apps/web/src/hooks/useThreadActionMenu.test.ts"
  ],
  "sharedFiles": [
    "apps/web/src/components/Sidebar.tsx",
    "apps/web/src/components/promachos/PromachosSidebar.tsx",
    "apps/mobile/src/features/promachos/*",
    "packages/client-runtime/src/promachos/*"
  ],
  "keywords": ["promachosShelfExpanded", "promachos-header", "promachosConversationGroups"]
}
```

## rejected-connect-link

```json
{
  "id": "rejected-connect-link",
  "purpose": "Preserve environment-credential tunnel recovery after service shutdown on top of native rejected-link state and explicit CLI relink.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/358",
    "https://github.com/toolboxmd/chromeria/issues/362"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/359"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/src/cloud/CloudLink.lifecycle.test.ts",
    "apps/server/src/cloud/CloudLink.ts",
    "docs/user/t3-connect-troubleshooting.md"
  ],
  "sharedFiles": ["packages/contracts/src/environmentHttp.ts"],
  "keywords": ["cloud-link-revoked", "dropRevokedCloudLink", "linkRevoked"]
}
```

## network-routes

```json
{
  "id": "network-routes",
  "purpose": "Learn usable T3 Connect fallback routes from the signed-in account while preserving direct routes and sign-out cleanup.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/292",
    "https://github.com/toolboxmd/chromeria/issues/363",
    "https://github.com/toolboxmd/chromeria/issues/361"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/364",
    "https://github.com/toolboxmd/chromeria/pull/498",
    "https://github.com/toolboxmd/chromeria/pull/497"
  ],
  "newFiles": [
    "packages/client-runtime/src/connection/registry.fork.test.ts",
    "packages/client-runtime/src/relay/eligibility.ts",
    "packages/client-runtime/src/relay/eligibility.test.ts",
    "apps/web/src/components/cloud/CloudEnvironmentConnectList.routes.browser.test.tsx"
  ],
  "upstreamFiles": [
    "apps/server/src/environment/DirectEndpoints.test.ts",
    "apps/mobile/src/features/cloud/managedRelayState.ts",
    "apps/mobile/src/features/connection/environmentSections.test.ts",
    "apps/mobile/src/features/connection/environmentSections.ts",
    "apps/mobile/src/features/connection/useConnectionController.ts",
    "apps/web/src/cloud/managedRelayState.ts",
    "apps/web/src/components/cloud/CloudEnvironmentConnectList.tsx",
    "packages/client-runtime/src/relay/index.ts",
    "packages/client-runtime/src/relay/managedRelayState.test.ts",
    "packages/client-runtime/src/relay/managedRelayState.ts",
    "packages/client-runtime/src/connection/layer.ts",
    "packages/client-runtime/stories/ConnectionLifecycle.story.ts",
    "packages/client-runtime/src/connection/registry.ts",
    "packages/client-runtime/src/relay/discovery.test.ts",
    "packages/client-runtime/src/relay/discovery.ts",
    "apps/web/src/components/settings/AddEnvironmentDialog.tsx",
    "apps/web/src/components/mcp/UseInAnotherAppDialog.tsx",
    "apps/web/src/components/settings/EnvironmentsMap.tsx"
  ],
  "sharedFiles": [
    "docs/user/remote-access.md",
    "apps/web/src/components/settings/ConnectionsSettings.tsx"
  ],
  "keywords": [
    "isAddableRelayEnvironment",
    "listedSession",
    "reconcileRelayRoutes",
    "watchAccountRelayRoutes"
  ]
}
```

## unchanged-turn-items

```json
{
  "id": "unchanged-turn-items",
  "purpose": "Ingest shared-session turn-item deliveries once across overlapping run observers, and skip unchanged snapshots at the event sink; carried upstream fix.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/425"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/433"],
  "newFiles": [
    "apps/server/replays/TurnItemRedelivery.replay.test.ts",
    "apps/server/src/orchestration-v2/SharedIngestions.test.ts",
    "apps/server/src/orchestration-v2/SharedIngestions.ts"
  ],
  "upstreamFiles": [
    "apps/server/stories/RunExecution.story.ts",
    "apps/server/testkit/story/Step.ts"
  ],
  "sharedFiles": [
    "apps/server/src/fork/commitSequence.ts",
    "apps/server/src/orchestration-v2/EventSink.ts",
    "apps/server/src/orchestration-v2/FoundationPersistence.fork.test.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.test.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.ts",
    "apps/server/testkit/story/Runner.ts"
  ],
  "keywords": ["pendingItems", "shareIngestion", "onProviderBatchRollback", "encodeTurnItemPayload"]
}
```

## parent-run-observers

```json
{
  "id": "parent-run-observers",
  "purpose": "Leave app-owned child event ingestion with its own run so later parent roots release their observers at terminal; preserve native background draining and durable parent wakes.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/456"],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/main...fix/456-parent-run-observers"],
  "newFiles": [],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/ProviderSessionManager.test.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.test.ts"
  ],
  "keywords": ["canRouteRelatedSubagent", "relatedThreadIds", "activeChildProviderTurns"]
}
```

## agent-web-research

```json
{
  "id": "agent-web-research",
  "purpose": "Read research pages through one caller-gated MCP service with full text, typed failures, isolated headless rendering for thin/consent pages, a shared page cache, an origin limiter and provenance; optionally share one linked environment's reader with caller limits and cache ownership preserved; use a pinned zero-charge TinyFish fallback with shared quotas and bounded, nonpersistent hosted continuation; fan out locale/site discovery through SearXNG and pinned TinyFish search with per-engine health, shared spacing and budgets, and no stored SERPs. Explicit default-off session reads reuse an existing profile tab on its owner, with caller/session-private continuation and no enforced pacing.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/423",
    "https://github.com/toolboxmd/chromeria/issues/440",
    "https://github.com/toolboxmd/chromeria/issues/442",
    "https://github.com/toolboxmd/chromeria/issues/443",
    "https://github.com/toolboxmd/chromeria/issues/444",
    "https://github.com/toolboxmd/chromeria/issues/445",
    "https://github.com/toolboxmd/chromeria/issues/446"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/449",
    "https://github.com/toolboxmd/chromeria/pull/453",
    "https://github.com/toolboxmd/chromeria/pull/455",
    "https://github.com/toolboxmd/chromeria/pull/502",
    "https://github.com/toolboxmd/chromeria/pull/505",
    "https://github.com/toolboxmd/chromeria/pull/513"
  ],
  "newFiles": [
    "apps/server/src/webResearch/Search.ts",
    "apps/server/src/webResearch/SessionRead.ts",
    "apps/server/src/mcp/WebResearchSession.integration.test.ts",
    "apps/server/src/webResearch/WebSearchHost.test.ts",
    "apps/server/src/mcp/WebSearch.integration.test.ts",
    "packages/contracts/src/webResearch.ts",
    "apps/server/src/mcp/WebResearch.integration.test.ts",
    "apps/server/src/mcp/WebResearchRender.integration.test.ts",
    "apps/server/src/mcp/toolkits/webResearch/handlers.test.ts",
    "apps/server/src/mcp/toolkits/webResearch/handlers.ts",
    "apps/server/src/mcp/toolkits/webResearch/tools.ts",
    "apps/server/src/webResearch/PageCache.ts",
    "apps/server/src/webResearch/PageCache.test.ts",
    "apps/server/src/webResearch/TinyFish.ts",
    "apps/server/src/webResearch/TinyFish.test.ts",
    "apps/server/src/mcp/WebResearchTinyFish.integration.test.ts",
    "apps/server/src/webResearch/PublicHttp.test.ts",
    "apps/server/src/webResearch/PublicHttp.ts",
    "apps/server/src/webResearch/PublicRender.test.ts",
    "apps/server/src/webResearch/PublicRender.ts",
    "apps/server/src/preview/browserLauncher.ts",
    "apps/server/src/webResearch/ResearchHost.test.ts",
    "apps/server/src/webResearch/ResearchHost.ts",
    "apps/server/src/webResearch/WebResearch.ts",
    "apps/server/src/webResearch/extract.ts",
    "apps/server/src/webResearch/schemas.ts",
    "packages/contracts/src/researchHost.test.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/htmlRender/publicProxy.ts",
    "apps/server/src/preview/ServerBrowserContexts.ts",
    "packages/contracts/src/previewAutomation.ts"
  ],
  "sharedFiles": [
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "GLOSSARY.md",
    "apps/server/package.json",
    "apps/server/src/mcp/McpHttpServer.ts",
    "apps/server/src/mcp/McpRouting.ts",
    "apps/server/src/mcp/McpToolAccess.ts",
    "apps/server/src/auth/RpcAuthorization.test.ts",
    "apps/server/src/serverSettings.test.ts",
    "docs/map.md",
    "docs/user/remote-access.md",
    "packages/contracts/src/settings.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts",
    "pnpm-lock.yaml"
  ],
  "keywords": [
    "web_read",
    "web_search",
    "WebResearch",
    "ResearchHost",
    "web-cache",
    "ChromeriaResearch"
  ]
}
```

## login-shell-capture

```json
{
  "id": "login-shell-capture",
  "purpose": "Keep installed harnesses available when the desktop login-shell capture is slow or fails, and let the server try again only when that capture did not return a PATH.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/458"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/459"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/desktop/src/shell/DesktopShellEnvironment.test.ts",
    "apps/desktop/src/shell/DesktopShellEnvironment.ts",
    "apps/server/src/os-jank.test.ts",
    "packages/shared/src/shell.ts",
    "packages/shared/src/shell.test.ts"
  ],
  "sharedFiles": [],
  "keywords": ["LOGIN_SHELL_CAPTURE_TIMEOUT_MS", "shellEnvironmentPrepared", "login-shell"]
}
```

## launcher-test-fixtures

```json
{
  "id": "launcher-test-fixtures",
  "purpose": "Stop launcher test fixtures on IPC owner loss and await captured child exits during teardown. Drop when upstream provides equivalent fixture lifetime handling and regression coverage.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/157"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/414"],
  "newFiles": [],
  "upstreamFiles": ["apps/server/src/serviceLauncher.test.ts"],
  "sharedFiles": [],
  "keywords": ["launcher fixture ownership", "spawnedChildren", "serviceLauncher.test.ts"]
}
```

## acp-mock-request-log

```json
{
  "id": "acp-mock-request-log",
  "purpose": "The ACP mock agent's request log writes only complete lines, so a message split across stdin reads no longer logs as two unparseable lines and flakes the tests that read it. Drop when upstream frames that log by line.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/886"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/887"],
  "newFiles": [
    "apps/server/scripts/acpMockRequestLog.test.ts",
    "apps/server/scripts/acpMockRequestLog.ts"
  ],
  "upstreamFiles": ["apps/server/scripts/acp-mock-agent.ts"],
  "sharedFiles": [],
  "keywords": ["makeAcpMockRequestLogAppender", "T3_ACP_REQUEST_LOG_PATH"]
}
```

## menu-escape-focus

```json
{
  "id": "menu-escape-focus",
  "purpose": "Preserve Escape focus return when the pointer rests over a closing menu. Base UI 1.9.0 hover-closes only hover-opened popups, which replaced the fork's 1.5.0 patch; keep the regression coverage and restore a patch if an upgrade fails it.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/576",
    "https://github.com/toolboxmd/chromeria/issues/1180"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/578",
    "https://github.com/toolboxmd/chromeria/pull/632"
  ],
  "newFiles": ["apps/web/src/components/ui/menu.focus.browser.test.tsx"],
  "upstreamFiles": [],
  "sharedFiles": [],
  "keywords": ["onFloatingMouseLeave", "@base-ui/react", "menu-escape-focus"]
}
```

## preview-chrome-identity

```json
{
  "id": "preview-chrome-identity",
  "purpose": "Apply a paired Chrome identity to listed preview main-frame navigations without holding their requests, reconcile aborts with the committed page and restore after debugger reattachment.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/460",
    "https://github.com/toolboxmd/chromeria/issues/524"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/470"],
  "newFiles": [
    "apps/desktop/src/preview/ChromeUserAgent.ts",
    "apps/desktop/src/preview/ChromeUserAgent.test.ts",
    "apps/desktop/src/preview/ChromeIdentitySession.ts",
    "apps/desktop/src/preview/ChromeIdentitySession.test.ts"
  ],
  "upstreamFiles": [
    "apps/desktop/src/preview/Manager.ts",
    "apps/desktop/src/preview/Manager.test.ts"
  ],
  "sharedFiles": [],
  "keywords": ["preview user agent", "ChromeUserAgent", "ChromeIdentitySession"]
}
```

## execution-purpose

```json
{
  "id": "execution-purpose",
  "purpose": "Pin typed Issue or PR purpose at run admission and retain supported native causal evidence without treating job binding as outcome ownership.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/377",
    "https://github.com/toolboxmd/chromeria/issues/909",
    "https://github.com/toolboxmd/chromeria/issues/982",
    "https://github.com/toolboxmd/chromeria/issues/983",
    "https://github.com/toolboxmd/chromeria/issues/1056",
    "https://github.com/toolboxmd/chromeria/issues/1200",
    "https://github.com/toolboxmd/chromeria/issues/1282"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/388",
    "https://github.com/toolboxmd/chromeria/pull/581",
    "https://github.com/toolboxmd/chromeria/pull/637",
    "https://github.com/toolboxmd/chromeria/pull/973"
  ],
  "newFiles": [
    "apps/server/src/mcp/toolkits/pullRequests/handlers.fork.test.ts",
    "apps/mobile/src/features/threads/ExecutionPurposePicker.tsx",
    "apps/server/src/mcp/agentLinkPurpose.ts",
    "apps/server/src/orchestration-v2/selectedPrRemoval.ts",
    "apps/server/src/orchestration-v2/ExecutionPurpose.test.ts",
    "apps/server/src/orchestration-v2/ExecutionPurpose.integration.test.ts",
    "apps/server/src/orchestration-v2/ExecutionPurpose.ts",
    "apps/server/src/persistence/forkExecutionPurposeSchema.ts",
    "apps/web/src/components/chat/ExecutionPurposeControl.tsx",
    "apps/web/src/components/chat/useStartTurnWithPurpose.ts",
    "apps/web/src/components/chat/useStartTurnWithPurpose.test.ts",
    "packages/contracts/src/executionPurpose.test.ts",
    "packages/contracts/src/executionPurpose.ts",
    "packages/contracts/src/nativeExecution.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/orchestration-v2/ThreadCommandExecutor.ts",
    "apps/mobile/src/features/threads/useStartSideChat.ts",
    "apps/server/src/provider/ClaudeTurnTokenUsage.ts",
    "apps/server/src/provider/CodexTurnTokenUsage.ts",
    "apps/server/src/provider/TurnTokenUsage.test.ts",
    "apps/server/testkit/fixtures/claude_idle_resume/output.ts",
    "packages/contracts/src/orchestrationV2.test.ts",
    "apps/web/src/components/chat/useMultipleModelSend.ts",
    "apps/web/src/components/chat/useSideChat.ts",
    "apps/mobile/src/state/threadOutboxDelivery.ts",
    "apps/mobile/src/features/threads/McpAppWebView.tsx",
    "apps/mobile/src/features/threads/NewTaskDraftScreen.tsx",
    "apps/mobile/src/state/pending-thread-creation.ts",
    "apps/mobile/src/state/thread-outbox-model.ts",
    "apps/mobile/src/state/thread-outbox.test.ts",
    "apps/mobile/src/state/use-thread-composer-state.ts",
    "apps/mobile/src/state/thread-task-permissions.test.ts",
    "packages/contracts/src/threadPullRequest.ts",
    "packages/provider-core/src/server/ProviderContinuationRequests.ts",
    "packages/provider-muse/src/server/capabilities.ts",
    "packages/provider-pi/src/server/capabilities.ts"
  ],
  "sharedFiles": [
    "apps/web/src/components/chat/useComposerSend.ts",
    "apps/web/src/components/chat/useThreadLifecycle.tsx",
    "apps/mobile/src/lib/projectThreadStartTurn.ts",
    "apps/mobile/src/state/threadOutboxDelivery.permissions.test.ts",
    "apps/server/src/mcp/toolkits/pullRequests/handlers.test.ts",
    "apps/server/src/mcp/toolkits/pullRequests/handlers.ts",
    "apps/server/src/pullRequest/PullRequestWatchService.test.ts",
    "apps/server/src/pullRequest/PullRequestWatchService.ts",
    "apps/mobile/src/features/threads/ThreadDetailScreen.tsx",
    "packages/client-runtime/src/state/models.ts",
    "GLOSSARY.md",
    "apps/mobile/src/features/settings/SettingsScheduledTasksRouteScreen.tsx",
    "apps/mobile/src/features/settings/scheduledTaskDraft.ts",
    "apps/mobile/src/features/threads/ThreadRouteScreen.tsx",
    "apps/mobile/src/state/use-thread-selection.ts",
    "apps/server/src/childThreads/requestWake.ts",
    "apps/server/src/environment/ServerEnvironment.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/RunGroups.integration.test.ts",
    "apps/server/src/mcp/toolkits/core.test.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/mcp/toolkits/project/handlers.ts",
    "apps/server/src/mcp/toolkits/project/tools.ts",
    "apps/server/src/mcp/toolkits/pullRequests/tools.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "apps/server/src/orchestration-v2/Adapters/CodexAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/CodexAdapter.ts",
    "apps/server/src/orchestration-v2/ClaudeAutomaticDelivery.integration.test.ts",
    "apps/server/src/orchestration-v2/CommandPolicy.ts",
    "apps/server/src/orchestration-v2/DelegatedCompletionDelivery.test.ts",
    "apps/server/src/orchestration-v2/DelegatedTaskQuestions.ts",
    "apps/server/src/orchestration-v2/EffectWorker.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/ProviderContinuationService.test.ts",
    "apps/server/src/orchestration-v2/ProviderContinuationService.ts",
    "apps/server/src/orchestration-v2/ProviderTurnControlService.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.ts",
    "apps/server/src/orchestration-v2/SteeringCompletion.integration.test.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "apps/server/src/orchestration-v2/ThreadStop.test.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.test.ts",
    "apps/server/src/peer/PeerForwarding.test.ts",
    "apps/server/src/peer/PeerForwarding.ts",
    "apps/server/src/peer/RemoteDelegation.test.ts",
    "apps/server/src/peer/RemoteDelegation.ts",
    "apps/server/src/persistence/Sqlite.ts",
    "apps/server/src/prism/staleTurnMonitor.ts",
    "apps/server/src/scheduledTaskChecks/ScheduledTaskChecks.integration.test.ts",
    "apps/server/src/scheduledTaskChecks/ScheduledTaskChecks.ts",
    "apps/server/src/scheduledTaskChecks/engine.test.ts",
    "apps/server/src/scheduledTaskChecks/engine.ts",
    "apps/server/src/scheduledTaskChecks/state.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.bare.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.schedule.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.webhook.test.ts",
    "apps/server/src/ws.ts",
    "apps/server/src/ws.fork.test.ts",
    "apps/web/src/components/ChatView.tsx",
    "apps/web/src/components/pullRequest/ThreadPullRequestsPanel.tsx",
    "apps/web/src/components/settings/ScheduledTasksSettings.tsx",
    "apps/web/src/components/settings/scheduledTasksSettings.logic.ts",
    "docs/map.md",
    "docs/user/thread-sidebar.md",
    "packages/client-runtime/src/operations/commands.test.ts",
    "packages/client-runtime/src/operations/commands.ts",
    "packages/contracts/src/environment.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/contracts/src/scheduledTask.ts",
    "packages/provider-acp/src/server/adapter.ts",
    "packages/provider-core/src/server/ProviderAdapter.ts",
    "packages/provider-cursor/src/server/adapter.ts",
    "packages/provider-opencode/src/server/adapter.test.ts",
    "packages/provider-opencode/src/server/adapter.ts",
    "packages/provider-opencode/src/server/v2/adapter.ts"
  ],
  "keywords": ["purposeIntent", "nativeSegments", "executionPurposeVersions", "usageClosure"]
}
```

## chrome-login-mirror

```json
{
  "id": "chrome-login-mirror",
  "purpose": "Continuously mirror macOS Chrome cookies into persistent desktop partitions and authenticated environment browser profiles, preserving source-only removals and complete partition keys, and let agents import one site's session from a linked environment that shares its logins.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/520",
    "https://github.com/toolboxmd/chromeria/issues/541",
    "https://github.com/toolboxmd/chromeria/issues/522"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/530",
    "https://github.com/toolboxmd/chromeria/pull/545",
    "https://github.com/toolboxmd/chromeria/pull/632"
  ],
  "newFiles": [
    "packages/client-runtime/src/rpc/session.fork.test.ts",
    "apps/server/src/preview/ServerBrowser.fork.test.ts",
    "apps/server/src/preview/ServerBrowserStream.fork.test.ts",
    "apps/server/src/mcp/toolkits/loginImport/handlers.ts",
    "apps/server/src/mcp/toolkits/loginImport/tools.ts",
    "apps/server/src/preview/BrowserLoginImport.integration.test.ts",
    "apps/server/src/preview/BrowserLoginImport.ts",
    "apps/server/src/preview/BrowserLoginImportService.ts",
    "apps/server/src/preview/LoginImportAudit.ts",
    "apps/server/src/preview/ServerLoginCookies.test.ts",
    "apps/server/src/preview/ServerLoginCookies.ts",
    "evals/mcp-tool-use/cases/login-import.ndjson",
    "packages/contracts/src/previewLoginImport.ts",
    "packages/shared/src/browserLoginImport.test.ts",
    "packages/shared/src/browserLoginImport.ts",
    "apps/desktop/src/preview/BrowserImport/ChromiumKeychainWorker.ts",
    "apps/desktop/src/preview/BrowserImport/ChromiumKeychainWorker.test.ts",
    "apps/desktop/src/preview/BrowserImport/ChromiumKeychain.test.ts",
    "apps/desktop/src/preview/DesktopCookieMirror.startup.test.ts",
    "apps/desktop/src/ipc/methods/cookieMirror.ts",
    "apps/desktop/src/preview/ChromeCookieKey.test.ts",
    "apps/desktop/src/preview/ChromeCookieKey.ts",
    "apps/desktop/src/preview/ChromeCookieSource.test.ts",
    "apps/desktop/src/preview/ChromeCookieSource.ts",
    "apps/desktop/src/preview/CookieMirror.test.ts",
    "apps/desktop/src/preview/CookieMirror.ts",
    "apps/desktop/src/preview/CookieMirrorDestination.test.ts",
    "apps/desktop/src/preview/CookieMirrorDestination.ts",
    "apps/desktop/src/preview/CookieMirrorDpop.test.ts",
    "apps/desktop/src/preview/CookieMirrorDpop.ts",
    "apps/desktop/src/preview/CookieMirrorGrant.test.ts",
    "apps/desktop/src/preview/CookieMirrorGrant.ts",
    "apps/desktop/src/preview/CookieMirrorMetadata.test.ts",
    "apps/desktop/src/preview/CookieMirrorMetadata.ts",
    "apps/desktop/src/preview/CookieMirrorSocket.test.ts",
    "apps/desktop/src/preview/CookieMirrorSocket.ts",
    "apps/desktop/src/preview/DesktopCookieMirror.test.ts",
    "apps/desktop/src/preview/DesktopCookieMirror.ts",
    "apps/desktop/src/preview/ElectronCookieMirror.integration.test.ts",
    "apps/desktop/src/preview/ElectronCookieMirror.ts",
    "apps/desktop/src/preview/PartitionScope.ts",
    "apps/server/src/preview/BrowserCookieMirror.test.ts",
    "apps/server/src/preview/BrowserCookieMirror.ts",
    "apps/server/src/preview/CookieMirrorRoute.test.ts",
    "apps/server/src/preview/CookieMirrorRoute.ts",
    "apps/server/src/preview/ServerCookieMirror.integration.test.ts",
    "apps/server/src/preview/ServerCookieMirror.ts",
    "apps/server/src/preview/ServerCookieMirrorProfiles.ts",
    "apps/server/src/preview/ServerCookieMirrorRemovals.ts",
    "apps/web/src/components/settings/ChromeCookieMirrorStatus.tsx",
    "apps/web/src/rpc/cookieMirrorConnection.test.ts",
    "apps/web/src/rpc/cookieMirrorConnection.ts",
    "apps/web/src/rpc/cookieMirrorStatus.ts",
    "packages/contracts/src/browserCookieMirror.test.ts",
    "packages/contracts/src/browserCookieMirror.ts",
    "packages/shared/src/browserCookieMirror.test.ts",
    "packages/shared/src/browserCookieMirror.ts",
    "apps/desktop/src/preview/BrowserImport/ChromiumKeys.module.test.ts",
    "apps/web/src/components/settings/IntegrationsSettings.mirror.browser.test.tsx",
    "packages/contracts/src/browserProfile.test.ts",
    "docs/user/browser-import.md"
  ],
  "upstreamFiles": [
    "apps/desktop/scripts/main-process-bundle.test.mjs",
    "apps/desktop/src/preview/BrowserImport/BrowserImport.test.ts",
    "apps/desktop/src/preview/BrowserImport/ChromiumKeys.test.ts",
    "apps/desktop/vite.config.ts",
    "apps/desktop/src/backend/DesktopLocalEnvironmentAuth.ts",
    "apps/desktop/src/ipc/methods/preview.test.ts",
    "apps/desktop/src/ipc/methods/preview.ts",
    "apps/desktop/src/preview/BrowserImport/BrowserImport.ts",
    "apps/desktop/src/preview/BrowserImport/ChromiumKeys.ts",
    "apps/desktop/src/settings/DesktopAppSettings.test.ts",
    "apps/desktop/src/settings/DesktopAppSettings.ts",
    "apps/server/src/auth/PairingGrantStore.ts",
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowserStream.test.ts",
    "apps/web/src/connection/runtime.ts",
    "apps/web/src/hooks/useSettings.test.ts",
    "apps/web/src/hooks/useSettings.ts",
    "apps/web/vite.config.ts",
    "packages/client-runtime/src/rpc/session.ts",
    "packages/contracts/src/browserProfile.ts",
    "packages/shared/src/authScopeOptions.ts",
    "packages/shared/src/desktopBootstrapToken.test.ts",
    "packages/shared/src/desktopBootstrapToken.ts",
    "apps/desktop/src/app/DesktopApp.test.ts"
  ],
  "sharedFiles": [
    "knip.jsonc",
    "apps/desktop/src/ipc/DesktopIpcHandlers.ts",
    "apps/desktop/src/ipc/channels.ts",
    "apps/desktop/src/main.ts",
    "apps/desktop/src/preload.ts",
    "apps/server/src/auth/EnvironmentAuth.test.ts",
    "apps/server/src/auth/EnvironmentAuth.ts",
    "apps/server/src/auth/PairingGrantStore.test.ts",
    "apps/server/src/observability/RpcInstrumentation.ts",
    "apps/server/src/server.ts",
    "apps/server/src/ws.ts",
    "apps/web/src/components/settings/IntegrationsSettings.tsx",
    "apps/web/src/components/featureMap/featureMap.mermaid.browser.test.tsx",
    "docs/fork.md",
    "docs/map.md",
    "packages/contracts/src/auth.ts",
    "packages/contracts/src/clientRpcPermissions.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/ipc.ts",
    "packages/contracts/src/rpc.ts",
    "packages/contracts/src/settings.ts",
    "packages/shared/package.json"
  ],
  "keywords": ["cookie mirror", "CookieMirror", "ChromeCookieSource", "preview:mirror-cookies"]
}
```

## usable-secret-requests

```json
{
  "id": "usable-secret-requests",
  "purpose": "request_secret asks for 1-5 named fields on one card and returns a private 0600 file per field under the environment's state directory, plus a one-use secretRef for one-field requests. Answers run one at a time, values are kept exactly as typed, and files expire through the existing secret sweep. Drop when upstream returns usable secret values to agents.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/550"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/551"],
  "newFiles": ["packages/contracts/src/orchestratorMcp.test.ts"],
  "upstreamFiles": [
    "apps/mobile-nitro/src/features/thread/AgentRequestCards.tsx",
    "apps/mobile/src/features/threads/SecretRequestCard.tsx",
    "apps/server/src/secrets/SecretRequests.test.ts",
    "apps/server/src/secrets/SecretRequests.ts",
    "apps/web/src/components/chat/SecretRequestCard.tsx",
    "packages/client-runtime/src/secretRequest.test.ts",
    "packages/client-runtime/src/secretRequest.ts",
    "packages/contracts/src/secretRequest.test.ts",
    "packages/contracts/src/secretRequest.ts"
  ],
  "sharedFiles": [
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts"
  ],
  "keywords": [
    "request_secret",
    "secretRequestFields",
    "SECRET_REQUEST_SINGLE_FIELD_NAME",
    "secret-requests"
  ]
}
```

## outside-agent-oauth-grants

```json
{
  "id": "outside-agent-oauth-grants",
  "purpose": "Approve renewable outside OAuth clients until revoked, with fixed project-id and operation limits. Drop when upstream supports durable scoped outside-agent grants.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/553"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/558"],
  "newFiles": ["apps/server/src/mcp/outsideGrant.ts", "apps/server/src/mcp/outsideGrant.test.ts"],
  "upstreamFiles": [
    "apps/server/src/auth/McpOAuth.test.ts",
    "apps/server/src/auth/mcpOAuthHttp.ts",
    "apps/web/src/components/auth/ConnectAgentSurface.tsx"
  ],
  "sharedFiles": [
    "apps/server/src/auth/EnvironmentAuth.ts",
    "apps/server/src/auth/McpOAuth.ts",
    "apps/server/src/auth/SessionStore.ts",
    "apps/server/src/auth/SessionStore.test.ts",
    "apps/server/src/mcp/McpInvocationContext.ts",
    "apps/server/src/mcp/McpToolAccess.ts",
    "packages/contracts/src/auth.ts",
    "docs/user/outside-agents.md"
  ],
  "keywords": ["until-revoked", "mcp-refresh", "AuthMcpGrantLimits"]
}
```

## preview-credential-fill

```json
{
  "id": "preview-credential-fill",
  "purpose": "preview_fill_credential fills a login input in a server browser tab from the environment's rbw vault (credentialVault server setting) after an https and item-origin check, and returns only the outcome; later browser results mask the filled password or code; the page stays readable while the agent signs in. Each attempt appends a value-free audit line. Drop when upstream fills credentials without exposing them to agents.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/557",
    "https://github.com/toolboxmd/chromeria/issues/692",
    "https://github.com/toolboxmd/chromeria/issues/772",
    "https://github.com/toolboxmd/chromeria/issues/1131"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/561"],
  "newFiles": [
    "apps/server/src/preview/CredentialAudit.ts",
    "apps/server/src/preview/CredentialFill.test.ts",
    "apps/server/src/preview/CredentialFill.ts",
    "apps/server/src/preview/CredentialLogin.integration.test.ts",
    "apps/server/src/preview/CredentialVault.test.ts",
    "apps/server/src/preview/CredentialVault.ts",
    "packages/contracts/src/previewCredential.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/mcp/PreviewAutomationBroker.test.ts",
    "apps/server/src/mcp/PreviewAutomationBroker.ts",
    "apps/server/src/mcp/toolkits/preview/handlers.ts",
    "apps/server/src/preview/maskedText.raw.js",
    "apps/server/src/preview/recordingEncoder.raw.js",
    "apps/server/src/preview/shrinkImage.raw.js",
    "apps/server/src/preview/ServerBrowserPage.ts"
  ],
  "sharedFiles": [
    "apps/server/package.json",
    "apps/server/src/mcp/toolkits/preview/tools.ts",
    "apps/server/src/mcp/toolkits/previewControls/handlers.ts",
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowserContexts.ts",
    "apps/server/src/server.ts",
    "docs/map.md",
    "docs/user/browser-import.md",
    "packages/contracts/package.json",
    "packages/contracts/src/previewAutomation.ts",
    "packages/contracts/src/settings.ts",
    "packages/shared/src/t3McpToolPresentation.ts",
    "pnpm-lock.yaml"
  ],
  "keywords": ["preview_fill_credential", "fillCredential", "credentialVault", "rbw"]
}
```

## preview-save-secret

```json
{
  "id": "preview-save-secret",
  "purpose": "preview_save_secret saves the value one element shows in a server browser tab to a new owner-only file through SecretRequests.saveCaptured, swept after 24 hours, and returns only the path and length. It refuses desktop-hosted tabs, frames that are not https, Playwright protocol logging and calls forwarded from a linked environment, each with a fixed message. Drop when upstream moves page values into agents' files without exposing them.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/799"],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/main...feat/preview-save-secret"],
  "newFiles": ["apps/server/src/preview/SecretCapture.ts"],
  "upstreamFiles": ["evals/mcp-tool-use/cases/secrets.ndjson"],
  "sharedFiles": [
    "apps/server/src/mcp/PreviewAutomationBroker.ts",
    "apps/server/src/mcp/toolkits/preview/handlers.ts",
    "apps/server/src/mcp/toolkits/preview/tools.ts",
    "apps/server/src/preview/CredentialLogin.integration.test.ts",
    "apps/server/src/preview/CredentialVault.ts",
    "apps/server/src/preview/PageSubscriptions.integration.test.ts",
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/provider/agentContextBudget.json",
    "apps/server/src/secrets/SecretRequests.test.ts",
    "apps/server/src/secrets/SecretRequests.ts",
    "docs/map.md",
    "docs/user/browser.md",
    "evals/mcp-tool-use/run.test.ts",
    "packages/contracts/src/previewAutomation.ts",
    "packages/contracts/src/previewCredential.ts",
    "packages/shared/src/t3McpToolPresentation.ts"
  ],
  "keywords": ["preview_save_secret", "saveSecret", "saveCaptured", "PreviewSaveSecretError"]
}
```

## remote-secret-requests

```json
{
  "id": "remote-secret-requests",
  "purpose": "Relay private source-client answers to a destination-owned one-use webhook request with durable retirement and receipt recovery.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/385"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/599"],
  "newFiles": [
    "apps/server/src/secrets/RemoteSecretRelay.ts",
    "apps/server/src/secrets/RemoteSecretRequests.ts",
    "apps/server/src/secrets/SecretRequestIngress.ts",
    "apps/server/src/secrets/remoteSecretPersistence.ts",
    "packages/contracts/src/remoteSecret.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/mobile/src/features/threads/SecretRequestCard.tsx",
    "apps/server/src/mcp/McpHttpServer.ts",
    "apps/server/src/mcp/McpRequestReceipts.ts",
    "apps/server/src/mcp/McpRouting.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/orchestration-v2/DelegatedTaskQuestionReactor.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/peer/PeerForwarding.ts",
    "apps/server/src/peer/PeerLinks.ts",
    "apps/server/src/peer/PeerMcpClient.ts",
    "apps/server/src/peer/PeerToolRouting.test.ts",
    "apps/server/src/scheduledTasks/ScheduledTaskService.ts",
    "apps/server/src/scheduledTasks/mutationReceipts.ts",
    "apps/server/src/secrets/SecretRequests.ts",
    "apps/server/src/server.ts",
    "apps/server/src/ws.ts",
    "apps/web/src/components/chat/SecretRequestCard.tsx",
    "packages/client-runtime/src/secretRequest.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/contracts/src/rpc.ts",
    "packages/contracts/src/scheduledTask.ts"
  ],
  "keywords": ["remote_secret", "RemoteSecret", "secret385"]
}
```

## preview-chrome-for-testing

```json
{
  "id": "preview-chrome-for-testing",
  "purpose": "Run preview, research and HTML render browsers on pinned full Chrome for Testing instead of chrome-headless-shell, unpacked with checked symlinks so the macOS bundle installs. Agent tabs launch with one reduced Chrome identity (launch flag plus matching client hints) checked against the pin, the GPU on, and a reserved keep-alive page per persistent profile that the cookie mirror borrows. The server browser gives agent tabs a monitor work area at default zoom and follows the host's day and night in System appearance. Agent tabs stream from the server browser; only a person's tab is hosted natively by the desktop. Server recordings fit within Full HD and pause paints on stalled output. Drop when upstream installs full Chrome for Testing safely with equivalent identity, keep-alive and recording bounds.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/572",
    "https://github.com/toolboxmd/chromeria/issues/943",
    "https://github.com/toolboxmd/chromeria/issues/1304",
    "https://github.com/toolboxmd/chromeria/issues/1613"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/585"],
  "newFiles": [
    "apps/server/src/preview/PreviewBrowser.fork.test.ts",
    "apps/server/src/preview/ServerBrowserContexts.fork.test.ts",
    "apps/server/src/preview/ChromeForTesting.testkit.ts",
    "apps/server/src/preview/ServerBrowserContexts.integration.test.ts",
    "apps/server/src/preview/ServerCookieMirror.test.ts",
    "apps/web/src/browser/previewRuntime.test.ts"
  ],
  "upstreamFiles": [
    "apps/desktop/src/preview/WebviewPreferences.test.ts",
    "apps/desktop/src/preview/WebviewPreferences.ts",
    "apps/desktop/src/window/DesktopWindow.test.ts",
    "apps/desktop/src/window/DesktopWindow.ts",
    "apps/server/src/htmlRender/headlessChrome.ts",
    "apps/server/src/preview/PreviewBrowser.test.ts",
    "apps/server/src/preview/PreviewBrowser.ts",
    "apps/server/src/preview/PreviewBrowserHost.ts",
    "apps/server/src/preview/ServerBrowserContexts.test.ts",
    "apps/web/src/browser/previewRuntime.ts",
    "docs/user/html-renders.md"
  ],
  "sharedFiles": [
    ".github/workflows/ci.yml",
    "apps/server/src/cli/browser.ts",
    "apps/server/src/mcp/WebResearchRender.integration.test.ts",
    "apps/server/src/preview/CredentialLogin.integration.test.ts",
    "apps/server/src/preview/Manager.ts",
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowserContexts.ts",
    "apps/server/src/preview/ServerBrowserPage.test.ts",
    "apps/server/src/preview/ServerBrowserPage.ts",
    "apps/server/src/preview/ServerCookieMirror.integration.test.ts",
    "apps/server/src/preview/ServerCookieMirror.ts",
    "apps/server/src/webResearch/PublicRender.test.ts",
    "apps/server/src/webResearch/ResearchHost.test.ts",
    "docs/map.md",
    "docs/user/browser.md",
    "docs/user/remote-access.md",
    "packages/contracts/src/preview.ts"
  ],
  "keywords": [
    "--user-agent",
    "PreviewBrowser",
    "automationOwner",
    "chrome-for-testing",
    "chrome-headless-shell",
    "presentAsChrome",
    "recordingEncoderScript",
    "rendersServerTabNatively",
    "reservedPage",
    "serverPage",
    "symlink"
  ]
}
```

## preview-tab-settlement

```json
{
  "id": "preview-tab-settlement",
  "purpose": "Close a settled thread's reclaimable agent tabs through the existing browser cleanup path, preserving human, watched, site-held, and active working tabs; keep resumable delegated child tabs alive across turn pauses until parent settlement, 30-minute idle, or 32-tab capacity eviction. Drop when upstream closes equivalent tabs on thread settlement while preserving resumable delegate retention.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/601",
    "https://github.com/toolboxmd/chromeria/issues/1506"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/main...agent/601-close-tabs-on-settle"],
  "newFiles": ["apps/server/src/preview/BrowserSettlement.testkit.ts"],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.fork.test.ts",
    "apps/server/src/preview/CredentialLogin.integration.test.ts",
    "docs/user/browser.md",
    "docs/map.md"
  ],
  "keywords": [
    "thread.settled",
    "thread.unsettled",
    "delegateSettledAt",
    "isReclaimableAgentTab",
    "preview-tab-settlement"
  ]
}
```

## page-subscriptions

```json
{
  "id": "page-subscriptions",
  "purpose": "Retain generic caller-authored page subscriptions after their creating turn, with exact-opening callback fences and a browser-free replay read for authorized named watches. Drop when upstream supports equivalent retained subscriptions.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/622"],
  "prs": [
    "https://github.com/toolboxmd/chromeria/compare/4943d14ba305c0471df3ceca50a883c32ea98170...feat/622-page-subscriptions"
  ],
  "newFiles": [
    "apps/server/src/mcp/PreviewWatchAccess.ts",
    "apps/server/src/mcp/toolkits/preview/watchHandlers.ts",
    "apps/server/src/preview/PageSubscriptions.integration.test.ts",
    "apps/server/src/preview/PageWatchStore.test.ts",
    "apps/server/src/preview/PageWatchStore.ts",
    "apps/server/src/preview/ServerBrowserWatch.test.ts",
    "apps/server/src/preview/ServerBrowserWatch.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": [
    "GLOSSARY.md",
    "apps/server/src/mcp/McpHttpServer.ts",
    "apps/server/src/mcp/PreviewAutomationBroker.ts",
    "apps/server/src/mcp/outsideGrant.ts",
    "apps/server/src/mcp/t3ToolNames.ts",
    "apps/server/src/mcp/toolkits/core.test.ts",
    "apps/server/src/mcp/toolkits/preview/tools.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowserPage.ts",
    "docs/map.md",
    "docs/user/browser.md",
    "packages/contracts/src/previewAutomation.ts",
    "packages/shared/src/t3McpToolPresentation.ts"
  ],
  "keywords": [
    "preview_watch_start",
    "preview_watch_read",
    "preview_watch_stop",
    "PageWatchStore",
    "installPageWatch"
  ]
}
```

## stacked-merge-worktree-cleanup

```json
{
  "id": "stacked-merge-worktree-cleanup",
  "purpose": "Merge cleanup is on by default, accepts pull requests merged into a stack parent or other non-default base, and removes worktrees for closed-unmerged PRs when the PR names the worktree's exact pushed head (preserving branches). Drop when upstream matches these defaults and rules.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/197"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/688"],
  "newFiles": ["apps/server/src/fork/stackedMergeCleanup.ts"],
  "upstreamFiles": ["packages/contracts/src/server.test.ts"],
  "sharedFiles": [
    "apps/server/src/storageCleanup.ts",
    "apps/server/src/storageCleanup.test.ts",
    "apps/web/src/components/settings/StorageSettings.tsx",
    "docs/user/project-settings.md",
    "packages/contracts/src/settings.ts",
    "packages/contracts/src/settings.test.ts"
  ],
  "keywords": [
    "storageCleanupPullRequestMerged",
    "closedPullRequestEligible",
    "stack parent",
    "worktreeOnMerge"
  ]
}
```

## project-restore-guard

```json
{
  "id": "project-restore-guard",
  "purpose": "Agents cannot delete the shared No project or a project holding threads they did not create, and a deleted project with chosen threads comes back through a project.restored event and thread record events that replay keeps; clients reopen a once-deleted thread from the server. Drop when upstream guards agent project deletion and supports project restore.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/696"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/697"],
  "newFiles": ["apps/server/src/fork/projectDeleteGuard.ts"],
  "upstreamFiles": [
    "apps/server/src/cli/project.ts",
    "apps/server/src/orchestration-v2/ProjectCommands.ts",
    "apps/server/src/orchestration-v2/ProjectStore.ts",
    "apps/server/src/persistence/OrchestrationEventStore.ts",
    "apps/server/src/project/ProjectMutation.ts",
    "apps/server/src/project/ProjectService.deletion.test.ts",
    "packages/client-runtime/src/state/threads-sync.test.ts",
    "packages/client-runtime/src/state/environmentThreads.ts",
    "packages/contracts/src/applicationEvent.ts",
    "packages/contracts/src/project.ts"
  ],
  "sharedFiles": [
    "apps/server/src/mcp/toolkits/project/handlers.test.ts",
    "apps/server/src/mcp/toolkits/project/handlers.ts",
    "apps/server/src/mcp/toolkits/project/tools.ts",
    "apps/server/src/orchestration-v2/ThreadLaunchService.test.ts",
    "apps/server/src/project/ProjectService.ts",
    "apps/server/src/relay/AgentAwarenessRelay.test.ts",
    "packages/contracts/src/settings.ts",
    "apps/server/src/feedback/FeedbackReport.ts"
  ],
  "keywords": ["project.restored", "project.restore", "assertAgentMayDeleteProject"]
}
```

## eval-spend-cap

```json
{
  "id": "eval-spend-cap",
  "purpose": "Paid eval runs above a small sample cap refuse without an explicit flag, and fork eval docs point at affected-cases-only proof.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/731",
    "https://github.com/toolboxmd/chromeria/issues/1047"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/main...zero-cost-eval-cap"],
  "newFiles": [],
  "upstreamFiles": [
    "evals/README.md",
    "evals/pr-content/README.md",
    "evals/mcp-tool-use/README.md",
    "evals/mcp-tool-use/run.ts",
    "evals/mcp-tool-use/run.test.ts"
  ],
  "sharedFiles": [],
  "keywords": ["max-samples", "sample cap", "DEFAULT_MAX_SAMPLES"]
}
```

## sidebar-thread-sort-order

```json
{
  "id": "sidebar-thread-sort-order",
  "purpose": "Web and mobile can choose the order of undragged Active and Promachos shelf threads. Retire each surface’s changes when upstream offers equivalent ordering.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/733",
    "https://github.com/toolboxmd/chromeria/issues/1080"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/735"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/mobile/src/features/home/ThreadListFilters.tsx",
    "apps/mobile/src/features/home/home-list-filter-menu.ts",
    "apps/mobile/src/features/home/home-list-options.ts",
    "apps/mobile/src/state/preferences.ts",
    "packages/client-runtime/src/state/threadSort.ts",
    "packages/client-runtime/src/state/threadSort.test.ts"
  ],
  "sharedFiles": [
    "apps/web/src/components/Sidebar.tsx",
    "apps/web/src/components/Sidebar.logic.test.ts",
    "apps/mobile/src/features/threads/threadList.ts",
    "packages/client-runtime/src/state/threadList.ts",
    "packages/client-runtime/src/state/threadOrder.ts"
  ],
  "keywords": ["sortActiveThreadsByOrderKey", "activeThreadAnchorTimestampMs"]
}
```

## opencode-deferred-tools

```json
{
  "id": "opencode-deferred-tools",
  "purpose": "OpenCode 1.x and OpenCode 2 register the T3 MCP server with deferred tool exposure, so a new thread lists the core tools plus tool_search instead of every schema. A bare launch that names individual T3 tools keeps them listed upfront. Normal OpenCode 2 threads allow execute, so Code Mode keeps MCP tools off the direct request list and the deferred header only limits the catalog. Session rules hide native tools only when the T3 MCP server provides replacements. External servers keep native tools. Drop when upstream sends the exposure header from the OpenCode adapter or replaces deferred listing.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/778",
    "https://github.com/toolboxmd/chromeria/issues/1013",
    "https://github.com/toolboxmd/chromeria/issues/1018",
    "https://github.com/toolboxmd/chromeria/issues/1346"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/780",
    "https://github.com/toolboxmd/chromeria/pull/1017"
  ],
  "newFiles": [],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/Adapters/OpenCode2Adapter.test.ts",
    "packages/provider-opencode/src/server/adapter.ts",
    "packages/provider-opencode/src/server/adapter.test.ts",
    "packages/provider-opencode/src/server/v2/adapter.ts"
  ],
  "keywords": ["MCP_TOOL_EXPOSURE_HEADER", "t3-tool-exposure", "t3McpHeaders"]
}
```

## opencode2-session-process

```json
{
  "id": "opencode2-session-process",
  "purpose": "Each local OpenCode 2 provider session runs its own `opencode serve` process and registers T3's MCP server as `t3-code`, so threads in one project, including concurrent ones, send identical context and hit the model's prefix cache. A thread still stored on the instance's old shared session id is refused with an error that asks for a new thread. A configured serverUrl and bare keep their shared server and per-thread names. Drop when upstream runs OpenCode 2 sessions per thread or names T3's MCP server identically across threads.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/806",
    "https://github.com/toolboxmd/chromeria/issues/1414"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/817",
    "https://github.com/toolboxmd/chromeria/pull/1416"
  ],
  "newFiles": [],
  "upstreamFiles": [
    "packages/provider-opencode/src/server/OpenCodeServerOwner.ts",
    "packages/provider-opencode/src/server/OpenCodeServerLedger.test.ts",
    "packages/provider-opencode/src/server/OpenCodeServerOwner.test.ts",
    "packages/provider-opencode/src/server/v2/OpenCode2Server.ts",
    "packages/provider-opencode/src/server/v2/OpenCode2Server.test.ts"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/Adapters/OpenCode2Adapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/OpenCode2Adapter.testkit.ts",
    "packages/provider-opencode/src/server/OpenCodeRuntime.ts",
    "packages/provider-opencode/src/server/v2/adapter.ts"
  ],
  "keywords": ["forSession", "T3_MCP_SERVER_NAME", "OpenCode2LegacySharedSessionError", "portInUse"]
}
```

## steered-wake-recovery

```json
{
  "id": "steered-wake-recovery",
  "purpose": "A notification wake (delegated-task question, command notice, mailbox delivery) steered into a running turn keeps the provider's unread status, so a restart before the provider reads it requeues it in its place like a steered user message (a mailbox wake only while it holds its reservation), and Stop drops it without a resend notice. One owner settles each unread mailbox wake: a restart cut's accepted wake returns, once the restart continuation has taken its place, the results it carried that the parent has not read and nothing replaced, as fresh results (returnCutRunWakeResults); a wake still pending at turn end that the cohort had accepted returns the same owed results inside upstream's reopenUnreadDelegatedSteers (returnUnreadWakeResults), which each task's delivered state names; both cover local tasks, tasks on linked machines and Run groups, whose owed members return in one group wake, cancelled ones included; a follow-up someone stopped is no result, so the unread original still returns, and task_status (#1569) then shows the stop without acknowledging the finished result before it, which its wake still brings, or names the child thread when no wake is left; every acknowledgement names the result that was read, and when the task has a newer one the orchestrator only takes the read result out of the wake that still holds it; a reserved wake is requeued (requeueUnreadSteers). A steer of any kind whose steer effect never ran before the process ended is marked unread at reconciliation and requeued the same way. Drop when upstream requeues unread notification steers across restarts, returns only a dropped wake's owed results, and tracks unsent steers.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/875",
    "https://github.com/toolboxmd/chromeria/issues/880",
    "https://github.com/toolboxmd/chromeria/issues/883",
    "https://github.com/toolboxmd/chromeria/issues/1569",
    "https://github.com/toolboxmd/chromeria/issues/1566"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/879"],
  "newFiles": [],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/mcp/OrchestratorMcpService.test.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/RunGroups.integration.test.ts",
    "apps/server/src/orchestration-v2/EffectOutbox.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/ProviderRuntimeRecoveryService.ts",
    "apps/server/src/orchestration-v2/SteeringCompletion.integration.test.ts",
    "packages/contracts/src/orchestrationV2.ts"
  ],
  "keywords": [
    "isSteerTurnItem",
    "requeueUnreadSteers",
    "unread-steers",
    "unsentSteers",
    "returnUnreadWakeResults",
    "returnCutRunWakeResults"
  ]
}
```

## cross-host-mobile-pairing

```json
{
  "id": "cross-host-mobile-pairing",
  "purpose": "The test-t3-mobile pairing helper mints its credential over ssh in a remote checkout with --remote, so a backend on the device host pairs a simulator driven by an agent on another machine. Drop when upstream's helper can mint on a remote backend host.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/927"],
  "prs": [
    "https://github.com/toolboxmd/chromeria/compare/main...fix/927-pair-client-remote-backend"
  ],
  "newFiles": [],
  "upstreamFiles": [
    ".agents/skills/test-t3-mobile/SKILL.md",
    ".agents/skills/test-t3-mobile/scripts/pair-client.sh"
  ],
  "sharedFiles": [],
  "keywords": ["remote_checkout", "--remote <ssh-host>"]
}
```

## mobile-dark-code-punctuation

```json
{
  "id": "mobile-dark-code-punctuation",
  "purpose": "Mobile dark-scheme code blocks draw pierre-dark's #636363 punctuation in its ANSI white #bcbcbc, and backs these fences for dark-scheme code: dark user fences in the built-in themes are black-backed, a Promachos user's fence is black-backed in both appearances, and a Promachos reply's fence is opaque over the screen in dark appearance. On those fences punctuation, punctuation.special included, reaches 4.5:1. The light scheme keeps pierre-light. Drop when @pierre/highlights' dark punctuation and upstream's dark fences reach 4.5:1 together.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/923"],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/main...mobile-dark-punctuation-contrast"],
  "newFiles": ["apps/mobile/src/lib/promachosCodeFence.ts"],
  "upstreamFiles": [
    "apps/mobile/scripts/generate-highlights.mts",
    "apps/mobile/src/lib/highlights.generated.ts",
    "apps/mobile/src/lib/highlights.test.ts"
  ],
  "sharedFiles": [
    "apps/mobile/generated-uniwind-default-theme-variables.json",
    "apps/mobile/generated-uniwind-themes.css",
    "apps/mobile/src/features/threads/ThreadFeed.tsx",
    "packages/shared/src/mobileTheme.ts"
  ],
  "keywords": [
    "withReadableDarkPunctuation",
    "DARK_PUNCTUATION",
    "DARK_USER_FENCE_ALPHA",
    "--color-promachos-outbound-fence"
  ]
}
```

## checkpoint-restore-lock-retry

```json
{
  "id": "checkpoint-restore-lock-retry",
  "purpose": "Checkpoint restore retries a Git command that found index.lock held, as capture does. Upstream #41634 swaps a new worktree's refreshed index in the background and holds index.lock for the swap, so a rewind that recreates a task folder can fail its restore. The lock check before the provider rollback (upstream #67813) waits as long. Drop when upstream retries both or the swap stops contending with them.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/940"],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/main...fix/940-task-folder-rewind-lock"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/src/vcs/VcsProcess.ts",
    "apps/server/src/vcs/VcsProcess.test.ts",
    "apps/server/src/vcs/GitVcsDriver.test.ts"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/CheckpointRestoreSafety.test.ts",
    "apps/server/src/vcs/GitVcsDriver.ts"
  ],
  "keywords": ["RETRIED_GIT_OPERATIONS", "restoreCheckpoint", "index.lock"]
}
```

## provider-thread-environment

```json
{
  "id": "provider-thread-environment",
  "purpose": "Give Grok, locally spawned per-thread OpenCode sessions, and Muse the owning T3 thread ID. Drop each carried edit when upstream covers that launch path.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/947"],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/950",
    "https://github.com/pingdotgg/t3code/pull/38855"
  ],
  "newFiles": [],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/Adapters/GrokAdapterV2.test.ts",
    "packages/provider-grok/src/server/adapter.ts",
    "packages/provider-opencode/src/server/adapter.test.ts",
    "packages/provider-opencode/src/server/adapter.ts",
    "packages/provider-opencode/src/server/v2/OpenCode2Server.test.ts",
    "packages/provider-opencode/src/server/v2/OpenCode2Server.ts"
  ],
  "keywords": ["T3CODE_THREAD_ID", "38855", "34032"]
}
```

## prism-codex-credits

```json
{
  "id": "prism-codex-credits",
  "purpose": "Let Prism admit a Codex instance whose plan windows are spent when its own account/rateLimits/read, made for that decision and bounded off the decision's path, shows credits that can pay. The credit rule is upstream's codexCreditBlocks, applied to the raw response without its snapshot merge. The per-instance prismUseCredits setting, on when absent, turns it off; the web usage popover carries one switch for each enabled environment the Codex login is on, bound to that server's own value; creditUseRow decides each row from the server's connection, its prismUseCreditsSetting signal, the session's permission and a write under way. The usage read that already runs carries what its answer told about the login's credits on the provider snapshot: unlimited, the balance in whole credits, or none, with the time the answer arrived. A read that failed or never ran, an answer without credits, and credits without a readable balance carry nothing, so they cannot hide what another read told. The popover shows the freshest answer among the login's instances under the switch, and no line for none. Credits travel in live snapshots only: the server's provider status cache and the clients' cached server configuration drop them when written and when read. Drop this feature when upstream ships credit continuation that Prism's window check uses.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/1001",
    "https://github.com/toolboxmd/chromeria/issues/1029",
    "https://github.com/toolboxmd/chromeria/issues/1043",
    "https://github.com/toolboxmd/chromeria/issues/1045"
  ],
  "prs": ["https://github.com/pingdotgg/t3code/pull/36341"],
  "newFiles": [
    "apps/server/src/prism/CodexCredits.ts",
    "apps/web/src/components/usage/PrismUseCredits.tsx",
    "apps/web/src/components/usage/PrismUseCredits.logic.ts",
    "apps/web/src/components/usage/PrismUseCredits.logic.test.ts",
    "apps/web/src/components/usage/PrismUseCredits.browser.test.tsx",
    "apps/server/src/provider/ProviderRegistry.fork.test.ts"
  ],
  "upstreamFiles": [
    "apps/server/src/provider/CodexProvider.ts",
    "apps/server/src/provider/CodexProvider.test.ts",
    "apps/server/src/provider/Drivers/CodexDriver.ts",
    "apps/server/src/provider/providerStatusCache.ts"
  ],
  "sharedFiles": [
    "apps/server/src/prism/PrismService.ts",
    "apps/server/src/prism/PrismService.test.ts",
    "apps/server/src/prism/PrismCapacity.integration.test.ts",
    "packages/contracts/src/settings.ts",
    "packages/contracts/src/server.ts",
    "packages/client-runtime/src/state/server.ts",
    "apps/server/src/provider/ProviderRegistry.test.ts",
    "apps/server/src/provider/codexUsageLimits.ts",
    "apps/web/src/components/usage/UsageLimitsPooled.tsx",
    "packages/client-runtime/src/state/redeemedReset.ts",
    "apps/server/src/ws.ts",
    "packages/client-runtime/package.json",
    "docs/user/usage.md"
  ],
  "keywords": ["continuesOnCredits", "codexCreditBlocks", "prismUseCredits", "hasCredits"]
}
```

## claude-token-usage-limits

```json
{
  "id": "claude-token-usage-limits",
  "purpose": "Show Claude limits for a long-lived claude setup-token login (CLAUDE_CODE_OAUTH_TOKEN), whose get_usage probe reports no limits, by reading every rate_limit_event's unifiedWindows; a model-scoped weekly bucket the probe did not name takes the turn model's family name and blocks only that model through modelIds. Ports pingdotgg/t3code#24128. Drop this feature when upstream ships equivalent setup-token limits and the turn-model scoping.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1049"],
  "prs": ["https://github.com/pingdotgg/t3code/pull/24128"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/src/provider/ClaudeProvider.ts",
    "apps/server/src/provider/claudeUsageLimits.ts",
    "apps/server/src/provider/claudeUsageLimits.test.ts",
    "packages/contracts/src/providerUsageLimits.ts",
    "packages/provider-core/src/server/usageLimits.ts",
    "packages/provider-core/src/server/usageLimits.test.ts"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "docs/user/usage.md"
  ],
  "keywords": ["unifiedWindows", "clearsProbeFailure", "CLAUDE_CODE_OAUTH_TOKEN", "24128"]
}
```

## site-hold

```json
{
  "id": "site-hold",
  "purpose": "Stop agent actions on a site in one browser profile after an anti-bot check or block (a challenge only once three captcha-solver attempts leave it standing, after a wait for Cloudflare and DataDome's device check), show the tab to the user, and resume after a human passes it.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/993",
    "https://github.com/toolboxmd/chromeria/issues/995",
    "https://github.com/toolboxmd/chromeria/issues/1183",
    "https://github.com/toolboxmd/chromeria/issues/1526",
    "https://github.com/toolboxmd/chromeria/issues/1548"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/1003",
    "https://github.com/toolboxmd/chromeria/pull/1186"
  ],
  "newFiles": [
    "apps/mobile/src/features/browser/SiteHoldBanner.tsx",
    "apps/server/src/preview/ChallengeSolver.ts",
    "apps/server/src/preview/SiteHold.test.ts",
    "apps/server/src/preview/SiteHold.ts",
    "apps/web/src/components/preview/SiteHoldBanner.tsx",
    "apps/web/src/components/preview/SiteHoldChatCards.browser.test.tsx",
    "apps/web/src/components/preview/SiteHoldChatCards.tsx"
  ],
  "upstreamFiles": ["apps/web/src/components/preview/PreviewView.tsx"],
  "sharedFiles": [
    "apps/mobile/src/features/browser/BrowserPreviewRouteScreen.test.tsx",
    "apps/mobile/src/features/browser/BrowserPreviewRouteScreen.tsx",
    "apps/mobile/src/features/threads/ThreadDetailScreen.tsx",
    "apps/server/src/mcp/WebResearchSession.integration.test.ts",
    "apps/server/src/mcp/toolkits/preview/handlers.ts",
    "apps/server/src/preview/CredentialLogin.integration.test.ts",
    "apps/server/src/preview/Manager.ts",
    "apps/server/src/preview/PageSubscriptions.integration.test.ts",
    "apps/server/src/preview/ServerBrowser.fork.test.ts",
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/provider/AgentContextBudget.test.ts",
    "apps/server/src/server.ts",
    "apps/server/src/webResearch/SessionRead.ts",
    "apps/web/src/components/ChatView.tsx",
    "packages/contracts/src/preview.ts",
    "packages/contracts/src/previewAutomation.ts"
  ],
  "keywords": ["siteHold", "antiBotChallenge", "captcha-delivery", "cf-mitigated"]
}
```

## human-browsing-input

```json
{
  "id": "human-browsing-input",
  "purpose": "Give agent input on public pages a person's key cadence, pointer travel and wheel scrolling, one action at a time per site, while local and dev pages stay instant.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/993",
    "https://github.com/toolboxmd/chromeria/issues/996"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1006"],
  "newFiles": [
    "apps/server/src/preview/HumanInput.test.ts",
    "apps/server/src/preview/HumanInput.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/mcp/toolkits/preview/tools.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowserPage.test.ts",
    "apps/server/src/preview/ServerBrowserPage.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts"
  ],
  "keywords": ["pageClass", "keyDelays", "pointerPath", "SiteActionGate"]
}
```

## antigravity-global-hooks

```json
{
  "id": "antigravity-global-hooks",
  "purpose": "Load user hooks in Antigravity chat while isolating background helpers from chat configuration.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1092"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1093"],
  "newFiles": ["apps/server/src/provider/antigravityHelperProfile.ts"],
  "upstreamFiles": [
    "apps/server/src/provider/AntigravityAuth.test.ts",
    "apps/server/src/provider/AntigravityAuth.ts",
    "apps/server/src/provider/AntigravityInstallation.ts",
    "apps/server/src/provider/Drivers/AntigravityDriver.test.ts",
    "apps/server/src/provider/Drivers/AntigravityDriver.ts",
    "apps/server/src/provider/antigravityAuthSupport.test.ts",
    "apps/server/src/provider/antigravityAuthSupport.ts",
    "docs/user/providers-antigravity.md"
  ],
  "sharedFiles": ["apps/server/src/textGeneration/AntigravityTextGeneration.ts"],
  "keywords": ["Antigravity", "prepareAntigravityHelperProfile", "hooks.json"]
}
```

## evaluate-world

```json
{
  "id": "evaluate-world",
  "purpose": "Let preview_evaluate run in an isolated world on request, keeping the main world by default, and prove navigator.webdriver is false in server and desktop tabs.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/993",
    "https://github.com/toolboxmd/chromeria/issues/997"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1011"],
  "newFiles": ["apps/desktop/src/preview/ElectronWebdriver.integration.test.ts"],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/mcp/toolkits/preview/handlers.ts",
    "apps/server/src/mcp/toolkits/preview/tools.ts",
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowserContexts.integration.test.ts",
    "apps/server/src/preview/ServerBrowserPage.test.ts",
    "apps/server/src/preview/ServerBrowserPage.ts",
    "packages/contracts/src/previewAutomation.ts"
  ],
  "keywords": ["evaluatedIn", "PreviewEvaluateWorld", "t3-agent"]
}
```

## provider-update-wait

```json
{
  "id": "provider-update-wait",
  "purpose": "Bound turn startup behind an installation update and deliver the cause through delegated task status and terminal results. Keep the installer exclusive through exit.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1090"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1091"],
  "newFiles": ["apps/server/src/orchestration-v2/turnInstallationWait.ts"],
  "upstreamFiles": [
    "apps/server/src/git/GitManager.test.ts",
    "apps/server/src/provider/ProviderInstallationGate.test.ts",
    "apps/server/src/provider/ProviderInstallationGate.ts",
    "apps/server/src/provider/providerMaintenanceRunner.test.ts",
    "apps/server/src/provider/providerMaintenanceRunner.ts",
    "apps/server/src/workspace/restoreMissingWorktree.ts",
    "apps/server/src/workspace/workspaceLease.ts"
  ],
  "sharedFiles": [
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/RunGroups.integration.test.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "apps/server/src/orchestration-v2/ProviderRuntimeRecoveryService.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.test.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.ts",
    "apps/server/testkit/ProviderReplayHarness.ts",
    "apps/server/src/peer/RemoteDelegation.ts",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/provider-core/src/server/ProviderAdapter.ts",
    "packages/provider-core/src/server/failure.ts"
  ],
  "keywords": ["ProviderInstallationGate", "ProviderUpdateWaitEnded", "waitingForProviderUpdate"]
}
```

## dictation-startup

```json
{
  "id": "dictation-startup",
  "purpose": "Start dictation without opening an output device or waiting for microphone discovery, reuse the suspended audio context between recordings, keep an auto-mode tap recording when startup outlasts it, preserve active dictation recordings across remote reconnects or stream drops, and hold incoming thread approvals/questions while dictating instead of cancelling or hijacking the composer. Related upstream PRs: pingdotgg/t3code#37690, pingdotgg/t3code#42088, and pingdotgg/t3code#51388.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/1142",
    "https://github.com/toolboxmd/chromeria/issues/1212"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/pull/1144",
    "https://github.com/toolboxmd/chromeria/pull/1213"
  ],
  "newFiles": ["apps/web/src/speech/browserMicrophones.test.ts"],
  "upstreamFiles": [
    "apps/web/src/components/chat/AssistantCitationChip.browser.test.tsx",
    "apps/web/src/components/chat/composerTypingGuard.test.ts",
    "apps/web/src/components/chat/composerTypingGuard.ts",
    "apps/web/src/components/chat/useComposerTypingGuard.ts",
    "apps/web/src/components/settings/VoiceSettingsPanel.browser.test.tsx",
    "apps/web/src/speech/browserMicrophones.ts",
    "apps/web/src/speech/browserPcmCapture.browser.test.ts",
    "apps/web/src/speech/browserPcmCapture.ts",
    "apps/web/src/speech/browserVoiceInput.browser.test.ts",
    "apps/web/src/speech/browserVoiceInput.ts",
    "apps/web/src/speech/pcmWorklet.test.ts",
    "apps/web/src/speech/pcmWorklet.ts",
    "apps/web/src/speech/useDictationShortcut.browser.test.tsx",
    "apps/web/src/speech/useDictationShortcut.ts",
    "apps/web/src/speech/useEnvironmentSpeechInput.browser.test.tsx",
    "apps/web/src/speech/useEnvironmentSpeechInput.ts",
    "apps/web/src/speech/voiceInputSession.ts",
    "packages/client-runtime/src/state/session.test.ts",
    "packages/client-runtime/src/state/session.ts",
    "packages/client-runtime/src/voice-input/controller.test.ts",
    "packages/client-runtime/src/voice-input/controller.ts"
  ],
  "sharedFiles": ["apps/web/src/components/chat/ChatComposer.tsx"],
  "keywords": ["chooseRecordingMicrophone", "createBrowserPcmCapture", "useDictationShortcut"]
}
```

## usage-limits-state

```json
{
  "id": "usage-limits-state",
  "purpose": "Pass tokenSource in ClaudeDriver.checkUsageLimits so setup-token refreshes keep streamed windows, read macOS Keychain Antigravity limits when no profile token file exists, and keep denied usageAccess silent in the Usage tab.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/1148",
    "https://github.com/toolboxmd/chromeria/issues/1180"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1149"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/src/provider/Drivers/ClaudeDriver.ts",
    "apps/server/src/provider/ProviderInstanceRegistry.test.ts",
    "apps/server/src/provider/antigravityUsageLimits.test.ts",
    "apps/server/src/provider/antigravityUsageLimits.ts",
    "apps/server/src/provider/testing/ProviderInstanceRegistryLive.fixture.mjs",
    "packages/provider-core/src/server/driver.ts",
    "apps/server/src/provider/AntigravityProvider.test.ts",
    "apps/server/src/provider/AntigravityProvider.ts",
    "packages/provider-core/src/server/managedProvider.ts",
    "packages/provider-core/src/server/snapshot.ts"
  ],
  "sharedFiles": [
    "apps/server/src/provider/ProviderInstanceRegistry.ts",
    "apps/server/src/provider/antigravityAuthSupport.ts",
    "packages/provider-core/src/server/usageLimits.test.ts",
    "packages/provider-core/src/server/usageLimits.ts",
    "packages/provider-grok/src/server/driver.ts",
    "packages/provider-opencode/src/server/driver.test.ts",
    "packages/provider-opencode/src/server/driver.ts"
  ],
  "keywords": [
    "blockedUsageAccessLimits",
    "antigravityUsageEnvironment",
    "recordClaudeUsageResponse",
    "1148"
  ]
}
```

## promachos-voice

```json
{
  "id": "promachos-voice",
  "purpose": "Add real-time Gemini Live voice calls in Promachos threads with single-use WS token auth, fork-owned SQLite transcript storage, lightweight system_notice call receipts, non-blocking thread tools, cross-provider appContext continuity, and native duplex AEC audio + floating call UI on mobile.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/900",
    "https://github.com/toolboxmd/chromeria/issues/1224",
    "https://github.com/toolboxmd/chromeria/issues/1225",
    "https://github.com/toolboxmd/chromeria/issues/1226",
    "https://github.com/toolboxmd/chromeria/issues/1262"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/compare/main...feat/1224-server-gemini-live-voice",
    "https://github.com/toolboxmd/chromeria/compare/main...feat/1225-web-promachos-voice-call",
    "https://github.com/toolboxmd/chromeria/compare/main...feat/1226-mobile-promachos-voice"
  ],
  "newFiles": [
    "apps/mobile/modules/t3-voice-live/android/build.gradle",
    "apps/mobile/modules/t3-voice-live/android/src/main/AndroidManifest.xml",
    "apps/mobile/modules/t3-voice-live/android/src/main/java/expo/modules/t3voicelive/T3VoiceLiveModule.kt",
    "apps/mobile/modules/t3-voice-live/expo-module.config.json",
    "apps/mobile/modules/t3-voice-live/ios/T3VoiceLive.podspec",
    "apps/mobile/modules/t3-voice-live/ios/T3VoiceLiveModule.swift",
    "apps/mobile/modules/t3-voice-live/src/index.ts",
    "apps/mobile/src/features/settings/PromachosVoiceSection.tsx",
    "apps/mobile/src/lib/audioSession.test.ts",
    "apps/server/src/promachos/voice/*",
    "apps/web/src/components/promachos/voice/*",
    "apps/web/src/components/settings/PromachosVoiceSettingsSection.tsx",
    "packages/contracts/src/promachosVoice.ts"
  ],
  "upstreamFiles": [
    "apps/mobile/src/App.tsx",
    "apps/mobile/src/components/ui/AppSymbol.android.tsx",
    "apps/mobile/src/features/settings/SettingsVoiceRouteScreen.tsx",
    "apps/mobile/src/features/voice-input/VoiceInputProvider.tsx",
    "apps/mobile/src/features/voice-input/useVoiceInputController.ts",
    "apps/mobile/src/lib/audioSession.ts",
    "apps/server/src/sourceControl/sourceControlHostSecrets.test.ts",
    "apps/web/src/components/settings/SecretsSettings.logic.ts",
    "apps/web/src/components/settings/VoiceSettingsPanel.tsx"
  ],
  "sharedFiles": [
    "apps/mobile/src/features/promachos/promachosFeed.test.ts",
    "apps/mobile/src/features/promachos/promachosFeed.ts",
    "apps/mobile/src/features/threads/ThreadComposer.tsx",
    "apps/mobile/src/features/threads/ThreadFeed.tsx",
    "apps/server/src/auth/RpcAuthorization.ts",
    "apps/server/src/forkWsRpc.ts",
    "apps/server/src/http/ResourceWebSocketServer.ts",
    "apps/server/src/observability/RpcInstrumentation.ts",
    "apps/server/src/orchestration-v2/ContextHandoffService.ts",
    "apps/server/src/orchestration-v2/ProviderTurnControlService.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts",
    "apps/server/src/orchestration-v2/RunExecutionService.ts",
    "apps/server/src/orchestration-v2/runtimeLayer.ts",
    "apps/server/src/server.ts",
    "apps/server/src/serverSettings.test.ts",
    "apps/server/src/ws.ts",
    "apps/web/src/components/ChatView.tsx",
    "apps/web/src/components/chat/ChatComposer.tsx",
    "apps/web/src/components/chat/ComposerFooterControls.tsx",
    "apps/web/src/components/chat/ComposerPrimaryActions.tsx",
    "apps/web/src/components/promachos/PromachosChrome.tsx",
    "apps/web/src/routes/_chat.tsx",
    "apps/web/src/i18n/translations/de.json",
    "apps/web/src/i18n/translations/en.json",
    "apps/web/src/i18n/translations/es.json",
    "apps/web/src/i18n/translations/fr.json",
    "apps/web/src/i18n/translations/ja.json",
    "apps/web/src/i18n/translations/ko.json",
    "apps/web/src/i18n/translations/pl.json",
    "apps/web/src/i18n/translations/pt-BR.json",
    "apps/web/src/i18n/translations/ru.json",
    "apps/web/src/i18n/translations/sv.json",
    "apps/web/src/i18n/translations/zh.json",
    "packages/client-runtime/src/promachos/items.test.ts",
    "packages/client-runtime/src/promachos/items.ts",
    "packages/client-runtime/src/work-log/threadFeed.ts",
    "packages/contracts/src/clientRpcPermissions.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/rpc.ts",
    "packages/contracts/src/settings.ts"
  ],
  "keywords": [
    "promachosVoice",
    "voiceCallReceipt",
    "fork_promachos_voice_calls",
    "promachos-voice",
    "t3-voice-live",
    "nativeDuplex",
    "1224",
    "1226"
  ]
}
```

## device-mirror-lifecycle

```json
{
  "id": "device-mirror-lifecycle",
  "purpose": "Retire agent-opened device sessions and stop unused Android scrcpy mirrors (host adb and on-device com.genymobile.scrcpy.Server) when the opening run/thread becomes idle or when device_close is called (including from a later run for an orphaned mirror), and report stopped sessions and mirror PIDs from device_close.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1231"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1236"],
  "newFiles": [
    "apps/server/src/device/DeviceMirrorLifecycleReactor.test.ts",
    "apps/server/src/device/DeviceMirrorLifecycleReactor.ts",
    "apps/server/src/device/androidMirrorLifecycle.test.ts",
    "apps/server/src/device/androidMirrorLifecycle.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": [
    "apps/server/src/device/DeviceCommands.registered.test.ts",
    "apps/server/src/device/DeviceHubProxy.ts",
    "apps/server/src/device/DeviceService.ts",
    "apps/server/src/mcp/McpDeviceToolkit.test.ts",
    "apps/server/src/mcp/toolkits/device/handlers.ts",
    "apps/server/src/mcp/toolkits/device/tools.ts",
    "apps/server/src/peer/PeerToolRouting.test.ts",
    "apps/server/src/server.ts",
    "apps/server/src/ws.ts",
    "packages/contracts/src/device.ts"
  ],
  "keywords": [
    "stopAndroidMirror",
    "DeviceMirrorLifecycleReactor",
    "closeIdleAgentSessions",
    "stoppedMirrors",
    "1231"
  ]
}
```

```json
{
  "id": "worktree-unsaved-cleanup",
  "purpose": "Keep worktrees during storage cleanup whenever git-ignored files exist outside the built-in or project-configured regenerable list (making any-local-files the default), and wake the owning thread up to three times daily before escalating to user input.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1246"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1247"],
  "newFiles": [
    "apps/server/src/fork/regenerableIgnoredPaths.test.ts",
    "apps/server/src/fork/regenerableIgnoredPaths.ts",
    "apps/server/src/fork/worktreeUnsavedWake.ts"
  ],
  "upstreamFiles": [
    "apps/mobile/src/features/settings/WorktreeSettings.tsx",
    "packages/client-runtime/src/worktreeCleanupSettings.test.ts",
    "packages/client-runtime/src/worktreeCleanupSettings.ts",
    "apps/server/src/vcs/GitVcsDriver.ts",
    "apps/server/src/vcs/GitVcsDriverCore.ts",
    "apps/server/src/vcs/worktreeRemoval.ts",
    "apps/server/src/workspace/TaskFolders.ts",
    "apps/web/src/components/settings/StorageSettings.browser.test.tsx",
    "apps/web/src/components/settings/StorageSettings.tsx",
    "apps/web/src/components/settings/scopedSettings.test.ts",
    "packages/shared/src/serverSettings.test.ts"
  ],
  "sharedFiles": [
    "apps/server/src/server.ts",
    "apps/server/src/storageCleanup.test.ts",
    "apps/server/src/storageCleanup.ts",
    "apps/server/src/wight/AdmissionHooks.ts",
    "apps/server/src/wight/admission.ts",
    "docs/user/project-settings.md",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/settings.test.ts",
    "packages/contracts/src/settings.ts",
    "packages/shared/src/projectSettings.test.ts",
    "packages/shared/src/projectSettings.ts",
    "packages/shared/src/serverSettings.ts"
  ],
  "keywords": [
    "regenerableIgnoredPaths",
    "BUILTIN_REGENERABLE_IGNORED_PATHS",
    "handleUnsavedWorktreeWake",
    "storage-cleanup-unsaved-wakes.json",
    "1246"
  ]
}
```

## playwright-runtime-patch

```json
{
  "id": "playwright-runtime-patch",
  "purpose": "Stop Playwright from sending CDP Runtime.enable on Chromium frames and workers so pages cannot detect CDP via console serialization, resolving contexts lazily via DOM.describeNode/DOM.resolveNode and preserving console capture via Console.enable.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/993",
    "https://github.com/toolboxmd/chromeria/issues/998"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1278"],
  "newFiles": ["apps/server/src/preview/PlaywrightRuntimePatch.integration.test.ts"],
  "upstreamFiles": [
    "apps/desktop/src/preview/CdpRelay.test.ts",
    "apps/desktop/src/preview/CdpRelay.ts",
    "apps/web/scripts/verify-built-boot.ts",
    "patches/playwright-core@1.64.1.patch",
    "third-party-licenses.config.json"
  ],
  "sharedFiles": [
    ".github/workflows/ci.yml",
    "apps/server/src/preview/ServerBrowserPage.ts",
    "pnpm-lock.yaml",
    "pnpm-workspace.yaml"
  ],
  "keywords": ["playwright-core", "Runtime.enable", "Console.enable", "rebrowser-patches"]
}
```

## bridge-linked-thread

```json
{
  "id": "bridge-linked-thread",
  "purpose": "An environment session can validate a thread on a linked environment and send one message into it, through the peer tools the destination already serves.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1308"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1311"],
  "newFiles": [
    "apps/server/src/fork/bridgeLinkedThread.ts",
    "apps/server/src/fork/bridgeLinkedThread.test.ts"
  ],
  "upstreamFiles": [],
  "sharedFiles": ["apps/server/src/server.ts"],
  "keywords": ["linked-threads", "promachos-imsg", "1308"]
}
```

## captcha-solver-tool

```json
{
  "id": "captcha-solver-tool",
  "purpose": "preview_solve_captcha lets browser agents clear captcha widgets in-page through a hidden vision solver op on ProviderTextGeneration; up to twelve passes let an image grid's tiles and its Verify fit one call, a held press and a hand-like drag between page points cover press-and-hold buttons and sliders, and the user stays the last resort when the widget stands.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/1340",
    "https://github.com/toolboxmd/chromeria/issues/1372",
    "https://github.com/toolboxmd/chromeria/issues/1376"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1345"],
  "newFiles": ["packages/provider-core/src/server/captchaAnswerOutput.test.ts"],
  "upstreamFiles": [
    "apps/server/src/provider/Drivers/CodexManagedProvider.ts",
    "apps/server/src/pullRequest/PullRequestReviewGuideService.test.ts",
    "apps/server/src/textGeneration/CodexTextGeneration.ts",
    "apps/server/src/textGeneration/TextGeneration.ts",
    "evals/mcp-tool-use/cases/browser-routing.ndjson",
    "packages/provider-core/src/server/textGeneration.ts",
    "packages/provider-core/src/server/textGenerationOperations.ts",
    "packages/provider-fx/src/server/driver.ts",
    "packages/provider-kiro/src/server/driver.ts",
    "packages/provider-muse/src/server/textGeneration.ts",
    "packages/provider-opencode/src/server/textGeneration.ts"
  ],
  "sharedFiles": [],
  "keywords": ["captcha", "preview_solve_captcha", "generateCaptchaAnswer", "1340"]
}
```

## opencode-variant-defaults

```json
{
  "id": "opencode-variant-defaults",
  "purpose": "Show and send an inferred OpenCode reasoning level, including for saved Default choices.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1378"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1379"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/testkit/fixtures/opencode2_command/opencode_transcript.ndjson",
    "apps/server/testkit/fixtures/opencode2_nested_background/opencode_transcript.ndjson",
    "apps/server/testkit/fixtures/opencode2_skill/opencode_transcript.ndjson",

    "apps/server/src/textGeneration/OpenCode2TextGeneration.fixture.ts",
    "apps/server/src/textGeneration/OpenCode2TextGeneration.test.ts",
    "packages/provider-opencode/src/server/v2/textGeneration.ts",

    "packages/client-runtime/src/handoff.test.ts",
    "packages/client-runtime/src/handoff.ts",
    "packages/provider-opencode/src/server/status.test.ts",
    "packages/provider-opencode/src/server/status.ts",
    "packages/shared/src/model.test.ts",
    "packages/shared/src/model.ts"
  ],
  "sharedFiles": [
    "packages/provider-opencode/src/server/OpenCodeRuntime.ts",
    "packages/provider-opencode/src/server/adapter.test.ts",
    "packages/provider-opencode/src/server/v2/adapter.ts"
  ],
  "keywords": ["inferDefaultVariant", "omlx", "1378"]
}
```

## plain-text-copy

```json
{
  "id": "plain-text-copy",
  "purpose": "Copy a Markdown blockquote as plain text in one click, and copy a reply as plain text or as Markdown from its Copy menu on web (Code and Promachos mode) and iOS.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/1446",
    "https://github.com/toolboxmd/chromeria/issues/1495"
  ],
  "prs": ["https://github.com/toolboxmd/chromeria/compare/main...feat/1446-plain-text-copy"],
  "newFiles": [
    "apps/mobile/src/features/threads/MessageCopyMenuButton.tsx",
    "apps/mobile/src/lib/copyConfirmation.logic.test.ts",
    "apps/mobile/src/lib/copyConfirmation.logic.ts",
    "apps/mobile/src/lib/copyConfirmation.ts",
    "apps/web/src/components/chat/CopyableBlockquote.tsx",
    "apps/web/src/components/chat/MessageCopyMenuButton.tsx",
    "packages/shared/src/markdownPlainText.test.ts",
    "packages/shared/src/markdownPlainText.ts"
  ],
  "upstreamFiles": [
    "apps/mobile/src/lib/copyTextWithHaptic.ts",
    "apps/mobile/src/native/HighlightedCodeBlock.tsx"
  ],
  "sharedFiles": [
    "apps/mobile/src/features/threads/ThreadFeed.tsx",
    "apps/mobile/src/native/EnrichedMarkdownText.tsx",
    "apps/web/src/components/ChatMarkdown.tsx",
    "apps/web/src/components/chat/MessagesTimeline.browser.test.tsx",
    "apps/web/src/components/chat/TimelineAssistantRows.tsx",
    "apps/web/src/components/promachos/PromachosChat.browser.test.tsx",
    "packages/shared/package.json"
  ],
  "keywords": ["markdownToPlainText", "CopyableBlockquote", "Copy as plain text", "1446"]
}
```

## preview-stream-quality

```json
{
  "id": "preview-stream-quality",
  "purpose": "Gate live server-browser motion downscaling on measured single-frame delivery throughput, raise web/desktop live JPEG quality to 82, guard pipelined writes near 8 MiB and desktop settle while frames are in flight, and reconcile concurrent desktop native screencasts.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1489"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1491"],
  "newFiles": [],
  "upstreamFiles": [
    "apps/desktop/src/preview/DesktopBrowserHost.test.ts",
    "apps/desktop/src/preview/DesktopBrowserHost.ts",
    "apps/server/src/preview/PreviewFrameWindow.test.ts",
    "apps/server/src/preview/PreviewFrameWindow.ts"
  ],
  "sharedFiles": [
    "apps/desktop/src/preview/CdpRelay.test.ts",
    "apps/desktop/src/preview/CdpRelay.ts",
    "apps/server/src/preview/ServerBrowser.test.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowserStream.test.ts",
    "apps/server/src/preview/ServerBrowserStream.ts",
    "apps/web/src/browser/ServerBrowserSurface.browser.test.tsx",
    "apps/web/src/browser/ServerBrowserSurface.tsx",
    "packages/client-runtime/src/preview/serverBrowserStream.test.ts",
    "packages/client-runtime/src/preview/serverBrowserStream.ts"
  ],
  "keywords": ["PreviewFrameWindow", "reportDelivery", "predictedFullMs", "1489"]
}
```

## cli-archive-libatomic

```json
{
  "id": "cli-archive-libatomic",
  "purpose": "build-cli-archive.ts's dpkg provenance lookup for the bundled libatomic.so.1 is best-effort, because hosts like Arch have no dpkg while upstream still requires dpkg-query. Drop when upstream makes the dpkg lookup optional.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1497"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1498"],
  "newFiles": [],
  "upstreamFiles": ["scripts/build-cli-archive.ts"],
  "sharedFiles": [],
  "keywords": ["libatomic", "dpkg-query", "bundleLinuxLibatomic"]
}
```

## antigravity-busy-forks

```json
{
  "id": "antigravity-busy-forks",
  "purpose": "Fork Antigravity threads from an earlier finished turn (port of upstream pingdotgg/t3code#55302), and on agy 1.6.7 or newer from the last finished turn while the source still runs. Drop the port when upstream merges it; keep the busy-source gate until upstream has one.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1600"],
  "prs": ["https://github.com/toolboxmd/chromeria/pull/1605"],
  "newFiles": [],
  "upstreamFiles": ["apps/server/src/provider/acp/AntigravityAcpSupport.ts"],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/Adapters/AntigravityAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/AntigravityAdapter.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts",
    "apps/server/src/orchestration-v2/ThreadFork.execution.test.ts",
    "packages/provider-acp/src/server/adapter.ts"
  ],
  "keywords": ["antigravityForkFromTurn", "supportsBusySource", "keepsLatestTurnId", "1600"]
}
```

## consultations

```json
{
  "id": "consultations",
  "purpose": "Let an agent consult another thread in a side chat: one command opens it with its first message and the asking chat's line, t3_thread_consult and its guidance drive it, clients hide it and its results except while it waits for the user, and t3_thread_send with consultationThreadId sends the agreement to the consulted thread, which shows it as one line with its outcome, and marks the asking chat's line.",
  "issues": [
    "https://github.com/toolboxmd/chromeria/issues/1594",
    "https://github.com/toolboxmd/chromeria/issues/1601",
    "https://github.com/toolboxmd/chromeria/issues/1602"
  ],
  "prs": [
    "https://github.com/toolboxmd/chromeria/compare/main...feat/1601-consult-side-chat",
    "https://github.com/toolboxmd/chromeria/compare/main...feat/1602-consult-agreement"
  ],
  "newFiles": [
    "apps/mobile/src/features/threads/ThreadConsultationRow.tsx",
    "apps/server/src/consultation/*",
    "apps/web/src/components/chat/ConsultationRow.tsx",
    "evals/mcp-tool-use/cases/consultations.ndjson",
    "packages/client-runtime/src/state/consultation.test.ts",
    "packages/client-runtime/src/state/consultation.ts",
    "packages/contracts/src/consultation.ts",
    "packages/contracts/src/orchestratorMcpConsult.ts"
  ],
  "upstreamFiles": [
    "apps/mobile/src/features/archive/archivedThreadList.ts",
    "apps/mobile/src/features/threads/LinkedThreadSheet.tsx",
    "apps/mobile/src/features/threads/threadQueueControlPresentation.test.ts",
    "apps/mobile/src/features/threads/threadQueueControlPresentation.ts",
    "apps/server/src/orchestration-v2/ContextHandoffDelivery.ts",
    "apps/server/src/orchestration-v2/ThreadFind.test.ts",
    "apps/server/src/orchestration-v2/ThreadForkService.ts",
    "apps/web/src/components/ChatView.browser.test.tsx",
    "apps/web/src/components/chat/QueuedRunsControl.browser.test.tsx",
    "apps/web/src/components/chat/SideThreadPane.tsx",
    "apps/web/src/components/chat/timelineMinimapItems.test.ts",
    "apps/web/src/components/chat/timelineMinimapItems.ts",
    "apps/web/src/components/settings/ArchivedThreadsPanel.tsx",
    "apps/web/src/session-logic.test.ts",
    "apps/web/test/fakeEnvironment.ts",
    "packages/client-runtime/src/composerThreadItems.test.ts",
    "packages/client-runtime/src/composerThreadItems.ts",
    "packages/client-runtime/src/state/threadWorkflows.ts",
    "packages/client-runtime/src/work-log/t3ToolSentences.ts",
    "packages/shared/src/t3McpToolPresentationCopy.ts"
  ],
  "sharedFiles": [
    "apps/mobile/src/components/ui/AppBar.tsx",
    "apps/mobile/src/features/threads/ThreadFeed.tsx",
    "apps/mobile/src/features/threads/ThreadQueueControl.tsx",
    "apps/mobile/src/features/threads/thread-work-log.tsx",
    "apps/mobile/src/lib/filePreview.test.ts",
    "apps/server/src/childThreads/childRequestContext.ts",
    "apps/server/src/mcp/McpHttpServer.ts",
    "apps/server/src/mcp/McpToolAccess.ts",
    "apps/server/src/mcp/OrchestratorMcpService.ts",
    "apps/server/src/mcp/OrchestratorMcpToolkit.integration.test.ts",
    "apps/server/src/mcp/toolkits/orchestrator/handlers.ts",
    "apps/server/src/mcp/toolkits/orchestrator/tools.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.test.ts",
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapter.ts",
    "apps/server/src/orchestration-v2/ContextHandoffService.ts",
    "apps/server/src/orchestration-v2/Orchestrator.ts",
    "apps/server/src/orchestration-v2/ProjectionStore.ts",
    "apps/server/src/orchestration-v2/ProviderTurnControlService.test.ts",
    "apps/server/src/orchestration-v2/ProviderTurnControlService.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.bare.test.ts",
    "apps/server/src/orchestration-v2/ProviderTurnStartService.ts",
    "apps/server/src/orchestration-v2/ThreadFork.execution.test.ts",
    "apps/server/src/orchestration-v2/ThreadFind.ts",
    "apps/server/src/orchestration-v2/ThreadManagementService.ts",
    "apps/server/src/provider/agentContextBudget.json",
    "apps/server/src/relay/AgentAwarenessRelay.test.ts",
    "apps/server/src/relay/AgentAwarenessRelay.ts",
    "apps/web/src/components/ChatView.tsx",
    "apps/web/src/components/ThreadNotificationCoordinator.badge.browser.test.ts",
    "apps/web/src/components/ThreadNotificationCoordinator.tsx",
    "apps/web/src/components/chat/MessagesTimeline.logic.test.ts",
    "apps/web/src/components/chat/MessagesTimeline.logic.ts",
    "apps/web/src/components/chat/QueuedRunsControl.tsx",
    "apps/web/src/components/chat/ThreadRelationshipsControl.browser.test.tsx",
    "apps/web/src/components/chat/ThreadRelationshipsControl.tsx",
    "apps/web/src/components/chat/TimelineUserMessageRow.tsx",
    "apps/web/src/components/chat/TimelineV2EventRow.tsx",
    "apps/web/src/components/chat/V2LifecycleRow.tsx",
    "apps/web/src/session-logic.ts",
    "apps/web/src/state/entities.ts",
    "evals/mcp-tool-use/run.ts",
    "packages/client-runtime/package.json",
    "packages/client-runtime/src/state/threadShell.test.ts",
    "packages/client-runtime/src/state/threadShell.ts",
    "packages/client-runtime/src/state/threadWorkflows.test.ts",
    "packages/client-runtime/src/userMessage.test.ts",
    "packages/client-runtime/src/userMessage.ts",
    "packages/client-runtime/src/work-log/threadFeed.test.ts",
    "packages/client-runtime/src/work-log/threadFeed.ts",
    "packages/contracts/package.json",
    "packages/contracts/src/composerContext.ts",
    "packages/contracts/src/orchestrationV2.ts",
    "packages/contracts/src/orchestrationV2ShellWire.ts",
    "packages/contracts/src/orchestratorMcp.ts",
    "packages/provider-core/src/server/orchestrationInstructions.ts",
    "packages/shared/src/agentAwareness.test.ts",
    "packages/shared/src/agentAwareness.ts",
    "packages/shared/src/t3McpToolPresentation.ts",
    "packages/shared/src/toolOutput.ts"
  ],
  "keywords": [
    "t3_thread_consult",
    "consultation",
    "openerThreadId",
    "isConsultation",
    "1601",
    "1602",
    "consultationThreadId",
    "agreementLine",
    "ConsultationRow"
  ]
}
```

## host-resource-bounds

```json
{
  "id": "host-resource-bounds",
  "purpose": "Bound what idle and runaway background work takes from the host: swap and RAM limits on agent and browser scopes, at most four idle resumable sessions per provider driver, mirrored cookies that wait for a closed profile instead of launching Chrome, and two background Git fetches at a time with idle polls 15 minutes apart. Drop a part when upstream bounds the same resource.",
  "issues": ["https://github.com/toolboxmd/chromeria/issues/1552"],
  "prs": [
    "https://github.com/toolboxmd/chromeria/compare/main...compute-wins/1552-agent-scope-acp-browser-vcs"
  ],
  "newFiles": [],
  "upstreamFiles": [
    "apps/server/src/process/agentScope.test.ts",
    "apps/server/src/process/agentScope.ts",
    "apps/server/src/vcs/VcsStatusBroadcaster.test.ts",
    "apps/server/src/vcs/VcsStatusBroadcaster.ts",
    "docs/user/background-service.md"
  ],
  "sharedFiles": [
    "apps/server/src/orchestration-v2/ProviderSessionManager.test.ts",
    "apps/server/src/orchestration-v2/ProviderSessionManager.ts",
    "apps/server/src/preview/ServerBrowser.ts",
    "apps/server/src/preview/ServerBrowserContexts.ts",
    "apps/server/src/preview/ServerCookieMirror.ts",
    "apps/server/src/vcs/GitVcsDriver.ts",
    "apps/server/src/vcs/GitVcsDriverCore.test.ts",
    "apps/server/src/vcs/GitVcsDriverCore.ts",
    "apps/server/src/webResearch/PublicRender.ts"
  ],
  "keywords": [
    "MemorySwapMax",
    "maxIdleSessionsPerDriver",
    "BackgroundStatusFetch",
    "openContextFor",
    "1552"
  ]
}
```
