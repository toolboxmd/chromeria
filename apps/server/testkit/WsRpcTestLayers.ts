import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as AcpRegistryRuntimeCoordinator from "@t3tools/provider-acp-registry/server/AcpRegistryRuntimeCoordinator";
import * as AcpRegistrySupport from "@t3tools/provider-acp-registry/server/AcpRegistrySupport";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderLatestVersions from "@t3tools/provider-core/server/ProviderLatestVersions";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as FeatureFlags from "@t3tools/shared/FeatureFlags";
import * as RelayClient from "@t3tools/shared/relayClient";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import * as AssetSigner from "../src/assets/AssetSigner.ts";
import * as WorkspacePreviewRevisions from "../src/assets/WorkspacePreviewRevisions.ts";
import * as EnvironmentAuth from "../src/auth/EnvironmentAuth.ts";
import * as PairingGrantStore from "../src/auth/PairingGrantStore.ts";
import * as ServerSecretStore from "../src/auth/ServerSecretStore.ts";
import * as SessionStore from "../src/auth/SessionStore.ts";
import * as BackgroundPolicy from "../src/background/BackgroundPolicy.ts";
import * as CheckpointDiffQuery from "../src/checkpointing/CheckpointDiffQuery.ts";
import * as NpmRelease from "../src/cloud/npmRelease.ts";
import * as ServerSelfUpdate from "../src/cloud/selfUpdate.ts";
import * as ServerConfigModule from "../src/config.ts";
import * as DeviceService from "../src/device/DeviceService.ts";
import * as ProcessDiagnostics from "../src/diagnostics/ProcessDiagnostics.ts";
import * as ProcessResourceMonitor from "../src/diagnostics/ProcessResourceMonitor.ts";
import * as TraceDiagnostics from "../src/diagnostics/TraceDiagnostics.ts";
import * as DirectEndpoints from "../src/environment/DirectEndpoints.ts";
import * as RemoteOpenTargets from "../src/environment/RemoteOpenTargets.ts";
import * as ServerEnvironment from "../src/environment/ServerEnvironment.ts";
import * as EnvironmentTheme from "../src/environmentTheme.ts";
import * as FeedbackStore from "../src/feedback/FeedbackStore.ts";
import * as GitWorkflowService from "../src/git/GitWorkflowService.ts";
import * as GuestShareService from "../src/guest/GuestShareService.ts";
import * as IssueService from "../src/issue/IssueService.ts";
import * as IssueTrackerConnections from "../src/issue/IssueTrackerConnections.ts";
import * as Keybindings from "../src/keybindings.ts";
import * as AgentMcpServers from "../src/mcp/AgentMcpServers.ts";
import * as McpAppRequests from "../src/mcpApps/McpAppRequests.ts";
import * as McpSignIn from "../src/mcpApps/McpSignIn.ts";
import * as OtlpEndpointCheck from "../src/observability/OtlpEndpointCheck.ts";
import * as CommandOutputHub from "../src/orchestration-v2/CommandOutputHub.ts";
import * as NativeChildWorkQuery from "../src/orchestration-v2/NativeChildWorkQuery.ts";
import * as Orchestrator from "../src/orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "../src/orchestration-v2/ProjectStore.ts";
import * as ProviderSessionManager from "../src/orchestration-v2/ProviderSessionManager.ts";
import * as PullRequestSyncReactor from "../src/orchestration-v2/PullRequestSyncReactor.ts";
import * as ThreadIssueService from "../src/orchestration-v2/ThreadIssueService.ts";
import * as ThreadLaunchService from "../src/orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../src/orchestration-v2/ThreadManagementService.ts";
import * as ThreadSearch from "../src/orchestration-v2/ThreadSearch.ts";
import * as ThreadViewers from "../src/orchestration-v2/ThreadViewers.ts";
import * as PeerClientPairing from "../src/peer/PeerClientPairing.ts";
import * as PeerLinkRequests from "../src/peer/PeerLinkRequests.ts";
import * as PeerLinks from "../src/peer/PeerLinks.ts";
import * as PeerThreadRelay from "../src/peer/PeerThreadRelay.ts";
import * as ThreadHandoff from "../src/peer/handoff/ThreadHandoff.ts";
import * as DatabaseStorage from "../src/persistence/DatabaseStorage.ts";
import * as OrchestrationEventStore from "../src/persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../src/persistence/Sqlite.ts";
import * as ManagedPolicy from "../src/policy/ManagedPolicy.ts";
import * as PreviewManager from "../src/preview/Manager.ts";
import * as PortScanner from "../src/preview/PortScanner.ts";
import * as ServerBrowser from "../src/preview/ServerBrowser.ts";
import * as ExternalLauncher from "../src/process/externalLauncher.ts";
import * as AgentSessionImporter from "../src/project/AgentSessionImporter.ts";
import * as AgentSessionScanner from "../src/project/AgentSessionScanner.ts";
import * as ManagedProjectFolders from "../src/project/ManagedProjectFolders.ts";
import * as ProjectCloneTracker from "../src/project/ProjectCloneTracker.ts";
import * as ProjectEnrichment from "../src/project/ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "../src/project/ProjectFaviconResolver.ts";
import * as ProjectService from "../src/project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../src/project/ProjectSetupScriptRunner.ts";
import * as RepositoryIdentityResolver from "../src/project/RepositoryIdentityResolver.ts";
import * as ThreadWorkspaceService from "../src/project/ThreadWorkspaceService.ts";
import * as WorktreeSetupTracker from "../src/project/WorktreeSetupTracker.ts";
import * as AcpRegistrySessions from "../src/provider/AcpRegistrySessions.ts";
import * as AntigravityInstallation from "../src/provider/AntigravityInstallation.ts";
import * as CodexInstallation from "../src/provider/CodexInstallation.ts";
import * as DocumentText from "../src/provider/DocumentText.ts";
import * as ModelManifest from "../src/provider/ModelManifest.ts";
import * as ProviderAuthService from "../src/provider/ProviderAuthService.ts";
import * as ProviderInstanceRegistry from "../src/provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../src/provider/ProviderRegistry.ts";
import * as ProviderInstallation from "../src/provider/providerInstallation.ts";
import * as ProviderMaintenanceRunner from "../src/provider/providerMaintenanceRunner.ts";
import * as PullRequestReviewGuideService from "../src/pullRequest/PullRequestReviewGuideService.ts";
import * as PullRequestService from "../src/pullRequest/PullRequestService.ts";
import * as HostResources from "../src/resourceTelemetry/HostResources.ts";
import * as ResourceTelemetry from "../src/resourceTelemetry/ResourceTelemetry.ts";
import * as ReviewService from "../src/review/ReviewService.ts";
import * as ScheduledTasks from "../src/scheduledTasks/ScheduledTaskService.ts";
import * as SecretCheck from "../src/secrets/SecretCheck.ts";
import * as SecretRequests from "../src/secrets/SecretRequests.ts";
import * as ServerLifecycleEvents from "../src/serverLifecycleEvents.ts";
import * as ServerRuntimeStartup from "../src/serverRuntimeStartup.ts";
import * as ServerSettings from "../src/serverSettings.ts";
import * as SourceControlDiscovery from "../src/sourceControl/SourceControlDiscovery.ts";
import * as SourceControlRepositoryService from "../src/sourceControl/SourceControlRepositoryService.ts";
import * as SourceControlSignIn from "../src/sourceControl/SourceControlSignIn.ts";
import * as BuiltInDrivers from "../src/sourceControl/builtInDrivers.ts";
import * as StorageCleanup from "../src/storageCleanup.ts";
import * as AnalyticsService from "../src/telemetry/AnalyticsService.ts";
import * as TerminalManager from "../src/terminal/Manager.ts";
import * as TextGenerators from "../src/textGeneration/TextGenerators.ts";
import * as TriageService from "../src/triage/TriageService.ts";
import * as UsageLimitSources from "../src/usage/UsageLimitSources.ts";
import * as UsageService from "../src/usage/UsageService.ts";
import * as WrappedService from "../src/wrapped/WrappedService.ts";
import * as VcsProcess from "../src/vcs/VcsProcess.ts";
import * as VcsProvisioningService from "../src/vcs/VcsProvisioningService.ts";
import * as VcsStatusBroadcaster from "../src/vcs/VcsStatusBroadcaster.ts";
import * as WorkflowRuntime from "../src/workflows/WorkflowRuntime.ts";
import * as Workflows from "../src/workflows/Workflows.ts";
import * as HomeWidgets from "../src/homeWidgets.ts";
import * as TaskFolders from "../src/workspace/TaskFolders.ts";
import * as WorkspaceEntries from "../src/workspace/WorkspaceEntries.ts";
import * as WorkspaceFileSystem from "../src/workspace/WorkspaceFileSystem.ts";
import * as WorkspaceFolders from "../src/workspace/WorkspaceFolders.ts";
import * as WorkspacePaths from "../src/workspace/WorkspacePaths.ts";
import { ThreadWorktreeRestore } from "../src/workspace/restoreMissingWorktree.ts";
import * as AuthSessions from "../src/persistence/AuthSessions.ts";
import * as DeviceHubProxy from "../src/device/DeviceHubProxy.ts";
import * as GitVcsDriver from "../src/vcs/GitVcsDriver.ts";
import * as IssueLinks from "../src/issueLinks/IssueLinks.ts";
import * as ForkIssueService from "../src/issues/IssueService.ts";
import * as PendingRequestService from "../src/childThreads/PendingRequestService.ts";
import * as ServerBrowserStream from "../src/preview/ServerBrowserStream.ts";
import * as RemoteDelegation from "../src/peer/RemoteDelegation.ts";
import * as ResetRedemptions from "../src/prism/ResetRedemptions.ts";
import * as SpectrumReportService from "../src/spectrum/ReportService.ts";
import * as VcsDriverRegistry from "../src/vcs/VcsDriverRegistry.ts";

const unusedEffect = Effect.die("unused");
const unusedMethod = () => unusedEffect;
const unusedStream = Stream.die("unused");
const unusedStreamMethod = () => unusedStream;

const makeAcpRegistryRuntimeCoordinator = (
  overrides: Partial<AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator["Service"]> = {},
): AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator["Service"] =>
  AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator.of({
    withForegroundStartup: unusedMethod,
    runBackgroundProbe: unusedMethod,
    withSessionMutation: unusedMethod,
    clearAvailableCommands: unusedMethod,
    publishAvailableCommands: unusedMethod,
    getAvailableCommands: unusedMethod,
    watchAvailableCommands: unusedMethod,
    clearLiveConfiguration: unusedMethod,
    clearLiveConfigurationIfRevision: unusedMethod,
    publishLiveConfiguration: unusedMethod,
    getLiveConfiguration: unusedMethod,
    getLiveConfigurationWithRevision: unusedMethod,
    watchLiveConfiguration: unusedMethod,
    requestUrlAuthentication: unusedMethod,
    acceptUrlAuthentication: unusedMethod,
    getUrlAuthAction: unusedMethod,
    watchUrlAuthAction: unusedMethod,
    ...overrides,
  });

const makeAcpRegistryCatalog = (
  overrides: Partial<AcpRegistrySupport.AcpRegistryCatalog["Service"]> = {},
): AcpRegistrySupport.AcpRegistryCatalog["Service"] =>
  AcpRegistrySupport.AcpRegistryCatalog.of({
    search: unusedMethod,
    prepare: unusedMethod,
    refreshIndex: unusedMethod,
    invalidateIndex: unusedMethod,
    inspect: unusedMethod,
    resolve: unusedMethod,
    uninstallManagedBinary: unusedMethod,
    ...overrides,
  });

const makeAgentSessionImporter = (
  overrides: Partial<AgentSessionImporter.AgentSessionImporter["Service"]> = {},
): AgentSessionImporter.AgentSessionImporter["Service"] =>
  AgentSessionImporter.AgentSessionImporter.of({
    importRecentAgentThreads: unusedMethod,
    importNativeHistory: unusedMethod,
    ...overrides,
  });

export const makeAnalyticsService = (
  overrides: Partial<AnalyticsService.AnalyticsService["Service"]> = {},
): AnalyticsService.AnalyticsService["Service"] =>
  AnalyticsService.AnalyticsService.of({
    record: unusedMethod,
    status: Effect.succeed({ effectiveTier: "off", configuredTier: "off" }),
    statusChanges: Stream.empty,
    recordError: unusedMethod,
    setTier: unusedMethod,
    flush: unusedEffect,
    recordOwners: unusedMethod,
    watchOwners: unusedMethod,
    ...overrides,
  });

const makeDirectEndpoints = (
  overrides: Partial<DirectEndpoints.DirectEndpoints["Service"]> = {},
): DirectEndpoints.DirectEndpoints["Service"] =>
  DirectEndpoints.DirectEndpoints.of({
    resolveAvailable: unusedMethod,
    resolve: unusedMethod,
    subscribeChanges: Effect.succeed(Stream.never),
    ...overrides,
  });

const makeEnvironmentAuth = (
  overrides: Partial<EnvironmentAuth.EnvironmentAuth["Service"]> = {},
): EnvironmentAuth.EnvironmentAuth["Service"] =>
  EnvironmentAuth.EnvironmentAuth.of({
    getDescriptor: unusedMethod,
    getSessionState: unusedMethod,
    createBrowserSession: unusedMethod,
    exchangeBootstrapCredentialForAccessToken: unusedMethod,
    renewAccessToken: unusedMethod,
    createPairingLink: unusedMethod,
    issueConnectCredential: unusedMethod,
    approveConnectDevice: unusedMethod,
    connectRequestsShowingCode: unusedMethod,
    connectDevicesShowingCode: unusedMethod,
    listConnectDevices: unusedMethod,
    revokeConnectDevice: unusedMethod,
    issuePairingCredential: unusedMethod,
    issueStartupPairingCredential: unusedMethod,
    listPairingLinks: unusedMethod,
    revokePairingLink: unusedMethod,
    issueSession: unusedMethod,
    listSessions: unusedMethod,
    revokeSession: unusedMethod,
    listClientSessions: unusedMethod,
    revokeClient: unusedMethod,
    revokeClientSession: unusedMethod,
    revokeOtherClientSessions: unusedMethod,
    authenticateHttpRequest: unusedMethod,
    authenticateWebSocketUpgrade: unusedMethod,
    issueWebSocketTicket: unusedMethod,
    issueStartupPairingUrl: unusedMethod,
    authenticateMcpClient: unusedMethod,
    revokeMcpClientToken: unusedMethod,
    otherSessionRevocationCount: unusedEffect,
    issueMcpClientSession: unusedMethod,
    consumeMcpApprovalCode: unusedMethod,
    // Fork: session renewal enrollments and session people.
    listRenewalEnrollments: unusedMethod,
    approveRenewalEnrollment: unusedMethod,
    rejectRenewalEnrollment: unusedMethod,
    setClientSessionPerson: unusedMethod,
    ...overrides,
  });

const makeExternalLauncher = (
  overrides: Partial<ExternalLauncher.ExternalLauncher["Service"]> = {},
): ExternalLauncher.ExternalLauncher["Service"] =>
  ExternalLauncher.ExternalLauncher.of({
    resolveAvailableEditors: unusedMethod,
    resolveFileManagerRevealKind: unusedMethod,
    resolveSettledAvailableEditors: unusedMethod,
    resolveSettledFileManagerRevealKind: unusedMethod,
    launchBrowser: unusedMethod,
    launchEditor: unusedMethod,
    ...overrides,
  });

export const makeGitWorkflowService = (
  overrides: Partial<GitWorkflowService.GitWorkflowService["Service"]> = {},
): GitWorkflowService.GitWorkflowService["Service"] =>
  GitWorkflowService.GitWorkflowService.of({
    removeKeepingHead: unusedMethod,
    findSavedWorktreeHead: unusedMethod,
    forgetWorktreeHead: unusedMethod,
    prepareWorktreeCheckout: unusedMethod,
    repositoryRoot: unusedMethod,
    hasCommit: unusedMethod,
    hasRefNamed: unusedMethod,
    status: unusedMethod,
    localStatus: unusedMethod,
    currentBranch: unusedMethod,
    upstreamDivergence: unusedMethod,
    remoteStatus: unusedMethod,
    invalidateLocalStatus: unusedMethod,
    invalidateRemoteStatus: unusedMethod,
    readStatusRefreshRefs: unusedMethod,
    readStatusPoll: unusedMethod,
    readRefSnapshot: unusedMethod,
    invalidateStatus: unusedMethod,
    headPath: unusedMethod,
    pullCurrentBranch: unusedMethod,
    autoPullDefaultBranch: unusedMethod,
    runStackedAction: unusedMethod,
    resolvePullRequest: unusedMethod,
    preparePullRequestThread: unusedMethod,
    listRefs: unusedMethod,
    createWorktree: unusedMethod,
    updateWorktreeSubmodules: unusedMethod,
    listLocalBranchNames: unusedMethod,
    fetchRemote: unusedMethod,
    remoteExists: unusedMethod,
    remoteBranchExists: unusedMethod,
    resolvePrimaryRemoteName: unusedMethod,
    resolvePublishedBranchRef: unusedMethod,
    resolveRemoteTrackingCommit: unusedMethod,
    resolveWorktreeBaseRemote: unusedMethod,
    trackingRefPath: unusedMethod,
    findBlockingBranch: unusedMethod,
    holdsDeletedWorktreeHead: unusedMethod,
    restoreDeletedWorktree: unusedMethod,
    fetchWorktreeBaseCommit: unusedMethod,
    resolveDefaultBranchName: unusedMethod,
    removeWorktree: unusedMethod,
    pruneWorktrees: unusedMethod,
    deleteLocalBranch: unusedMethod,
    createRef: unusedMethod,
    switchRef: unusedMethod,
    renameBranch: unusedMethod,
    ...overrides,
  });

export const makeManagedProjectFolders = (
  overrides: Partial<ManagedProjectFolders.ManagedProjectFolders["Service"]> = {},
): ManagedProjectFolders.ManagedProjectFolders["Service"] =>
  ManagedProjectFolders.ManagedProjectFolders.of({
    scratchRoot: unusedEffect,
    settledScratchRoot: unusedEffect,
    relocateScratchProject: Effect.void,
    ensureScratchProject: unusedEffect,
    isScratchProject: unusedMethod,
    folderForThread: unusedMethod,
    namedProjectsRoot: "/unused",
    createNamedProject: unusedMethod,
    ...overrides,
  });

const makePairingGrantStore = (
  overrides: Partial<PairingGrantStore.PairingGrantStore["Service"]> = {},
): PairingGrantStore.PairingGrantStore["Service"] =>
  PairingGrantStore.PairingGrantStore.of({
    issueOneTimeToken: unusedMethod,
    findPendingConnect: unusedMethod,
    recordConnectRequestClient: unusedMethod,
    approveConnectRequest: unusedMethod,
    isConnectDeviceTrusted: unusedMethod,
    trustConnectDevice: unusedMethod,
    listConnectDevices: unusedMethod,
    revokeConnectDevice: unusedMethod,
    revokeConnectDevicesExcept: unusedMethod,
    listActive: unusedMethod,
    streamChanges: unusedStream,
    revoke: unusedMethod,
    consume: unusedMethod,
    ...overrides,
  });

const makeProjectEnrichmentService = (
  overrides: Partial<ProjectEnrichment.ProjectEnrichmentService["Service"]> = {},
): ProjectEnrichment.ProjectEnrichmentService["Service"] =>
  ProjectEnrichment.ProjectEnrichmentService.of({
    peek: unusedMethod,
    request: unusedMethod,
    getAvailable: unusedMethod,
    readRepositoryIdentity: unusedMethod,
    invalidate: unusedMethod,
    refreshRepositoryIdentity: unusedMethod,
    subscribeChanges: unusedEffect,
    ...overrides,
  });

export const makeProjectService = (
  overrides: Partial<ProjectService.ProjectService["Service"]> = {},
): ProjectService.ProjectService["Service"] =>
  ProjectService.ProjectService.of({
    create: unusedMethod,
    bootstrap: unusedMethod,
    update: unusedMethod,
    finishClone: unusedMethod,
    delete: unusedMethod,
    getById: unusedMethod,
    getByWorkspaceRoot: unusedMethod,
    workspaceScanDirectory: unusedMethod,
    snapshot: unusedEffect,
    listPage: unusedMethod,
    getShell: unusedMethod,
    listShells: unusedMethod,
    topologyRevision: unusedEffect,
    // Fork: deleted projects can be restored.
    restore: unusedMethod,
    ...overrides,
  });

export const makeProviderInstanceRegistry = (
  overrides: Partial<ProviderInstanceRegistry.ProviderInstanceRegistry["Service"]> = {},
): ProviderInstanceRegistry.ProviderInstanceRegistry["Service"] =>
  ProviderInstanceRegistry.ProviderInstanceRegistry.of({
    getInstance: unusedMethod,
    listInstances: unusedEffect,
    listUnavailable: unusedEffect,
    streamChanges: unusedStream,
    subscribeChanges: unusedEffect,
    ...overrides,
  });

const makeRemoteOpenTargets = (
  overrides: Partial<RemoteOpenTargets.RemoteOpenTargets["Service"]> = {},
): RemoteOpenTargets.RemoteOpenTargets["Service"] =>
  RemoteOpenTargets.RemoteOpenTargets.of({
    resolveTargets: unusedMethod,
    resolveSettledTargets: unusedMethod,
    ...overrides,
  });

const makeServerBrowser = (
  overrides: Partial<ServerBrowser.ServerBrowser["Service"]> = {},
): ServerBrowser.ServerBrowser["Service"] =>
  ServerBrowser.ServerBrowser.of({
    attachViewer: unusedMethod,
    answerFileChooser: unusedMethod,
    openDownload: unusedMethod,
    clearProfile: unusedMethod,
    profileReporter: unusedEffect,
    // Fork: desktop cookie mirroring.
    mirrorCookies: unusedMethod,
    mirrorResets: unusedStream,
    ...overrides,
  });

export const layerDefaultServerBrowser = Layer.succeed(
  ServerBrowser.ServerBrowser,
  makeServerBrowser(),
);

const makeServerEnvironment = (
  overrides: Partial<ServerEnvironment.ServerEnvironment["Service"]> = {},
): ServerEnvironment.ServerEnvironment["Service"] =>
  ServerEnvironment.ServerEnvironment.of({
    getEnvironmentId: unusedEffect,
    getDescriptor: unusedEffect,
    ...overrides,
  });

export const makeSessionStore = (
  overrides: Partial<SessionStore.SessionStore["Service"]> = {},
): SessionStore.SessionStore["Service"] =>
  SessionStore.SessionStore.of({
    verifyActive: unusedMethod,
    readConnectApproval: unusedMethod,
    cookieName: "config-test",
    legacyCookieName: undefined,
    issue: unusedMethod,
    renew: unusedMethod,
    verify: unusedMethod,
    extend: unusedMethod,
    issueWebSocketToken: unusedMethod,
    verifyWebSocketToken: unusedMethod,
    listActive: unusedMethod,
    streamChanges: unusedStream,
    awaitInvalidation: unusedMethod,
    revoke: unusedMethod,
    revokeAllExcept: unusedMethod,
    proofKeyThumbprintOf: unusedMethod,
    revokeByProofKey: unusedMethod,
    markConnected: unusedMethod,
    markDisconnected: unusedMethod,
    // Fork: MCP OAuth, session renewal, viewer tokens and session people.
    issueMcpOAuthTokens: unusedMethod,
    refreshMcpOAuthToken: unusedMethod,
    renewSession: unusedMethod,
    issueViewerToken: unusedMethod,
    authenticateViewerToken: unusedMethod,
    admitViewerToken: unusedMethod,
    verifyViewerToken: unusedMethod,
    awaitViewerInvalidation: unusedMethod,
    closeViewer: unusedMethod,
    getPerson: unusedMethod,
    setPerson: unusedMethod,
    ...overrides,
  });

const makeTaskFolders = (
  overrides: Partial<TaskFolders.TaskFolders["Service"]> = {},
): TaskFolders.TaskFolders["Service"] =>
  TaskFolders.TaskFolders.of({
    plan: unusedMethod,
    create: unusedMethod,
    createForProjectFolder: unusedMethod,
    addRepository: unusedMethod,
    find: unusedMethod,
    remove: unusedMethod,
    removeWorktree: unusedMethod,
    worktreeThreadIds: unusedMethod,
    renameBranch: unusedMethod,
    restore: unusedMethod,
    layoutCommands: unusedMethod,
    ...overrides,
  });

const makeThreadManagementService = (
  overrides: Partial<ThreadManagement.ThreadManagementService["Service"]> = {},
): ThreadManagement.ThreadManagementService["Service"] =>
  ThreadManagement.ThreadManagementService.of({
    hasAcceptedReceipt: unusedMethod,
    streamReactorEvents: unusedStreamMethod,
    searchThreadStream: unusedStreamMethod,
    searchThread: unusedMethod,
    ensureLegacyTranscript: unusedMethod,
    dispatch: unusedMethod,
    getThreadHistoryPage: unusedMethod,
    getTimelinePage: unusedMethod,
    getMessageCount: unusedMethod,
    getRunCount: unusedMethod,
    getMessagesById: unusedMethod,
    outboundMessages: unusedEffect,
    inboundMessages: unusedEffect,
    getTurnItem: unusedMethod,
    getThreadRecords: unusedMethod,
    getWorkspaceMoveBlocker: unusedMethod,
    hasUnsettledCheckpointCapture: unusedMethod,
    hasUnreadSteer: unusedMethod,
    awaitActiveSteerDelivery: unusedMethod,
    getThreadProjection: unusedMethod,
    getCheckpointContext: unusedMethod,
    getThreadSnapshot: unusedMethod,
    getThreadTranscript: unusedMethod,
    getThreadSnapshotWindow: unusedMethod,
    getProjectThreadRecords: unusedMethod,
    getAgentAwarenessSnapshot: unusedMethod,
    getShellSnapshot: unusedMethod,
    listActiveSubagentThreadIds: unusedMethod,
    countThreads: unusedMethod,
    listActiveShellIndex: unusedMethod,
    listActiveThreadPage: unusedMethod,
    listOlderSettledThreads: unusedMethod,
    readShellSnapshot: unusedMethod,
    getThreadShell: unusedMethod,
    listAppOwnedChildThreadIds: unusedMethod,
    findAppOwnedTaskThreadId: unusedMethod,
    getThreadLinkMetadata: unusedMethod,
    getThreadTitles: unusedMethod,
    listProjectThreads: unusedMethod,
    sendToThread: unusedMethod,
    getThreadIdsMovingWith: unusedMethod,
    awaitUserSteer: unusedMethod,
    askCaptainUser: unusedMethod,
    setCaptainStatus: unusedMethod,
    steerQueuedRun: unusedMethod,
    submitRunOutput: unusedMethod,
    assertProviderInstanceEnabled: unusedMethod,
    isProviderInstanceEnabledForProject: unusedMethod,
    hasReceipt: unusedMethod,
    waitForThread: unusedMethod,
    closeAfterRun: unusedMethod,
    closeThread: unusedMethod,
    delegatedWaitState: unusedMethod,
    recoveredQuestionPending: unusedMethod,
    interruptThread: unusedMethod,
    stopWorkflow: unusedMethod,
    forceStopThread: unusedMethod,
    awaitBackgroundTasks: unusedMethod,
    stopDelegatedTasks: unusedMethod,
    getThreadEventSequence: unusedMethod,
    recoverDelegatedTask: unusedMethod,
    cancelDelegatedTask: unusedMethod,
    delegatedTaskResultPending: unusedMethod,
    streamStoredEventsFrom: unusedStreamMethod,
    streamDomainEvents: unusedStream,
    streamDomainEventsFrom: unusedStreamMethod,
    // Fork: restart cuts, run recovery reads, receipt lookup and the agent link lock.
    readRestartCutView: unusedMethod,
    readRunRecovery: unusedMethod,
    receiptThreadId: unusedMethod,
    recordRestartCutDecline: unusedMethod,
    withAgentLinkLock: unusedMethod,
    ...overrides,
  });

const makeUsageLimitSources = (
  overrides: Partial<UsageLimitSources.UsageLimitSources["Service"]> = {},
): UsageLimitSources.UsageLimitSources["Service"] =>
  UsageLimitSources.UsageLimitSources.of({
    current: unusedEffect,
    streamChanges: unusedStream,
    refresh: unusedEffect,
    consumeResetCredit: unusedMethod,
    ...overrides,
  });

const makeVcsProcess = (
  overrides: Partial<VcsProcess.VcsProcess["Service"]> = {},
): VcsProcess.VcsProcess["Service"] =>
  VcsProcess.VcsProcess.of({
    run: unusedMethod,
    ...overrides,
  });

const makeVcsStatusBroadcaster = (
  overrides: Partial<VcsStatusBroadcaster.VcsStatusBroadcaster["Service"]> = {},
): VcsStatusBroadcaster.VcsStatusBroadcaster["Service"] =>
  VcsStatusBroadcaster.VcsStatusBroadcaster.of({
    streamBranchStatus: unusedStreamMethod,
    refreshBranchStatus: unusedMethod,
    streamBranchChanges: unusedStream,
    getStatus: unusedMethod,
    refreshLocalStatus: unusedMethod,
    refreshAfterCheckout: unusedMethod,
    refreshStatus: unusedMethod,
    refreshPullRequestStatus: unusedMethod,
    streamStatus: unusedStreamMethod,
    ...overrides,
  });

// Build the production RPC layer; unrelated capabilities die if a test calls them unexpectedly.
export const layerWsRpcTestDefaults = Layer.mergeAll(
  ModelManifest.layerTest,
  PortScanner.layerTest,
  ProviderInstanceRegistry.layerEmpty,
  ProviderRegistry.layerEmpty,
  ServerLifecycleEvents.layer,
  WorktreeSetupTracker.layer,
  ThreadViewers.layer,
  McpProviderSessions.layer,
  Layer.succeed(Workflows.Workflows, Workflows.disabled),
  FeatureFlags.layerTest(),
  Layer.succeed(
    AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator,
    makeAcpRegistryRuntimeCoordinator(),
  ),
  Layer.succeed(
    AcpRegistrySessions.AcpRegistrySessions,
    AcpRegistrySessions.AcpRegistrySessions.of({
      project: unusedMethod,
      sessionManager: unusedMethod,
      findOwner: unusedMethod,
      listSessions: unusedMethod,
      deleteSession: unusedMethod,
      importSession: unusedMethod,
    }),
  ),
  Layer.succeed(AcpRegistrySupport.AcpRegistryCatalog, makeAcpRegistryCatalog()),
  Layer.succeed(AgentSessionImporter.AgentSessionImporter, makeAgentSessionImporter()),
  Layer.succeed(
    AgentSessionScanner.AgentSessionScanner,
    AgentSessionScanner.AgentSessionScanner.of({
      scan: unusedEffect,
      recentThreads: unusedStreamMethod,
    }),
  ),
  Layer.succeed(AnalyticsService.AnalyticsService, makeAnalyticsService()),
  Layer.succeed(
    AntigravityInstallation.AntigravityInstallation,
    AntigravityInstallation.AntigravityInstallation.of({
      managedDirectory: "/unused",
      supported: true,
      resolve: unusedMethod,
      acquire: unusedMethod,
      compatibility: unusedMethod,
      resolveCompatiblePath: unusedMethod,
      start: unusedEffect,
      cancel: unusedMethod,
      state: unusedEffect,
      changes: unusedStream,
      latestVersion: unusedEffect,
      latestVersionChanges: unusedStream,
      checkForUpdate: unusedEffect,
      fetchChannelVersion: unusedEffect,
      invalidateUpdateCheck: unusedEffect,
      remove: unusedMethod,
    }),
  ),
  Layer.succeed(
    BackgroundPolicy.BackgroundPolicy,
    BackgroundPolicy.BackgroundPolicy.of({
      reportClientActivity: unusedMethod,
      removeRpcClient: () => Effect.void,
      snapshot: unusedEffect,
      shouldRunScopeWork: unusedMethod,
      shouldRunOpportunisticWork: unusedEffect,
      shouldRunHostWork: unusedEffect,
    }),
  ),
  Layer.succeed(
    BuiltInDrivers.SourceControlDrivers,
    BuiltInDrivers.SourceControlDrivers.of({
      kinds: [],
      get: unusedMethod,
      loaded: () => [],
    }),
  ),
  Layer.succeed(
    CheckpointDiffQuery.CheckpointDiffQuery,
    CheckpointDiffQuery.CheckpointDiffQuery.of({
      getTurnDiff: unusedMethod,
      getFullThreadDiff: unusedMethod,
    }),
  ),
  Layer.succeed(
    CodexInstallation.CodexInstallation,
    CodexInstallation.CodexInstallation.of({
      managedDirectory: "/unused",
      resolve: unusedMethod,
      acquire: unusedMethod,
      compatibility: unusedMethod,
      start: unusedEffect,
      cancel: unusedMethod,
      state: unusedEffect,
      changes: unusedStream,
      checkForUpdate: unusedEffect,
      remove: unusedMethod,
    }),
  ),
  Layer.succeed(
    CommandOutputHub.CommandOutputHub,
    CommandOutputHub.CommandOutputHub.of({
      append: unusedMethod,
      finish: unusedMethod,
      withLiveOutput: unusedMethod,
      subscribe: unusedStreamMethod,
    }),
  ),
  Layer.succeed(
    DatabaseStorage.DatabaseStorage,
    DatabaseStorage.DatabaseStorage.of({
      reclaim: unusedEffect,
      status: unusedStream,
      requestReclaim: unusedEffect,
    }),
  ),
  Layer.succeed(
    DeviceService.DeviceService,
    DeviceService.DeviceService.of({
      testHost: unusedMethod,
      easAccount: unusedMethod,
      simlockIdentity: unusedMethod,
      agentTarget: unusedMethod,
      agentLauncher: unusedMethod,
      state: unusedEffect,
      subscribe: unusedEffect,
      configure: unusedMethod,
      list: unusedEffect,
      updateTool: unusedMethod,
      inspect: unusedEffect,
      retryHost: unusedMethod,
      open: unusedMethod,
      close: unusedMethod,
      stopLocalHelpers: Effect.void,
      shutdown: unusedMethod,
      detail: unusedMethod,
      action: unusedMethod,
      screenshot: unusedMethod,
      locateDevice: unusedMethod,
      locateSession: unusedMethod,
      readiness: unusedMethod,
      readinessIfSupported: unusedMethod,
      agentReadinessIfSupported: unusedMethod,
      currentReadiness: unusedMethod,
      sessionsForThread: unusedMethod,
      agentClaims: unusedMethod,
      releaseIdleClaim: unusedMethod,
      // Fork: device command catalog, agent sessions, viewers and Android mirrors.
      agentCli: unusedEffect,
      checkCommandAccess: unusedMethod,
      commandCatalog: unusedMethod,
      executeCommand: unusedMethod,
      closeIdleAgentSessions: unusedMethod,
      retryPendingAndroidMirrors: unusedMethod,
      hasPendingAndroidMirrorCleanup: unusedMethod,
      authorizeViewer: unusedMethod,
    }),
  ),
  Layer.succeed(DirectEndpoints.DirectEndpoints, makeDirectEndpoints()),
  Layer.succeed(EnvironmentAuth.EnvironmentAuth, makeEnvironmentAuth()),
  Layer.succeed(
    EnvironmentTheme.EnvironmentThemeService,
    EnvironmentTheme.EnvironmentThemeService.of({
      current: unusedEffect,
      read: unusedMethod,
      apply: unusedMethod,
      streamChanges: unusedStream,
    }),
  ),
  Layer.succeed(ExternalLauncher.ExternalLauncher, makeExternalLauncher()),
  Layer.succeed(
    FeedbackStore.FeedbackStore,
    FeedbackStore.FeedbackStore.of({
      store: unusedMethod,
      showCard: unusedMethod,
      answer: unusedMethod,
    }),
  ),
  Layer.succeed(GitWorkflowService.GitWorkflowService, makeGitWorkflowService()),
  Layer.succeed(
    GuestShareService.GuestShareService,
    GuestShareService.GuestShareService.of({
      create: unusedMethod,
      redeem: unusedMethod,
      check: unusedMethod,
      submit: unusedMethod,
      stream: unusedMethod,
      render: unusedMethod,
      item: unusedMethod,
      history: unusedMethod,
      commandOutput: unusedMethod,
      attachment: unusedMethod,
      media: unusedMethod,
    }),
  ),
  Layer.succeed(
    HostResources.HostResources,
    HostResources.HostResources.of({
      read: unusedEffect,
      pressure: unusedStream,
      readPressure: unusedEffect,
    }),
  ),
  Layer.succeed(
    IssueService.IssueService,
    IssueService.IssueService.of({
      list: unusedMethod,
      summaries: unusedMethod,
      detail: unusedMethod,
      linkMetadata: unusedMethod,
      comments: unusedMethod,
      templates: unusedMethod,
      candidates: unusedMethod,
      create: unusedMethod,
      comment: unusedMethod,
      update: unusedMethod,
      setState: unusedMethod,
      react: unusedMethod,
      projectScope: unusedMethod,
      resolveUrl: unusedMethod,
    }),
  ),
  Layer.succeed(
    IssueTrackerConnections.IssueTrackerConnections,
    IssueTrackerConnections.IssueTrackerConnections.of({
      list: unusedEffect,
      connect: unusedMethod,
      bindProject: unusedMethod,
    }),
  ),
  Layer.succeed(ManagedProjectFolders.ManagedProjectFolders, makeManagedProjectFolders()),
  Layer.succeed(
    McpAppRequests.McpAppRequests,
    McpAppRequests.McpAppRequests.of({
      callTool: unusedMethod,
      toolInfo: unusedMethod,
      readResource: unusedMethod,
      updateModelContext: unusedMethod,
    }),
  ),
  Layer.succeed(
    McpSignIn.McpSignIn,
    McpSignIn.McpSignIn.of({
      start: unusedMethod,
      complete: unusedMethod,
      gatewayServers: unusedMethod,
      serverIcons: unusedEffect,
      gatewaySignInStart: unusedMethod,
      gatewaySignInComplete: unusedMethod,
      gatewaySignOut: unusedMethod,
      saveServer: unusedMethod,
    }),
  ),
  Layer.succeed(
    NativeChildWorkQuery.NativeChildWorkQuery,
    NativeChildWorkQuery.NativeChildWorkQuery.of({
      getNativeChildWork: unusedMethod,
    }),
  ),
  Layer.succeed(
    NpmRelease.NpmRelease,
    NpmRelease.NpmRelease.of({
      get: unusedMethod,
    }),
  ),
  Layer.succeed(
    Orchestrator.OrchestratorV2,
    Orchestrator.OrchestratorV2.of({
      hasOtherProjectFolderRun: unusedMethod,
      listIdleAppOwnedChildThreadIds: unusedMethod,
      closeThreadIfUnchanged: unusedMethod,
      delegatedWaitState: unusedMethod,
      recoveredQuestionPending: unusedMethod,
      awaitRunInterrupt: unusedMethod,
      streamReactorEvents: unusedStreamMethod,
      resumeQueuedRuns: unusedEffect,
      recoverDelegatedTasks: unusedEffect,
      recoverDelegatedTask: unusedMethod,
      cancelDelegatedTask: unusedMethod,
      delegatedTaskResultPending: unusedMethod,
      interruptRunFollowingRestart: unusedMethod,
      restartContinuationPending: unusedMethod,
      awaitRestartContinuation: unusedMethod,
      dispatch: unusedMethod,
      autoArmLimitRecovery: unusedMethod,
      searchThreadStream: unusedStreamMethod,
      searchThread: unusedMethod,
      getThreadHistoryPage: unusedMethod,
      getTimelinePage: unusedMethod,
      getMessageCount: unusedMethod,
      getRunCount: unusedMethod,
      getMessagesById: unusedMethod,
      getTranscriptByteFloor: unusedMethod,
      outboundMessages: unusedEffect,
      inboundMessages: unusedEffect,
      getTurnItem: unusedMethod,
      getThreadRecords: unusedMethod,
      getWorkspaceMoveBlocker: unusedMethod,
      getThreadIdsMovingWith: unusedMethod,
      hasUnsettledCheckpointCapture: unusedMethod,
      hasUnreadSteer: unusedMethod,
      awaitActiveSteerDelivery: unusedMethod,
      listAppOwnedChildThreadIds: unusedMethod,
      findAppOwnedTaskThreadId: unusedMethod,
      getThreadProjection: unusedMethod,
      getCheckpointContext: unusedMethod,
      getThreadSnapshot: unusedMethod,
      getThreadSnapshotWindow: unusedMethod,
      getPullRequestSnapshot: unusedMethod,
      getAgentAwarenessSnapshot: unusedMethod,
      getShellSnapshot: unusedMethod,
      listActiveSubagentThreadIds: unusedMethod,
      countThreads: unusedMethod,
      listActiveShellIndex: unusedMethod,
      listActiveThreadPage: unusedMethod,
      listActiveThreads: unusedMethod,
      listOlderSettledThreads: unusedMethod,
      readShellSnapshot: unusedMethod,
      getThreadShell: unusedMethod,
      findGuestShareThreadId: unusedMethod,
      listGuestShares: unusedMethod,
      getThreadLinkMetadata: unusedMethod,
      getThreadTitles: unusedMethod,
      getThreadEventSequence: unusedMethod,
      streamStoredEventsFrom: unusedStreamMethod,
      streamDomainEvents: unusedStream,
      streamDomainEventsFrom: unusedStreamMethod,
      // Fork: restart cuts and delegated task questions.
      readRestartCutView: unusedMethod,
      reconcileDelegatedTaskQuestion: unusedMethod,
      recordRestartCutDecline: unusedMethod,
    }),
  ),
  Layer.succeed(
    OtlpEndpointCheck.OtlpEndpointCheck,
    OtlpEndpointCheck.OtlpEndpointCheck.of({
      check: unusedMethod,
    }),
  ),
  Layer.succeed(PairingGrantStore.PairingGrantStore, makePairingGrantStore()),
  Layer.succeed(
    PeerClientPairing.PeerClientPairing,
    PeerClientPairing.PeerClientPairing.of({
      request: unusedMethod,
      requestForLink: unusedMethod,
    }),
  ),
  Layer.succeed(
    PeerLinkRequests.PeerLinkRequests,
    PeerLinkRequests.PeerLinkRequests.of({
      request: unusedMethod,
      answer: unusedMethod,
    }),
  ),
  Layer.succeed(
    PeerLinks.PeerLinks,
    PeerLinks.PeerLinks.of({
      link: unusedMethod,
      linkUnlessLinked: unusedMethod,
      list: unusedEffect,
      names: unusedEffect,
      summary: unusedMethod,
      get: unusedMethod,
      unlink: unusedMethod,
      resolve: unusedMethod,
      recordOutcome: unusedMethod,
      recordExpiry: unusedMethod,
    }),
  ),
  Layer.succeed(
    PeerThreadRelay.PeerThreadRelay,
    PeerThreadRelay.PeerThreadRelay.of({
      subscribe: unusedStreamMethod,
      historyPage: unusedMethod,
      item: unusedMethod,
    }),
  ),
  Layer.succeed(
    ProcessDiagnostics.ProcessDiagnostics,
    ProcessDiagnostics.ProcessDiagnostics.of({
      read: unusedEffect,
      signal: unusedMethod,
    }),
  ),
  Layer.succeed(
    ProcessResourceMonitor.ProcessResourceMonitor,
    ProcessResourceMonitor.ProcessResourceMonitor.of({
      readHistory: unusedMethod,
    }),
  ),
  Layer.succeed(
    ProjectCloneTracker.ProjectCloneTracker,
    ProjectCloneTracker.ProjectCloneTracker.of({
      start: unusedMethod,
      cancel: unusedMethod,
      retry: unusedMethod,
      discard: unusedMethod,
      get: unusedMethod,
      stream: unusedStream,
    }),
  ),
  Layer.succeed(ProjectEnrichment.ProjectEnrichmentService, makeProjectEnrichmentService()),
  Layer.succeed(
    ProjectFaviconResolver.ProjectFaviconResolver,
    ProjectFaviconResolver.ProjectFaviconResolver.of({
      resolvePath: unusedMethod,
      invalidate: unusedMethod,
    }),
  ),
  Layer.succeed(ProjectService.ProjectService, makeProjectService()),
  Layer.succeed(
    ProjectSetupScriptRunner.ProjectSetupScriptRunner,
    ProjectSetupScriptRunner.ProjectSetupScriptRunner.of({
      runForThread: unusedMethod,
    }),
  ),
  Layer.succeed(
    ProviderAuthService.ProviderAuthService,
    ProviderAuthService.ProviderAuthService.of({
      reconnectProfile: unusedMethod,
      importProfile: unusedMethod,
      start: unusedMethod,
      complete: unusedMethod,
      respond: unusedMethod,
      cancel: unusedMethod,
      removeMethod: unusedMethod,
      logout: unusedMethod,
      subscribe: unusedStreamMethod,
      tryHandlePromptCommand: unusedMethod,
    }),
  ),
  Layer.succeed(
    ProviderInstallation.ProviderInstallation,
    ProviderInstallation.ProviderInstallation.of({
      start: unusedMethod,
      cancel: unusedMethod,
      subscribe: unusedStreamMethod,
      remove: unusedMethod,
    }),
  ),
  Layer.succeed(
    ProviderLatestVersions.ProviderLatestVersions,
    ProviderLatestVersions.ProviderLatestVersions.of({
      cached: unusedMethod,
      lastKnown: unusedMethod,
      invalidate: unusedMethod,
      invalidateAll: unusedEffect,
    }),
  ),
  Layer.succeed(
    ProviderMaintenanceRunner.ProviderMaintenanceRunner,
    ProviderMaintenanceRunner.ProviderMaintenanceRunner.of({
      updateProvider: unusedMethod,
    }),
  ),
  Layer.succeed(
    ProviderSessionManager.ProviderSessionManagerV2,
    ProviderSessionManager.ProviderSessionManagerV2.of({
      shutdown: unusedEffect,
      open: unusedMethod,
      getOrReopen: unusedMethod,
      checkCompatible: unusedMethod,
      get: unusedMethod,
      isLive: unusedMethod,
      close: unusedMethod,
      closeInstance: unusedMethod,
      release: unusedMethod,
      detach: unusedMethod,
      holdForTurnStart: unusedMethod,
      releaseUnlessBusy: unusedMethod,
      otherWorkingThreads: unusedMethod,
      forgetLoadedProviderThread: unusedMethod,
      subscribePromptSuggestion: unusedStreamMethod,
    }),
  ),
  Layer.succeed(
    PullRequestReviewGuideService.PullRequestReviewGuideService,
    PullRequestReviewGuideService.PullRequestReviewGuideService.of({
      get: unusedMethod,
      generate: unusedMethod,
    }),
  ),
  Layer.succeed(
    PullRequestService.PullRequestService,
    PullRequestService.PullRequestService.of({
      list: unusedMethod,
      respondToThread: unusedMethod,
      listStats: unusedMethod,
      filterOptions: unusedMethod,
      routing: unusedMethod,
      routingIdentity: unusedMethod,
      withRoutingCredential: unusedMethod,
      summary: unusedMethod,
      batchesReads: unusedMethod,
      mergeLandsStack: unusedMethod,
      stack: unusedMethod,
      linkStack: unusedMethod,
      subscribeMerges: unusedEffect,
      subscribeStateChanges: unusedEffect,
      reportState: unusedMethod,
      subscribeRefreshes: unusedStream,
      subscribeRefreshEvents: unusedStream,
      subscribeLinkedThreadRefreshes: unusedStream,
      notifyLinkedThreadsChanged: unusedEffect,
      refreshAfterTurn: unusedMethod,
      withSharedProjectReads: unusedMethod,
      detail: unusedMethod,
      preview: unusedMethod,
      checks: unusedMethod,
      pollsChecks: () => false,
      artifacts: unusedMethod,
      watchFingerprint: unusedMethod,
      activity: unusedMethod,
      changes: unusedMethod,
      servesProject: unusedMethod,
      addressedProject: unusedMethod,
      threadComments: unusedMethod,
      diff: unusedMethod,
      diffFileContents: unusedMethod,
      filesViewed: unusedMethod,
      setFilesViewed: unusedMethod,
      changeBreakdown: unusedMethod,
      runAction: unusedMethod,
      checkLogs: unusedMethod,
      rerunChecks: unusedMethod,
      update: unusedMethod,
      comment: unusedMethod,
      updateComment: unusedMethod,
      submitReview: unusedMethod,
      replyToThread: unusedMethod,
      setThreadResolution: unusedMethod,
      setReaction: unusedMethod,
      reviewerCandidates: unusedMethod,
      requestReviewers: unusedMethod,
      labelCandidates: unusedMethod,
      setLabels: unusedMethod,
      invalidate: unusedMethod,
    }),
  ),
  Layer.succeed(
    PullRequestSyncReactor.PullRequestSyncReactor,
    PullRequestSyncReactor.PullRequestSyncReactor.of({
      start: unusedMethod,
      drain: unusedEffect,
      requestSync: unusedMethod,
    }),
  ),
  Layer.succeed(
    RelayClient.RelayClient,
    RelayClient.RelayClient.of({
      resolve: unusedEffect,
      install: unusedEffect,
      installWithProgress: unusedMethod,
      pruneManagedVersions: unusedEffect,
    }),
  ),
  Layer.succeed(RemoteOpenTargets.RemoteOpenTargets, makeRemoteOpenTargets()),
  Layer.succeed(
    RepositoryIdentityResolver.RepositoryIdentityResolver,
    RepositoryIdentityResolver.RepositoryIdentityResolver.of({
      resolve: unusedMethod,
    }),
  ),
  Layer.succeed(
    ResourceTelemetry.ResourceTelemetry,
    ResourceTelemetry.ResourceTelemetry.of({
      latest: unusedEffect,
      changes: unusedStream,
      subscribe: unusedEffect,
      readHistory: unusedMethod,
      refresh: unusedEffect,
      retry: unusedEffect,
    }),
  ),
  Layer.succeed(
    ReviewService.ReviewService,
    ReviewService.ReviewService.of({
      getBranchCommits: unusedMethod,
      getDiffPreview: unusedMethod,
      getDiffFileContents: unusedMethod,
    }),
  ),
  Layer.succeed(
    ScheduledTasks.ScheduledTaskService,
    ScheduledTasks.ScheduledTaskService.of({
      list: unusedMethod,
      find: unusedMethod,
      findSettled: unusedMethod,
      subscribeList: unusedStreamMethod,
      upsert: unusedMethod,
      setEnabled: unusedMethod,
      delete: unusedMethod,
      deleteForThread: unusedMethod,
      moveThreadTasks: unusedMethod,
      runNow: unusedMethod,
      rotateWebhookToken: unusedMethod,
      listWebhookDeliveries: unusedMethod,
      getWebhookDelivery: unusedMethod,
      triggerWebhook: unusedMethod,
    }),
  ),
  Layer.succeed(
    SecretCheck.SecretCheck,
    SecretCheck.SecretCheck.of({
      check: unusedMethod,
    }),
  ),
  Layer.succeed(
    SecretRequests.SecretRequests,
    SecretRequests.SecretRequests.of({
      answer: unusedMethod,
      // Fork: saved secrets are read by name and captured values saved directly.
      saved: unusedMethod,
      saveCaptured: unusedMethod,
      consume: unusedMethod,
      saveToFile: unusedMethod,
      savePasted: unusedMethod,
    }),
  ),
  Layer.succeed(
    SecretResolver.SecretResolver,
    SecretResolver.SecretResolver.of({
      read: unusedMethod,
      invalidate: unusedMethod,
      label: unusedMethod,
    }),
  ),
  layerDefaultServerBrowser,
  Layer.succeed(ServerEnvironment.ServerEnvironment, makeServerEnvironment()),
  Layer.succeed(
    ServerRuntimeStartup.ServerRuntimeStartup,
    ServerRuntimeStartup.ServerRuntimeStartup.of({
      awaitCommandReady: unusedEffect,
      markHttpListening: unusedEffect,
      enqueueCommand: unusedMethod,
    }),
  ),
  ServerSelfUpdate.layerRefusedUpdates,
  Layer.mock(WrappedService.WrappedService)({}),
  Layer.succeed(
    ServerSelfUpdate.ServerSelfUpdate,
    ServerSelfUpdate.ServerSelfUpdate.of({
      update: unusedMethod,
      commitDesktopUpdate: unusedMethod,
    }),
  ),
  Layer.succeed(SessionStore.SessionStore, makeSessionStore()),
  Layer.succeed(
    SourceControlDiscovery.SourceControlDiscovery,
    SourceControlDiscovery.SourceControlDiscovery.of({
      discover: unusedEffect,
    }),
  ),
  Layer.succeed(
    SourceControlRepositoryService.SourceControlRepositoryService,
    SourceControlRepositoryService.SourceControlRepositoryService.of({
      lookupRepository: unusedMethod,
      prepareClone: unusedMethod,
      cloneRepository: unusedMethod,
      discardClone: unusedMethod,
      publishRepository: unusedMethod,
      publishHost: unusedMethod,
    }),
  ),
  Layer.succeed(
    SourceControlSignIn.SourceControlSignIn,
    SourceControlSignIn.SourceControlSignIn.of({
      start: unusedMethod,
      wait: unusedMethod,
      cancel: unusedMethod,
      access: unusedMethod,
      starred: unusedMethod,
      star: unusedMethod,
    }),
  ),
  Layer.succeed(
    StorageCleanup.StorageCleanup,
    StorageCleanup.StorageCleanup.of({
      runNow: unusedEffect,
      latestReport: unusedEffect,
      reports: unusedStream,
      drain: unusedEffect,
    }),
  ),
  Layer.succeed(TaskFolders.TaskFolders, makeTaskFolders()),
  Layer.succeed(
    TerminalManager.TerminalManager,
    TerminalManager.TerminalManager.of({
      open: unusedMethod,
      getShell: unusedMethod,
      attachStream: unusedMethod,
      attachOutputStream: unusedStreamMethod,
      observeStream: unusedMethod,
      resyncStream: unusedMethod,
      write: unusedMethod,
      writeAuthorized: unusedMethod,
      resize: unusedMethod,
      clear: unusedMethod,
      close: unusedMethod,
      closeOnSettle: unusedMethod,
      closeIdle: unusedMethod,
      hasActiveSubprocess: unusedMethod,
      subscribe: unusedMethod,
      listMetadata: unusedEffect,
      subscribeMetadata: unusedMethod,
    }),
  ),
  Layer.succeed(
    TextGenerators.TextGenerators,
    TextGenerators.TextGenerators.of({
      runner: unusedMethod,
      listModels: unusedMethod,
    }),
  ),
  Layer.succeed(
    ThreadHandoff.ThreadHandoff,
    ThreadHandoff.ThreadHandoff.of({
      options: unusedMethod,
      propose: unusedMethod,
      start: unusedMethod,
      cancel: unusedMethod,
      adopt: unusedMethod,
      start_: unusedMethod,
      settle: unusedMethod,
    }),
  ),
  Layer.succeed(
    ThreadIssueService.ThreadIssueService,
    ThreadIssueService.ThreadIssueService.of({
      link: unusedMethod,
      unlink: unusedMethod,
      linkedThreads: unusedMethod,
    }),
  ),
  Layer.succeed(
    ThreadLaunchService.ThreadLaunchService,
    ThreadLaunchService.ThreadLaunchService.of({
      launch: unusedMethod,
      admitChild: unusedMethod,
      checkWorktreeBase: unusedMethod,
      isNonGitProject: unusedMethod,
      childWorktreeRepositories: unusedMethod,
      resolveClientWorkspaceStrategy: unusedMethod,
      retryPreparation: unusedMethod,
      prepareRun: unusedMethod,
      // Fork: per-thread MCP configuration and idempotent launches.
      configureMcp: unusedMethod,
      replayOrLaunch: unusedMethod,
    }),
  ),
  Layer.succeed(ThreadManagement.ThreadManagementService, makeThreadManagementService()),
  Layer.succeed(
    ThreadWorkspaceService.ThreadWorkspaceService,
    ThreadWorkspaceService.ThreadWorkspaceService.of({
      moveWorkspace: unusedMethod,
      promote: unusedMethod,
    }),
  ),
  Layer.succeed(
    ThreadWorktreeRestore,
    ThreadWorktreeRestore.of({
      restore: unusedMethod,
      restoreLeased: unusedMethod,
      markSetupPending: unusedMethod,
      pendingSetup: unusedMethod,
      setupDone: unusedMethod,
      runSetupOnce: unusedMethod,
    }),
  ),
  Layer.succeed(
    TriageService.TriageService,
    TriageService.TriageService.of({
      drain: unusedEffect,
      prepare: unusedMethod,
    }),
  ),
  Layer.succeed(UsageLimitSources.UsageLimitSources, makeUsageLimitSources()),
  Layer.succeed(
    UsageService.UsageService,
    UsageService.UsageService.of({
      readSummary: unusedMethod,
      refreshRates: unusedEffect,
      readRates: unusedEffect,
    }),
  ),
  Layer.succeed(VcsProcess.VcsProcess, makeVcsProcess()),
  Layer.succeed(
    VcsProvisioningService.VcsProvisioningService,
    VcsProvisioningService.VcsProvisioningService.of({
      initRepository: unusedMethod,
    }),
  ),
  Layer.succeed(VcsStatusBroadcaster.VcsStatusBroadcaster, makeVcsStatusBroadcaster()),
  Layer.succeed(
    WorkflowRuntime.WorkflowDefinitions,
    WorkflowRuntime.WorkflowDefinitions.of({
      read: unusedEffect,
      save: unusedMethod,
      remove: unusedMethod,
    }),
  ),
  Layer.succeed(
    WorkspaceEntries.WorkspaceEntries,
    WorkspaceEntries.WorkspaceEntries.of({
      browse: unusedMethod,
      list: unusedMethod,
      search: unusedMethod,
      listIgnoredFiles: unusedMethod,
      searchContents: unusedMethod,
      refresh: unusedMethod,
    }),
  ),
  Layer.succeed(
    WorkspaceFileSystem.WorkspaceFileSystem,
    WorkspaceFileSystem.WorkspaceFileSystem.of({
      getMetadata: unusedMethod,
      readFile: unusedMethod,
      writeFile: unusedMethod,
    }),
  ),
  Layer.succeed(
    WorkspaceFolders.WorkspaceFolders,
    WorkspaceFolders.WorkspaceFolders.of({
      forThread: unusedMethod,
      submodules: unusedMethod,
      list: unusedMethod,
      scan: unusedMethod,
    }),
  ),
  // Fork: services only fork RPC handlers require; a test that calls one dies.
  Layer.mock(AuthSessions.AuthSessionRepository)({}),
  Layer.mock(DeviceHubProxy.DeviceViewers)({}),
  Layer.mock(GitVcsDriver.GitVcsDriver)({}),
  Layer.mock(IssueLinks.IssueLinks)({}),
  Layer.mock(ForkIssueService.IssueService)({}),
  Layer.mock(PendingRequestService.PendingRequests)({}),
  Layer.mock(ServerBrowserStream.PreviewViewers)({}),
  Layer.mock(RemoteDelegation.RemoteDelegation)({}),
  Layer.mock(ResetRedemptions.ResetRedemptions)({}),
  Layer.mock(SpectrumReportService.SpectrumReportService)({}),
  Layer.mock(VcsDriverRegistry.VcsDriverRegistry)({}),
  // Upstream's home widget handlers, unused by the fork ws cases.
  Layer.mock(HomeWidgets.HomeWidgetService)({}),
);

export const layerWsRpcConfigSources = Layer.mergeAll(
  Keybindings.layer,
  AssetSigner.layer,
  WorkspacePreviewRevisions.layer,
  OrchestrationEventStore.layer,
  ProjectStore.layer,
  ThreadSearch.layer,
  PreviewManager.layer,
  TraceDiagnostics.layer,
  WorkspacePaths.layer,
  DocumentText.layer,
  AgentMcpServers.layer,
  layerDefaultServerBrowser,
).pipe(
  // A sibling in mergeAll reads settings, so this layer cannot be built in parallel with it.
  Layer.provideMerge(ServerSettings.layer.pipe(Layer.provide(ManagedPolicy.layerTest()))),
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provideMerge(Layer.fresh(SqlitePersistence.layerMemory)),
  Layer.provideMerge(
    Layer.fresh(
      ServerConfigModule.layerTest(process.cwd(), { prefix: "t3-config-subscription-test-" }),
    ),
  ),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer)),
);
