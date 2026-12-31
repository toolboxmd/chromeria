# Remote environments

Verify environment identity before sending credentials. Routes and repository matches are hints.
Never downgrade HTTPS or fall back to loopback. Changing the route set revokes PR routing trust.
Reordering preserves it. Keep [identity repair state](../../apps/server/src/environment/ServerEnvironment.ts)
across competing initializers.

## Peer links

- [Peer calls](../../apps/server/src/peer/PeerLinks.ts) intersect `T3-Mode-Limit` with the target's grant.
  Namespace retry keys by caller because callers share one target session.
- Below Full access, preserve [linkOrigin](../../apps/server/src/mcp/linkOrigin.ts) through forks,
  children and spawns. Only same-origin threads may be changed. No project, settings, schedule
  or link changes. Skip setup and layout commands. Refuse launches requiring a layout.
  Even Full access needs [layout approval](04_environment-auth.md#non-standard-principals).
- Keep thread relay read-only. Only Full access can mint client pairing on the target.
  Enforce it there. Keep pairing human-triggered and check every delegated scope for new links.

### Peer link invariants (Chromeria)

- **The destination authorizes each incoming request.** It checks the
  OAuth `t3code-peer-link` session, link-mode narrowing and
  [`linkOrigin.ts`](../../apps/server/src/mcp/linkOrigin.ts). Accepted threads, queued turns,
  schedules, Spectrum rounds and human replies then belong to the destination as ordinary local
  work and never call back to the originating machine to stay valid. A full-access link is not
  fenced, and a link below full access may change only work it started.
- **Request identity outlives credentials.** A request belongs to its verified originating thread
  or persisted client and its original request generation
  ([`requestIdentity.ts`](../../apps/server/src/mcp/requestIdentity.ts)). Rotating a credential
  cannot create a second acceptance, and a replaced generation cannot replay old work or create
  duplicate work ([`McpRequestReceipts.ts`](../../apps/server/src/mcp/McpRequestReceipts.ts)).
- **`outcome_unknown` is final for that request.** A stage that started without a recorded result
  may have taken effect, so retrying the same request reports `outcome_unknown` instead of running
  it again. The caller inspects the destination and chooses a new request key.
- **One-use secrets keep a known gap.** Consuming a webhook `secretRef` cannot share the scheduler's
  SQLite transaction, so a failure between consumption and schedule acceptance stays
  `outcome_unknown` and the secret is never consumed twice
  ([`mutationReceipts.ts`](../../apps/server/src/scheduledTasks/mutationReceipts.ts)).
- **Scheduled tasks keep their link origin.** A task's `linkOrigin` stays the same through edits
  and through ordinary or checked launches. Binding a fenced task to a thread rechecks that the
  same link started that thread
  ([`ScheduledTaskService.ts`](../../apps/server/src/scheduledTasks/ScheduledTaskService.ts),
  [`ScheduledTaskChecks.ts`](../../apps/server/src/scheduledTaskChecks/ScheduledTaskChecks.ts)).
  An accepted schedule survives source disconnect and unlink.
- **Children notify parents over the reciprocal link.** A child on a linked machine reaches its
  parent with an ordinary `t3_thread_send` over the reciprocal link. The parent matches the sender to
  its delegated task, by the `t3-task-id` header before attachment and by `remoteChild` after it.
  It always queues the notice and rejects `steer` and `restart`
  ([`OrchestratorMcpService.ts`](../../apps/server/src/mcp/OrchestratorMcpService.ts),
  [`ThreadManagementService.ts`](../../apps/server/src/orchestration-v2/ThreadManagementService.ts)).

## Route traps

- Hosted pairing keeps the secret in the fragment and strips it from history.
- Chromium ignores PAC for loopback. Remote previews need fixed SOCKS5, renderer-issued media
  tickets per connection and no direct fallback. Tunnel loopback only, never link-local.
  Both listeners must verify the local OS user on Linux and macOS. Windows lacks that check.
- [SSH cleanup](../../packages/ssh/src/tunnel.ts) stops only servers it launched.
  Negotiate capabilities across versions. See [updates](07_server-updates.md).
