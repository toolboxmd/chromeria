# Remote architecture

Each connection joins a client to one environment over HTTP and WebSocket. Direct access, Tailscale,
SSH, and T3 Connect change how the client reaches the server; they do not introduce a different
execution model.

## Identity is independent of the route

- An environment keeps its ID across restarts and endpoint changes. Repository identity can
  correlate clones across environments (preferring `upstream` for PR features, grouping forks by
  `origin`), but work never silently crosses environments.
- [Environment ID initialization](../../apps/server/src/environment/ServerEnvironment.ts) publishes
  atomically and retains repair state so concurrent initializers choose the same winner; do not
  sweep that recovery state as temp cleanup.
- **Routes are untrusted hints.** Only the connecting client can prove reachability. Never fall back
  to loopback when a shareable endpoint is unavailable (loopback names the client's own machine).
  Verify a direct or learned route answers as the expected environment before sending credentials,
  and never let a token paired over HTTPS downgrade to plain HTTP.
- Pull request routing trust covers the saved route set: adding or changing a route revokes trust;
  reordering does not.

## Peer links

A [peer link](../../apps/server/src/peer/PeerLinks.ts) lets one environment's agents work in another
by signing in to the target's `/mcp` as an ordinary OAuth client (`t3code-peer-link`). The receiving
side lists and revokes it in Sharing & access like any other session, and owns its expiry/renewal.

- **Mode ceilings always narrow.** Forwarded calls carry the calling agent's modes in
  `T3-Mode-Limit`, which the receiving `/mcp` can only intersect downward with the link's approved
  access.
- **Non-full-access links are fenced by `linkOrigin`.** Threads launched by a peer link (and their
  derived forks, subagents, and spawned threads) carry an immutable `linkOrigin` stamp enforced in
  shared access rules ([`mcp/linkOrigin.ts`](../../apps/server/src/mcp/linkOrigin.ts)). Below full
  access, linked work can mutate only threads with the same origin, cannot touch projects, settings,
  scheduled tasks, or further links, and skips project setup scripts and worktree layout commands
  (in a project that declares a layout, a worktree launch or handoff for such a thread fails;
  restoring a missing folder brings back plain checkouts). Full-access links are not fenced because
  their agents already run as the receiving OS user. Being unfenced only answers who asked: a
  layout command still runs only with a person's approval of its text, and for an agent only from
  a thread in Full access, both checked in
  [`TaskFolders`](../../apps/server/src/workspace/TaskFolders.ts) at every run.
- **Namespace idempotency keys.** All callers on the linking side share one session on the receiving
  side, so idempotency keys must be hashed with the caller's namespace before forwarding.
- **Clients read linked threads as standard thread streams.**
  [`PeerThreadRelay`](../../apps/server/src/peer/PeerThreadRelay.ts) proxies the same stream format
  read-only so there is no second transcript schema to maintain.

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

## Hosted web is a client

The hosted web app stores its connection catalog in the browser and connects directly to each
environment without proxying traffic. A [hosted pairing URL](../../apps/web/src/hostedPairing.ts)
puts the backend target in the query and the pairing secret in the URL fragment so the secret never
reaches the hosted origin, then strips it from history.

## Desktop previews tunnel loopback

A desktop webview for a remote environment keeps `localhost` URLs and tunnels loopback connections
through `/api/preview/tunnel` on the environment's own origin:

- **Fixed SOCKS5 proxy, not PAC.** Chromium ignores PAC scripts for loopback hosts. Use a fixed
  proxy that routes only loopback through the tunnel (excluding link-local addresses) and never
  falls back directly—a failed or disabled tunnel must error rather than silently load the
  reviewer's own localhost.
- **Media tickets and local-owner check.** Desktop main holds no environment credentials, so the
  renderer supplies a media ticket per connection (also tracking route switches). Because Chromium
  cannot authenticate to SOCKS5 and a forwarded port is a plain local port, on Linux and macOS both
  listeners serve only connections the system attributes to the current OS user (`/proc/net/tcp`
  on Linux, `lsof` on macOS), and a connection whose owner cannot be read is refused. On Windows
  the listeners do not check the owner.

## Access and process ownership are separate

- Tailscale supplies an endpoint for normal pairing; auth remains the environment's responsibility.
- [SSH cleanup](../../packages/ssh/src/tunnel.ts) stops a remote server only if the launcher started
  it; a server discovered already running must survive client disconnect.
- Remote servers outlive client releases. Clients negotiate features via advertised capabilities
  rather than assuming version parity. Process replacement uses the
  [update protocol](./07_server-updates.md).
