# Remote access

On the host, [install and sign in to an agent](./install.md#providers) and keep the computer awake. Install the [mobile app](./install.md#mobile-app), use [app.t3.codes](https://app.t3.codes) or open T3 Code on another desktop.

## T3 Connect

1. On the host, sign in under **Settings → Sharing & access** and enable **T3 Connect**. On a server run `t3 up` as your normal user, choose T3 Connect and follow the printed sign-in link on any device. Verify with `t3 status`.
2. Sign in to the same account on the other device. Check **Settings → Environments** for the host. If it fails, open [Details](./t3-connect-troubleshooting.md).
3. Keep the desktop app open or install the [background service](./background-service.md) for unattended use. On Windows and Linux with a system tray, **Settings → Labs → Keep running in tray** lets you close the last window.

### Add a machine without signing in on it

Run `t3 connect --for you@example.com` on the new host. **Verify the address first. Its owner can take control of this machine.** In your signed-in account menu → **T3 Connect**, compare the code with the terminal before choosing **Add machine**. Use `t3 connect request status` or `t3 connect request cancel`. Repeat if expired.

Rename a host in **Settings → Environments** or run `t3 environment name "Big Box"`.

### Approve new devices

By default any device signed into your account can connect. Enable **Require approval for new devices** in **Settings → Sharing & access**. Approve the code within ten minutes from an existing device or run `t3 auth connect-device approve <code>` on the host.

### More machines with T3 Chat

Free T3 Connect accounts can link up to **3 host machines** (phones and browsers don't count). Link a paid T3 Chat account from your account menu → **T3 Chat → Link T3 Chat** to raise the limit to **10** (Pro) or **100** (Premier).

## Pair over a LAN or private network

No account required. Only use plain HTTP on a trusted network. **Keep pairing links and codes private.**

1. On desktop enable **Settings → Sharing & access → Network access**, restart and create a one-time pairing link. On a CLI host use `t3 up --lan` or `t3 serve --lan` in the foreground, then `t3 pair`.
2. On the phone add an environment and choose **Scan QR code** or paste the link, then connect. On a computer open the pairing URL. For plain HTTP use the direct URL since [app.t3.codes](https://app.t3.codes) needs HTTPS.
3. After 30 days of inactivity, pair again. For a lost link, [revoke it and any unknown sessions](#manage-or-revoke-access) before making another.

### Reach one machine several ways

Desktop and mobile prefer direct LAN or Tailscale routes when reachable. **Even with T3 Connect, an automatic LAN route can use unencrypted HTTP.** On untrusted networks, turn off desktop **Network access** or [bind the background service to loopback](./background-service.md#local-network-access).

On a trusted network, allow T3 Code through Windows Firewall if prompted. In **Settings → Environments**, use **Add route** or reorder routes. A route discovered through Connect still depends on that login. Choose **Pair directly** while connected for independent authentication. Signing out or switching accounts removes Connect routes from this device.

When you sign in to T3 Connect, a saved remote machine also gains its T3 Connect route automatically once its managed tunnel answers and supports this client. The new route goes after LAN and Tailscale and uses the machine's existing tunnel; it does not create another one. Without a T3 Connect sign-in, your paired routes keep working. If the account no longer lists that tunnel, its relay route is removed when another independently authorized route remains. A machine whose only routes depend on T3 Connect stays saved to preserve its local data. Removing a relay route by hand can cause it to be learned again while the account still lists the tunnel.

### Tailscale HTTPS

Join both devices to a tailnet with [MagicDNS and HTTPS certificates](https://tailscale.com/docs/how-to/set-up-https-certificates) enabled (on Linux, grant [operator permission](https://tailscale.com/docs/reference/troubleshooting/linux/linux-operator-permission)).

- **Desktop**: Enable **Settings → Sharing & access → Tailscale HTTPS**. In WSL-only mode, sign in to Tailscale on Windows and keep WSL localhost forwarding enabled.
  It stays with the tailnet you turned it on for: on another one it pauses, and it comes back when you switch back. If you turned it on before T3 Code remembered the tailnet, the one in use when you first start the updated app counts. To use it on the other tailnet instead, turn it off and on there. The route on the first tailnet stays until you switch back and remove it with the command below.
- **CLI**: Run `t3 serve --tailscale-serve` or `t3 pair --tailscale` (use `--tailscale-serve-port` if 443 is taken; remove with `tailscale serve --https=443 --set-path=/ off`).

### Balance new threads across machines

On web and desktop with 2+ connected machines, enable **Settings → Environments → Load balancing** (per client) to auto-select a host for new threads in shared projects. Set each machine to **Prefer**, **Normal**, **Less often**, or **Manual only**.

Agents can read each machine's current CPU and memory load with `t3_environment_read`. With **Auto balance** on (**Settings → Connections → Load balancing**), agents on this machine also start their worktree tasks on whichever linked machine has the most free CPU and memory, this one included, using the same per-machine preferences; **Manual only** never receives them. A task moves only when its branch is pushed and the agent names no machine. Auto balance is saved on the machine your app runs on (an app's earlier choice moves there the first time it connects), so turn it on in each machine's app whose agents should balance. If the chosen machine lacks the project, it starts cloning it in the background and the task runs here.

## Desktop-managed SSH

Choose **Settings → Environments → Add environment → SSH** and enter a host or SSH alias. For Duo or 2FA on macOS/Linux enable SSH `ControlMaster` and connect from a terminal first.

- On Linux x64/arm64 or Apple silicon macOS, the host downloads its runtime using `curl` or `wget` and `tar`. Without internet, preinstall the exact `t3` version requested on the host's `PATH` or use a previously cached matching release. Check `ssh user@host 'sh -lc "t3 --version; command -v claude codex"'`.
- Opening desktop on the host can replace the SSH server using the same T3 home and interrupt work. Revoke sessions under **Sharing & access**.

## Browser on a remote environment

On desktop use **Servers** or **Forwarded ports** in the command palette to forward a remote port to localhost. On mobile long-press a localhost link or choose **Open on this device**. Turning off **Settings → Sharing & access → Preview tunnel** on the host disables both. Streamed tabs still work. The desktop app shows the tabs you open in its own environment directly; agents' tabs stream from the host. Read-only connections can watch without changing the page.

- **Agent tabs**: They share sign-ins and one Chrome process per saved profile; incognito tabs share a process with separate cookie jars. See the [Browser guide](./browser.md) for profiles, logins and tab limits.

### Browser host setup

The first streamed tab downloads about 200 MB of headless Chrome (shared with [HTML renders](./html-renders.md)). On minimal Linux or Ubuntu 23.10+, run `sudo t3 browser setup` once to install libraries, fonts and the sandbox profile. Run T3 Code itself as a regular user.

## Link another environment

To let agents work across machines, open **Settings → Environments → Linked environments → Link** on the source. Select the target and access level. Links are one-way unless you choose **Also link … back**. They don't chain and expire after 30 idle days.

The link and thread permissions both limit access. Below Full access, agents can modify only threads they start and skip project setup scripts. Prefer HTTPS or Tailscale. For a private LAN IP over plain HTTP, put the exact IP in `NO_PROXY` to keep credentials out of proxies. An encrypted link won't fall back to plain HTTP.

### Read a linked machine's threads

Open a remote thread link to follow it read-only. Choose **Connect to interact** for files or actions.

### Continue a thread on another machine

Update both machines. Finish or stop subagents. On an idle thread choose **Continue on another machine** from the menu (long-press on mobile), select the destination and confirm. Choose **Add project and move** to clone a missing project.

The original becomes read-only. Recent messages travel with the thread. Recreate scheduled tasks on the destination.

- **Git** needs a commit. A new worktree receives unpushed commits, edits and new files. Ignored files stay behind. Push first for transfers over 50 MB. An already checked-out branch gives you a detached checkout. A divergent destination branch can block the move.
- Commit and push submodule edits and changed Git LFS content first. Commit parent gitlink changes or avoid **Skip** on the destination. Stage LFS renames, copies and deletions. LFS files arrive as pointers and need Git LFS and a trusted endpoint. LFS inside submodules can't move.
- **No project** allows 10,000 entries and 50 MiB. Ignored files, `.env` variants and `node_modules` stay behind. Links, nested repositories, special files and incompatible names can block transfer.
- Subagent threads stay behind. If one resumes after a usage limit, its result goes to the moved thread. When that machine is off, T3 Code keeps trying for about a week and then says so in the copy left behind. Check the report for leftover work and `t3code/moved/…` branches. If limited by the link, open the destination and choose **Make it a normal thread** to lift those restrictions.

## Continue delegated work on another environment

A new remote delegated task keeps its first result. Later messages to the same task's
thread continue that job, and each completed run becomes its latest result.
The parent can also see queued work, pending children, questions, and recovery.
Both environments must support delegated lifecycle observation before a new
remote task can start.

Open the remote task from the thread's agent relationships to inspect its work
through the parent environment. This works on web, desktop, and mobile without
saving a separate client connection to the destination. Refresh to retry a stale
observation or page through the messages. Older jobs keep their original direct
connection navigation and first-result observation.

**Stop remote work** records a request to stop the destination thread and its
nested work. Pending or unconfirmed means the destination has not confirmed the
request. Acknowledged means it accepted Stop; confirmed means its execution has
settled. Refused means the destination thread runs above the modes or grant this
side may stop, so it keeps running and its result still wakes the parent. A
cancel takes effect when the destination accepts it: until then the task keeps
its status, and a result that arrives first wakes the parent unless the cancel
is accepted before the parent reads it. The first result stays
available. A later Stop request applies to work started since the earlier Stop,
subject to the current link and permissions. If the link is removed or replaced,
or the destination thread is deleted, the task ends as lost: whether its work
finished there is unknown.

## Automations on another environment

Once the receiving environment accepts a schedule, webhook or Spectrum, it can
run that work even if the source sleeps or you remove the link. Webhooks keep
the receiving environment's URL. Saving or editing work remotely and calling
another environment still require a live link with the necessary access.

To prevent new runs, disable the schedule or webhook on the receiving
environment. Removing the link does not disable it or cancel queued work.
You can also stop or reopen a Spectrum on the receiving environment.

## Share research across environments

Agents in Chromeria can share one environment's public-page cache and request
limits through `web_read` and discovery budgets through `web_search`. Link each source environment to the research
environment with agent access, then find its ID with `t3 environment list`.
In each source server's `userdata/settings.json`, set:

```json
{ "webResearch": { "host": "<linked-environment-id>" } }
```

Merge this entry into your existing settings. Leave it unset, or set `host` to
`null`, on the research environment itself. An unavailable or revoked link
returns an error; reads and searches do not fall back to the source machine. These server
settings apply to agents used from web, desktop and mobile.

Logged-in reading is off by default. With your explicit account authorization,
an agent can pass `useSession:true` and `session:{environmentId,profileId,tabId}`
to read one page through an existing Chromeria profile tab selected with
`preview_status`. The tab stays on its owning environment, even when your public
research uses another server. A remote owner requires a direct agent-access link
and `session.contextThreadId` for a live thread owned by that link with browser
access; unrelated threads and forwarding through a second environment are refused.
Human control, expired logins, account warnings and anti-bot checks stop the
read. The reader does not log in or perform account actions. It waits a short gap
after the profile's last action on that site, and adds no quotas.
Private results stay outside the public cache. Continue with the same session
selection and explicit opt-in within five minutes, or read the URL again.

Use `web_search(query, locale?)` for site/social and non-English community
queries, preserving `site:` and `-site:` filters and a locale such as `pl-PL`.
Keep the harness's own search for bulk discovery. Results include attributed
snippets and each engine's health; an unhealthy engine's empty output does not
mean no matches. Search results are not cached, and shared 25-second spacing
and provider budgets can delay or limit new queries.

The research server uses the existing SearXNG JSON service at
`https://bestia.napoleon-sun.ts.net:8888`. Set `webResearch.searxngUrl` on that
server to use another configured service. TinyFish search uses the same server
secret as its page-reading fallback and only accepts observed zero-cost calls.

For long pages, pass the returned `cacheId`, `cacheEnvironmentId` and
`nextOffset` (as `offset`) to continue. Changing the research host requires
reading the URL again. Outside MCP clients and links with read-only access
cannot spend the research environment's request budget.

When a maintainer provisions `web-research-treg-token` in the research
environment's server secret store, TinyFish can read public pages after an
eligible local render failure, through a pinned zero-cost endpoint. Its bounded
attempt must fit the active reader's remaining budget. A traversal keeps its
30-second limit and returns the local typed status when there is too little
time for hosted work. Root provider/budget errors stay explicit; a failed child
reports `providerError` while preserving the root and prior children.

Results identify TinyFish and the observed charge. Hosted pages have
`cacheStorage: "memory"`: continue them on the same research server before
`cacheExpiresAt`, at most 15 minutes. Buffers can be evicted sooner and are lost
on restart; an expired continuation asks you to read the URL again. Reading the
URL again repeats the local ladder rather than reusing a hosted buffer.
Provider retention permission, including this temporary buffer, remains
unresolved; persistent hosted caching stays disabled. Local pages keep their
persistent cache. Requested and final hosted URLs are checked here; TinyFish
owns networking inside its service, whose DNS and subresource isolation remain
unverified.

## Manage or revoke access

In **Settings → Sharing & access** filter to the intended host first. Changes can affect every displayed environment. Revoke unused links and each session for a lost device. **Sign out all other clients** also ends unused pairing links and incoming machine links.

Use `t3 pair --scope orchestration:read` to limit access. Repeat `--scope` for additional permissions. Re-pair to change them. **Account → T3 Connect → Deregister** or `t3 connect unlink` removes the host from Connect. Separately paired devices retain access.

For remote-only desktop use, disable **Settings → Environments → Local environment**.

### Renew existing pairings

New direct pairings renew while the client is connected. Renewal preserves the
device's permissions and identity. A revoked or expired session cannot renew;
devices left offline past expiry need a fresh pairing.

Pairings created before renewal was available need one administrator approval
per device. This can be done over SSH without opening Settings or creating a
new pairing code. On the server, list requests with:

```sh
t3 auth renewal list
```

Match the client name, route, and last-seen time. Independently read the full
commitment on the intended desktop, using its actual state directory:

```sh
t3 auth renewal client-commitments --desktop-state-dir /path/to/desktop/userdata
```

For an existing Chromium, Chrome, Brave, or Edge browser pairing, run this on
the client machine with that browser's executable and profile directory:

```sh
t3 browser renewal-commitments --browser-executable /path/to/browser \
  --profile-dir /path/to/profile/Default --origin https://server.example
```

This headless command reads a private temporary copy of the origin's storage,
then removes it. Use the same browser engine version or newer. It does not
contact the server or restart the open browser. Legacy Firefox, Safari, and
mobile-browser pairings have no supported headless commitment read and retain
their original expiry; new pairings in these browsers enroll automatically.

Approve on the server with that device value:

```sh
t3 auth renewal approve <enrollment-id> --commitment <full-device-commitment>
```

Names and routes help select a request but do not prove which device submitted
it. Do not copy the commitment from the server's pending list for approval.
Use `t3 auth renewal reject <enrollment-id>` to reject a pending request, and
`t3 auth session revoke <session-id>` to revoke approved access. These commands
also accept `--base-dir` when the server uses a custom T3 home. Existing direct
mobile pairings retain their original lifetime; new mobile pairings renew.

## Guest links

Enable **Settings → Labs → Guest links** and T3 Connect on the online host. Choose **Share with guest** in the thread menu. The link works in one browser for 24 hours without sign-in.

**Guests see messages, files, reasoning and command output.** They can't browse the workspace or answer approvals. Review each proposed message and attachment before choosing **Send** (runs with the thread's permissions) or **Dismiss**. Choose **Stop sharing** in the thread or **Settings → Sharing & access → Shared threads** to revoke.

## Mobile notifications

Sign in to Connect on the phone and each host. Direct pairing alone doesn't deliver push alerts. Enable **Settings → Sharing & access → Publish agent activity** on each host (shares titles, models and status with the relay) and **Settings → Notifications → Device Notifications** on the phone.

While you use T3 Code on a computer, a finished turn waits up to two minutes before your phone alerts. Reading the thread on any device first skips the alert. Approvals, questions and failures always alert right away. To alert for finished turns right away too, turn off **Hold phone alerts while you're at your computer** in **Settings → General** on a computer or **Settings → Notifications** on the phone. It applies to every connected environment that publishes activity, and appears after you reconnect to one that just started publishing.

Ordinary alerts are muted in the foreground. Android needs Google Play services. Reopen after a force-stop and check system **Agent alerts**. Enable **Live Activity Updates** on iOS, **Agent Live Updates** on Android 16+ or **Ongoing Agent Activity** on older Android.
