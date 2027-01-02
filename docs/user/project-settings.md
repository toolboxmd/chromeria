# Project settings and scheduled tasks

Use the Settings filter to select a machine or project. **All environments** changes connected machines only. **Mixed** means they disagree. Choose the layers icon to inspect overrides. **Inherit** falls back from project to environment, then [`t3.json`](./t3-json.md), then built-in defaults. Appearance and confirmations stay on this device.

In **Settings → Projects** pin, archive or restore a project (under **Organize** on mobile). Connect every machine with that project first. Archiving keeps threads, files and settings.

## Worktree settings

In **Settings → Worktrees**, choose branch naming, submodule depth and the location for new worktrees. If a folder inside another repo can't start a worktree, add the repo root or initialize and commit a separate repo there.

For sparse checkout set `worktreeSparsePatternsPath` in `t3.json` to a repo-relative file of non-cone Git patterns (Git 2.35+). Select **Skip** for submodules to avoid initializing excluded ones. See [multi-repo projects](./multi-repo-projects.md).

### Storage cleanup

In **Settings → Worktrees → Cleanup**, merged and closed-PR cleanup is on by default (runs on startup, on change, and hourly). Projects can set **Automatic worktree cleanup** to **Inherit**, **Off**, or **Custom**. Choose inactivity, settlement or merge/closed-PR rules (commits included in the remote default branch, or the worktree still at the PR's exact pushed head commit, which covers GitHub squash/rebase merges, stacked PRs merged into their parent branch, and closed unmerged PRs without deleting branches), or **Without changes** (desktop and web: **Delete unchanged worktrees**) for worktrees with no commits beyond the default branch. **Settings → Maintenance → Cleanup → Delete now** runs them immediately. Active sessions and shared worktrees are protected.

- **Keep worktrees with local changes** defaults to **Any local files** (protects tracked edits, untracked files, and git-ignored files outside built-in and project-configured regenerable caches/build outputs; when an eligible worktree is kept for unsaved files, Chromeria wakes its owning thread at most once a day, up to three times, before asking the user). **Uncommitted changes** protects tracked edits and untracked files (deletes ignored files). **Edited tracked files** protects only tracked edits. Even protected worktrees can lose ignored `node_modules` and, except under **Any local files**, tagged caches. Reinstall dependencies manually.
- Sending another message recreates a removed worktree on its branch or commit. **Scratch files have no Git recovery.** Inactivity and settlement rules also apply to scratch folders unless they contain a repository or enabled scheduled task.

## Keep the default branch current

Enable **Settings → Source control & issues → Automatically pull** for clean default branches with an upstream. Local changes or commits block the fast-forward, and so does an ignored file that the new commits would replace.

## Scheduled tasks and webhooks

Open **Scheduled tasks** from the icon at the bottom of the sidebar (on mobile, **Settings → Scheduled tasks**). Choose a new thread each run, continue one conversation or start fresh in the same thread. **Queue** waits for an active turn. **Steer or start** sends during it where supported. Settle the target to hide it. Archiving blocks runs and deleting it deletes bound tasks.

- **Once** uses your local time and catches up when the server returns. Recurring fixed times use the environment's time zone. A slot more than ten minutes late is missed.
- **List**: Every environment's tasks appear together: one-time tasks still due come first, soonest at the top, then recurring tasks. One-time tasks that already ran move to **History**, which stays closed until you open it. When a task's last run failed, **Failing** appears above the list and shows only those tasks.
- Use **Run now** to test (except webhooks). Pause or resume from the list. Leaving an edited form asks before discarding unsaved changes. Successful silent checks can settle without a notification.
- **Chromeria 1 tasks**: Tasks brought over from Chromeria 1 start paused, and their earlier runs stay as history that never resumes; **Run now** starts a new run. Turn a task on when you stop using it in Chromeria 1.

### Agent-managed scheduled tasks

Agents can schedule work for you with the scheduled task tools, including a task that runs once at a set time. On desktop and web, an **At a time** schedule has more options under its time and days. Ask an agent for the same options, or set them in the task form:

- **Time zone**: Read the times in a named zone, such as `Europe/Warsaw`, instead of the environment's zone. Once set, the zone can be changed but not cleared.
- **Also at**: More times on each day the task runs.
- **Days of the month**: Run on chosen days of the month instead of weekdays. When a month lacks a chosen day, such as the 31st in April, the task runs on that month's last day, so no month is skipped.
- **Spread up to**: Let Chromeria move each time by up to that many minutes to a quieter minute. The list shows the move, such as `09:00 (+4 min)`.

If the environment was off when a task with these options was due, the task runs once when it is back, for the latest missed time. Mobile shows these tasks but cannot edit their schedule.

- **Outcome check**: A shell command that proves the work is done. The agent keeps working in the same thread until the check passes. If it still fails after a few retries, the task shows **Needs you**, and **Run now** continues it in the same thread.
- **Prism role or command**: A task can start each run with a Prism role, or run a shell command instead of an agent. On desktop and web, Chromeria alerts you when a scheduled command starts failing.
- **Spectrum runs**: When a scheduled run asks a Spectrum, the run finishes only after the turn that delivers the Spectrum's report has completed in its thread. If that delivery fails, Spectrum may send the same report again, up to three attempts in total, so a partially processed report can be processed twice. Stop, explicit abandonment and a failure that cannot be retried end automatic retries. If delivery cannot finish, the task shows **Needs you** with the reason. Choose **Abandon report** in web settings or the mobile task menu to stop delivering it and continue to the task's check. An active Spectrum still holds that check.

### Webhook automations

Choose **On webhook** as a task's schedule to trigger runs from external services (e.g., GitHub PR or CI events). A public URL requires a [T3 Connect](./remote-access.md) tunnel; click **Rotate** to invalidate and replace the URL.

- **Prompt placeholders**: Insert `{{body.path}}`, `{{headers.name}}`, `{{query.name}}`, `{{body}}`, or `{{request}}`. Missing values render empty.
- **Untrusted input protection**: Placeholder values are wrapped in `<webhook-data-…>` tags, and `$`/`@`/leading `/` tokens are neutralized so untrusted payloads can't invoke skills or commands.
- **Signatures** (web/desktop setup): Enable **Require signature** to verify HMAC signatures (for GitHub, keep `x-hub-signature-256`, hex, and `sha256=` prefix with the same secret and `application/json`).
- **Filters**: Add conditions (using paths without braces, e.g. `headers.x-github-event` equals `pull_request`, or `body.action` is one of `opened, reopened`). All filters must match; non-matching requests are logged as **Filtered**.
- **Deduplication & coalescing**: Set a **Duplicate request key** (e.g. `{{headers.delivery-id}}`; ignores repeats for 7 days) or a **Coalesce key** with a 10–3600s window (default 120s; runs once with the latest payload when the window closes). Coalesced updates are rate-limited to 60/min (`HTTP 429`).
- **Offline delivery**: By default, offline environments return an error. Enable **Settings → Sharing & access → Hold webhooks while offline** to buffer T3 Connect webhooks for up to 24 hours, and optionally set **Skip requests older than** on the task.
- **Debugging**: Open **Deliveries** from a task's menu (web/desktop) to inspect recent payloads and rendered prompts.

## Spectrum conversations

Set default slots, White, mode and limits in **Settings > Spectrum**, then ask your agent to start a Spectrum with just a question.

- **Slots**: Each slot has a unique label, a primary Color and optional fallbacks used only when that Color cannot start.
- **White**: Has its own primary Color and fallbacks, set separately from the slots. White is not a Color, so it never answers or takes a turn as one.
- **Scope**: Settings apply to the selected environment. A project override replaces the Spectrum defaults for that project; resetting it restores inheritance. A new environment starts without configured slots.
- **Explicit values**: You can supply values when starting. Explicit slots replace the saved slots and have no fallbacks unless supplied. With explicit slots, White copies the first Color's model unless you give White its own. Saved White applies when you use the saved slots.
- **Council**: Collects independent answers, then each Color reads the others' answers and replies. After each round White writes the final answer or, if a real dispute remains, asks the Colors for another focused round. **Council: reply rounds** (at least one) is the most rounds it can run; after the last one White must write the final answer.
- **Free**: Each Color speaks once in order; then White picks who speaks next after every turn, or ends the discussion, and writes a closing summary. It ends after **Free discussion: turns per Color** times the number of Colors, or earlier when White says it is done.

The Spectrum thread shows the full discussion. Send a message there to join at the next barrier. **Stop** cancels its owned Drafter work. After the report finishes or you explicitly abandon it, reopen the thread to continue.

A Spectrum an agent starts from its own thread is one of that agent's delegated tasks. The agent can check it with `task_status`, whose result is the report, and stop it with `task_cancel`. The agent still learns of the result from the report message.
