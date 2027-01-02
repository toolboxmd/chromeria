# Working with threads

## Start a thread

Choose **New thread** and a project. On web or desktop, Shift-click to use the current project. Mobile reuses the last project unless you turn off **Settings → General → Use last project**.

Threads in one checkout share files and a branch. Choose **New worktree** for isolation, or **New thread in this worktree** in the branch toolbar to share one. On web and desktop, Shift-click several models in a new Git thread to give each the same prompt in its own worktree.

Press `Cmd/Ctrl+Enter` to send and open another draft or, from an idle thread, advance to the next thread. Add Shift if that's already your send shortcut.

### Start without a project

Pick **No project** (`mod+alt+n` on web or desktop). **Turn into project** keeps the scratch folder in place. Use [Git actions](./source-control.md#show-git-actions) → **Initialize Git** for version control. Deleting the thread leaves its folder under `~/.t3/scratch`. Scratch threads aren't available inside a Git-managed T3 data directory.

## Move or repair a thread

Choose **Move to project…** on an idle thread. The conversation, its side chats and [subagents](./subagents.md), and its link follow you. Files stay behind. A side chat or subagent that is still working, or a subagent with its own worktree, blocks the move. [Moving between machines](./remote-access.md#continue-a-thread-on-another-machine) can transfer files too.

For a missing workspace, restore it and choose **Check again**, **Choose folder** for a worktree, or **Continue without project** for an empty folder. **Change project folder** affects every thread using that project folder.

## Track an Issue or PR outcome

Each run records the GitHub Issue or PR it works toward. Agents set it when
they launch or delegate work; there is no composer control. **Steer** and
**Restart** continue the running purpose. A message already queued keeps the
purpose admitted when it was sent.

A parent's continuation of its original delegated work keeps that launch's
purpose. Your own follow-up in the child uses the child's stored purpose while
the original parent still receives the result. When linking a PR, an agent can
declare the outcome it delivers; unlinking the PR withdraws that declaration.
Linking or unlinking a PR, or withdrawing its declaration, never reassigns runs,
including runs that already finished. Legacy callers and saved schedules
without a purpose are recorded as unscoped; choose a purpose before editing a
legacy schedule.

## Choose what a thread does while idle

The idle control decides what an idle thread does: nothing, keep its prompt cache
warm, or keep working with Wight mode. On web and desktop it is the ghost icon on
the right of the chat header, next to the people icon; the icon shows **Warm** or
**Wight** while one is on. On the phone it is in the thread's header: under **…** on
an upright iPhone or in a Promachos chat, otherwise the first menu.
Choosing one turns the other off. Agents can turn keep-warm on and off with
`t3_thread_configure`.

### Keep the prompt cache warm

Use **Keep cache warm** before you step away from a Claude thread for hours. After
55 quiet minutes T3 Code sends a one-word ping turn in the same session, with the
thread's own model and settings, so your next message reads the conversation from
the cache instead of writing it again. The control shows when the next ping is due
and when it stops by itself. Pings never notify you or mark the thread unread; the
chat shows them as one gray line, such as "Kept warm, 4 pings".

It stops by itself 24 hours after your last message or after you turned it on,
whichever is later; at the provider's usage limit; and when you archive or settle
the thread. The control says which. New Promachos threads on Claude start with
**Keep cache warm** on with the same 24-hour limit. Turning the switch off keeps
it off. Only Claude threads offer it, because other providers' caches do not last
an hour. On a Claude API key the cache lasts 5 minutes, so the ping does not help
there.

A Claude thread that is waiting for its delegated tasks, including Spectrum tasks,
gets the same pings without the switch, so their reports land on a warm cache.
This warming ends with the thread's last open task, or 24 hours after the newest
open task started (a child working in Wight mode counts as starting again with
each turn), even if you write to the thread meanwhile. The control keeps showing
your own choice:
**Off** does not stop it while tasks are open, and choosing **Wight** or **Keep
cache warm** takes over.

### Keep a thread working with Wight mode

Wight sends “continue” with the current time whenever the thread becomes idle.
Leave the hours timer empty to run until turned off; the phone offers preset
timers. To change the timer, turn Wight off and on again. Time spent paused counts
toward the timer; expiry and turning off let the current turn finish.

Set **Wight usage limit** for each instance in **Settings > Providers** on web or
desktop. Any reported usage window at or above that percentage pauses new Wight
turns until it drops below. The default is 80%; 0% pauses them. Providers without
reported usage windows run without an enforceable quota limit, which the control
shows. Approvals, unanswered questions, plans, interrupts and other errors wait for
your input. Existing user messages, child reports and answers keep their normal
delivery. Usage-limit failures wait for reset recovery; Wight never resumes them
early.

## Find and organize work

- Search by title, branch, PR, project or message with `Cmd/Ctrl+K` or mobile thread search. Quote an exact phrase. Missing results? On web or desktop check **Projects → All environments** beside Search. Drag the left window edge to restore a hidden sidebar.
- **Copy reference** prefers the PR. Use **Copy link** (**Copy thread** on mobile) for the conversation or **Copy other → Thread ID** for scripts.
- Pin or drag threads to reorder them. On mobile use **Arrange threads**. **Settings → General → Working section** moves busy threads out of Active until they finish or need you. **Boring sidebar (group by project)** disables this and manual thread ordering.
- Enable **Settings → Labs → Thread groups** on each machine. From the thread menu choose **Add to group**, **Move to group** or **Remove from group** (long-press → **More** on mobile). Use the group menu to start a thread, edit or ungroup. Reopen a settled member to find a fully settled group. Joining an entirely snoozed group can snooze the new member too.

## Settle, snooze, and archive

Use the thread menu. On web and desktop, `mod+z` undoes a change while the notice is visible.

- **Snooze** until a preset time, **Custom…** or **Indefinitely**. Work continues. Input requests, errors and messages can wake it early. Expand **Snoozed** in the sidebar and choose **Wake thread**. Edit presets in **Settings → Threads → Snooze options**.
- **Settle** keeps the thread searchable. Reopen from **Settled** or send a message. Idle terminals close and [settle actions](./t3-json.md) can run. Check [worktree cleanup](./project-settings.md#storage-cleanup) before leaving uncommitted work.
- **Archive** removes it from search and blocks messages, including scheduled tasks. Restore in **Settings → Archive**.

On web and desktop, drag from **Settle**, **Un-settle** or **Wake** across several rows. Press `Esc` to cancel.

![Dragging down from one thread's Settle button selects the threads below it; releasing settles all of them and the Settled count goes up](./images/drag-to-settle.webp)

## Link a pull request

Open PRs matching the branch link automatically. Right-click a PR link on web or desktop to link or unlink it. By default, seven idle days or a merged or closed PR can settle a thread. Other open linked PRs prevent PR-based settlement. Active work and pending input block automatic settlement.

Change the rules in **Settings → Threads** or choose the thread title → **Auto-settle behavior → Never**. See [PR watching](./source-control.md#linked-pull-requests-and-watching).

## Resume after a usage limit

Choose **Resume** in an empty composer after reset. If the provider gives a reset time, choose **Resume at reset** or **Snooze until reset**. Set defaults in **Settings → Threads**. A thread set to resume continues early once its usage readings show the used-up limit clearing. Choose **Cancel auto-resume** to stop retries.

- **Delegated work** can wait up to five minutes for a known quota reset. For longer waits, the parent receives the limit and reset time. Settling or archiving the parent prevents automatic retries of its local subagents. A **Resume at reset** choice on the child still applies. Cancel a task you’ve replaced so it stays stopped.
- **Workflow steps** follow the workflow’s retry policy. You can still choose **Resume at reset** on a specific step.

## Side chats

On web or desktop send `/side <question>` or `/btw <question>`, or select reply text and choose **Ask in side chat**. The side chat shares the parent's folder, permissions and starting context. Find it under **Side chats** in thread details or above the mobile composer. Choose **Add to chat** to bring back results. Deleting or archiving the parent also affects its side chats.

![The right panel, highlighted, open beside a thread. Its + button opens a new tab: Browser, Terminal, Files, Diff, Pull request, Linked items, Device, or Side chat](./images/right-panel.webp)

Side chats and [subagents](./subagents.md) open beside the thread. Cmd/Ctrl-click to open in the main view. Change the default in **Settings → Chat**. For a separate desktop window enable **Settings → Labs → Thread pop-out windows** and choose **Pop out into window** from the thread menu.

## Delegated tasks

- Before archiving a parent thread, wait for its delegated tasks to finish or cancel them. App-owned delegated child threads accept follow-ups. When a child needs an approval or an answer, its parent asks for it.
- **Tasks on linked environments**: Open the task from its original conversation to read and answer its questions or approvals. Web, desktop and mobile use your original connection; you do not need to save a separate connection to the destination. Both environments must remain reachable. If a request changed or a response was not confirmed, refresh it before changing your answer. Questions whose provider callback is no longer available explain that limitation instead of accepting an answer.
