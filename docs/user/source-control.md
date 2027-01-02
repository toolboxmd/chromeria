# Git, diffs and pull requests

## Connect an account

Install Git and sign in on the machine running your agents. Enable the host in **Settings → Source control & issues** and choose **Rescan**. Git clone, fetch and push need their own SSH or HTTPS credentials.

| Host            | Sign in                                                                                                                                                          |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| GitHub          | [`gh`](https://cli.github.com/) 2.81.0+ → `gh auth login`, a saved token or `GH_TOKEN`. For Enterprise use `--hostname` or `GH_ENTERPRISE_TOKEN` and `GH_HOST`.  |
| GitLab          | [`glab auth login`](https://gitlab.com/gitlab-org/cli)                                                                                                           |
| Forgejo / Gitea | `fj --host https://your-server auth add-token` or `gt auth login --host https://your-server` (gt 2.0+, including subpaths). Use full URLs with multiple servers. |
| Bitbucket       | [Cloud token](#bitbucket-tokens) or [Data Center](#bitbucket-data-center)                                                                                        |
| Azure DevOps    | `az extension add --name azure-devops` then `az login`                                                                                                           |
| GitCafe         | Saved token, `CAFE_TOKEN` and `CAFE_HOST`, or `cafe auth login --host https://git.cafe/api`                                                                      |
| Cursor Origin   | `origin auth login` then `origin auth setup-git` if push prompts                                                                                                 |
| TanStack Source | Saved token, `SRC_TOKEN` or `src auth login --web`                                                                                                               |

### Several GitHub accounts

Update all clients first. On web or desktop select a `gh` account per owner in **Source control & issues → GitHub** or per repository in project **Source control**. Saved tokens and `GH_TOKEN` override these choices. Otherwise T3 tries repository, owner, host, then active `gh` login.

Restart agent sessions after switching and verify the account before writing. Explicit provider credentials, external OpenCode, Copilot and Enterprise Server can use different logins. See [Copilot](./providers-copilot.md).

### Bitbucket tokens

In **Source control & issues → Bitbucket Cloud**, prefer a repository, project or workspace access token. Grant repository and PR read/write, pipeline read for logs or write for reruns. Publishing requires a workspace token with `repository:admin`.

For account-wide access, clear **Access token** first and use your Atlassian email and **Create an API token**. Review the preselected permissions and expiry. Server equivalents are `T3CODE_BITBUCKET_ACCESS_TOKEN` or `T3CODE_BITBUCKET_EMAIL` and `T3CODE_BITBUCKET_API_TOKEN`.

### Bitbucket Data Center

For version 8+, save the server's web URL including any subpath and a repository-write token from **Manage account → HTTP access tokens**. Use `PROJECT/repository` or `~user/repository`. Creating repositories needs project admin access.

## Show Git actions

On web and desktop enable **Settings → Appearance → Thread details → Git actions**. Canceling a push leaves completed commits and any accepted push in place.

## Start, clone, or publish a project

Choose **Add Project** to select a host or paste a Git URL. **New project** initializes a repository in the existing folder set in **Settings → Threads → Projects folder**, or under `~/.t3/projects` when that is empty. For a local repo without a remote, **Git actions → Publish Repository** adds `origin` and pushes your commits.

## Review turn changes

On web or desktop open **Diff** in the right panel. In the source picker choose **Latest turn** or **Turn** and a number. Select lines and leave comments, then send the collected feedback from the composer. These comments go to the agent.

- **Uncommitted** shows working changes. **Changes** compares against the base branch. **Commits** lists up to 100 recent local commits. Use the repository picker for [multi-repo projects](./multi-repo-projects.md).
- Search loaded files with `Cmd/Ctrl+F`. Change layout, colors or whitespace handling in **Settings → Diffs & pull requests**.
- Open workspace files from the diff or chat. Edits save automatically and require `filesystem:write` remotely. Outside files are read-only. Use **Open in panel** to keep a file beside chat.

## Create, review, and merge pull requests

Use **Git actions** to commit, push and open a PR. In **Pull requests**, draft comments stay local until submitted. **Load new commits** before submitting or merging if the branch changed; until you do, a merge or review is refused and your review draft is kept. Merging from a thread's PR row or the list lands the head that row had when you confirmed. On GitHub, a merge from the PR panel or an agent's merge tool waits while a required check is still running, names a required check that failed or was cancelled, and never skips those checks through an administrator bypass. On mobile choose **Work on PR** to start a worktree on that branch.

- Enable **Settings → Source control & issues → Review guides**, then **Guide → Write guide** for a Claude, Codex or Grok Build walkthrough. Use **Rewrite guide** after pushes.
- To route PRs through another machine signed into the same account, enable **Settings → Environments → Pull request sharing** (**Pull request routing** on mobile) on both. Grant **Read and act** only to machines you control.

## Linked pull requests and watching

Manage PRs in **Linked items**. Ask the parent agent to watch a PR or toggle the eye in thread details. Required checks passing, failures, approval requests, reviews, comments, conflicts and merge or closure can wake the agent. Toggle off to stop watching without stopping the thread.

Watching also ends on merge, close, Stop, settlement, archive, ten consecutive comment-only wakes or eight consecutive read failures. Unsupported hosts can save links without tracking status.

## GitHub stacks

**Merge stack** includes every open layer below the selected PR. **Rebase stack** rewrites remote branches bottom-up and can restart checks. It leaves your checkout alone.

## Issues

Choose **Open issues** in the command palette and **Link to this thread** to track one. Remote writes require `source-control:write`. In **Settings → Source control & issues** connect:

- **Linear** with an API key and project teams. New issues default to the first team. Full URLs can reach other issues your account can access.
- **Jira Cloud** with site, email and [API token](https://id.atlassian.com/manage-profile/security/api-tokens), then bind projects. Service Management comments default to **Internal note**. Choose **Reply to customer** for a public reply.

### GitHub Issue status

You can also switch to **Issues** from the PRs/Issues switch on the Pull Requests page. For GitHub, the list covers the repositories of your projects on every connected environment.

Open Issues are grouped by whose move it is, worked out from GitHub and your threads; nothing is
written to GitHub. The first rule that applies wins, and the row's second line says why:

| Group          | When                                                                                         | The row says                        |
| -------------- | -------------------------------------------------------------------------------------------- | ----------------------------------- |
| Your move      | The Issue has the label `needs-user`                                                         | Needs you                           |
| Your move      | A linked thread, or a thread it started, waits for your approval or answer                   | A thread is waiting for your answer |
| Waiting        | The Issue has the label `waiting`: a date or someone outside holds it                        | Waiting                             |
| Agents working | A linked thread works now                                                                    | Its status, and any open blockers   |
| Agents working | An open pull request is in review                                                            | In review                           |
| Agents working | An open pull request, not a draft, passed review and its checks are running                  | Reviewed, checks running            |
| Your move      | An open pull request, not a draft, passed review and its checks have finished                | Reviewed, not merged                |
| Blocked        | An open Issue blocks it on GitHub                                                            | Blocked by N open Issues            |
| Stalled        | A thread is linked, or a task branch or open pull request exists, and none of the above fits | Its status (see below)              |
| Nobody on it   | Nothing was started                                                                          |                                     |

The two labels are yours and your agents' to set; Chromeria only reads them, from an Issue's first 20
labels. A thread that ended its turn with a question in plain text is not a pending request, so its
Issue shows as Stalled until someone adds `needs-user`.

A reviewed pull request is your move only when Chromeria can tell its checks have finished: all of
them ended, or its head has none. While one still runs the Issue stays with the agents, also when
another check has already failed. When that cannot be told, for example from a server that predates
this, the Issue shows as Stalled with the status Waiting for merge.

A Stalled row names its status, with two exceptions. A reviewed draft says Paused: a draft waits for
no merge. A row with no open pull request whose linked threads are all archived says "Last linked
thread archived".

When the reason names a thread or a pull request, a link right after it opens that thread or pull
request; on a narrow row the link shows as an icon. Clicking anywhere else on the row opens the
Issue.

Above the list, one line gives the open Issues of the listed repositories and the week's flow:
"113 open Issues", then "Last 7 days: 12 filed, 9 closed". The 7 days are the 168 hours before the
numbers were read, not calendar days. Filed counts the Issues created in them and closed the Issues
closed in them, so the two show whether the pile grows; they are not the change in the open total,
because a reopened Issue grows the pile without being filed.
These numbers cover every listed repository whatever the list is narrowed to. Under a search text,
a filter or a repository the line reads "5 of 113 open Issues"; with State set to Closed or All it
counts the rows shown and gives the open total beside them. The line also says how many open Issues
nobody updated for 30 days, while the list holds every open Issue.

The total and the week's flow are read when the page opens and when you press Refresh, not when
you sort, search or filter, so they can lag the rows by a few Issues until the next Refresh. While
Refresh reads them again, the numbers stay in sight with a `~` in front; rows that are only being
read again do not mark them.

If the rows come to hold more open Issues than the total that was counted, that total is out of
date and is not shown. The unfiltered Open list then counts its own rows: exactly once it is read
to its end, and with a `+` while more are arriving. Under a search, a filter that GitHub applies,
or another State, the line gives the rows' own count and "Open Issues: unknown" until the next
Refresh.

The totals are for the repositories listed, and need each of them counted by a server that
answers. A server that stopped answering, or whose listing GitHub refused, does not hold them back
when another server lists the same repositories; it does when it listed a repository no other
server has. A server that is not connected and has listed nothing since the page was opened adds no
rows and no repositories, so the numbers go without it. When they cannot be read, the line says
"Last 7 days: unknown" instead of a number: a connected server has not yet said what it lists, a
server is too old to count, or GitHub did not answer in time. The rows are not affected.

A count ends in `+` while more Issues are still being read, and a group's count starts with `~`
until every Issue and its threads are read, because a row can still move to another group.

The status a row names is the first of these that applies:

| Status             | When                                                                |
| ------------------ | ------------------------------------------------------------------- |
| Done               | Closed as completed                                                 |
| Not planned        | Closed as not planned or duplicate                                  |
| In review          | An open pull request's head has a pending `review/independent` mark |
| In progress        | A task branch or open pull request exists and a linked thread works |
| Waiting for merge  | The review mark passed                                              |
| Changes requested  | The review mark failed                                              |
| Waiting for review | A pull request is open and ready for review (not a draft), unmarked |
| Paused             | A task branch or draft pull request exists and nobody is working    |
| Blocked            | An open Issue blocks it on GitHub                                   |
| Discussion         | A thread is linked, with no branch or pull request                  |
| To do              | Nothing is linked                                                   |

The pull requests that count are the open ones that close the Issue (`Closes #N`) and the open
ones linked to its linked threads, so a pull request into a branch other than the default one
counts too. A task branch is a linked thread's branch named `<type>/<number>-<slug>`. Review marks
count only when the GitHub account of a server that lists the Issue posted them. A thread counts
as working while it or any of its subagent threads works, on any connected server.

Closed Issues keep GitHub's own two groups, Done and Not planned, which start collapsed. **Group by
parent** shows the sub-Issue tree instead, including sub-Issues in repositories outside your
projects, which are marked as such and open on GitHub. Search, sort and filter by group (the
**Status** filter), whether a thread is linked, repository, labels, milestone and parent. Rows show their linked threads; select one to open it.
Select an Issue to read it, see its linked threads and pull requests, comment, close or reopen it,
or start a thread from it: the new thread opens in the matching project with the Issue in the
composer, already linked. Selecting an Issue in a thread's **Linked items** panel opens it
beside the thread. An Issue's pull requests and GitHub Issue links in chat open in the app: pull
requests in the pull request panel, Issues beside the thread, and anything else as a normal link,
following the **Open links in** setting. Cmd/Ctrl-click opens GitHub directly. While the list is open, the command palette searches it too. Anywhere,
typing `#12`, `owner/repo#12` or an Issue URL in the command palette finds the threads linked to
that Issue.
A bare `#12` for an Issue the list has not loaded finds only threads linked by hand, by an agent,
by starting from the Issue or by branch name, not through a pull request that closes it.

Commenting on, closing or reopening an Issue needs the `source-control:write` permission, like
pull request changes; standard pairings include it. A client paired without it can read Issues
but not change them; give it the permission with a fresh pairing link, as described in
[Manage or revoke access](./remote-access.md#manage-or-revoke-access).

To link a thread by hand, open its **Linked items** panel, choose **Link** and enter the
Issue's number or URL; the same panel removes a link, and a removed branch link stays removed.
Agents can link and unlink their own thread with the `link_issue` and `unlink_issue` MCP tools.

## Feature map

The **Map** tab beside a thread draws the thread's project from `docs/map.md` on its GitHub default
branch, and colours each part by what GitHub shows now: planned, working, broken or done. Open it
from the add-tab menu (`A`). The tab rereads GitHub every minute while shown and when the window
regains focus. If GitHub is unreachable, it keeps the last map and shows when it was read.

The file holds one fenced `mermaid` flowchart. Declare each part once as `ID["Name"]`, and bind it
on its own comment line, which GitHub ignores:

```text
C["Capture"]
%% C: #7 PR #22
SR["Serve report"]
%% SR: PR #38 #15
S["Session"]
%% S: context
B["Existing base capability"]
%% B: live
```

A ref is `#7`, `PR #38`, `owner/repo#231` or `owner/repo PR #227`, on the project's GitHub host. The
first ref is the primary ref, and it alone decides planned, working or done:

| Primary ref | Planned                                     | Working                                                  | Done                                 |
| ----------- | ------------------------------------------- | -------------------------------------------------------- | ------------------------------------ |
| Issue       | Open, with no open closing PR and no thread | Open, with an open closing PR or a linked working thread | Closed as completed                  |
| PR          | (never)                                     | Open, or merged into a branch other than the default     | Merged into its repository's default |

A part is broken instead while any open Issue among its refs has the `bug` label, or while an open
PR of the part (a PR ref, or a PR that closes its primary Issue) fails its checks. A merged
component PR does not finish an open Issue: the part stays planned or working until GitHub closes
the Issue. A primary ref closed as not planned, or closed unmerged, shows as cancelled. A ref that
GitHub does not return, because it is private or deleted, shows as unavailable. If an open Issue
has more labels or closing PRs than one GitHub page holds, a part they could break shows as
incomplete instead of a state. A primary ref the map cannot read shows as unknown; the next ref
never takes its place. `context` marks a part another project owns; it is drawn grey and never
counted as missing. `live` marks an existing capability in the mapped project, asserted by the
map author rather than inferred from GitHub. Live is distinct from Done and Context and is not
counted as an untracked part. Live, context and refs cannot be combined; contradictory bindings
appear under unreadable refs.

On github.com, a map from `toolboxmd/chromeria` marks tracked parts with the Chromeria crystal
in the accessible part list. This identifies Chromeria-tracked work, regardless of its status,
rather than complete historical provenance. Live and context parts carry no crystal.

A part that a thread is working on carries a thread icon; select it to open that thread. Select a
part, or its row in the list under the drawing, to open its primary ref. The gaps list shows parts
with no refs, Issues bound to more than one part, open Issues on no part (marked partial after the
first 500), cancelled, unavailable or incomplete refs, ref lines that name no part, and refs the map
cannot read.

## Troubleshooting

- **Background fetch or start from origin cannot authenticate, but `git fetch` works**: These fetches never prompt, so T3 Code clears `GIT_ASKPASS` for them. For a noninteractive helper, set both `GIT_ASKPASS` to the helper path and `T3CODE_GIT_PRESERVE_ASKPASS=1` on the host, then restart. This preserves only Git’s helper. SSH prompts and interactive Git Credential Manager dialogs stay disabled, including on Windows. See [service.env](./background-service.md#configure-the-service-environment).
- **Fork PR badge missing**: Set upstream with `git branch --set-upstream-to=<remote>/<branch>`.
