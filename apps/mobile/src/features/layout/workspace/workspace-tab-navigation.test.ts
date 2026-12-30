import { describe, expect, it } from "vite-plus/test";
import { initialWorkspaceTabsState, type WorkspaceTab } from "./workspace-tabs-state";
import {
  rememberWorkspaceTabSelection,
  workspaceSelectionsIn,
  workspaceTabNavigationState,
  workspaceTabPage,
} from "./workspace-tab-navigation";

const home = { key: "home", name: "Home" };
const thread = {
  key: "thread",
  name: "Thread",
  params: { environmentId: "env", threadId: "thread-a" },
};
const pullRequest = {
  key: "pr",
  name: "PullRequest",
  params: { environmentId: "env", projectId: "project", repository: "o/r", number: 7 },
};
const issue = {
  key: "issue",
  name: "Issue",
  params: {
    environmentId: "env",
    projectId: "project",
    tracker: "github",
    scope: "o/r",
    issueKey: "12",
  },
};
const settings = { key: "settings", name: "Settings" };
const available = { thread: () => true, pullRequest: () => true, issue: () => true };
const names = (state: { routes: readonly { name: string }[] }) =>
  state.routes.map((route) => route.name);

describe("workspace tab selections", () => {
  it("remembers the chat, pull request and Settings page each tab showed", () => {
    const afterThread = workspaceSelectionsIn([home, thread], {});
    const afterPullRequest = workspaceSelectionsIn([home, pullRequest], afterThread);
    expect(afterPullRequest).toMatchObject({
      threads: thread.params,
      pullRequests: pullRequest.params,
    });
    const afterSettings = workspaceSelectionsIn(
      [home, settings, { key: "appearance", name: "SettingsAppearance" }],
      afterPullRequest,
    );
    expect(afterSettings.settings).toBe("SettingsAppearance");
    expect(workspaceSelectionsIn([home, thread], afterSettings)).toBe(afterSettings);
  });

  it("remembers a chat opened after Promachos was hidden", () => {
    const noted: WorkspaceTab[] = [];
    const next = rememberWorkspaceTabSelection(
      initialWorkspaceTabsState("promachos"),
      { hiddenNavigationTabs: ["promachos"] },
      (tab) => noted.push(tab),
    );
    expect(next.selectedTab).toBe("threads");
    expect(noted).toEqual(["threads"]);
    const chats = workspaceSelectionsIn([home, thread], {});
    const opened = workspaceSelectionsIn(
      [home, { key: "b", name: "Thread", params: { environmentId: "env", threadId: "chat-b" } }],
      chats,
      { tab: noted[0] },
    );
    expect(opened.threads).toMatchObject({ threadId: "chat-b" });
  });

  it("keeps a Promachos conversation out of the Chats page", () => {
    const promachos = {
      key: "prom",
      name: "Thread",
      params: { environmentId: "env", threadId: "prom-1" },
    };
    const undecided = {
      key: "undecided",
      name: "Thread",
      params: { environmentId: "env", threadId: "offline-home-1" },
    };
    const kindOf = (shown: { readonly threadId: string }) =>
      shown.threadId === "prom-1"
        ? ("promachos" as const)
        : shown.threadId === "offline-home-1"
          ? ("unknown" as const)
          : ("chat" as const);
    const chats = workspaceSelectionsIn([home, thread], {}, { tab: "threads", kindOf });
    expect(chats.threads).toMatchObject({ key: "thread", threadId: "thread-a" });
    expect(workspaceSelectionsIn([home, promachos], chats, { tab: "promachos" })).toBe(chats);
    // A link or notification opens it while Chats is the shown tab.
    expect(workspaceSelectionsIn([home, promachos], chats, { tab: "threads", kindOf })).toBe(chats);
    // Its machine has not said yet whether it is in the home: Chats keeps its own thread.
    expect(workspaceSelectionsIn([home, undecided], chats, { tab: "threads", kindOf })).toBe(chats);
    // Upstream removed the phone's return to the last chat; the columns layout still reopens it.
    const phone = {
      columns: true,
      check: {
        ...available,
        thread: (shown: { readonly threadId: string }) => kindOf(shown) === "chat",
      },
    };
    const back = workspaceTabNavigationState({ routes: [home] }, "threads", chats, phone);
    expect(back.routes.at(-1)).toMatchObject({ key: "thread", params: thread.params });
    // One remembered earlier, by a link or an older build, is refused when Chats opens.
    const remembered = { threads: { environmentId: "env", threadId: "prom-1", key: "prom" } };
    expect(
      names(workspaceTabNavigationState({ routes: [home] }, "threads", remembered, phone)),
    ).toEqual(["Home"]);
  });
});

describe("opening a workspace tab", () => {
  const columns = { columns: true, check: available };

  it("opens the remembered page beside the list with columns, and the list without", () => {
    const state = { routes: [home, thread] };
    const selections = workspaceSelectionsIn([home, issue], {
      threads: thread.params,
      pullRequests: pullRequest.params,
    });
    expect(names(workspaceTabNavigationState(state, "pullRequests", selections, columns))).toEqual([
      "Home",
      "PullRequest",
    ]);
    expect(
      names(
        workspaceTabNavigationState(state, "pullRequests", selections, {
          columns: false,
          check: available,
        }),
      ),
    ).toEqual(["Home"]);
    expect(workspaceTabNavigationState(state, "issues", selections, columns).routes).toEqual([
      home,
      issue,
    ]);
    expect(names(workspaceTabNavigationState(state, "settings", {}, columns))).toEqual([
      "Home",
      "Settings",
      "SettingsEnvironments",
    ]);
    expect(
      names(
        workspaceTabNavigationState(state, "settings", { settings: "SettingsMicrophone" }, columns),
      ),
    ).toEqual(["Home", "Settings", "SettingsVoice"]);
    // A hidden tab renders its page under the key that opening the tab later uses.
    for (const tab of ["pullRequests", "issues", "settings"] as const) {
      expect(workspaceTabNavigationState(state, tab, selections, columns).routes.at(-1)?.key).toBe(
        workspaceTabPage(state, tab, selections, columns)?.key,
      );
    }
  });

  it("reopens a tab's page under the key it had, so its kept screen is reused", () => {
    const columnsAvailable = { columns: true, check: available };
    let selections = workspaceSelectionsIn([home, thread], {});
    const away = workspaceTabNavigationState(
      { routes: [home, thread] },
      "pullRequests",
      selections,
      {
        columns: false,
        check: available,
      },
    );
    selections = workspaceSelectionsIn(away.routes, selections);
    const back = workspaceTabNavigationState(away, "threads", selections, columnsAvailable);
    expect(back.routes.at(-1)).toMatchObject({ key: "thread", params: thread.params });
  });

  it("reopens a draft the tab showed after its last chat, until another chat opens", () => {
    const columns = { columns: true, check: available };
    const draft = { key: "draft", name: "Thread", params: { draft: { requestId: "r" } } };
    const withDraft = workspaceSelectionsIn(
      [home, draft],
      workspaceSelectionsIn([home, thread], {}),
    );
    const back = workspaceTabNavigationState(
      { routes: [home, settings] },
      "threads",
      withDraft,
      columns,
    );
    expect(back.routes.at(-1)).toEqual(draft);
    const afterChat = workspaceSelectionsIn([home, thread], withDraft);
    const again = workspaceTabNavigationState(
      { routes: [home, settings] },
      "threads",
      afterChat,
      columns,
    );
    expect(again.routes.at(-1)).toMatchObject({ key: "thread", params: thread.params });
  });

  it("falls back to the list for a chat that no longer exists, or an unknown Settings page", () => {
    const missing = { thread: () => false, pullRequest: () => true, issue: () => false };
    expect(
      names(
        workspaceTabNavigationState(
          { routes: [home] },
          "threads",
          { threads: thread.params },
          {
            columns: true,
            check: missing,
          },
        ),
      ),
    ).toEqual(["Home"]);
    expect(
      names(
        workspaceTabNavigationState(
          { routes: [home] },
          "issues",
          { issues: issue.params },
          {
            columns: true,
            check: missing,
          },
        ),
      ),
    ).toEqual(["Home"]);
    expect(
      names(
        workspaceTabNavigationState(
          { routes: [home] },
          "settings",
          { settings: "SettingsGone" },
          columns,
        ),
      ),
    ).toEqual(["Home", "Settings", "SettingsEnvironments"]);
  });
});
