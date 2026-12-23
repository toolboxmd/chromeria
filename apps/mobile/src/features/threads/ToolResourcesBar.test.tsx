import { act, StrictMode, Suspense, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { resourcesFromToolItem } from "@t3tools/shared/toolOutput";
import { expect, it, vi } from "vite-plus/test";

vi.mock("react-native", () => ({
  Platform: { OS: "ios" },
  View: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
  ScrollView: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
  Pressable: ({ children, onPress }: { children?: ReactNode; onPress?: () => void }) => (
    <button type="button" onClick={onPress}>
      {children}
    </button>
  ),
}));
vi.mock("react-native-safe-area-context", () => ({
  SafeAreaView: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
}));
vi.mock("../../components/ui/AppText", () => ({
  AppText: ({ children }: { children?: ReactNode }) => <span>{children}</span>,
}));
vi.mock("../../components/ui/Dialog", () => ({ alert: () => {} }));
vi.mock("../../lib/attachmentDownload", () => ({ downloadAndShareAttachment: () => {} }));
vi.mock("../../state/assets", () => ({ useRefreshAssetUrl: () => async () => null }));
const refreshList = vi.hoisted(() => vi.fn());
vi.mock("../../state/preview", () => ({ previewEnvironment: { list: () => ({}) } }));
vi.mock("@effect/atom-react", async () => {
  const { createContext } = await import("react");
  return { RegistryContext: createContext({ refresh: refreshList }) };
});

import { ToolResourcesBar } from "./ToolResourcesBar";

it("hides View browser only when a list received after the tab names another run", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  refreshList.mockClear();
  const environmentId = EnvironmentId.make("environment-a");
  const threadId = ThreadId.make("thread-a");
  const tab = (name: string, epoch: string) =>
    resourcesFromToolItem({
      status: "completed",
      output: {
        resource: {
          type: "preview",
          environmentId,
          threadId,
          tabId: `${name}_${epoch}`,
          serverEpoch: epoch,
        },
      },
    })[0]!;
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const show = (resource: ReturnType<typeof tab>, serverEpoch: string | null, listSeq: number) =>
    act(async () =>
      root.render(
        <ToolResourcesBar
          environmentId={environmentId}
          threadId={threadId}
          resources={[resource]}
          list={{ serverEpoch, listSeq }}
          onOpen={() => {}}
        />,
      ),
    );
  const shown = () => container.textContent === "View browser";
  try {
    // Cold launch: history shows a run-1 tab before any list, so it stays until one arrives.
    const old = tab("tab_cold", "epoch-1");
    await show(old, null, 0);
    expect(shown()).toBe(true);
    // The first list (#1) is from run 2 but may predate the tab: it stays and asks once more.
    await show(old, "epoch-2", 1);
    expect(shown()).toBe(true);
    expect(refreshList).toHaveBeenCalledTimes(1);
    // List #2, received after the tab was read, still names run 2: the tab's run ended.
    await show(old, "epoch-2", 2);
    expect(shown()).toBe(false);

    // The browser capability goes off (no list, sequence 0) while a run-4 tab arrives, then
    // returns with the warm run-2 list: the tab was never read against a list, so it stays.
    refreshList.mockClear();
    const gap = tab("tab_gap", "epoch-4");
    await show(gap, null, 0);
    expect(shown()).toBe(true);
    await show(gap, "epoch-2", 2);
    expect(shown()).toBe(true);
    expect(refreshList).toHaveBeenCalledTimes(1);

    // A live run-3 tab arrives while the client still holds that run-2 list: it stays shown and
    // asks for one newer list, whatever times the tool reported.
    refreshList.mockClear();
    const live = tab("tab_live", "epoch-3");
    await show(live, "epoch-2", 3);
    expect(shown()).toBe(true);
    expect(refreshList).toHaveBeenCalledTimes(1);
    await show(live, "epoch-2", 3);
    expect(refreshList).toHaveBeenCalledTimes(1);
    // The newer list confirms run 3.
    await show(live, "epoch-3", 4);
    expect(shown()).toBe(true);

    // A tab from the listed run stays, as does any tab while no list has arrived.
    await show(tab("tab_same", "epoch-3"), "epoch-3", 4);
    expect(shown()).toBe(true);
    await show(tab("tab_nolist", "epoch-9"), null, 0);
    expect(shown()).toBe(true);
  } finally {
    await act(async () => root.unmount());
    container.remove();
    vi.unstubAllGlobals();
  }
});

it("judges a linked tab only in its owning thread, against that thread's list", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  refreshList.mockClear();
  const caller = { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("a") };
  const owner = { environmentId: EnvironmentId.make("env-b"), threadId: ThreadId.make("b") };
  const [linked] = resourcesFromToolItem({
    status: "completed",
    output: {
      resource: {
        type: "preview",
        ...owner,
        tabId: "tab_linked_epoch-new",
        serverEpoch: "epoch-new",
      },
    },
  });
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const show = (thread: typeof caller, list: { serverEpoch: string | null; listSeq: number }) =>
    act(async () =>
      root.render(
        <ToolResourcesBar {...thread} resources={[linked!]} list={list} onOpen={() => {}} />,
      ),
    );
  const shown = () => container.textContent === "View browser";
  try {
    // Seen first in the caller thread, whose own list is later: not judged there.
    await show(caller, { serverEpoch: "epoch-caller", listSeq: 3 });
    expect(shown()).toBe(true);
    expect(refreshList).not.toHaveBeenCalled();
    // Then in its owner, whose cached list (#8) predates the restart: it stays and asks once.
    await show(owner, { serverEpoch: "epoch-old", listSeq: 8 });
    expect(shown()).toBe(true);
    expect(refreshList).toHaveBeenCalledTimes(1);
    // The owner's newer list names its run.
    await show(owner, { serverEpoch: "epoch-new", listSeq: 9 });
    expect(shown()).toBe(true);
  } finally {
    await act(async () => root.unmount());
    container.remove();
    vi.unstubAllGlobals();
  }
});

it("settles a long history of old tabs with one refresh", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  refreshList.mockClear();
  const thread = { environmentId: EnvironmentId.make("env-long"), threadId: ThreadId.make("long") };
  const history = Array.from(
    { length: 1_001 },
    (_, index) =>
      resourcesFromToolItem({
        status: "completed",
        output: {
          resource: {
            type: "preview",
            ...thread,
            tabId: `tab_${index}_epoch-1`,
            serverEpoch: "epoch-1",
          },
        },
      })[0]!,
  );
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const show = (listSeq: number) =>
    act(async () =>
      root.render(
        <ToolResourcesBar
          {...thread}
          resources={history}
          list={{ serverEpoch: "epoch-2", listSeq }}
          onOpen={() => {}}
        />,
      ),
    );
  try {
    await show(10);
    expect(refreshList).toHaveBeenCalledTimes(1);
    for (const listSeq of [11, 12, 13]) await show(listSeq);
    expect(container.textContent).toBe("");
    expect(refreshList).toHaveBeenCalledTimes(1);
  } finally {
    await act(async () => root.unmount());
    container.remove();
    vi.unstubAllGlobals();
  }
});

it.each(["strict mode replay", "a row replaced in the same commit"] as const)(
  "keeps a tab's first read through %s",
  async (sequence) => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    refreshList.mockClear();
    const thread = {
      environmentId: EnvironmentId.make(`env-${sequence}`),
      threadId: ThreadId.make("lifecycle"),
    };
    const [old] = resourcesFromToolItem({
      status: "completed",
      output: {
        resource: { type: "preview", ...thread, tabId: "tab_1_epoch-1", serverEpoch: "epoch-1" },
      },
    });
    const container = document.createElement("div");
    document.body.append(container);
    const root = createRoot(container);
    const show = (key: string, listSeq: number) => {
      const bar = (
        <ToolResourcesBar
          key={key}
          {...thread}
          resources={[old!]}
          list={{ serverEpoch: "epoch-2", listSeq }}
          onOpen={() => {}}
        />
      );
      return act(async () =>
        root.render(sequence === "strict mode replay" ? <StrictMode>{bar}</StrictMode> : bar),
      );
    };
    try {
      // List #10 is cached from before the tab was read: one refresh.
      await show("a", 10);
      expect(container.textContent).toBe("View browser");
      if (sequence === "a row replaced in the same commit") await show("b", 10);
      expect(refreshList).toHaveBeenCalledTimes(1);
      // List #11 arrived after the first read: the tab's run ended, and nothing asks again.
      await show(sequence === "strict mode replay" ? "a" : "b", 11);
      expect(container.textContent).toBe("");
      expect(refreshList).toHaveBeenCalledTimes(1);
    } finally {
      await act(async () => root.unmount());
      container.remove();
      vi.unstubAllGlobals();
    }
  },
);

it("keeps nothing from a render React abandons before committing", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  refreshList.mockClear();
  const thread = {
    environmentId: EnvironmentId.make("env-abandoned"),
    threadId: ThreadId.make("x"),
  };
  const [old] = resourcesFromToolItem({
    status: "completed",
    output: {
      resource: { type: "preview", ...thread, tabId: "tab_1_epoch-1", serverEpoch: "epoch-1" },
    },
  });
  const gate = { suspended: true };
  const never = new Promise<never>(() => {});
  function Gate() {
    if (gate.suspended) throw never;
    return null;
  }
  const bar = (listSeq: number) => (
    <ToolResourcesBar
      {...thread}
      resources={[old!]}
      list={{ serverEpoch: "epoch-2", listSeq }}
      onOpen={() => {}}
    />
  );
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    // The bar renders at list #10, but a sibling suspends and the boundary shows its fallback.
    await act(async () =>
      root.render(
        <Suspense fallback={null}>
          {bar(10)}
          <Gate />
        </Suspense>,
      ),
    );
    expect(container.textContent).toBe("");
    expect(refreshList).not.toHaveBeenCalled();
    // Its first committed read is at #11, so #11 cannot settle it: it stays and asks once.
    gate.suspended = false;
    await act(async () => root.render(bar(11)));
    expect(container.textContent).toBe("View browser");
    expect(refreshList).toHaveBeenCalledTimes(1);
  } finally {
    await act(async () => root.unmount());
    container.remove();
    vi.unstubAllGlobals();
  }
});

it("gives distinct keys when a thread reopens the same device or repeats downloads and attachments", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  refreshList.mockClear();
  const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
  const environmentId = EnvironmentId.make("env-keys");
  const threadId = ThreadId.make("thread-keys");
  const digest = "a".repeat(64);
  const previewResource = {
    type: "preview" as const,
    environmentId,
    threadId,
    tabId: "tab_1_epoch-1",
    serverEpoch: "epoch-1",
  };
  const [deviceFirst, deviceSecond, downloadFirst, downloadSecond, peerInline, peerAttachment] =
    resourcesFromToolItem({
      status: "completed",
      output: {
        resources: [
          {
            type: "device",
            environmentId,
            threadId,
            hostId: "local",
            deviceId: "sim-1",
            toolSessionId: "00000000-0000-4000-8000-000000000001",
            platform: "ios",
          },
          {
            type: "device",
            environmentId,
            threadId,
            hostId: "local",
            deviceId: "sim-1",
            toolSessionId: "00000000-0000-4000-8000-000000000002",
            platform: "ios",
          },
          {
            _tag: "native-browser-download",
            resource: previewResource,
            downloadId: "00000000-0000-4000-8000-000000000011",
            name: "report.pdf",
            mimeType: "application/octet-stream",
            sizeBytes: 128,
            digest,
          },
          {
            _tag: "native-browser-download",
            resource: previewResource,
            downloadId: "00000000-0000-4000-8000-000000000012",
            name: "report.pdf",
            mimeType: "application/octet-stream",
            sizeBytes: 128,
            digest,
          },
          {
            _tag: "peer-attachment",
            threadId,
            reference: {
              environmentId,
              attachmentId: "att-1",
              owner: digest,
              name: "log.txt",
              digest,
              mimeType: "text/plain",
              sizeBytes: 64,
            },
            disposition: "inline",
          },
          {
            _tag: "peer-attachment",
            threadId,
            reference: {
              environmentId,
              attachmentId: "att-1",
              owner: digest,
              name: "log.txt",
              digest,
              mimeType: "text/plain",
              sizeBytes: 64,
            },
            disposition: "attachment",
          },
        ],
      },
    });
  const onOpen = vi.fn();
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    // First device_open, then device_close and a second device_open on the same simulator.
    await act(async () =>
      root.render(
        <ToolResourcesBar
          environmentId={environmentId}
          threadId={threadId}
          resources={[deviceFirst!]}
          list={{ serverEpoch: "epoch-1", listSeq: 1 }}
          onOpen={onOpen}
        />,
      ),
    );
    await act(async () =>
      root.render(
        <ToolResourcesBar
          environmentId={environmentId}
          threadId={threadId}
          resources={[
            deviceFirst!,
            deviceSecond!,
            downloadFirst!,
            downloadSecond!,
            peerInline!,
            peerAttachment!,
          ]}
          list={{ serverEpoch: "epoch-1", listSeq: 1 }}
          onOpen={onOpen}
        />,
      ),
    );
    expect(errorSpy).not.toHaveBeenCalled();
    const buttons = Array.from(container.querySelectorAll("button"));
    expect(buttons).toHaveLength(6);
    buttons[0]!.click();
    buttons[1]!.click();
    expect(onOpen).toHaveBeenNthCalledWith(1, deviceFirst);
    expect(onOpen).toHaveBeenNthCalledWith(2, deviceSecond);
  } finally {
    await act(async () => root.unmount());
    container.remove();
    errorSpy.mockRestore();
    vi.unstubAllGlobals();
  }
});
