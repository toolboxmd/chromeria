import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { PreviewSessionSnapshot } from "@t3tools/contracts/preview";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { expect, it, vi } from "vite-plus/test";

import { render } from "../../../test/render";
import { AppAtomRegistryProvider } from "../../rpc/atomRegistry";
import { resetPreviewStateForTests, updatePreviewServerSnapshot } from "../../previewStateStore";
import { selectActiveRightPanelSurface, useRightPanelStore } from "../../rightPanelStore";

const state = vi.hoisted(() => ({ adjust: vi.fn() }));

vi.mock("../../state/use-atom-command", () => ({ useAtomCommand: () => state.adjust }));
vi.mock("../../state/preview", () => ({ previewEnvironment: { adjust: {} } }));

import { SiteHoldChatCards } from "./SiteHoldChatCards";

const threadRef = {
  environmentId: EnvironmentId.make("env"),
  threadId: ThreadId.make("held-thread"),
};

function tab(siteHold: boolean, updatedAt: string): PreviewSessionSnapshot {
  return {
    threadId: threadRef.threadId,
    tabId: "tab-1",
    navStatus: { _tag: "Success", url: "https://trackersignup.org/", title: "Just a moment" },
    canGoBack: false,
    canGoForward: false,
    runtime: "server",
    updatedAt,
    ...(siteHold
      ? {
          siteHold: {
            site: "trackersignup.org",
            vendor: "cloudflare",
            kind: "challenge",
            url: "https://trackersignup.org/",
            since: updatedAt,
          },
        }
      : {}),
  } as PreviewSessionSnapshot;
}

function setup() {
  resetPreviewStateForTests();
  state.adjust.mockReset();
  state.adjust.mockResolvedValue(AsyncResult.success(tab(false, "2026-12-08T10:00:02.000Z")));
  updatePreviewServerSnapshot(threadRef, tab(true, "2026-12-08T10:00:00.000Z"));
}

it("shows a thread's Site hold in the chat until the person clears it", async () => {
  setup();
  await using screen = await render(
    <AppAtomRegistryProvider>
      <SiteHoldChatCards threadRef={threadRef} />
    </AppAtomRegistryProvider>,
  );
  await expect.element(screen.getByText(/asks for a human check/)).toBeVisible();
  // A chat that loses its thread, or becomes a side pane, passes no ref and shows nothing.
  await screen.rerender(
    <AppAtomRegistryProvider>
      <SiteHoldChatCards threadRef={null} />
    </AppAtomRegistryProvider>,
  );
  await expect.element(screen.getByRole("alert")).not.toBeInTheDocument();
  await screen.rerender(
    <AppAtomRegistryProvider>
      <SiteHoldChatCards threadRef={threadRef} />
    </AppAtomRegistryProvider>,
  );
  // The same hold reported again is still one card.
  updatePreviewServerSnapshot(threadRef, tab(true, "2026-12-08T10:00:01.000Z"));
  await expect.element(screen.getByText(/asks for a human check/)).toBeVisible();
  expect(screen.getByRole("alert").elements()).toHaveLength(1);

  await screen.getByRole("button", { name: "Open tab" }).click();
  expect(
    selectActiveRightPanelSurface(useRightPanelStore.getState().byThreadKey, threadRef),
  ).toMatchObject({ kind: "preview", resourceId: "tab-1" });

  await screen.getByRole("button", { name: "Done" }).click();
  expect(state.adjust).toHaveBeenCalledWith({
    environmentId: threadRef.environmentId,
    input: { threadId: threadRef.threadId, tabId: "tab-1", clear: "siteHold" },
  });
  await expect.element(screen.getByRole("alert")).not.toBeInTheDocument();
});
