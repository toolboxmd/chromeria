import { createSearchHighlight } from "../sidebar/SidebarSearchResults";
import { expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

import { render } from "../../../test/render";
import { makeThreadFixture } from "../../test-fixtures";
import { PromachosSearchResults, type usePromachosSearch } from "./PromachosSearch";

it("opens a search result on click", async () => {
  const thread = makeThreadFixture({ title: "Birthday dinner ideas" });
  const select = vi.fn();
  const search: ReturnType<typeof usePromachosSearch> = {
    query: "dinner",
    setQuery: () => {},
    isSearching: true,
    results: [thread],
    activeIndex: 0,
    resultKeys: [thread.id],
    searchHighlight: createSearchHighlight(),
    highlight: () => {},
    select,
    clear: () => {},
    onKeyDown: () => {},
    messageMatchOf: () => null,
    matchQuery: "dinner",
    isPending: false,
    failed: false,
  };
  await using screen = await render(
    <PromachosSearchResults
      search={search}
      routeThreadKey={null}
      isSettled={() => false}
      onContextMenu={() => {}}
    />,
  );
  await userEvent.click(screen.getByRole("option", { name: /Birthday dinner ideas/ }));
  expect(select).toHaveBeenCalledWith(thread);
});
