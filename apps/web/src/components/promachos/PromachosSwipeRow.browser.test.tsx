import { expect, it, vi } from "vite-plus/test";
import { commands } from "vite-plus/test/browser";

import "../../index.css";

import { render } from "../../../test/render";
import { PromachosSwipeRow, type PromachosSwipeAction } from "./PromachosSwipeRow";

declare module "vite-plus/test/browser" {
  interface BrowserCommands {
    /** Defined in vite.config.ts. Sends a real wheel scroll over the element. */
    wheelOver: (selector: string, deltaX: number, deltaY: number) => Promise<void>;
  }
}

const action = (label: string): PromachosSwipeAction => ({
  label,
  icon: null,
  tone: "primary",
  onAct: () => {},
});

const NAMES = ["one", "two", "three", "four", "five", "six"];

it("opens one row at a time on a sideways wheel and lets a vertical wheel scroll the list", async () => {
  await using screen = await render(
    <ul data-testid="list" style={{ width: 300, height: 150, overflowY: "auto" }}>
      {NAMES.map((name) => (
        <li key={name} data-testid={name}>
          <PromachosSwipeRow leading={action(`Snooze ${name}`)} trailing={action(`Settle ${name}`)}>
            <div style={{ height: 72 }}>{name}</div>
          </PromachosSwipeRow>
        </li>
      ))}
    </ul>,
    // The row is plain markup; it needs no route.
    { router: false },
  );
  const list = screen.getByTestId("list").element();
  const row = (name: string) =>
    screen.getByTestId(name).element().querySelector<HTMLElement>("[data-promachos-swipe-row]")!;
  // Every row rests past its leading action.
  expect(NAMES.map((name) => row(name).scrollLeft)).toEqual(NAMES.map(() => 64));

  // Fingers left: the trailing action shows, and the row snaps fully open.
  await commands.wheelOver('[data-testid="one"]', 100, 0);
  await vi.waitFor(() => expect(row("one").scrollLeft).toBe(128));

  // Swiping a second row opens it and closes the first.
  await commands.wheelOver('[data-testid="two"]', -100, 0);
  await vi.waitFor(() => {
    expect(row("two").scrollLeft).toBe(0);
    expect(row("one").scrollLeft).toBe(64);
  });

  // A vertical wheel over a row scrolls the list, not the row.
  await commands.wheelOver('[data-testid="one"]', 0, 120);
  await vi.waitFor(() => expect(list.scrollTop).toBeGreaterThan(0));
  expect(row("one").scrollLeft).toBe(64);
});

it("keeps rows at rest when the list reorders", async () => {
  const list = (names: ReadonlyArray<string>, hidden = false) => (
    <ul style={{ width: 300, display: hidden ? "none" : undefined }}>
      {names.map((name) => (
        <li key={name} data-testid={name}>
          <PromachosSwipeRow leading={action(`Snooze ${name}`)} trailing={action(`Settle ${name}`)}>
            <div style={{ height: 72 }}>{name}</div>
          </PromachosSwipeRow>
        </li>
      ))}
    </ul>
  );
  // The row is plain markup; it needs no route.
  await using screen = await render(list(NAMES), { router: false });
  const row = (name: string) =>
    screen.getByTestId(name).element().querySelector<HTMLElement>("[data-promachos-swipe-row]")!;

  // "five" moves to the top, as a conversation does when it starts working. React re-inserts
  // the rows that were above it, and a re-inserted scroller starts at its leading action.
  await screen.rerender(list(["five", "one", "two", "three", "four", "six"]));
  expect(NAMES.map((name) => row(name).scrollLeft)).toEqual(NAMES.map(() => 64));

  // A row re-inserted while hidden (the closed narrow sheet) rests once it shows.
  await screen.rerender(list(["six", "five", "one", "two", "three", "four"], true));
  await screen.rerender(list(["six", "five", "one", "two", "three", "four"]));
  await vi.waitFor(() =>
    expect(NAMES.map((name) => row(name).scrollLeft)).toEqual(NAMES.map(() => 64)),
  );

  // A re-inserted row still swipes, and still closes the row opened before it.
  await commands.wheelOver('[data-testid="one"]', 100, 0);
  await vi.waitFor(() => expect(row("one").scrollLeft).toBe(128));
  await commands.wheelOver('[data-testid="two"]', -100, 0);
  await vi.waitFor(() => {
    expect(row("two").scrollLeft).toBe(0);
    expect(row("one").scrollLeft).toBe(64);
  });
});
