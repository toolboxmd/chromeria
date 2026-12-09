import { expect, it, vi } from "vite-plus/test";
import { commands, userEvent } from "vite-plus/test/browser";

import "../../index.css";

import { render } from "../../../test/render";
import { PromachosSwipeRow, type PromachosSwipeAction } from "./PromachosSwipeRow";

declare module "vite-plus/test/browser" {
  interface BrowserCommands {
    /** Defined in vite.config.ts. Sends a real wheel scroll over the element. */
    wheelOver: (selector: string, deltaX: number, deltaY: number) => Promise<void>;
    /** Defined in vite.config.ts. One swipe: several wheel events with no pause between them. */
    wheelSeries: (
      selector: string,
      deltas: ReadonlyArray<readonly [number, number]>,
    ) => Promise<void>;
  }
}

const action = (label: string): PromachosSwipeAction => ({
  label,
  icon: null,
  tone: "primary",
  onAct: () => {},
});

const NAMES = ["one", "two", "three", "four", "five", "six"];

/** Calls back when the row shows its armed cue, however briefly. */
function watchArmed(row: HTMLElement, onArmed: () => void): Disposable {
  const observer = new MutationObserver(() => {
    if (row.hasAttribute("data-armed")) onArmed();
  });
  observer.observe(row, { attributes: true, attributeFilter: ["data-armed"] });
  return { [Symbol.dispose]: () => observer.disconnect() };
}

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

it("opens on a mouse drag, which sends no wheel events, and keeps a plain click", async () => {
  const onOpen = vi.fn();
  await using screen = await render(
    <ul style={{ width: 300 }}>
      <li data-testid="below" style={{ height: 40 }} />
      <li data-testid="one">
        <PromachosSwipeRow leading={action("Snooze one")} trailing={action("Settle one")}>
          {/* A link, as the conversation row is: the browser would drag it as a link. */}
          <a
            href="#one"
            style={{ display: "block", height: 72 }}
            onClick={(event) => {
              event.preventDefault();
              onOpen();
            }}
          >
            one
          </a>
        </PromachosSwipeRow>
      </li>
    </ul>,
    // The row is plain markup; it needs no route.
    { router: false },
  );
  const row = screen
    .getByTestId("one")
    .element()
    .querySelector<HTMLElement>("[data-promachos-swipe-row]")!;
  const dragTo = async (from: number, to: number) => {
    await userEvent.hover(row, { position: { x: from, y: 36 } });
    await commands.pointerDown();
    await userEvent.hover(row, { position: { x: (from + to) / 2, y: 38 } });
    await userEvent.hover(row, { position: { x: to, y: 36 } });
    await commands.pointerUp();
  };

  // Dragging the row left pulls the trailing action in, and the release opens no conversation.
  await dragTo(220, 120);
  await vi.waitFor(() => expect(row.scrollLeft).toBe(128));
  expect(onOpen).not.toHaveBeenCalled();

  // Dragging it back right, past rest, shows the leading action.
  await dragTo(80, 240);
  await vi.waitFor(() => expect(row.scrollLeft).toBe(0));
  expect(onOpen).not.toHaveBeenCalled();

  // A press that leaves the row and lets go elsewhere is over: coming back without the button
  // held moves nothing and leaves the snap points on.
  await dragTo(200, 136);
  await vi.waitFor(() => expect(row.scrollLeft).toBe(64));
  await userEvent.hover(row, { position: { x: 200, y: 36 } });
  await commands.pointerDown();
  await userEvent.hover(screen.getByTestId("below"), { position: { x: 200, y: 10 } });
  await commands.pointerUp();
  await userEvent.hover(row, { position: { x: 200, y: 36 } });
  await userEvent.hover(row, { position: { x: 120, y: 36 } });
  expect(row.scrollLeft).toBe(64);
  expect(row.style.scrollSnapType).toBe("");

  // A short drag falls back to rest, and a press without movement is still a click.
  await dragTo(100, 80);
  await vi.waitFor(() => expect(row.scrollLeft).toBe(64));
  await userEvent.click(screen.getByRole("link", { name: "one" }));
  expect(onOpen).toHaveBeenCalledTimes(1);
});

it("runs the trailing action on a long swipe left, and only shows it on a short one", async () => {
  const settle = vi.fn();
  const snooze = vi.fn();
  const opened = vi.fn();
  const names = [
    "drag",
    "wheel",
    "back",
    "past",
    "vertical",
    "atstop",
    "resting",
    "press",
    "gated",
    "gone",
    "long",
  ];
  // `gated` rows have lost their actions; `gone` rows have left the list.
  const list = (gated: ReadonlyArray<string> = [], gone: ReadonlyArray<string> = []) => (
    <ul style={{ width: 300 }}>
      {/* Not a swipe row: a group header, as the sidebar has. */}
      <li data-testid="header" style={{ height: 24 }}>
        Settled
      </li>
      {names
        .filter((name) => !gone.includes(name))
        .map((name) => (
          <li
            key={name}
            data-testid={name}
            // Any click the row lets through, wherever in the row it lands.
            onClick={() => opened(name)}
          >
            <PromachosSwipeRow
              leading={
                gated.includes(name)
                  ? null
                  : { ...action(`Snooze ${name}`), onAct: () => snooze(name) }
              }
              trailing={
                gated.includes(name)
                  ? null
                  : { ...action(`Settle ${name}`), onAct: () => settle(name) }
              }
            >
              <div style={{ height: 72 }}>{name}</div>
            </PromachosSwipeRow>
          </li>
        ))}
    </ul>
  );
  // The row is plain markup; it needs no route.
  await using screen = await render(list(), { router: false });
  const row = (name: string) =>
    screen.getByTestId(name).element().querySelector<HTMLElement>("[data-promachos-swipe-row]")!;
  const drag = async (name: string, from: number, to: number) => {
    const target = row(name);
    await userEvent.hover(target, { position: { x: from, y: 36 } });
    await commands.pointerDown();
    await userEvent.hover(target, { position: { x: (from + to) / 2, y: 36 } });
    await userEvent.hover(target, { position: { x: to, y: 36 } });
    await commands.pointerUp();
  };

  // At rest no action lies inside the row, so a click anywhere on it opens the conversation.
  for (const name of names) {
    const box = row(name).getBoundingClientRect();
    const buttons = [...row(name).querySelectorAll("button")].map((button) =>
      button.getBoundingClientRect(),
    );
    expect(buttons.every((button) => button.right <= box.left || button.left >= box.right)).toBe(
      true,
    );
  }

  // The mouse's own pointer id, read off its first press.
  const mouse = { id: -1 };
  window.addEventListener("pointerdown", (event) => (mouse.id = event.pointerId), {
    capture: true,
    once: true,
  });

  // A short drag shows the action and runs nothing.
  await drag("drag", 220, 120);
  await vi.waitFor(() => expect(row("drag").scrollLeft).toBe(128));
  expect(settle).not.toHaveBeenCalled();

  // A long drag from rest arms the action, and the release runs it once.
  await drag("drag", 150, 214);
  await vi.waitFor(() => expect(row("drag").scrollLeft).toBe(64));
  await userEvent.hover(row("drag"), { position: { x: 280, y: 36 } });
  await commands.pointerDown();
  await userEvent.hover(row("drag"), { position: { x: 150, y: 36 } });
  await userEvent.hover(row("drag"), { position: { x: 60, y: 36 } });
  expect(row("drag").hasAttribute("data-armed")).toBe(true);
  // The cue: the content keeps moving and the action stretches into the room it leaves.
  const content = row("drag").querySelector<HTMLElement>("[data-promachos-content]")!;
  const settleButton = row("drag").querySelector<HTMLElement>("[data-promachos-trailing] button")!;
  expect(getComputedStyle(content).transform).not.toBe("none");
  expect(settleButton.getBoundingClientRect().width).toBeGreaterThan(100);

  // Another pointer lifting elsewhere is not this drag's release: it stays armed, nothing runs.
  // It presses on this same row first, which must not end the mouse's drag either.
  const other = { pointerId: mouse.id + 1, pointerType: "touch", bubbles: true };
  row("drag").dispatchEvent(new PointerEvent("pointerdown", other));
  expect(row("drag").hasAttribute("data-armed")).toBe(true);
  window.dispatchEvent(new PointerEvent("pointerup", other));
  window.dispatchEvent(new PointerEvent("pointercancel", other));
  expect(row("drag").hasAttribute("data-armed")).toBe(true);
  expect(settle).not.toHaveBeenCalled();

  // A press the browser cancels while armed runs nothing, then or when the button comes up.
  window.dispatchEvent(new PointerEvent("pointercancel", { pointerId: mouse.id }));
  expect(row("drag").hasAttribute("data-armed")).toBe(false);
  await commands.pointerUp();
  await vi.waitFor(() => expect(row("drag").scrollLeft).toBe(128));
  expect(settle).not.toHaveBeenCalled();

  // A press elsewhere by another pointer closes the row and takes the armed drag with it.
  // (The synthetic cancel above was followed by a real release, which did click.)
  opened.mockClear();
  await userEvent.hover(row("drag"), { position: { x: 280, y: 36 } });
  await commands.pointerDown();
  await userEvent.hover(row("drag"), { position: { x: 180, y: 36 } });
  await userEvent.hover(row("drag"), { position: { x: 100, y: 36 } });
  expect(row("drag").hasAttribute("data-armed")).toBe(true);
  // It presses another row, whose own handler must not undo what closing this one set up.
  row("wheel").dispatchEvent(new PointerEvent("pointerdown", other));
  expect(row("drag").hasAttribute("data-armed")).toBe(false);
  // The click to swallow is the mouse's own. A tap by the other pointer and Enter on the row's
  // link both open the conversation, and neither uses the mark up.
  row("drag").dispatchEvent(new PointerEvent("click", { ...other, detail: 1 }));
  expect(opened).toHaveBeenCalledTimes(1);
  row("drag").dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 0 }));
  expect(opened).toHaveBeenCalledTimes(2);
  await commands.pointerUp();
  await vi.waitFor(() => expect(row("drag").scrollLeft).toBe(64));
  expect(settle).not.toHaveBeenCalled();
  // The mouse coming up over the row is still the end of a drag, not a click on the conversation.
  expect(opened).toHaveBeenCalledTimes(2);
  // With that release handled the mark is gone: a later tap on the row opens it.
  await vi.waitFor(() => {
    row("drag").dispatchEvent(new PointerEvent("click", { ...other, detail: 1 }));
    expect(opened.mock.calls.length).toBeGreaterThan(2);
  });

  // The same drag let go while armed runs the action once.
  await userEvent.hover(row("drag"), { position: { x: 280, y: 36 } });
  await commands.pointerDown();
  await userEvent.hover(row("drag"), { position: { x: 180, y: 36 } });
  await userEvent.hover(row("drag"), { position: { x: 100, y: 36 } });
  expect(row("drag").hasAttribute("data-armed")).toBe(true);
  await commands.pointerUp();
  await vi.waitFor(() => expect(settle).toHaveBeenCalledTimes(1));
  expect(settle).toHaveBeenCalledWith("drag");
  expect(row("drag").hasAttribute("data-armed")).toBe(false);

  // A wheel swipe is decided once its input has gone quiet; the row says while it is pending.
  const decided = (name: string) =>
    vi.waitFor(() => expect(row(name).hasAttribute("data-wheel-swipe")).toBe(false));

  // A short swipe and a modest one only show the action.
  await commands.wheelOver('[data-testid="wheel"]', 100, 0);
  await vi.waitFor(() => expect(row("wheel").scrollLeft).toBe(128));
  await decided("wheel");
  await userEvent.click(screen.getByTestId("vertical"), { position: { x: 4, y: 4 } });
  await vi.waitFor(() => expect(row("wheel").scrollLeft).toBe(64));
  await commands.wheelOver('[data-testid="wheel"]', 150, 0);
  await vi.waitFor(() => expect(row("wheel").scrollLeft).toBe(128));
  await decided("wheel");

  // A swipe that went far enough and came back is decided where it stopped.
  await commands.wheelSeries('[data-testid="back"]', [
    [200, 0],
    [200, 0],
    [-250, 0],
    [5, 0],
  ]);
  await decided("back");

  // The row stops at its open point, so a swipe far past it and back by less still ends short.
  await commands.wheelSeries('[data-testid="past"]', [
    [400, 0],
    [400, 0],
    [-300, 0],
  ]);
  await decided("past");

  // A vertical scroll that drifts sideways is not a swipe, however far the drift adds up.
  await commands.wheelSeries('[data-testid="vertical"]', [
    [100, 240],
    [100, 240],
    [100, 240],
    [100, 240],
  ]);
  await decided("vertical");
  expect(settle).toHaveBeenCalledTimes(1);

  // Wheel events sent from the page arrive with no delay between them, so nothing here can
  // race the quiet timer. They scroll nothing: the row is put where it should stand first.
  const wheel = (name: string, deltaX: number, deltaY = 0) =>
    row(name).dispatchEvent(new WheelEvent("wheel", { deltaX, deltaY, bubbles: true }));
  const openRow = async (name: string) => {
    row(name).scrollLeft = 128;
    await vi.waitFor(() => expect(row(name).scrollLeft).toBe(128));
  };

  // A vertical scroll over a row at its stop, turning sideways late, is still a vertical scroll:
  // the events that began it count.
  await openRow("atstop");
  wheel("atstop", 0, 400);
  wheel("atstop", 125, 80);
  wheel("atstop", 125, 80);
  expect(row("atstop").hasAttribute("data-armed")).toBe(false);
  await decided("atstop");
  expect(settle).toHaveBeenCalledTimes(1);

  // The cue waits for the row itself: a swipe ahead of a row still at rest paints nothing.
  wheel("resting", 400);
  wheel("resting", 400);
  expect(row("resting").hasAttribute("data-armed")).toBe(false);
  expect(row("resting").style.getPropertyValue("--promachos-pull")).toBe("");
  window.dispatchEvent(new PointerEvent("pointerdown"));
  expect(row("resting").hasAttribute("data-wheel-swipe")).toBe(false);

  // A press anywhere while a swipe is armed calls it off: nothing is left to decide.
  await openRow("press");
  wheel("press", 400);
  expect(row("press").hasAttribute("data-armed")).toBe(true);
  window.dispatchEvent(new PointerEvent("pointerdown"));
  expect(row("press").hasAttribute("data-wheel-swipe")).toBe(false);
  expect(row("press").hasAttribute("data-armed")).toBe(false);

  // A vertical scroll that began over something else and reaches an open row turning sideways
  // can show nothing and run nothing there: the gesture did not begin on that row.
  window.dispatchEvent(new PointerEvent("pointerdown"));
  await openRow("press");
  screen
    .getByTestId("header")
    .element()
    .dispatchEvent(new WheelEvent("wheel", { deltaY: 40, bubbles: true }));
  wheel("press", 400);
  wheel("press", 400);
  expect(row("press").hasAttribute("data-wheel-swipe")).toBe(false);
  expect(row("press").hasAttribute("data-armed")).toBe(false);

  // A wheel event that lands anywhere else calls a pending swipe off, armed or not.
  window.dispatchEvent(new PointerEvent("pointerdown"));
  wheel("press", 400);
  expect(row("press").hasAttribute("data-armed")).toBe(true);
  screen
    .getByTestId("header")
    .element()
    .dispatchEvent(new WheelEvent("wheel", { deltaY: 12, bubbles: true }));
  expect(row("press").hasAttribute("data-wheel-swipe")).toBe(false);
  expect(row("press").hasAttribute("data-armed")).toBe(false);

  // So does a new gesture on the same row: it starts from nothing, not from the armed pull.
  window.dispatchEvent(new PointerEvent("pointerdown"));
  wheel("press", 400);
  expect(row("press").hasAttribute("data-armed")).toBe(true);
  const later = new WheelEvent("wheel", { deltaX: 1, deltaY: 100, bubbles: true });
  // A second after the first: far past the quiet time, though the first is still pending.
  Object.defineProperty(later, "timeStamp", { value: later.timeStamp + 1000 });
  row("press").dispatchEvent(later);
  expect(row("press").hasAttribute("data-armed")).toBe(false);
  window.dispatchEvent(new PointerEvent("pointerdown"));
  expect(row("press").hasAttribute("data-wheel-swipe")).toBe(false);

  // A row that loses its actions, or leaves, while a drag is armed runs nothing on release.
  for (const name of ["gated", "gone"]) {
    await userEvent.hover(row(name), { position: { x: 280, y: 36 } });
    await commands.pointerDown();
    await userEvent.hover(row(name), { position: { x: 180, y: 36 } });
    await userEvent.hover(row(name), { position: { x: 100, y: 36 } });
    expect(row(name).hasAttribute("data-armed")).toBe(true);
    await screen.rerender(name === "gated" ? list(["gated"]) : list(["gated"], ["gone"]));
    await commands.pointerUp();
  }
  expect(settle).toHaveBeenCalledTimes(1);

  // A long sideways swipe arms the action while it lasts and runs it once when it stops.
  let longArmed = false;
  using _armedWatch = watchArmed(row("long"), () => (longArmed = true));
  await commands.wheelSeries('[data-testid="long"]', [
    [150, 0],
    [150, 6],
    [150, 0],
  ]);
  await vi.waitFor(() => expect(settle).toHaveBeenCalledTimes(2));
  expect(longArmed).toBe(true);
  expect(settle).toHaveBeenLastCalledWith("long");
  // The row settling back afterwards runs nothing more.
  await vi.waitFor(() => expect(row("long").scrollLeft).toBe(64));
  expect(row("long").hasAttribute("data-armed")).toBe(false);
  expect(settle).toHaveBeenCalledTimes(2);

  // A long swipe right still only shows Snooze.
  await drag("drag", 20, 280);
  await vi.waitFor(() => expect(row("drag").scrollLeft).toBe(0));
  expect(snooze).not.toHaveBeenCalled();
  expect(settle).toHaveBeenCalledTimes(2);
});
