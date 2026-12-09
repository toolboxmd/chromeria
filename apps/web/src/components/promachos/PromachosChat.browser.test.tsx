import "~/index.css";

import { useState } from "react";
import { expect, it } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { render } from "../../../test/render";
import { PromachosInlineCard, PromachosInlineCardHost } from "./PromachosChat";

function Chat({ inline }: { inline: boolean }) {
  const [host, setHost] = useState<HTMLDivElement | null>(null);
  return (
    <>
      <div className="chat-content-lane" data-testid="lane" />
      <PromachosInlineCardHost hostRef={setHost} />
      <div data-testid="composer">
        <PromachosInlineCard host={inline ? host : null}>How should this ship?</PromachosInlineCard>
      </div>
    </>
  );
}

async function wideViewport() {
  const viewport = { width: window.innerWidth, height: window.innerHeight };
  await page.viewport(1600, 900);
  return { [Symbol.asyncDispose]: () => page.viewport(viewport.width, viewport.height) };
}

it("shows the inline card as a whole card inside the chat column", async () => {
  await using _viewport = await wideViewport();
  await using screen = await render(<Chat inline />);
  const host = screen.container.querySelector<HTMLElement>("[data-promachos-inline-card-host]")!;
  await expect.element(page.elementLocator(host).getByText("How should this ship?")).toBeVisible();

  const lane = screen.getByTestId("lane").element().getBoundingClientRect();
  const hostBox = host.getBoundingClientRect();
  expect(lane.left).toBeGreaterThan(0);
  expect(hostBox.left).toBe(lane.left);
  expect(hostBox.width).toBe(lane.width);

  expect(host.querySelector("[data-composer-banner-surface]")).toHaveAttribute(
    "data-composer-banner-surface",
    "detached",
  );
  expect(screen.container.querySelector("[data-slot=composer-banner-attachment]")).toBeNull();
});

it("attaches the card to the composer once when the chat has no host", async () => {
  await using screen = await render(<Chat inline={false} />);
  const composer = screen.getByTestId("composer");
  await expect.element(composer.getByText("How should this ship?")).toBeVisible();

  const attachments = composer.element().querySelectorAll("[data-slot=composer-banner-attachment]");
  expect(attachments).toHaveLength(1);
  expect(attachments[0]!.querySelector("[data-composer-banner-surface]")).toHaveAttribute(
    "data-composer-banner-surface",
    "attached",
  );
});
