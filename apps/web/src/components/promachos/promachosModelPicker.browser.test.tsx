import type * as Context from "effect/Context";
import { DEFAULT_RESOLVED_KEYBINDINGS } from "@t3tools/shared/keybindings";
import { expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import {
  ENVIRONMENT_ID,
  PROJECT_ID,
  installFakeEnvironment,
  threadWithHistory,
  type FakeDriver,
} from "../../../test/fakeEnvironment";
import { openApp } from "../../../test/openApp";

// The socket is the only fake layer.
vi.mock(
  "../../../../../packages/client-runtime/src/connection/driver.ts",
  async (importOriginal) => {
    const [actual, { fakeDriver }, Layer] = await Promise.all([
      importOriginal<{ readonly ConnectionDriver: Context.Key<unknown, FakeDriver> }>(),
      import("../../../test/fakeEnvironment"),
      import("effect/Layer"),
    ]);
    return { ...actual, layer: Layer.succeed(actual.ConnectionDriver, fakeDriver) };
  },
);

it("the model picker shortcut opens nothing in Promachos chat, so other shortcuts keep working", async () => {
  await page.viewport(1400, 900);
  localStorage.setItem("chromeria:promachos-mode", "true");
  using _mode = { [Symbol.dispose]: () => localStorage.removeItem("chromeria:promachos-mode") };
  const thread = threadWithHistory("promachos-picker", 1);
  using _environment = installFakeEnvironment([thread], {
    settings: { promachosHome: PROJECT_ID },
    keybindings: [
      ...DEFAULT_RESOLVED_KEYBINDINGS.filter(({ command }) => command !== "rightPanel.toggle"),
      {
        command: "rightPanel.toggle",
        shortcut: {
          key: "j",
          ctrlKey: false,
          shiftKey: false,
          altKey: false,
          metaKey: false,
          modKey: true,
        },
        whenAst: { type: "not", node: { type: "identifier", name: "modelPickerOpen" } },
      },
    ],
  });
  await using _app = await openApp(`/${ENVIRONMENT_ID}/${thread.id}`);
  await expect.element(page.getByText(`Answer 0 for ${thread.id}.`)).toBeVisible();
  expect(document.querySelector("[data-chat-provider-model-picker]")).toBeNull();

  await userEvent.keyboard("{ControlOrMeta>}{Shift>}m{/Shift}{/ControlOrMeta}");
  await userEvent.keyboard("{ControlOrMeta>}j{/ControlOrMeta}");
  await expect
    .element(
      page
        .getByRole("button", { name: "Open a surface" })
        .or(page.getByLabelText("Open a surface"))
        .first(),
    )
    .toBeVisible();
});
