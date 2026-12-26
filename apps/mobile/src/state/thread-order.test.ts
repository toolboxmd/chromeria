import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedProjectRef } from "@t3tools/contracts/environment";
import type * as Atom from "effect/reactivity/Atom";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import { createPendingThreadOrder } from "../features/threads/threadOrder";
import { makeThreadShellFixture } from "../test-fixtures";
import { appAtomRegistry } from "./atom-registry";
import {
  beginPendingThreadOrder,
  getPendingThreadOrder,
  pendingThreadOrderAtom,
} from "./thread-order";
import { steadyNavigationThreadShellsAtom } from "./threads";
import { promachosHomeRefsAtom } from "./promachos-home";

vi.mock("./atom-registry", async () => {
  const { AtomRegistry } = await import("effect/reactivity");
  return { appAtomRegistry: AtomRegistry.make() };
});
vi.mock("./threads", async () => {
  const { Atom } = await import("effect/reactivity");
  return {
    steadyNavigationThreadShellsAtom: Atom.make([]).pipe(Atom.keepAlive),
  };
});
vi.mock("./promachos-home", async () => {
  const { Atom } = await import("effect/reactivity");
  return { promachosHomeRefsAtom: Atom.make([]).pipe(Atom.keepAlive) };
});
vi.mock("./server", async () => {
  const { Atom } = await import("effect/reactivity");
  return { environmentServerConfigsAtom: Atom.make(new Map()).pipe(Atom.keepAlive) };
});
vi.mock("./preferences", async () => {
  const { Atom } = await import("effect/reactivity");
  return { mobileThreadSortOrderAtom: Atom.make("updated_at") };
});
vi.mock("./use-thread-outbox", async () => {
  const { Atom } = await import("effect/reactivity");
  return { queuedThreadKeysAtom: Atom.make(new Set<string>()).pipe(Atom.keepAlive) };
});
const shellsAtom = steadyNavigationThreadShellsAtom as Atom.Writable<
  readonly EnvironmentThreadShell[],
  readonly EnvironmentThreadShell[]
>;

const homeRefsAtom = promachosHomeRefsAtom as unknown as Atom.Writable<
  readonly ScopedProjectRef[],
  readonly ScopedProjectRef[]
>;
const home = {
  environmentId: EnvironmentId.make("env"),
  projectId: ProjectId.make("project-test"),
};

function fixture() {
  const rows = ["a", "b"].map((id, index) =>
    makeThreadShellFixture({
      id: ThreadId.make(id),
      projectId: ProjectId.make("project-test"),
      environmentId: EnvironmentId.make("env"),
      createdAt: `2026-06-01T0${2 - index}:00:00.000Z`,
    }),
  );
  appAtomRegistry.set(shellsAtom, rows);
  const pending = createPendingThreadOrder({
    section: "active",
    ordered: rows,
    threadSortOrder: "updated_at",
    movedId: "env:b",
    direction: "up",
    assignments: [
      { id: "env:b", orderKey: "aa" },
      { id: "env:a", orderKey: "bb" },
    ],
  });
  const start = () => beginPendingThreadOrder(pending);
  const upsert = (id: string, key: string) => {
    const current = appAtomRegistry.get(shellsAtom);
    appAtomRegistry.set(
      shellsAtom,
      current.map((row) => (row.id === id ? { ...row, activeOrderKey: key } : row)),
    );
  };
  return { rows, start, upsert };
}

afterEach(() => appAtomRegistry.reset());

describe("shared mobile pending move", () => {
  it("blocks another pickup after receipts and clears on final canonical upsert", () => {
    const { start, upsert } = fixture();
    const move = start();
    move.complete();
    expect(getPendingThreadOrder()).not.toBeNull();
    upsert("b", "aa");
    expect(getPendingThreadOrder()).not.toBeNull();
    upsert("a", "bb");
    expect(getPendingThreadOrder()).toBeNull();
    expect(move.isPending()).toBe(false);
  });

  it("releases a cancelled move without restoring old canonical keys", () => {
    const { start, upsert } = fixture();
    const move = start();
    upsert("b", "aa");
    move.cancel();
    expect(getPendingThreadOrder()).toBeNull();
    expect(appAtomRegistry.get(shellsAtom)[1]?.activeOrderKey).toBe("aa");
    const next = start();
    move.cancel();
    expect(next.isPending()).toBe(true);
    next.cancel();
  });

  it("keeps an Active move for a colliding remote project, then cancels when its own project becomes the Promachos home", () => {
    const { start } = fixture();
    appAtomRegistry.set(homeRefsAtom, []);
    const move = start();
    appAtomRegistry.set(homeRefsAtom, [{ ...home, environmentId: EnvironmentId.make("other") }]);
    expect(move.isPending()).toBe(true);
    expect(appAtomRegistry.get(pendingThreadOrderAtom)).not.toBeNull();

    appAtomRegistry.set(homeRefsAtom, [home]);
    expect(appAtomRegistry.get(pendingThreadOrderAtom)).toBeNull();
    expect(move.isPending()).toBe(false);
    move.complete();
    appAtomRegistry.set(homeRefsAtom, []);
    expect(getPendingThreadOrder()).toBeNull();
  });
});
