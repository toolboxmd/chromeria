// oxlint-disable effecttsgo/node-builtin-import -- lease wrappers do not require FileSystem/Path services
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Quiescence from "@t3tools/shared/Quiescence";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

// Resolve symlinks on the nearest existing ancestor so symlinked parents and
// removed-then-recreated checkouts share one semaphore key across callers.
const canonicalizeLeaseKey = async (cwd: string) => {
  let candidate = cwd;
  const missingSuffix: Array<string> = [];
  let links = 0;
  while (true) {
    try {
      const ancestor = await NodeFSP.realpath(candidate);
      // After missing/.. the next component may be a symlink. Resolve it before any later "..".
      const up = missingSuffix.indexOf("..");
      const rest = up < 0 ? [] : missingSuffix.splice(up + 1);
      const resolved = NodePath.resolve(ancestor, ...missingSuffix);
      if (rest.length === 0) return resolved;
      candidate = [resolved, ...rest].join(NodePath.sep);
      missingSuffix.length = 0;
      continue;
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException | undefined)?.code !== "ENOENT") {
        break;
      }
    }
    const linkPath = candidate.replace(NodePath.sep === "/" ? /\/+$/ : /[/\\]+$/, "");
    const parent = NodePath.dirname(linkPath);
    if (!linkPath || parent === linkPath) break;
    const target = await NodeFSP.readlink(linkPath).catch(() => undefined);
    if (target !== undefined) {
      if (++links > 40) break;
      // Let the filesystem follow symlinks before interpreting any ".." components.
      candidate = NodePath.isAbsolute(target) ? target : `${parent}${NodePath.sep}${target}`;
    } else {
      missingSuffix.unshift(NodePath.basename(linkPath));
      candidate = parent;
    }
  }
  return NodePath.resolve(cwd);
};

// Share only in-flight lookups so a later turn cannot race a checkout to the
// same semaphore, and a subsequent operation can still observe a changed link.
const pendingKeys = new Map<string, Promise<string>>();
const leaseKey = (cwd: string) =>
  Effect.promise(() => {
    const pending = pendingKeys.get(cwd);
    if (pending) return pending;
    const key = canonicalizeLeaseKey(cwd).finally(() => pendingKeys.delete(cwd));
    pendingKeys.set(cwd, key);
    return key;
  });

/** One key for every spelling of a workspace path, whether or not the folder exists. */
export const workspaceKey = (cwd: string) =>
  Effect.zipWith(HostProcess.isWindows, leaseKey(cwd), (isWindows, key) =>
    isWindows ? key.toLowerCase() : key,
  );

const withCanonicalKey = <A, E, R>(
  cwd: string,
  run: (key: string) => Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> => Effect.flatMap(workspaceKey(cwd), run);

const ALL_PERMITS = Number.MAX_SAFE_INTEGER;
const makeLease = () => ({
  turnstile: Semaphore.makeUnsafe(1),
  room: Semaphore.makeUnsafe(ALL_PERMITS),
  prepare: Semaphore.makeUnsafe(1),
  users: 0,
});
const leases = new Map<string, ReturnType<typeof makeLease>>();

const withCanonicalPermits = <A, E, R>(
  cwd: string,
  permits: number,
  use: (prepare: Semaphore.Semaphore) => Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.suspend(() => {
    const lease = leases.get(cwd) ?? makeLease();
    leases.set(cwd, lease);
    lease.users++;
    return Effect.scopedWith((scope) =>
      lease.turnstile
        .withPermit(Scope.provide(scope)(lease.room.takeScoped(permits)))
        .pipe(Effect.andThen(() => use(lease.prepare))),
    ).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          lease.users--;
          if (lease.users === 0) leases.delete(cwd);
        }),
      ),
    );
  });

/** Exclusive over the folder: for work that removes, recreates or rewrites it. */
export const withWorkspaceLease = <A, E, R>(cwd: string, effect: Effect.Effect<A, E, R>) =>
  withWorkspacePermits(cwd, ALL_PERMITS, () => effect);

/** Waits out exclusive holders of the folder; shared holders never wait on each other. */
const withSharedWorkspaceLease = <A, E, R>(cwd: string, effect: Effect.Effect<A, E, R>) =>
  withWorkspacePermits(cwd, 1, () => effect);

const makeKeyedMutex = () => {
  const mutexes = new Map<string, { semaphore: Semaphore.Semaphore; users: number }>();
  return <A, E, R>(cwd: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.suspend(() => {
      const mutex = mutexes.get(cwd) ?? { semaphore: Semaphore.makeUnsafe(1), users: 0 };
      mutexes.set(cwd, mutex);
      mutex.users++;
      return mutex.semaphore.withPermit(effect).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            mutex.users--;
            if (mutex.users === 0) mutexes.delete(cwd);
          }),
        ),
      );
    });
};

const checkoutMutex = makeKeyedMutex();
const terminalMutex = makeKeyedMutex();

// Git mutations exclude each other, but hold the folder shared so a long commit
// or push does not keep terminals from opening there.
export const withGitCheckoutLease = <A, E, R>(
  cwd: string,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> => checkoutMutex(cwd, withSharedWorkspaceLease(cwd, effect));

// Terminal startup can recreate a removed worktree, so opens on one path exclude
// each other; they hold the folder shared so they do not wait for Git work.
export const withTerminalLease = <A, E, R>(
  cwd: string,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> => terminalMutex(cwd, withSharedWorkspaceLease(cwd, effect));

// Starts can share a checkout, but only one may recreate it. Cleanup excludes both stages.
export const withWorkspaceStartLease = <A, E, R>(
  cwd: string,
  use: (prepare: Semaphore.Semaphore) => Effect.Effect<A, E, R>,
) => withWorkspacePermits(cwd, 1, use);

/** Fork: a turn start shares the checkout with Git work and terminals, as every fork start does. */
export const withTurnStartLease = <A, E, R>(cwd: string, effect: Effect.Effect<A, E, R>) =>
  withWorkspaceStartLease(cwd, () => effect);

export type WithLocalChanges = <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;

// Keep the branch stable and the directory alive through push and PR creation. Fork: starts
// already share the folder, so local changes need no further turn-start exclusion.
export const withGitActionLease = <A, E, R>(
  cwd: string,
  run: (local: WithLocalChanges) => Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  checkoutMutex(
    cwd,
    withSharedWorkspaceLease(
      cwd,
      run((effect) => effect),
    ),
  );

// A restore rewrites files under its directory, so it must exclude provider
// startup in any overlapping workspace: symlink aliases, parents, and children.
// Kept apart from withWorkspaceLease because that lease is non-reentrant and
// restores call Git work that leases the project root.
interface Reservation {
  readonly cwd: string;
  readonly kind: "restore" | "turn-start";
}

const reservations = new Set<Reservation>();
let reservationReleased = Deferred.makeUnsafe<void>();

// path.relative folds win32 drive-letter case and treats a POSIX backslash as
// part of a name, unlike a raw prefix check.
const contains = (path: Path.Path, parent: string, child: string) => {
  const relative = path.relative(parent, child);
  return (
    relative === "" ||
    (!path.isAbsolute(relative) && relative !== ".." && !relative.startsWith(`..${path.sep}`))
  );
};

const conflicts = (path: Path.Path, a: Reservation, b: Reservation) =>
  (a.kind === "restore" || b.kind === "restore") &&
  (contains(path, a.cwd, b.cwd) || contains(path, b.cwd, a.cwd));

const reserve = (
  path: Path.Path,
  reservation: Reservation,
  tracker: Quiescence.QuiescenceTracker,
): Effect.Effect<void> =>
  Effect.suspend(() => {
    for (const held of reservations) {
      if (conflicts(path, held, reservation)) {
        return tracker
          .waiting(Deferred.await(reservationReleased))
          .pipe(Effect.andThen(reserve(path, reservation, tracker)));
      }
    }
    reservations.add(reservation);
    return Effect.void;
  });

const release = (reservation: Reservation) =>
  Effect.sync(() => {
    if (!reservations.delete(reservation)) return;
    const released = reservationReleased;
    reservationReleased = Deferred.makeUnsafe<void>();
    Deferred.doneUnsafe(released, Effect.void);
  });

// A worktree removed by storage cleanup is recreated inside the reserved
// section, so resolve its nearest existing ancestor: a symlink alias above it
// must still canonicalize the same on both sides. Walks at most the path depth.
const canonicalize = (
  fileSystem: FileSystem.FileSystem,
  path: Path.Path,
  target: string,
): Effect.Effect<string> =>
  fileSystem.realPath(target).pipe(
    Effect.catchReason("PlatformError", "NotFound", () => {
      const parent = path.dirname(target);
      return parent === target
        ? Effect.succeed(target)
        : canonicalize(fileSystem, path, parent).pipe(
            Effect.map((resolved) => path.join(resolved, path.basename(target))),
          );
    }),
    Effect.orElseSucceed(() => target),
  );

const withReservation =
  (kind: Reservation["kind"]) =>
  <A, E, R>(
    fileSystem: FileSystem.FileSystem,
    path: Path.Path,
    cwd: string,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    canonicalize(fileSystem, path, cwd).pipe(
      Effect.flatMap((canonical) => {
        const reservation: Reservation = { cwd: canonical, kind };
        return Quiescence.Quiescence.pipe(
          Effect.flatMap((tracker) => reserve(path, reservation, tracker)),
          Effect.andThen(effect),
          Effect.ensuring(release(reservation)),
        );
      }),
    );

/** Exclusive over every overlapping workspace while checkpoint files are restored. */
export const withCheckpointRestoreReservation = withReservation("restore");

/** Waits out overlapping restores; turn startups never wait on each other. */
export const withTurnStartReservation = withReservation("turn-start");

function withWorkspacePermits<A, E, R>(
  cwd: string,
  permits: number,
  use: (prepare: Semaphore.Semaphore) => Effect.Effect<A, E, R>,
) {
  return withCanonicalKey(cwd, (key) => withCanonicalPermits(key, permits, use));
}

export const withTurnStartLeases = <A, E, R>(
  roots: ReadonlyArray<string>,
  use: (prepare?: Semaphore.Semaphore) => Effect.Effect<A, E, R>,
) =>
  Effect.forEach(roots, (root) => withCanonicalKey(root, Effect.succeed)).pipe(
    Effect.flatMap((keys) => {
      const sorted = [...new Set(keys)].sort();
      const acquire = (index: number, primary?: Semaphore.Semaphore): Effect.Effect<A, E, R> => {
        const key = sorted[index];
        return key === undefined
          ? use(primary)
          : withCanonicalPermits(key, 1, (prepare) =>
              acquire(index + 1, key === keys[0] ? prepare : primary),
            );
      };
      return acquire(0);
    }),
  );
