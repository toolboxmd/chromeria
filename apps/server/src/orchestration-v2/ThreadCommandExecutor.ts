import type { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Semaphore from "effect/Semaphore";

class LinkLockOwner extends Context.Reference<{ threadId: ThreadId; fiberId: number } | undefined>(
  "t3/orchestration-v2/ThreadCommandExecutor/LinkLockOwner",
  { defaultValue: () => undefined },
) {}

export class ThreadCommandExecutor extends Context.Service<
  ThreadCommandExecutor,
  KeyedLock.KeyedLock<ThreadId> & {
    readonly withLinkLock: KeyedLock.KeyedLock<ThreadId>["withLock"];
    /**
     * One thread deletion plans and commits at a time: each decides what its deleted fork
     * sources keep for the forks still alive. A fork takes it too, as it can add to what is kept.
     * Take it before any thread lock.
     */
    readonly withDeletionLock: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;
    /**
     * Removing a project and delegating into it from another project exclude each other, so no
     * child lands between removal's snapshot and its commit. Take it before any other lock here.
     */
    readonly withProjectLock: KeyedLock.KeyedLock<ProjectId>["withLock"];
  }
>()("t3/orchestration-v2/ThreadCommandExecutor") {}

export const make = Effect.gen(function* () {
  const links = yield* KeyedLock.make<ThreadId>();
  const deletion = yield* Semaphore.make(1);
  const projects = yield* KeyedLock.make<ProjectId>();
  return ThreadCommandExecutor.of({
    ...(yield* KeyedLock.make<ThreadId>()),
    withLinkLock: Effect.fn("ThreadCommandExecutor.withLinkLock")(function* <A, E, R>(
      threadId: ThreadId,
      effect: Effect.Effect<A, E, R>,
    ) {
      const fiberId = yield* Effect.fiberId;
      const owner = yield* LinkLockOwner;
      if (owner?.threadId === threadId && owner.fiberId === fiberId) return yield* effect;
      return yield* links.withLock(
        threadId,
        effect.pipe(Effect.provideService(LinkLockOwner, { threadId, fiberId })),
      );
    }),
    withDeletionLock: Effect.fn("ThreadCommandExecutor.withDeletionLock")(function* <A, E, R>(
      effect: Effect.Effect<A, E, R>,
    ) {
      return yield* deletion.withPermit(effect);
    }),
    withProjectLock: projects.withLock,
  });
});

export const layer = Layer.effect(ThreadCommandExecutor, make);
