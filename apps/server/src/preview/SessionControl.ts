import { PreviewAutomationControlReason } from "@t3tools/contracts/previewAutomation";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export class BrowserControlInterrupted extends Schema.TaggedError<BrowserControlInterrupted>()(
  "BrowserControlInterrupted",
  {
    message: Schema.String.pipe(
      Schema.withConstructorDefault(
        Effect.succeed("Browser control changed. Refresh the snapshot before trying again."),
      ),
    ),
    reason: PreviewAutomationControlReason.pipe(
      Schema.withConstructorDefault(Effect.succeed("interrupted" as const)),
    ),
  },
) {}

const settle = (work: Promise<unknown>) =>
  work.then(
    () => undefined,
    () => undefined,
  );

const DISCONNECTED_HUMAN = Symbol("disconnected human");

/** Reserves control immediately, but drains running work before the new owner can act. */
export class SessionControl {
  private actingAgent: string | null;
  private readonly onGenerationChange: () => void;
  private readonly around: <A>(
    run: () => Promise<A>,
    agent: boolean,
    leavesPage: boolean,
  ) => Promise<A>;
  private tail: Promise<unknown> = Promise.resolve();
  private latestHuman: {
    entry: { viewerId: string; key: string; input: unknown; run: (input: never) => Promise<void> };
    result: Promise<void>;
  } | null = null;
  private pending: Promise<void> = Promise.resolve();
  private readonly handoff = new Set<Promise<void>>();
  private owner: string | typeof DISCONNECTED_HUMAN | null = null;
  private epoch = 0;
  private closed = false;
  private readonly inputs = {
    action: { count: 0, bytes: 0, maxCount: 64, maxBytes: 256 * 1024 },
    control: { count: 0, bytes: 0, maxCount: 8, maxBytes: 64 * 1024 },
    dialog: { count: 0, bytes: 0, maxCount: 8, maxBytes: 64 * 1024 },
  };

  constructor(
    agentId: string | null,
    onGenerationChange: () => void = () => {},
    /** Wraps each piece of work once its turn comes, so the page paints for it. */
    around: <A>(run: () => Promise<A>, agent: boolean, leavesPage: boolean) => Promise<A> = (run) =>
      run(),
  ) {
    this.actingAgent = agentId;
    this.onGenerationChange = onGenerationChange;
    this.around = around;
  }

  get agentId() {
    return this.actingAgent;
  }

  transferAgent(agentId: string) {
    if (this.closed || this.owner !== null || this.actingAgent === null) return false;
    this.actingAgent = agentId;
    this.changeOwner(null);
    return true;
  }

  get controller() {
    return this.owner;
  }

  get isOpen() {
    return !this.closed;
  }

  get humanDisconnected() {
    return this.owner === DISCONNECTED_HUMAN;
  }

  get generation() {
    return this.epoch;
  }

  // Tab-wide, including old connections still draining native promises. Keep
  // separate room for dialog replies: ownership changes also wait on the tail.
  reserveInput(bytes: number, lane: "action" | "control" | "dialog"): (() => void) | null {
    const budget = this.inputs[lane];
    if (
      !Number.isSafeInteger(bytes) ||
      bytes < 0 ||
      budget.count >= budget.maxCount ||
      budget.bytes + bytes > budget.maxBytes
    )
      return null;
    budget.count++;
    budget.bytes += bytes;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      budget.count--;
      budget.bytes -= bytes;
    };
  }

  private enqueue<A>(run: () => Promise<A>, agent = false, leavesPage = false): Promise<A> {
    this.latestHuman = null;
    const result = this.tail.then(() => this.around(run, agent, leavesPage));
    this.tail = result.then(
      () => this.pending,
      () => this.pending,
    );
    return result;
  }

  /** An action can respond before its navigation commits, while later actions still wait. */
  track(work: Promise<unknown>) {
    this.pending = Promise.all([this.pending, settle(work)]).then(() => undefined);
  }

  /** Viewer input stays responsive, but control handoffs still drain its navigations. */
  trackUntilHandoff(work: Promise<unknown>) {
    const settled = settle(work).finally(() => {
      this.handoff.delete(settled);
    });
    this.handoff.add(settled);
  }

  assertOpen() {
    if (this.closed)
      throw new BrowserControlInterrupted({
        message: "This browser tab is closed.",
        reason: "closed",
      });
  }

  private changeOwner(owner: string | typeof DISCONNECTED_HUMAN | null) {
    this.latestHuman = null;
    this.owner = owner;
    this.epoch++;
    this.onGenerationChange();
  }

  private async action<A>(
    allowed: () => boolean,
    run: () => Promise<A>,
    deadlineMs?: number,
    authorize?: () => Promise<void>,
    leavesPage = false,
  ) {
    this.assertOpen();
    if (!allowed())
      throw new BrowserControlInterrupted({ message: "You do not control this browser tab." });
    const epoch = this.epoch;
    // Only agents act while nobody controls the tab.
    const agent = this.owner === null;
    return this.enqueue(
      async () => {
        if (authorize) await authorize();
        this.assertOpen();
        if (epoch !== this.epoch || !allowed()) throw new BrowserControlInterrupted();
        if (deadlineMs !== undefined && performance.now() >= deadlineMs) {
          throw new DOMException(
            "This browser request expired before it could start.",
            "TimeoutError",
          );
        }
        return run();
      },
      agent,
      leavesPage,
    );
  }

  agentMayAct(agentId: string) {
    return this.agentId === null || this.agentId === agentId;
  }

  /** May act on its own tab or one a human opened, never while a human controls it.
   * `leavesPage` says the work navigates away, so it needs nothing from the page shown now. */
  agent<A>(
    agentId: string,
    run: () => Promise<A>,
    deadlineMs?: number,
    authorize?: () => Promise<void>,
    leavesPage = false,
  ) {
    if (!this.agentMayAct(agentId))
      return Promise.reject(
        new BrowserControlInterrupted({
          message: "This tab belongs to another agent.",
          reason: "agentMismatch",
        }),
      );
    if (this.owner !== null)
      return Promise.reject(
        new BrowserControlInterrupted({
          message: "A human controls this tab.",
          reason: "humanControl",
        }),
      );
    return this.action(
      () => this.agentMayAct(agentId) && this.owner === null,
      run,
      deadlineMs,
      authorize,
      leavesPage,
    );
  }

  agentCanActNow(agentId: string) {
    return this.agentMayAct(agentId) && this.owner === null;
  }

  /** Read without control or queueing so agents can observe without delaying human input. */
  observe<A>(run: () => Promise<A>) {
    this.assertOpen();
    return this.around(run, true, false);
  }

  system<A>(run: () => Promise<A>) {
    this.assertOpen();
    return this.enqueue(async () => {
      this.assertOpen();
      return run();
    });
  }

  human<A>(viewerId: string, run: () => Promise<A>, authorize?: () => Promise<void>) {
    return this.action(() => this.owner === viewerId, run, undefined, authorize);
  }

  /**
   * Merge into only adjacent waiting work with the same key; the running action and
   * intervening actions keep their order. Work sharing a key must share its input type.
   */
  humanLatest<A>(
    viewerId: string,
    key: string,
    input: A,
    run: (input: A) => Promise<void>,
    merge: (waiting: A, next: A) => A = (_waiting, next) => next,
  ): Promise<void> {
    if (this.closed || this.owner !== viewerId) return this.human(viewerId, () => run(input));
    const latest = this.latestHuman;
    if (latest?.entry.viewerId === viewerId && latest.entry.key === key) {
      latest.entry.input = merge(latest.entry.input as A, input);
      latest.entry.run = run;
      return latest.result;
    }
    const entry = { viewerId, key, input, run };
    const result = this.human(viewerId, async () => {
      if (this.latestHuman?.entry === entry) this.latestHuman = null;
      await entry.run(entry.input);
    });
    this.latestHuman = { entry, result };
    return result;
  }

  async take(viewerId: string, authorize?: () => Promise<void>, onReserved: () => void = () => {}) {
    const admittedGeneration = this.epoch;
    if (authorize) await authorize();
    this.assertOpen();
    if (this.epoch !== admittedGeneration) throw new BrowserControlInterrupted();
    if (this.owner !== null && this.owner !== DISCONNECTED_HUMAN && this.owner !== viewerId) {
      throw new BrowserControlInterrupted({ message: "Another viewer controls this browser tab." });
    }
    const previousOwner = this.owner;
    const changed = this.owner !== viewerId;
    if (changed) this.changeOwner(viewerId);
    const generation = this.epoch;
    try {
      onReserved();
      await this.human(viewerId, async () => {}, authorize);
    } catch (cause) {
      // Retire only this failed reservation, never a later takeover or reopening.
      if (changed && this.owner === viewerId && this.epoch === generation)
        this.changeOwner(previousOwner);
      throw cause;
    }
  }

  async release(viewerId: string, afterDrain: () => Promise<void> = async () => {}) {
    this.assertOpen();
    if (this.owner !== viewerId) {
      throw new BrowserControlInterrupted({
        message: "Only the controlling viewer can release this browser tab.",
      });
    }
    this.changeOwner(null);
    await this.enqueue(async () => {
      await Promise.all(this.handoff);
      await afterDrain();
    });
  }

  async disconnect(viewerId: string, afterDrain?: () => Promise<void>) {
    if (!this.closed && this.owner === viewerId) {
      // A lost stream retires its input, but only an explicit human release resumes agents.
      this.changeOwner(DISCONNECTED_HUMAN);
      await this.enqueue(async () => {
        await Promise.all(this.handoff);
        await afterDrain?.();
      });
    }
  }

  /**
   * Hands a lost viewer's claim to another of the human's viewers so they can see and release it.
   * The human never stopped controlling the tab, so the generation stays.
   */
  resume(viewerId: string) {
    if (this.closed || this.owner !== DISCONNECTED_HUMAN) return false;
    this.latestHuman = null;
    this.owner = viewerId;
    return true;
  }

  async close() {
    if (!this.closed) {
      this.closed = true;
      this.changeOwner(null);
    }
    await this.tail;
  }
}
