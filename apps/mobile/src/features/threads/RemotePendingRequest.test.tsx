import { RegistryContext } from "@effect/atom-react";
import {
  EnvironmentId,
  ThreadId,
  RuntimeRequestId,
  RunId,
  EventId,
  NodeId,
} from "@t3tools/contracts/baseSchemas";
import type { RemotePendingRequestInput } from "@t3tools/contracts/peerTask";
import { createRuntimeCommand } from "@t3tools/client-runtime/state/runtime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { act, type ComponentProps } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vite-plus/test";
const state = vi.hoisted(() => ({
  nextKey: 0,
  getRemote: (): unknown => {
    throw new Error("Uninitialized");
  },
}));
vi.mock("../../state/remote-tasks", () => ({
  get remoteTasks() {
    return state.getRemote();
  },
}));
vi.mock("react-native", () => ({
  Platform: { OS: "ios" },
  View: ({ children }: { children?: import("react").ReactNode }) => <div>{children}</div>,
  Text: ({ children }: { children?: import("react").ReactNode }) => <span>{children}</span>,
  Pressable: ({
    children,
    onPress,
    disabled,
    accessibilityState,
    ...props
  }: {
    children?: import("react").ReactNode;
    onPress?: () => void;
    disabled?: boolean;
    accessibilityState?: { selected?: boolean; disabled?: boolean; expanded?: boolean };
  }) => (
    <button
      {...props}
      disabled={disabled}
      aria-pressed={accessibilityState?.selected}
      onClick={onPress}
    >
      {children}
    </button>
  ),
  // A single-line native field has no newlines, as a DOM input drops them.
  TextInput: ({
    multiline,
    submitBehavior,
    accessibilityLabel,
    value,
    onChangeText,
  }: {
    multiline?: boolean;
    submitBehavior?: string;
    accessibilityLabel?: string;
    value?: string;
    onChangeText?: (value: string) => void;
  }) => {
    const props = {
      "aria-label": accessibilityLabel,
      value,
      onChange: (event: { target: { value: string } }) => onChangeText?.(event.target.value),
    };
    return multiline && submitBehavior === "newline" ? (
      <textarea {...props} />
    ) : (
      <input {...props} />
    );
  },
  ScrollView: ({ children }: { children?: import("react").ReactNode }) => <div>{children}</div>,
}));
vi.mock("expo-crypto", () => ({ randomUUID: () => `action-${++state.nextKey}` }));
import { RemotePendingRequest } from "./RemotePendingRequest";

it.each([false, true])(
  "answers offered empty=%s from the source card, preserves retry identity, and refreshes before a new action",
  async (empty) => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    const registry = AtomRegistry.make();
    const calls: Array<{ environmentId: EnvironmentId; input: RemotePendingRequestInput }> = [];
    let fail = true;
    const content = {
      requestId: RuntimeRequestId.make("C-request"),
      kind: "user-input" as const,
      revision: 17,
      questions: [
        {
          id: "color",
          header: "Color",
          question: "Which colors?",
          multiSelect: !empty,
          allowCustomAnswer: false,
          options: empty
            ? [
                {
                  label: "Submit empty value",
                  description: "Send an empty string to the extension.",
                  value: "",
                },
              ]
            : [
                { label: "Blue", description: "First" },
                { label: "Green", description: "Second" },
              ],
        },
      ],
    };
    const query = Atom.make(AsyncResult.success(content));
    const mayRespond = Atom.make(true);
    const command = Object.assign(
      createRuntimeCommand(Atom.runtime(Layer.empty), {
        label: "isolated remote client RPC",
        execute: (input: { environmentId: EnvironmentId; input: RemotePendingRequestInput }) =>
          Effect.gen(function* () {
            calls.push(input);
            if (fail) return yield* Effect.fail("Lost acknowledgement after native commit");
            return { sequence: 18 };
          }),
      }),
      { permissionAtom: (_id: EnvironmentId) => mayRespond },
    );
    const remote = { readRequest: () => query, request: command };
    state.getRemote = () => remote;
    let resolved = 0;
    const container = document.createElement("div");
    document.body.append(container);
    const root = createRoot(container);
    const props: ComponentProps<typeof RemotePendingRequest> = {
      environmentId: EnvironmentId.make("A-only-profile"),
      task: { id: NodeId.make("A-task"), threadId: ThreadId.make("A-parent") },
      request: {
        environmentId: EnvironmentId.make("C-no-profile"),
        threadId: ThreadId.make("C-child"),
        requestId: content.requestId,
        revision: 17,
        kind: "user_input",
        responseType: "live",
        route: [
          { environmentId: EnvironmentId.make("C-no-profile"), threadId: ThreadId.make("C-child") },
        ],
      },
      onResolved: () => {
        resolved++;
      },
    };
    const button = (label: string) =>
      [...container.querySelectorAll("button")].find((node) => node.textContent?.includes(label));
    const click = async (label: string) => {
      const target = button(label);
      expect(target, label).toBeDefined();
      await act(async () => target!.click());
    };
    try {
      await act(async () => {
        root.render(
          <RegistryContext.Provider value={registry}>
            <RemotePendingRequest {...props} />
          </RegistryContext.Provider>,
        );
      });
      expect(container.textContent).not.toContain("C-no-profile");
      const sendButton = () => button("Send answer");
      expect(sendButton()?.disabled).toBe(true);
      await click("Request details");
      expect(container.textContent).toContain("C-no-profile");
      await click("Request details");
      expect(container.textContent).not.toContain("C-no-profile");
      if (empty) await click("Submit empty value");
      else {
        await click("Blue");
        await click("Green");
      }
      expect(sendButton()?.disabled).toBe(false);
      const chosen = button(empty ? "Submit empty value" : "Blue");
      expect(chosen?.getAttribute("aria-pressed")).toBe("true");
      await act(async () => registry.set(mayRespond, false));
      expect(sendButton()?.disabled).toBe(true);
      expect(calls).toEqual([]);
      await act(async () => registry.set(mayRespond, true));
      expect(sendButton()?.disabled).toBe(false);
      await click("Send answer");
      expect(resolved).toBe(0);
      expect(calls[0]).toMatchObject({
        environmentId: "A-only-profile",
        input: {
          parentThreadId: "A-parent",
          taskId: "A-task",
          requestTarget: { environmentId: "C-no-profile", threadId: "C-child" },
          operation: {
            type: "respond",
            expectedRevision: 17,
            answers: { color: empty ? "" : ["Blue", "Green"] },
          },
        },
      });
      fail = false;
      await click("Send answer");
      expect(calls[1]).toEqual(calls[0]);
      expect(resolved).toBe(1);
      await click("Refresh request");
      await click("Send answer");
      expect(calls[2]?.input.operation).not.toEqual(calls[1]?.input.operation);
      expect(calls.every((call) => call.environmentId === props.environmentId)).toBe(true);
    } finally {
      await act(async () => root.unmount());
      container.remove();
      registry.dispose();
      vi.unstubAllGlobals();
    }
  },
);

it("edits and sends a multiline editor prefill unchanged", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const registry = AtomRegistry.make();
  const calls: RemotePendingRequestInput[] = [];
  const content = {
    requestId: RuntimeRequestId.make("C-editor"),
    kind: "user-input" as const,
    revision: 3,
    questions: [
      {
        id: "note",
        header: "Note",
        question: "Edit the note",
        multiSelect: false,
        options: [],
        initialAnswer: "first line\nsecond line",
      },
    ],
  };
  const command = Object.assign(
    createRuntimeCommand(Atom.runtime(Layer.empty), {
      label: "isolated remote client RPC",
      execute: (input: { environmentId: EnvironmentId; input: RemotePendingRequestInput }) =>
        Effect.sync(() => {
          calls.push(input.input);
          return { sequence: 4 };
        }),
    }),
    { permissionAtom: (_id: EnvironmentId) => Atom.make(true) },
  );
  const remote = { readRequest: () => Atom.make(AsyncResult.success(content)), request: command };
  state.getRemote = () => remote;
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    await act(async () => {
      root.render(
        <RegistryContext.Provider value={registry}>
          <RemotePendingRequest
            environmentId={EnvironmentId.make("A-only-profile")}
            task={{ id: NodeId.make("A-task"), threadId: ThreadId.make("A-parent") }}
            request={{
              environmentId: EnvironmentId.make("C-no-profile"),
              threadId: ThreadId.make("C-child"),
              requestId: content.requestId,
              revision: 3,
              kind: "user_input",
              responseType: "live",
              route: [],
            }}
            onResolved={() => {}}
          />
        </RegistryContext.Provider>,
      );
    });
    const field = container.querySelector<HTMLInputElement | HTMLTextAreaElement>(
      '[aria-label="Edit the note"]',
    )!;
    expect(field.value).toBe("first line\nsecond line");
    const setValue = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(field), "value")!.set!;
    await act(async () => {
      setValue.call(field, `${field.value}\nthird line`);
      field.dispatchEvent(new Event("input", { bubbles: true }));
    });
    const send = [...container.querySelectorAll("button")].find(
      (node) => node.textContent === "Send answer",
    )!;
    await act(async () => send.click());
    expect(calls[0]?.operation).toMatchObject({
      type: "respond",
      answers: { note: "first line\nsecond line\nthird line" },
    });
  } finally {
    await act(async () => root.unmount());
    container.remove();
    registry.dispose();
    vi.unstubAllGlobals();
  }
});

it.each([
  { name: "cleared required prefill", initialAnswer: "Draft", edit: "", complete: false },
  {
    name: "whitespace-only required prefill",
    initialAnswer: "Draft",
    edit: " \n ",
    complete: false,
  },
  { name: "untouched optional question", required: false, complete: true },
  {
    name: "cleared custom selection",
    initialAnswer: "Draft",
    edit: "",
    toggle: "Blue",
    toggleTwice: true,
    complete: false,
  },
  {
    name: "whitespace custom selection",
    initialAnswer: "Draft",
    edit: " \n ",
    toggle: "Blue",
    toggleTwice: true,
    complete: false,
  },
  {
    name: "offered empty initial selection",
    initialAnswer: "",
    toggle: "Green",
    offeredEmpty: true,
    complete: true,
  },
  { name: "add to initial selection", initialAnswer: "Blue", toggle: "Green", complete: true },
  { name: "remove initial selection", initialAnswer: "Blue", toggle: "Blue", complete: false },
])("handles $name using the effective answer", async (scenario) => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const registry = AtomRegistry.make();
  const calls: RemotePendingRequestInput[] = [];
  const content = {
    requestId: RuntimeRequestId.make("C-initial"),
    kind: "user-input" as const,
    revision: 3,
    questions: [
      {
        id: "answer",
        header: "Answer",
        question: "Your choice?",
        required: scenario.required,
        initialAnswer: scenario.initialAnswer,
        multiSelect: scenario.toggle !== undefined,
        allowCustomAnswer: scenario.toggle === undefined || scenario.edit !== undefined,
        options: scenario.toggle
          ? [{ label: "Blue", value: scenario.offeredEmpty ? "" : undefined }, { label: "Green" }]
          : [],
      },
    ],
  };
  const query = Atom.make(AsyncResult.success(content));
  const mayRespond = Atom.make(true);
  const command = Object.assign(
    createRuntimeCommand(Atom.runtime(Layer.empty), {
      label: "isolated remote client RPC",
      execute: (input: { environmentId: EnvironmentId; input: RemotePendingRequestInput }) =>
        Effect.sync(() => {
          calls.push(input.input);
          return { sequence: 4 };
        }),
    }),
    { permissionAtom: (_id: EnvironmentId) => mayRespond },
  );
  const remote = { readRequest: () => query, request: command };
  state.getRemote = () => remote;
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const button = (label: string) =>
    [...container.querySelectorAll("button")].find((node) => node.textContent === label)!;
  try {
    await act(async () => {
      root.render(
        <RegistryContext.Provider value={registry}>
          <RemotePendingRequest
            environmentId={EnvironmentId.make("A-only-profile")}
            task={{ id: NodeId.make("A-task"), threadId: ThreadId.make("A-parent") }}
            request={{
              environmentId: EnvironmentId.make("C-no-profile"),
              threadId: ThreadId.make("C-child"),
              requestId: content.requestId,
              revision: 3,
              kind: "user_input",
              responseType: "live",
              route: [],
            }}
            onResolved={() => {}}
          />
        </RegistryContext.Provider>,
      );
    });
    expect(button("Send answer").disabled).toBe(false);
    if (scenario.edit !== undefined) {
      const field = container.querySelector<HTMLInputElement | HTMLTextAreaElement>(
        "input, textarea",
      )!;
      expect(field.value).toBe("Draft");
      const setValue = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(field), "value")!.set!;
      await act(async () => {
        setValue.call(field, scenario.edit);
        field.dispatchEvent(new Event("input", { bubbles: true }));
      });
      expect(field.value).toBe(scenario.edit);
    }
    if (scenario.toggle) {
      expect(button("Blue").getAttribute("aria-pressed")).toBe(
        scenario.edit === undefined ? "true" : "false",
      );
      await act(async () => button(scenario.toggle!).click());
      if (scenario.toggleTwice) {
        expect(button("Blue").getAttribute("aria-pressed")).toBe("true");
        await act(async () => button(scenario.toggle!).click());
      }
      expect(button("Blue").getAttribute("aria-pressed")).toBe(
        scenario.toggle === "Blue" ? "false" : "true",
      );
      expect(button("Green").getAttribute("aria-pressed")).toBe(
        scenario.toggle === "Green" ? "true" : "false",
      );
    }
    expect(button("Send answer").disabled).toBe(!scenario.complete);
    await act(async () => button("Send answer").click());
    if (scenario.complete) {
      expect(calls).toHaveLength(1);
      expect(calls[0]?.operation).toMatchObject({
        type: "respond",
        answers: { answer: scenario.toggle ? [scenario.offeredEmpty ? "" : "Blue", "Green"] : "" },
      });
    } else {
      expect(calls).toEqual([]);
      if (scenario.toggle) {
        await act(async () => button("Green").click());
        expect(button("Send answer").disabled).toBe(false);
        await act(async () => button("Send answer").click());
        expect(calls[0]?.operation).toMatchObject({
          type: "respond",
          answers: { answer: ["Green"] },
        });
      }
    }
  } finally {
    await act(async () => root.unmount());
    container.remove();
    registry.dispose();
    vi.unstubAllGlobals();
  }
});

vi.mock("../../components/ui/Sheet", () => ({
  Sheet: ({
    title,
    children,
    onClose,
  }: {
    title: string;
    children: import("react").ReactNode;
    onClose: () => void;
  }) => (
    <section>
      <h1>{title}</h1>
      <button onClick={onClose}>Done</button>
      {children}
    </section>
  ),
}));

import {
  remoteTaskReachabilityKey,
  resolveRemoteTaskUnreachable,
  type RemoteTaskLiveReachability,
} from "@t3tools/client-runtime/state/remote-tasks";
import { RemoteTaskViewer } from "./RemoteTaskViewer";

it("keeps source-only navigation and pagination qualified while revealing task diagnostics on demand", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const registry = AtomRegistry.make();
  const queries: unknown[] = [];
  const view = Atom.make(
    AsyncResult.success({
      taskId: NodeId.make("A-task"),
      environmentId: EnvironmentId.make("C-private-id"),
      threadId: ThreadId.make("C-private-thread"),
      snapshot: {
        sequence: 1,
        executionSettled: false,
        pendingQuestions: 0,
        requests: [],
        title: "Meaningful work",
        observedAt: "2026-10-18T12:00:00Z",
        workState: "working",
        pendingChildren: 1,
        queuedRuns: 0,
        requestCount: 0,
        recoveryWaiting: false,
        incomplete: false,
      },
      childrenTruncated: false,
      children: [
        {
          taskId: NodeId.make("nested-id"),
          environmentId: EnvironmentId.make("C-private-id"),
          threadId: ThreadId.make("nested-private-thread"),
          title: "Nested work",
          status: "running",
        },
      ],
      messages: [{ id: "message", role: "assistant", text: "Useful answer" }],
      nextCursor: 12,
      nextTextOffset: 5,
    }),
  );
  const stopCalls: unknown[] = [];
  const stop = Object.assign(
    createRuntimeCommand(Atom.runtime(Layer.empty), {
      label: "source stop RPC",
      execute: (input: unknown) =>
        Effect.sync(() => {
          stopCalls.push(input);
        }),
    }),
    { permissionAtom: () => Atom.make(false) },
  );
  const remote = {
    view: (input: unknown) => {
      queries.push(input);
      return view;
    },
    stop,
  };
  state.getRemote = () => remote;
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const task = {
    id: NodeId.make("A-task"),
    threadId: ThreadId.make("A-parent"),
    title: "Original work",
    result: "Original result text",
    remoteChild: {
      environmentId: EnvironmentId.make("C-private-id"),
      threadId: ThreadId.make("C-private-thread"),
      label: "Build machine",
      availability: "current" as const,
      latestResult: {
        environmentId: EnvironmentId.make("C-private-id"),
        threadId: ThreadId.make("C-private-thread"),
        runId: RunId.make("private-latest-run"),
        eventId: EventId.make("private-result-event"),
        sequence: 20,
        status: "completed" as const,
        text: "Latest follow-up result",
        truncated: false,
      },
    },
  };
  const button = (label: string) =>
    [...container.querySelectorAll("button")].find((node) => node.textContent?.includes(label));
  const click = async (label: string) => {
    const target = button(label);
    expect(target, label).toBeDefined();
    await act(async () => target!.click());
  };
  try {
    await act(async () => {
      root.render(
        <RegistryContext.Provider value={registry}>
          <RemoteTaskViewer
            environmentId={EnvironmentId.make("A-only-profile")}
            task={task}
            onClose={() => {}}
          />
        </RegistryContext.Provider>,
      );
    });
    expect(container.textContent).toContain("Useful answer");
    expect(container.textContent).toContain("Original result text");
    expect(container.textContent).toContain("Latest follow-up result");
    expect(container.textContent).toContain("Build machine");
    expect(container.textContent).not.toContain("private-latest-run");
    expect(container.textContent).not.toContain("C-private-id");
    expect(button("Stop remote work")?.disabled).toBe(true);
    expect(stopCalls).toEqual([]);
    await click("Task details");
    expect(container.textContent).toContain("C-private-id");
    expect(container.textContent).toContain("private-latest-run");
    await click("Hide task details");
    expect(container.textContent).not.toContain("C-private-id");
    await click("Next messages");
    expect(queries.at(-1)).toMatchObject({
      environmentId: "A-only-profile",
      input: { parentThreadId: "A-parent", taskId: "A-task", after: 12, textOffset: 5 },
    });
    await click("Open nested work");
    expect(queries.at(-1)).toMatchObject({
      environmentId: "A-only-profile",
      input: {
        after: 0,
        textOffset: 0,
        resource: { environmentId: "C-private-id", threadId: "nested-private-thread" },
      },
    });
    await click("Back to delegated thread");
    expect(queries.at(-1)).toEqual({
      environmentId: "A-only-profile",
      input: { parentThreadId: "A-parent", taskId: "A-task", after: 0, textOffset: 0 },
    });
  } finally {
    await act(async () => root.unmount());
    container.remove();
    registry.dispose();
    vi.unstubAllGlobals();
  }
});

it("syncs mobile reachability across pill, viewer, and card on Refresh and refreshes on availability change", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const registry = AtomRegistry.make();
  const calls: RemotePendingRequestInput[] = [];
  const command = Object.assign(
    createRuntimeCommand(Atom.runtime(Layer.empty), {
      label: "isolated remote client RPC",
      execute: (input: { environmentId: EnvironmentId; input: RemotePendingRequestInput }) =>
        Effect.sync(() => {
          calls.push(input.input);
          return { sequence: 5 };
        }),
    }),
    { permissionAtom: () => Atom.make(true) },
  );
  const stop = Object.assign(
    createRuntimeCommand(Atom.runtime(Layer.empty), {
      label: "source stop RPC",
      execute: () => Effect.void,
    }),
    { permissionAtom: () => Atom.make(false) },
  );
  const reachability = Atom.family((_key: string) =>
    Atom.make<RemoteTaskLiveReachability | null>(null).pipe(Atom.keepAlive),
  );
  let recovered = false;
  let viewReads = 0;
  let requestReads = 0;
  const viewAtom = Atom.make(() => {
    viewReads += 1;
    return recovered
      ? AsyncResult.success({
          taskId: NodeId.make("A-task"),
          environmentId: EnvironmentId.make("C-private-id"),
          threadId: ThreadId.make("C-private-thread"),
          snapshot: {
            sequence: 4,
            observedAt: "2026-10-18T12:00:00Z",
            title: "Build worker",
            workState: "working" as const,
            pendingChildren: 0,
            queuedRuns: 0,
            recoveryWaiting: false,
            incomplete: false,
            executionSettled: false,
            pendingQuestions: 0,
            requestCount: 1,
            requests: [
              {
                environmentId: EnvironmentId.make("C-private-id"),
                threadId: ThreadId.make("C-private-thread"),
                requestId: RuntimeRequestId.make("C-stale-approval"),
                revision: 4,
                kind: "command" as const,
                responseType: "live" as const,
              },
            ],
          },
          childrenTruncated: false,
          children: [],
          messages: [],
          nextCursor: null,
          nextTextOffset: null,
        })
      : AsyncResult.fail("Remote peer unreachable");
  });
  const readAtom = Atom.make(() => {
    requestReads += 1;
    return recovered
      ? AsyncResult.success({
          requestId: RuntimeRequestId.make("C-stale-approval"),
          kind: "approval" as const,
          requestKind: "command",
          prompt: "Run build command?",
          revision: 4,
        })
      : AsyncResult.fail("Remote peer unreachable");
  });
  state.getRemote = () => ({
    view: () => viewAtom,
    readRequest: () => readAtom,
    request: command,
    stop,
    reachability,
  });
  const makeTask = (availability: "current" | "stale") => ({
    id: NodeId.make("A-task"),
    threadId: ThreadId.make("A-parent"),
    title: "Build worker",
    result: null,
    remoteChild: {
      environmentId: EnvironmentId.make("C-private-id"),
      threadId: ThreadId.make("C-private-thread"),
      label: "Build machine",
      availability,
      snapshot: {
        sequence: 4,
        observedAt: "2026-10-18T12:00:00Z",
        title: "Build worker",
        workState: "working" as const,
        pendingChildren: 0,
        queuedRuns: 0,
        recoveryWaiting: false,
        incomplete: false,
        executionSettled: false,
        pendingQuestions: 0,
        requestCount: 1,
        requests: [
          {
            environmentId: EnvironmentId.make("C-private-id"),
            threadId: ThreadId.make("C-private-thread"),
            requestId: RuntimeRequestId.make("C-stale-approval"),
            revision: 4,
            kind: "command" as const,
            responseType: "live" as const,
          },
        ],
      },
    },
  });
  const envId = EnvironmentId.make("A-only-profile");
  const staleTask = makeTask("stale");
  const reachKey = remoteTaskReachabilityKey(envId, staleTask);
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const button = (label: string) =>
    [...container.querySelectorAll("button")].find((node) => node.textContent?.includes(label));
  try {
    await act(async () => {
      root.render(
        <RegistryContext.Provider value={registry}>
          <RemoteTaskViewer environmentId={envId} task={staleTask} onClose={() => {}} />
        </RegistryContext.Provider>,
      );
    });
    expect(container.textContent).toContain("Build machine · unreachable");
    expect(container.textContent).toContain("Approval requested");
    expect(container.textContent).toContain(
      "Remote environment is unreachable. Refresh when the link recovers to answer this request.",
    );
    expect(resolveRemoteTaskUnreachable(staleTask, registry.get(reachability(reachKey)))).toBe(
      true,
    );
    expect(button("Approve")).toBeUndefined();
    const refresh = button("Refresh request");
    expect(refresh?.disabled).toBe(false);

    recovered = true;
    await act(async () => refresh!.click());
    expect(container.textContent).toContain("Build machine · current");
    expect(container.textContent).not.toContain("Build machine · unreachable");
    expect(container.textContent).not.toContain(
      "Remote environment is unreachable. Refresh when the link recovers to answer this request.",
    );
    expect(resolveRemoteTaskUnreachable(staleTask, registry.get(reachability(reachKey)))).toBe(
      false,
    );
    const approve = button("Approve");
    expect(approve?.disabled).toBe(false);
    await act(async () => approve!.click());
    expect(calls).toHaveLength(1);
    expect(calls[0]?.operation).toMatchObject({
      type: "respond",
      decision: "accept",
      expectedRevision: 4,
    });

    await act(async () => {
      root.render(
        <RegistryContext.Provider value={registry}>
          <RemoteTaskViewer environmentId={envId} task={makeTask("current")} onClose={() => {}} />
        </RegistryContext.Provider>,
      );
    });
    const viewReadsBeforeDrop = viewReads;
    const requestReadsBeforeDrop = requestReads;
    recovered = false;
    await act(async () => {
      root.render(
        <RegistryContext.Provider value={registry}>
          <RemoteTaskViewer environmentId={envId} task={makeTask("stale")} onClose={() => {}} />
        </RegistryContext.Provider>,
      );
    });
    expect(viewReads).toBeGreaterThan(viewReadsBeforeDrop);
    expect(requestReads).toBeGreaterThan(requestReadsBeforeDrop);
    expect(container.textContent).toContain("Build machine · unreachable");
    expect(resolveRemoteTaskUnreachable(staleTask, registry.get(reachability(reachKey)))).toBe(
      true,
    );
  } finally {
    await act(async () => root.unmount());
    container.remove();
    registry.dispose();
    vi.unstubAllGlobals();
  }
});
