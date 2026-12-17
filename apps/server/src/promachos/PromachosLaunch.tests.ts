import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
  type ModelSelection,
  type ServerProvider,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as SqlClient from "effect/sql/SqlClient";
import * as PromachosLaunch from "./PromachosLaunch.ts";
import * as Prism from "../prism/PrismService.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import type * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import type * as AdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";

type Services =
  | ThreadLaunch.ThreadLaunchService
  | ThreadManagement.ThreadManagementService
  | ProviderRegistry.ProviderRegistry
  | AdapterRegistry.ProviderAdapterRegistryV2
  | ServerSettings.ServerSettingsService
  | SqlClient.SqlClient;

/** Register fork launch behavior against the upstream receipt/SQL harness without duplicating it. */
export function registerPromachosLaunchTests<E>({
  makeHarness,
  launchInput,
  modelSelection,
}: {
  makeHarness: (options?: {
    providers?: ReadonlyArray<ServerProvider>;
    serverSettings?: Parameters<typeof ServerSettings.layerTest>[0];
  }) => { layer: Layer.Layer<Services, E> };
  launchInput: (input: {
    command: string;
    thread: string;
    message?: string;
  }) => ThreadLaunch.ThreadLaunchInput;
  modelSelection: ModelSelection;
}) {
  const promachosProvider: ServerProvider = {
    instanceId: modelSelection.instanceId,
    driver: ProviderDriverKind.make("codex"),
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-10-08T00:00:00.000Z",
    availability: "available",
    models: [
      { slug: modelSelection.model, name: "Promachos", isCustom: false, capabilities: null },
    ],
    slashCommands: [],
    skills: [],
  };
  const layerPromachos = PromachosLaunch.layer.pipe(
    Layer.provide(Prism.layer),
    Layer.provide(CommandReceiptStore.layer),
  );
  it.effect(
    "Promachos launch persists the Prism model and kit once, then replays its receipt",
    () => {
      const harness = makeHarness({
        providers: [promachosProvider],
        serverSettings: {
          prismRoles: {
            promachos: {
              models: [{ ...modelSelection, effort: "high" }],
              instructions: "Read the home persona.",
            },
          },
        },
      });
      return Effect.gen(function* () {
        const promachos = yield* PromachosLaunch.PromachosLaunch;
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const input = {
          ...launchInput({
            command: "promachos:first",
            thread: "promachos:first",
            message: "Hello",
          }),
          modelSelection: { ...modelSelection, model: "placeholder" },
          prismRole: "promachos" as const,
        };
        const first = yield* launches.launch(yield* promachos.prepare(input));
        const settings = yield* ServerSettings.ServerSettingsService;
        // The thread records its role, so the Promachos can answer requests (toolboxmd/chromeria#532).
        expect(first.projection.thread.prismRole).toBe("promachos");
        // Non-Claude Promachos launches skip default keep-warm without failing.
        expect((yield* settings.getSettings).threadIdleModes[first.threadId]).toBeUndefined();
        expect(first.projection.thread.modelSelection).toEqual({
          ...modelSelection,
          options: [{ id: "reasoningEffort", value: "high" }],
        });
        expect(first.projection.messages.map((message) => message.text)).toEqual([
          "Read the home persona.\n\nHello",
        ]);
        const second = yield* launches.launch(yield* promachos.prepare(input));
        expect(second.resumed).toBe(true);
        expect(second.projection.messages).toHaveLength(1);
        expect(second.projection.runs).toHaveLength(1);
        expect(second.projection.thread.modelSelection).toEqual(
          first.projection.thread.modelSelection,
        );
      }).pipe(Effect.provide(layerPromachos.pipe(Layer.provideMerge(harness.layer))));
    },
  );
  it.effect(
    "Promachos launch uses the project's configured Color over the environment Color",
    () => {
      const input = {
        ...launchInput({
          command: "promachos:project-color",
          thread: "promachos:project-color",
          message: "Hello",
        }),
        modelSelection: { ...modelSelection, model: "composer" },
        prismRole: "promachos" as const,
      };
      const harness = makeHarness({
        providers: [promachosProvider],
        serverSettings: {
          prismRoleOverridesPartial: true,
          prismRoles: { promachos: { models: [{ ...modelSelection, model: "environment" }] } },
          projectSettingsOverrides: {
            [input.projectId]: {
              prismRoles: { promachos: { models: [{ ...modelSelection, effort: "high" }] } },
            },
          },
        },
      });
      return Effect.gen(function* () {
        const promachos = yield* PromachosLaunch.PromachosLaunch;
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const launched = yield* launches.launch(yield* promachos.prepare(input));
        expect(launched.projection.thread.modelSelection).toEqual({
          ...modelSelection,
          options: [{ id: "reasoningEffort", value: "high" }],
        });
      }).pipe(Effect.provide(layerPromachos.pipe(Layer.provideMerge(harness.layer))));
    },
  );
  it.effect("Promachos launch retains the kit after only its create receipt commits", () => {
    const harness = makeHarness({
      providers: [promachosProvider],
      serverSettings: {
        prismRoles: {
          promachos: { models: [modelSelection], instructions: "Read the home persona." },
        },
      },
    });
    return Effect.gen(function* () {
      const promachos = yield* PromachosLaunch.PromachosLaunch;
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const input = {
        ...launchInput({
          command: "promachos:partial",
          thread: "promachos:partial",
          message: "Hello",
        }),
        modelSelection: { ...modelSelection, model: "placeholder" },
        prismRole: "promachos" as const,
      };
      const prepared = yield* promachos.prepare(input);
      // Reach the real durable create boundary without an initial-message receipt.
      const creation = { ...prepared };
      delete creation.initialMessage;
      const created = yield* launches.launch(creation);
      expect(created.projection.messages).toHaveLength(0);
      const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2.pipe(
        Effect.provide(CommandReceiptStore.layer),
      );
      const createReceipt = yield* receipts.getByCommandId(input.commandId);
      expect(createReceipt).toMatchObject({
        value: { status: "accepted", commandType: "thread.create" },
      });
      const messageReceipt = yield* receipts.getByCommandId(
        CommandId.make(`${input.commandId}:initial-message`),
      );
      expect(messageReceipt).toMatchObject({ _tag: "None" });
      const settings = yield* ServerSettings.ServerSettingsService;
      yield* settings.updateSettings({
        prismRoles: {
          promachos: {
            models: [{ ...modelSelection, model: "new-preference-must-not-reroute" }],
            instructions: "Current home persona.",
          },
        },
      });
      const retried = yield* launches.launch(yield* promachos.prepare(input));
      expect(retried.projection.thread.modelSelection).toEqual(modelSelection);
      expect(retried.projection.messages.map((message) => message.text)).toEqual([
        "Current home persona.\n\nHello",
      ]);
      yield* settings.updateSettings({
        prismRoles: { promachos: { instructions: "Must not reload." } },
      });
      const replay = yield* promachos.prepare(input);
      expect(replay.initialMessage?.text).toBe("Hello");
      const acceptedRetry = yield* launches.launch(replay);
      expect(acceptedRetry.projection.messages.map((message) => message.text)).toEqual([
        "Current home persona.\n\nHello",
      ]);
      expect(acceptedRetry.projection.thread.modelSelection).toEqual(modelSelection);
      expect(acceptedRetry.projection.messages).toHaveLength(1);
      expect(acceptedRetry.projection.runs).toHaveLength(1);
    }).pipe(Effect.provide(layerPromachos.pipe(Layer.provideMerge(harness.layer))));
  });
  it.effect(
    "Promachos launch falls through an unavailable first adapter before creating a thread",
    () => {
      const unavailable = ProviderInstanceId.make("unavailable-adapter");
      const harness = makeHarness({
        providers: [{ ...promachosProvider, instanceId: unavailable }, promachosProvider],
        serverSettings: {
          prismRoles: {
            promachos: { models: [{ ...modelSelection, instanceId: unavailable }, modelSelection] },
          },
        },
      });
      return Effect.gen(function* () {
        const promachos = yield* PromachosLaunch.PromachosLaunch;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const input = {
          ...launchInput({
            command: "promachos:fallback",
            thread: "promachos:fallback",
            message: "Hello",
          }),
          prismRole: "promachos" as const,
        };
        expect(yield* threads.getThreadShell(input.threadId!)).toBeNull();
        const prepared = yield* promachos.prepare(input);
        expect(prepared.modelSelection).toEqual(modelSelection);
        expect(yield* threads.getThreadShell(input.threadId!)).toBeNull();
        const launched = yield* launches.launch(prepared);
        expect(launched.projection.thread.modelSelection).toEqual(modelSelection);
        expect(launched.projection.messages.map((message) => message.text)).toEqual(["Hello"]);
      }).pipe(Effect.provide(layerPromachos.pipe(Layer.provideMerge(harness.layer))));
    },
  );
  it.effect(
    "Promachos launch refuses an unavailable configured model without a normal launch",
    () => {
      const harness = makeHarness({
        providers: [],
        serverSettings: { prismRoles: { promachos: { models: [modelSelection] } } },
      });
      return Effect.gen(function* () {
        const promachos = yield* PromachosLaunch.PromachosLaunch;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const input = {
          ...launchInput({
            command: "promachos:refused",
            thread: "promachos:refused",
            message: "Hello",
          }),
          prismRole: "promachos" as const,
        };
        expect((yield* promachos.prepare(input).pipe(Effect.flip)).reason).toBe("routing");
        expect(yield* threads.getThreadShell(input.threadId!)).toBeNull();
      }).pipe(Effect.provide(layerPromachos.pipe(Layer.provideMerge(harness.layer))));
    },
  );
  it.effect("Promachos launch cannot reroute an existing conversation or a reusable thread", () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const promachos = yield* PromachosLaunch.PromachosLaunch;
      const input = launchInput({
        command: "ordinary:first",
        thread: "ordinary:first",
        message: "Hello",
      });
      yield* launches.launch(input);
      const reroute = {
        ...input,
        commandId: CommandId.make("promachos:reroute"),
        prismRole: "promachos" as const,
      };
      expect((yield* promachos.prepare(reroute).pipe(Effect.flip)).reason).toBe("initial-only");
      expect(
        (yield* promachos.prepare({ ...reroute, reuseExistingThread: true }).pipe(Effect.flip))
          .reason,
      ).toBe("initial-only");
    }).pipe(Effect.provide(layerPromachos.pipe(Layer.provideMerge(harness.layer))));
  });
  it.effect(
    "Promachos launch on Claude turns keep-warm on for 24 hours once, skipping retries, children and ordinary threads",
    () => {
      const claudeProvider: ServerProvider = {
        ...promachosProvider,
        driver: ProviderDriverKind.make("claudeAgent"),
      };
      const harness = makeHarness({
        providers: [claudeProvider],
        serverSettings: {
          prismRoles: { promachos: { models: [modelSelection] } },
        },
      });
      return Effect.gen(function* () {
        const promachos = yield* PromachosLaunch.PromachosLaunch;
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const settings = yield* ServerSettings.ServerSettingsService;
        const input = {
          ...launchInput({
            command: "promachos:claude-warm",
            thread: "promachos:claude-warm",
            message: "Hello",
          }),
          prismRole: "promachos" as const,
        };
        const first = yield* launches.launch(yield* promachos.prepare(input));
        expect((yield* settings.getSettings).threadIdleModes[first.threadId]).toMatchObject({
          type: "keepWarm",
          stopped: null,
        });
        expect((yield* settings.getSettings).threadIdleModes[first.threadId]).not.toHaveProperty(
          "maxAwayMs",
        );
        // Turning it off clears the entry; a retried launch must not re-enable it.
        yield* settings.updateSettings({ threadIdleModes: { [first.threadId]: null } });
        const retry = yield* launches.launch(yield* promachos.prepare(input));
        expect(retry.resumed).toBe(true);
        expect((yield* settings.getSettings).threadIdleModes[first.threadId]).toBeUndefined();

        // MCP t3_thread_launch with prismRole: "promachos" passes defaultKeepWarm
        // without recording prismRole on the thread.
        const mcpInput = {
          ...launchInput({
            command: "mcp-promachos:claude-warm",
            thread: "mcp-promachos:claude-warm",
            message: "Hello",
          }),
          defaultKeepWarm: true,
        };
        const mcpFirst = yield* launches.launch(mcpInput);
        expect(mcpFirst.projection.thread.prismRole).toBeUndefined();
        expect((yield* settings.getSettings).threadIdleModes[mcpFirst.threadId]).toMatchObject({
          type: "keepWarm",
          stopped: null,
        });
        expect((yield* settings.getSettings).threadIdleModes[mcpFirst.threadId]).not.toHaveProperty(
          "maxAwayMs",
        );
        yield* settings.updateSettings({ threadIdleModes: { [mcpFirst.threadId]: null } });
        const mcpRetry = yield* launches.launch(mcpInput);
        expect(mcpRetry.resumed).toBe(true);
        expect((yield* settings.getSettings).threadIdleModes[mcpFirst.threadId]).toBeUndefined();

        const ordinary = yield* launches.launch(
          launchInput({ command: "ordinary:claude", thread: "ordinary:claude", message: "Hi" }),
        );
        expect((yield* settings.getSettings).threadIdleModes[ordinary.threadId]).toBeUndefined();

        const child = yield* launches.launch({
          ...launchInput({ command: "child:claude", thread: "child:claude", message: "Sub" }),
          prismRole: "promachos",
          linkOrigin: { sessionId: "mcp-session:linked", label: "Linked" },
          delegatedFrom: {
            environmentId: EnvironmentId.make("environment:linked"),
            threadId: ThreadId.make("thread:remote-parent"),
            title: "Remote parent",
          },
        });
        expect((yield* settings.getSettings).threadIdleModes[child.threadId]).toBeUndefined();
      }).pipe(Effect.provide(layerPromachos.pipe(Layer.provideMerge(harness.layer))));
    },
  );
}
