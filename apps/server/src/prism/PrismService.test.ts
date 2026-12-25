import { assert, describe, it } from "@effect/vitest";
import { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ProviderOptionSelection } from "@t3tools/contracts/model";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as Database from "../persistence/Sqlite.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { buildUnavailableProviderSnapshot } from "../provider/unavailableProviderSnapshot.ts";
import * as Settings from "../serverSettings.ts";
import * as Prism from "./PrismService.ts";
import {
  LocalCapacityProbe,
  LocalCapacityRegistry,
  makeLocalCapacityState,
  type LocalCapacityProbeResult,
} from "./LocalCapacity.ts";
import { CodexCreditReads, READ_BOUND, registerCodexCreditRead } from "./CodexCredits.ts";
import type { CodexAccountLimits } from "../provider/CodexProvider.ts";
import { ProviderDriverError } from "../provider/Errors.ts";
import * as Adapters from "../orchestration-v2/ProviderAdapterRegistry.ts";

const instanceId = ProviderInstanceId.make("codex");
const projectId = ProjectId.make("project:prism");
const selection = { instanceId, model: "configured" };
const registry = (providers: readonly ServerProvider[]) =>
  Layer.mergeAll(
    Database.layerMemory,
    Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed(providers) }),
  );
const provider = Effect.map(
  buildUnavailableProviderSnapshot({
    driverKind: "codex",
    instanceId,
    reason: "test",
    checkedAt: "2026-10-08T00:00:00Z",
  }),
  (p) => ({
    ...p,
    enabled: true,
    availability: "available" as const,
    models: [{ slug: "configured", name: "Configured", isCustom: false, capabilities: null }],
  }),
);

describe("PrismService", () => {
  it.effect("routes default computer use to Haiku and rejects it when disabled", () =>
    Effect.gen(function* () {
      const claudeId = ProviderInstanceId.make("claudeAgent");
      const claude = yield* buildUnavailableProviderSnapshot({
        driverKind: "claudeAgent",
        instanceId: claudeId,
        reason: "test",
        checkedAt: "2026-10-20T00:00:00Z",
      });
      for (const enabled of [true, false]) {
        yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          const resolve = service.resolve({
            projectId,
            role: "computer-use",
            inherited: selection,
          });
          if (!enabled) {
            const error = yield* Effect.flip(resolve);
            assert.strictEqual(error.code, "provider_unavailable");
            return;
          }
          const result = yield* resolve;
          assert.deepStrictEqual(result.modelSelection, {
            instanceId: claudeId,
            model: "claude-haiku-5-5",
          });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([
                    {
                      ...claude,
                      enabled,
                      availability: "available",
                      models: [
                        {
                          slug: "claude-haiku-5-5",
                          name: "Haiku",
                          isCustom: false,
                          capabilities: null,
                        },
                      ],
                    },
                  ]),
                  Settings.layerTest({}),
                ),
              ),
            ),
          ),
        );
      }
    }),
  );
  it.effect("explicit model wins even when configured capacity is exhausted", () =>
    Effect.gen(function* () {
      const service = yield* Prism.PrismService;
      const result = yield* service.resolve({
        projectId,
        role: "worker",
        explicit: { instanceId, model: "chosen" },
      });
      assert.strictEqual(result.modelSelection.model, "chosen");
    }).pipe(
      Effect.provide(
        Prism.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              registry([]),
              Settings.layerTest({
                prismRoles: {
                  worker: { lanes: { medium: [selection] } },
                },
              }),
            ),
          ),
        ),
      ),
    ),
  );
  it.effect("walks role preferences after provider/model unavailable and preserves effort", () =>
    Effect.gen(function* () {
      const p = yield* provider;
      const seen: string[] = [];
      const result = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* service.resolve({
          projectId,
          role: "worker",
          lane: "hard",
          validate: (pick) => {
            seen.push(pick.model);
            return pick.model === "first"
              ? Effect.fail(
                  new OrchestratorMcpFailure({ code: "model_unavailable", message: "gone" }),
                )
              : Effect.succeed(pick);
          },
        });
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([
                  {
                    ...p,
                    models: [
                      ...p.models,
                      { slug: "first", name: "First", isCustom: false, capabilities: null },
                    ],
                  },
                ]),
                Settings.layerTest({
                  prismRoles: {
                    worker: {
                      lanes: {
                        hard: [
                          { instanceId, model: "first" },
                          { ...selection, effort: "high" },
                        ],
                      },
                    },
                  },
                }),
              ),
            ),
          ),
        ),
      );
      assert.deepStrictEqual(seen, ["first", "configured"]);
      assert.deepStrictEqual(result.modelSelection.options, [
        { id: "reasoningEffort", value: "high" },
      ]);
    }),
  );
  it.effect("sends a Muse Color's effort as reasoningEffort", () =>
    Effect.gen(function* () {
      const museId = ProviderInstanceId.make("muse-personal");
      const muse = yield* buildUnavailableProviderSnapshot({
        driverKind: "muse",
        instanceId: museId,
        reason: "test",
        checkedAt: "2026-10-20T00:00:00Z",
      });
      const result = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* service.resolve({ projectId, role: "worker", lane: "easy" });
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([
                  {
                    ...muse,
                    enabled: true,
                    availability: "available",
                    models: [
                      {
                        slug: "muse-spark-1.3",
                        name: "Spark",
                        isCustom: false,
                        capabilities: null,
                      },
                    ],
                  },
                ]),
                Settings.layerTest({
                  prismRoles: {
                    worker: {
                      lanes: {
                        easy: [{ instanceId: museId, model: "muse-spark-1.3", effort: "high" }],
                      },
                    },
                  },
                }),
              ),
            ),
          ),
        ),
      );
      assert.deepStrictEqual(result.modelSelection, {
        instanceId: museId,
        model: "muse-spark-1.3",
        options: [{ id: "reasoningEffort", value: "high" }],
      });
    }),
  );
  it.effect("routes Antigravity models using their own usage pool", () =>
    Effect.gen(function* () {
      const agyId = ProviderInstanceId.make("antigravity");
      const snapshot = yield* buildUnavailableProviderSnapshot({
        driverKind: "antigravity",
        instanceId: agyId,
        reason: "test",
        checkedAt: "2026-10-08T00:00:00Z",
      });
      for (const [model, exhausted, allowed] of [
        ["gemini-4-neon", "3p-5h", true],
        ["claude-opus-5-5", "3p-5h", false],
        ["claude-opus-5-5", "gemini-5h", true],
      ] as const) {
        const pick = { instanceId: agyId, model };
        const result = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({ projectId, role: "reviewer" }).pipe(Effect.isSuccess);
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([
                    {
                      ...snapshot,
                      enabled: true,
                      availability: "available",
                      models: [{ slug: model, name: model, isCustom: false, capabilities: null }],
                      usageLimits: {
                        checkedAt: "2026-10-08T00:00:00Z",
                        windows: [
                          {
                            id: "3p-5h",
                            kind: "session",
                            label: "Claude and GPT",
                            usedPercent: exhausted === "3p-5h" ? 100 : 0,
                          },
                          {
                            id: "gemini-5h",
                            kind: "session",
                            label: "Gemini",
                            usedPercent: exhausted === "gemini-5h" ? 100 : 0,
                          },
                        ],
                      },
                    },
                  ]),
                  Settings.layerTest({ prismRoles: { reviewer: { models: [pick] } } }),
                ),
              ),
            ),
          ),
        );
        assert.strictEqual(result, allowed, `${model} with ${exhausted} exhausted`);
      }
    }),
  );
  it.effect("skips exhausted capacity and honors project role overrides", () =>
    Effect.gen(function* () {
      const p = yield* provider;
      const peerId = ProviderInstanceId.make("codex-work");
      const result = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* service.resolve({ projectId, role: "reviewer" });
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([
                  {
                    ...p,
                    usageLimits: {
                      checkedAt: "2026-10-08T00:00:00Z",
                      windows: [
                        {
                          id: "seven_day_configured",
                          kind: "weekly",
                          label: "Weekly · Configured",
                          usedPercent: 100,
                          modelIds: ["configured"],
                        },
                      ],
                    },
                  },
                  {
                    ...p,
                    instanceId: peerId,
                    // A spent allowance of another model leaves this one free.
                    usageLimits: {
                      checkedAt: "2026-10-08T00:00:00Z",
                      windows: [
                        {
                          id: "seven_day_other",
                          kind: "weekly",
                          label: "Weekly · Other",
                          usedPercent: 100,
                          modelIds: ["other-model"],
                        },
                      ],
                    },
                  },
                ]),
                Settings.layerTest({
                  prismRoles: {
                    reviewer: { models: [selection] },
                  },
                  projectSettingsOverrides: {
                    [projectId]: {
                      prismRoles: {
                        reviewer: {
                          models: [selection, { instanceId: peerId, model: "configured" }],
                        },
                      },
                    },
                  },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(result.modelSelection.instanceId, peerId);
    }),
  );
  it.effect("names each skipped Color and why when none can start", () =>
    Effect.gen(function* () {
      const p = yield* provider;
      const limitedId = ProviderInstanceId.make("codex-work");
      const offId = ProviderInstanceId.make("codex-off");
      const error = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* Effect.flip(service.resolve({ projectId, role: "reviewer" }));
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([
                  p,
                  {
                    ...p,
                    instanceId: limitedId,
                    usageLimits: {
                      checkedAt: "2026-10-08T00:00:00Z",
                      windows: [
                        { id: "weekly", kind: "weekly", label: "Weekly", usedPercent: 100 },
                      ],
                    },
                  },
                  { ...p, instanceId: offId, availability: "unavailable" },
                ]),
                Settings.layerTest({
                  prismRoles: {
                    reviewer: {
                      models: [
                        { instanceId, model: "missing-model" },
                        { instanceId: limitedId, model: "configured" },
                        { instanceId: offId, model: "configured" },
                      ],
                    },
                  },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(error.code, "provider_unavailable");
      assert.strictEqual(
        error.message,
        "No eligible model with usage headroom for this Prism role and lane. Skipped: " +
          "codex/missing-model: model is not advertised by the provider; " +
          "codex-work/configured: Weekly usage window is exhausted with no reported reset; " +
          "codex-off/configured: provider is unavailable.",
      );
    }),
  );
  it.effect(
    "a project override of one role still routes other roles through the environment kit",
    () =>
      Effect.gen(function* () {
        const p = yield* provider;
        const caller = { instanceId: ProviderInstanceId.make("claudeAgent"), model: "caller" };
        const result = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({ projectId, role: "reviewer", inherited: caller });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([
                    p,
                    {
                      ...p,
                      instanceId: caller.instanceId,
                      models: [
                        { slug: "caller", name: "Caller", isCustom: false, capabilities: null },
                      ],
                    },
                  ]),
                  Settings.layerTest({
                    prismRoles: { reviewer: { models: [selection] } },
                    projectSettingsOverrides: {
                      [projectId]: { prismRoles: { worker: { lanes: { hard: [selection] } } } },
                    },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(result.modelSelection, selection);
      }),
  );
  it.effect("does not hide invalid options behind capacity fallback", () =>
    Effect.gen(function* () {
      const p = yield* provider;
      const error = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* service.resolve({
          projectId,
          role: "worker",
          validate: () =>
            Effect.fail(
              new OrchestratorMcpFailure({ code: "invalid_request", message: "Invalid option" }),
            ),
        });
      }).pipe(
        Effect.flip,
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p]),
                Settings.layerTest({
                  prismRoles: { worker: { lanes: { medium: [selection, selection] } } },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(error.code, "invalid_request");
    }),
  );
  it.effect("routes each new role through its own kit and Color list", () =>
    Effect.gen(function* () {
      const p = yield* provider;
      const models = [
        ...p.models,
        ...["research", "design", "roast", "judge", "computer"].map((slug) => ({
          slug,
          name: slug,
          isCustom: false,
          capabilities: null,
        })),
      ];
      yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        for (const [role, model] of [
          ["researcher", "research"],
          ["designer", "design"],
          ["roast", "roast"],
          ["judge", "judge"],
          ["computer-use", "computer"],
        ] as const) {
          const result = yield* service.resolve({ projectId, role });
          assert.strictEqual(result.modelSelection.model, model);
        }
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([{ ...p, models }]),
                Settings.layerTest({
                  prismRoles: {
                    "computer-use": {
                      models: [{ instanceId, model: "computer" }],
                    },
                    researcher: {
                      models: [{ instanceId, model: "research" }],
                    },
                    designer: {
                      models: [{ instanceId, model: "design" }],
                    },
                    roast: { models: [{ instanceId, model: "roast" }] },
                    judge: { models: [{ instanceId, model: "judge" }] },
                  },
                }),
              ),
            ),
          ),
        ),
      );
    }),
  );
  describe("roles restricted to their own Colors", () => {
    const claudeId = ProviderInstanceId.make("claudeAgent");
    const opus = { instanceId: claudeId, model: "claude-opus-5-5" };
    const withProviders = (claudeEnabled: boolean, prismRoles: object) =>
      Effect.provide(
        Prism.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.unwrap(
                Effect.map(provider, (p) =>
                  registry([
                    p,
                    {
                      ...p,
                      instanceId: claudeId,
                      driver: ProviderDriverKind.make("claudeAgent"),
                      enabled: claudeEnabled,
                      models: [
                        {
                          slug: opus.model,
                          name: "Opus",
                          aliases: ["opus"],
                          isCustom: false,
                          capabilities: null,
                        },
                      ],
                    },
                  ]),
                ),
              ),
              Settings.layerTest({ prismRoles: prismRoles as never }),
            ),
          ),
        ),
      );
    const writing = { projectId, role: "writer" as const, inherited: selection };
    it.effect("routes bare and normal writing to Opus", () =>
      Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        const normal = yield* service.resolve(writing);
        assert.deepStrictEqual(normal.modelSelection, {
          ...opus,
          options: [{ id: "effort", value: "medium" }],
        });
        const bare = yield* service.resolve({ ...writing, bare: true });
        assert.deepStrictEqual(bare.modelSelection, normal.modelSelection);
        const error = yield* Effect.flip(service.resolve({ ...writing, explicit: selection }));
        assert.strictEqual(error.code, "invalid_request");
      }).pipe(withProviders(true, {})),
    );
    it.effect("only tries configured writing Colors when Opus is unavailable", () =>
      Effect.gen(function* () {
        for (const models of [[], [opus], [opus, selection]]) {
          yield* Effect.gen(function* () {
            const service = yield* Prism.PrismService;
            const result = service.resolve(writing);
            if (models.length === 2)
              assert.deepStrictEqual((yield* result).modelSelection, selection);
            else assert.strictEqual((yield* Effect.flip(result)).code, "provider_unavailable");
          }).pipe(withProviders(false, { writer: { models } }));
        }
      }),
    );
    const resolveUi = Effect.gen(function* () {
      const service = yield* Prism.PrismService;
      return yield* service.resolve({
        projectId,
        role: "worker",
        lane: "ui",
        inherited: selection,
      });
    });

    it.effect("defaults to Claude Opus 5.5 at medium effort", () =>
      Effect.gen(function* () {
        const result = yield* resolveUi;
        assert.deepStrictEqual(result.modelSelection, {
          ...opus,
          options: [{ id: "effort", value: "medium" }],
        });
      }).pipe(withProviders(true, { worker: { lanes: { medium: [selection] } } })),
    );
    it.effect("never falls back to another lane or the caller's model", () =>
      Effect.gen(function* () {
        const error = yield* Effect.flip(resolveUi);
        assert.strictEqual(error.code, "provider_unavailable");
      }).pipe(withProviders(false, { worker: { lanes: { medium: [selection], ui: [opus] } } })),
    );
    it.effect("fails visibly when the ui lane has no Colors", () =>
      Effect.gen(function* () {
        const error = yield* Effect.flip(resolveUi);
        assert.strictEqual(error.code, "provider_unavailable");
        assert.include(error.message, "ui lane");
      }).pipe(withProviders(true, { worker: { lanes: { medium: [selection], ui: [] } } })),
    );
    it.effect("accepts an explicit model only when it is one of the ui lane's Colors", () =>
      Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        const intent = { projectId, role: "worker" as const, lane: "ui" as const };
        // Callers pass an inherited model as explicit, such as an empty delegate_task target.
        const error = yield* Effect.flip(service.resolve({ ...intent, explicit: selection }));
        assert.strictEqual(error.code, "invalid_request");
        const chosen = yield* service.resolve({
          ...intent,
          explicit: { ...opus, options: [{ id: "effort", value: "high" }] },
        });
        assert.strictEqual(chosen.modelSelection.model, opus.model);
      }).pipe(withProviders(true, { worker: { lanes: { ui: [opus] } } })),
    );
    it.effect("matches an explicit model to a ui Color that names it by alias", () =>
      Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        const chosen = yield* service.resolve({
          projectId,
          role: "worker",
          lane: "ui",
          explicit: opus,
        });
        assert.strictEqual(chosen.modelSelection.model, opus.model);
      }).pipe(withProviders(true, { worker: { lanes: { ui: [{ ...opus, model: "opus" }] } } })),
    );
    it.effect("is refused for roles other than worker", () =>
      Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        for (const lane of ["easy", "medium", "hard", "ui"] as const) {
          const error = yield* Effect.flip(
            service.resolve({ projectId, role: "reviewer", lane, inherited: selection }),
          );
          assert.strictEqual(error.code, "invalid_request");
        }
      }).pipe(withProviders(true, { reviewer: { models: [selection] } })),
    );
  });
  it("maps every upstream role to the fixed kit", () => {
    assert.strictEqual(Prism.delegatedPrismRole("implementation"), "worker");
    assert.strictEqual(Prism.delegatedPrismRole("test"), "worker");
    assert.strictEqual(Prism.delegatedPrismRole("general"), "worker");
    assert.strictEqual(Prism.delegatedPrismRole("review"), "reviewer");
    assert.strictEqual(Prism.delegatedPrismRole("research"), "researcher");
    assert.strictEqual(Prism.delegatedPrismRole("design"), "designer");
    assert.strictEqual(Prism.delegatedPrismRole(), "worker");
  });
});

const optionDescriptors = [
  {
    id: "reasoningEffort",
    label: "Reasoning",
    type: "select" as const,
    options: [{ id: "high", label: "High" }],
  },
  {
    id: "serviceTier",
    label: "Speed",
    type: "select" as const,
    options: [
      { id: "priority", label: "Fast" },
      { id: "default", label: "Standard" },
    ],
  },
  { id: "enabled", label: "Enabled", type: "boolean" as const },
];
const advertised = Effect.map(provider, (p) => ({
  ...p,
  installed: true,
  status: "ready" as const,
  models: p.models.map((m) => ({ ...m, aliases: ["alias"], capabilities: { optionDescriptors } })),
}));
const fastOptions = [{ id: "serviceTier", value: "priority" }];

it.effect(
  "preserves tier-only distinct Colors, effort and inherited options without a validation callback",
  () =>
    Effect.gen(function* () {
      const p = yield* advertised;
      yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        const result = yield* service.resolve({ projectId, role: "reviewer", count: 2 });
        assert.deepStrictEqual(result.modelSelections, [
          {
            ...selection,
            options: [
              { id: "serviceTier", value: "default" },
              { id: "reasoningEffort", value: "high" },
            ],
          },
          { ...selection, options: [...fastOptions, { id: "reasoningEffort", value: "high" }] },
        ]);
        const inherited = {
          ...selection,
          options: [...fastOptions, { id: "enabled", value: false }],
        };
        assert.deepStrictEqual(
          (yield* service.resolve({ projectId, role: "planner", inherited })).modelSelection,
          inherited,
        );
        assert.deepStrictEqual(
          (yield* service.resolve({ projectId, role: "promachos" })).modelSelection.options,
          [...fastOptions, { id: "reasoningEffort", value: "high" }],
        );
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p]),
                Settings.layerTest({
                  prismRoles: {
                    reviewer: {
                      models: [
                        {
                          ...selection,
                          effort: "high",
                          options: [{ id: "serviceTier", value: "default" }],
                        },
                        { ...selection, model: "alias", effort: "high", options: fastOptions },
                      ],
                    },
                    promachos: { models: [{ ...selection, effort: "high", options: fastOptions }] },
                  },
                }),
              ),
            ),
          ),
        ),
      );
    }),
);

it.effect(
  "rejects unknown ids, values, types and duplicate Color options without falling back or needing a callback",
  () =>
    Effect.gen(function* () {
      const p = yield* advertised;
      const cases: readonly (readonly ProviderOptionSelection[])[] = [
        [{ id: "unknown", value: "priority" }],
        [{ id: "serviceTier", value: "turbo" }],
        [{ id: "serviceTier", value: true }],
        [{ id: "enabled", value: "true" }],
        [{ id: "serviceTier", value: "default" }, ...fastOptions],
        [{ id: "reasoningEffort", value: "invalid" }],
      ];
      for (const options of cases) {
        const error = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({ projectId, role: "reviewer" });
        }).pipe(
          Effect.flip,
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p]),
                  Settings.layerTest({
                    prismRoles: {
                      reviewer: { models: [{ ...selection, effort: "high", options }, selection] },
                    },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.strictEqual(error.code, "invalid_request");
      }
      const error = yield* Effect.gen(function* () {
        return yield* (yield* Prism.PrismService).resolve({ projectId, role: "reviewer" });
      }).pipe(
        Effect.flip,
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([yield* provider]),
                Settings.layerTest({
                  prismRoles: { reviewer: { models: [{ ...selection, options: fastOptions }] } },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(error.code, "invalid_request");
    }),
);

it.effect(
  "native launch validation canonicalizes the model and applies explicit-target option validation",
  () =>
    Effect.gen(function* () {
      const p = yield* advertised;
      yield* Effect.gen(function* () {
        const valid = yield* Prism.validateLaunchSelection({
          ...selection,
          model: "alias",
          options: fastOptions,
        });
        assert.deepStrictEqual(valid, { ...selection, options: fastOptions });
        const error = yield* Effect.flip(
          Prism.validateLaunchSelection({
            ...selection,
            options: [{ id: "serviceTier", value: "turbo" }],
          }),
        );
        assert.strictEqual(error.code, "invalid_request");

        // Workspace-only model: accepted when workspaceRoot matches, rejected for another workspace.
        const wsOnlyModel = {
          slug: "ws-only-model",
          name: "Workspace Only",
          isCustom: true,
          capabilities: null,
        };
        const wsProvider: ServerProvider = {
          ...p,
          workspaceSnapshots: [
            {
              cwd: "/repo/active",
              checkedAt: "2026-10-08T00:00:00Z",
              slashCommands: [],
              skills: [],
              models: [...p.models, wsOnlyModel],
            },
          ],
        };
        const staleWsProvider: ServerProvider = {
          ...p,
          availability: "unavailable",
          status: "error",
          models: [],
        };
        const wsValidDirect = yield* Prism.validateLaunchSelection(
          { instanceId, model: "ws-only-model" },
          undefined,
          "/repo/active",
        ).pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([wsProvider]),
              }),
              Layer.mock(Adapters.ProviderAdapterRegistryV2)({
                list: () => Effect.succeed([instanceId]),
              }),
            ),
          ),
        );
        assert.deepStrictEqual(wsValidDirect, { instanceId, model: "ws-only-model" });

        const wsRejectedOther = yield* Effect.flip(
          Prism.validateLaunchSelection(
            { instanceId, model: "ws-only-model" },
            undefined,
            "/repo/other",
          ),
        ).pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([wsProvider]),
              }),
              Layer.mock(Adapters.ProviderAdapterRegistryV2)({
                list: () => Effect.succeed([instanceId]),
              }),
            ),
          ),
        );
        assert.strictEqual(wsRejectedOther.code, "model_unavailable");

        const wsValidAfterRefresh = yield* Prism.validateLaunchSelection(
          { instanceId, model: "ws-only-model" },
          undefined,
          "/repo/active",
        ).pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([staleWsProvider]),
                refreshInstance: () => Effect.succeed([wsProvider]),
              }),
              Layer.mock(Adapters.ProviderAdapterRegistryV2)({
                list: () => Effect.succeed([instanceId]),
              }),
            ),
          ),
        );
        assert.deepStrictEqual(wsValidAfterRefresh, { instanceId, model: "ws-only-model" });
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            registry([p]),
            Layer.mock(Adapters.ProviderAdapterRegistryV2)({
              list: () => Effect.succeed([instanceId]),
            }),
          ),
        ),
      );
    }),
);

describe("Codex on credits", () => {
  const weekly = {
    id: "secondary",
    kind: "weekly" as const,
    label: "Weekly",
    usedPercent: 100,
    resetsAt: "2026-12-01T00:00:00Z",
  };
  const plan = { secondary: { usedPercent: 100, resetsAt: 1_796_083_200 } };
  const spendable = { hasCredits: true, unlimited: false, balance: "60011" };
  const native = (rateLimits: object): CodexAccountLimits => ({
    route: "native",
    rateLimits: { ...plan, ...rateLimits },
  });
  const failedRead = Effect.fail(
    new ProviderDriverError({
      driver: ProviderDriverKind.make("codex"),
      instanceId,
      detail: "Codex could not read its account limits.",
    }),
  );
  type Resolve = Effect.Effect<string>;
  const resolveOnCredits = Effect.fn("test.resolveOnCredits")(function* (input: {
    /** The read for each call, numbered from 1. */
    readonly read: (call: number) => Effect.Effect<CodexAccountLimits, ProviderDriverError>;
    readonly patch?: (p: ServerProvider) => ServerProvider;
    readonly useCredits?: boolean;
    readonly colors?: ReadonlyArray<string>;
    readonly at?: string;
    readonly recordedFailure?: {
      readonly runId: string;
      readonly failedAt: string;
      readonly resetAt: string;
    };
    readonly drive?: (
      resolve: Resolve,
      started: Deferred.Deferred<void>,
    ) => Effect.Effect<Array<string>>;
  }) {
    const p = yield* provider;
    let reads = 0;
    const started = yield* Deferred.make<void>();
    const outcomes = yield* Effect.gen(function* () {
      if (input.at) yield* TestClock.setTime(DateTime.toEpochMillis(DateTime.makeUnsafe(input.at)));
      if (input.recordedFailure) {
        const sql = yield* SqlClient.SqlClient;
        const { runId, failedAt, resetAt } = input.recordedFailure;
        const payload = JSON.stringify({
          failure: {
            class: "usage_limit",
            code: "rate_limit",
            message: "Subscription exhausted",
            retryable: true,
            resetAt,
          },
        });
        yield* sql`INSERT INTO orchestration_v2_projection_runs (
            run_id, thread_id, ordinal, provider, provider_instance_id, status, requested_at, completed_at, payload_json
          ) VALUES (
            ${runId}, 'thread:credits', 1, 'codex', ${instanceId}, 'failed', ${failedAt}, ${failedAt}, '{"rootNodeId":null}'
          )`;
        yield* sql`INSERT INTO orchestration_v2_projection_turn_items (
            turn_item_id, thread_id, run_id, node_id, ordinal, type, status, updated_at, payload_json
          ) VALUES (
            ${`error:${runId}`}, 'thread:credits', ${runId}, NULL, 1, 'error', 'failed', ${failedAt}, ${payload}
          )`;
      }
      yield* registerCodexCreditRead(
        instanceId,
        Effect.suspend(() => {
          const call = ++reads;
          return Deferred.succeed(started, undefined).pipe(Effect.andThen(input.read(call)));
        }),
      );
      const service = yield* Prism.PrismService;
      const resolve = service.resolve({ projectId, role: "reviewer" }).pipe(
        Effect.map((result) => `admitted ${result.modelSelection.instanceId}`),
        Effect.catch((error) => Effect.succeed(error.message)),
      );
      return yield* (input.drive ?? ((once) => Effect.map(once, (outcome) => [outcome])))(
        resolve,
        started,
      );
    }).pipe(
      Effect.scoped,
      Effect.provideService(CodexCreditReads, new Map()),
      Effect.provide(
        (() => {
          const deps = Layer.mergeAll(
            registry([
              (input.patch ?? ((value) => value))({
                ...p,
                usageLimits: { checkedAt: "2026-11-26T00:00:00Z", windows: [weekly] },
              }),
            ]),
            Settings.layerTest({
              prismRoles: {
                reviewer: {
                  models: (input.colors ?? ["configured"]).map((model) => ({
                    instanceId,
                    model,
                  })),
                },
              },
              ...(input.useCredits === undefined
                ? {}
                : { prismUseCredits: { [instanceId]: input.useCredits } }),
            }),
          );
          return Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)));
        })(),
      ),
    );
    return { outcomes, reads };
  });
  // The decision must return when the bound passes, with no further clock movement.
  const atTheBound = (resolve: Resolve, started: Deferred.Deferred<void>) =>
    Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(resolve);
      yield* Deferred.await(started);
      yield* TestClock.adjust(READ_BOUND);
      return [yield* Fiber.join(fiber)];
    });
  const skippedFor = (reason: string, colors: ReadonlyArray<string> = ["configured"]) =>
    "No eligible model with usage headroom for this Prism role and lane. Skipped: " +
    colors
      .map(
        (color) =>
          `codex/${color}: Weekly usage window is exhausted until 2026-12-01T00:00:00Z` +
          (reason ? `; credits cannot cover it: ${reason}` : ""),
      )
      .join("; ") +
    ".";

  it.effect.each([
    {
      name: "spendable credits cover a spent weekly window",
      read: Effect.succeed(native({ credits: spendable })),
      expected: "admitted codex",
      reads: 1,
    },
    {
      name: "unlimited credits cover it",
      read: Effect.succeed(native({ credits: { hasCredits: false, unlimited: true } })),
      expected: "admitted codex",
      reads: 1,
    },
    {
      name: "the switch off skips without a read",
      read: Effect.succeed(native({ credits: spendable })),
      useCredits: false,
      expected: skippedFor("Use credits is off for this instance"),
      reads: 0,
    },
    {
      name: "the switch on explicitly admits",
      read: Effect.succeed(native({ credits: spendable })),
      useCredits: true,
      expected: "admitted codex",
      reads: 1,
    },
    {
      name: "no credits reported",
      read: Effect.succeed(native({})),
      expected: skippedFor("Codex reported no credits"),
      reads: 1,
    },
    {
      name: "hasCredits false",
      read: Effect.succeed(native({ credits: { hasCredits: false, unlimited: false } })),
      expected: skippedFor("the account has no credits"),
      reads: 1,
    },
    {
      name: "spend control reached",
      read: Effect.succeed(native({ credits: spendable, spendControlReached: true })),
      expected: skippedFor("spend control is reached"),
      reads: 1,
    },
    {
      name: "workspace credits depleted",
      read: Effect.succeed(
        native({
          credits: spendable,
          rateLimitReachedType: "workspace_member_credits_depleted",
        }),
      ),
      expected: skippedFor("the workspace reports workspace_member_credits_depleted"),
      reads: 1,
    },
    {
      name: "the read's monthly credit cap is spent",
      read: Effect.succeed(
        native({
          credits: spendable,
          individualLimit: {
            limit: "100",
            used: "100",
            remainingPercent: 0,
            resetsAt: 1_796_083_200,
          },
        }),
      ),
      expected: skippedFor("the monthly credit cap is spent until 2026-12-01T00:00:00.000Z"),
      reads: 1,
    },
    {
      name: "the snapshot's monthly credit cap is spent, without a read",
      read: Effect.succeed(native({ credits: spendable })),
      patch: (p: ServerProvider) => ({
        ...p,
        usageLimits: {
          checkedAt: "2026-11-26T00:00:00Z",
          windows: [
            weekly,
            {
              ...weekly,
              id: "individual",
              kind: "monthly" as const,
              label: "Monthly credit limit",
            },
          ],
        },
      }),
      expected: skippedFor("the monthly credit cap is spent until 2026-12-01T00:00:00Z"),
      reads: 0,
    },
    {
      name: "a proxy route in the snapshot skips without a read",
      read: Effect.succeed(native({ credits: spendable })),
      patch: (p: ServerProvider) => ({
        ...p,
        usageLimits: {
          checkedAt: "2026-11-26T00:00:00Z",
          windows: [weekly],
          unavailable: { reason: "unsupported" as const },
        },
      }),
      expected: skippedFor("its route does not spend the Codex account's own quota"),
      reads: 0,
    },
    {
      name: "a route the read finds is not the account's own",
      read: Effect.succeed({ route: "other" } satisfies CodexAccountLimits),
      expected: skippedFor("its route does not spend the Codex account's own quota"),
      reads: 1,
    },
    {
      name: "a failed read",
      read: failedRead,
      expected: skippedFor("the credit read failed"),
      reads: 1,
    },
    {
      name: "a read that does not answer within the bound",
      read: Effect.never,
      hangs: true,
      expected: skippedFor("the credit read timed out after 10s"),
      reads: 1,
    },
    {
      name: "a read that cannot be interrupted, such as a stuck spawn",
      read: Effect.uninterruptible(Effect.never),
      hangs: true,
      expected: skippedFor("the credit read timed out after 10s"),
      reads: 1,
    },
    {
      name: "a Codex instance with headroom makes no read",
      read: Effect.succeed(native({ credits: spendable })),
      patch: (p: ServerProvider) => ({ ...p, usageLimits: { ...p.usageLimits!, windows: [] } }),
      expected: "admitted codex",
      reads: 0,
    },
    {
      name: "another driver keeps main's skip and makes no read",
      read: Effect.succeed(native({ credits: spendable })),
      patch: (p: ServerProvider) => ({ ...p, driver: ProviderDriverKind.make("claudeAgent") }),
      expected: skippedFor(""),
      reads: 0,
    },
  ])("$name", ({ read, patch, useCredits, hangs, expected, reads }) =>
    Effect.gen(function* () {
      const result = yield* resolveOnCredits({
        read: () => read,
        ...(patch ? { patch } : {}),
        ...(useCredits === undefined ? {} : { useCredits }),
        ...(hangs ? { drive: atTheBound } : {}),
      });
      assert.deepStrictEqual(result, { outcomes: [expected], reads });
    }),
  );

  it.effect("decides from its own read after the instance's login changes", () =>
    Effect.gen(function* () {
      const result = yield* resolveOnCredits({
        read: (call) =>
          Effect.succeed(
            call === 1
              ? native({ credits: spendable })
              : native({ credits: { hasCredits: false, unlimited: false } }),
          ),
        drive: (resolve) => Effect.all([resolve, resolve]),
      });
      assert.deepStrictEqual(result, {
        outcomes: ["admitted codex", skippedFor("the account has no credits")],
        reads: 2,
      });
    }),
  );

  it.effect("an older positive read finishing late never decides a newer call", () =>
    Effect.gen(function* () {
      const denial = native({ credits: { hasCredits: false, unlimited: false } });
      const bothStarted = yield* Deferred.make<void>();
      const result = yield* resolveOnCredits({
        read: (call) =>
          call === 1
            ? Effect.sleep("2 seconds").pipe(Effect.as(native({ credits: spendable })))
            : Deferred.succeed(bothStarted, undefined).pipe(Effect.as(denial)),
        drive: (resolve) =>
          Effect.gen(function* () {
            const pair = yield* Effect.forkChild(
              Effect.all([resolve, resolve], { concurrency: "unbounded" }),
            );
            yield* Deferred.await(bothStarted);
            yield* TestClock.adjust("2 seconds");
            return [...(yield* Fiber.join(pair)).toSorted(), yield* resolve];
          }),
      });
      assert.deepStrictEqual(result, {
        // Sorted: the concurrent pair, then the later call.
        outcomes: [
          skippedFor("the account has no credits"),
          "admitted codex",
          skippedFor("the account has no credits"),
        ],
        reads: 3,
      });
    }),
  );

  const withSecondModel = (p: ServerProvider) => ({
    ...p,
    models: [...p.models, { ...p.models[0]!, slug: "second", name: "Second" }],
  });

  it.effect("two Colors on one instance share one read that never answers", () =>
    Effect.gen(function* () {
      const result = yield* resolveOnCredits({
        read: () => Effect.never,
        patch: withSecondModel,
        colors: ["configured", "second"],
        drive: atTheBound,
      });
      assert.deepStrictEqual(result, {
        outcomes: [skippedFor("the credit read timed out after 10s", ["configured", "second"])],
        reads: 1,
      });
    }),
  );

  it.effect("two Colors on one instance share one read that finds no credits", () =>
    Effect.gen(function* () {
      const result = yield* resolveOnCredits({
        read: () => Effect.succeed(native({ credits: { hasCredits: false, unlimited: false } })),
        patch: withSecondModel,
        colors: ["configured", "second"],
      });
      assert.deepStrictEqual(result, {
        outcomes: [skippedFor("the account has no credits", ["configured", "second"])],
        reads: 1,
      });
    }),
  );

  it.effect.each([
    {
      name: "Use credits off skips without blaming a recent failure",
      at: "2026-11-26T10:30:00Z",
      recordedFailure: {
        runId: "run:recent",
        failedAt: "2026-11-26T10:00:00Z",
        resetAt: "2026-12-01T00:00:00Z",
      },
      useCredits: false,
      read: Effect.succeed(native({ credits: spendable })),
      expected: skippedFor("Use credits is off for this instance"),
      reads: 0,
    },
    {
      name: "Use credits off stays skipped after the failure cools down",
      at: "2026-11-26T11:30:00Z",
      recordedFailure: {
        runId: "run:old",
        failedAt: "2026-11-26T10:00:00Z",
        resetAt: "2026-12-01T00:00:00Z",
      },
      useCredits: false,
      read: Effect.succeed(native({ credits: spendable })),
      expected: skippedFor("Use credits is off for this instance"),
      reads: 0,
    },
    {
      name: "no credits stays skipped after the failure cools down",
      at: "2026-11-26T11:30:00Z",
      recordedFailure: {
        runId: "run:old",
        failedAt: "2026-11-26T10:00:00Z",
        resetAt: "2026-12-01T00:00:00Z",
      },
      read: Effect.succeed(native({ credits: { hasCredits: false, unlimited: false } })),
      expected: skippedFor("the account has no credits"),
      reads: 1,
    },
    {
      name: "a spent monthly credit cap stays skipped after the failure cools down",
      at: "2026-11-26T11:30:00Z",
      recordedFailure: {
        runId: "run:old",
        failedAt: "2026-11-26T10:00:00Z",
        resetAt: "2026-12-01T00:00:00Z",
      },
      patch: (p: ServerProvider) => ({
        ...p,
        usageLimits: {
          checkedAt: "2026-11-26T00:00:00Z",
          windows: [
            weekly,
            {
              ...weekly,
              id: "individual",
              kind: "monthly" as const,
              label: "Monthly credit limit",
            },
          ],
        },
      }),
      read: Effect.succeed(native({ credits: spendable })),
      expected: skippedFor("the monthly credit cap is spent until 2026-12-01T00:00:00Z"),
      reads: 0,
    },
    {
      name: "a proxy route stays skipped after the failure cools down",
      at: "2026-11-26T11:30:00Z",
      recordedFailure: {
        runId: "run:old",
        failedAt: "2026-11-26T10:00:00Z",
        resetAt: "2026-12-01T00:00:00Z",
      },
      patch: (p: ServerProvider) => ({
        ...p,
        usageLimits: {
          checkedAt: "2026-11-26T00:00:00Z",
          windows: [weekly],
          unavailable: { reason: "unsupported" as const },
        },
      }),
      read: Effect.succeed(native({ credits: spendable })),
      expected: skippedFor("its route does not spend the Codex account's own quota"),
      reads: 0,
    },
    {
      name: "unparseable failure timestamp fails closed until resetAt",
      at: "2026-11-26T11:30:00Z",
      recordedFailure: {
        runId: "run:bad-time",
        failedAt: "not-a-timestamp",
        resetAt: "2026-12-01T00:00:00Z",
      },
      read: Effect.succeed(native({ credits: spendable })),
      expected: skippedFor(
        "run run:bad-time hit a usage limit at not-a-timestamp, blocking credit checks until 2026-12-01T00:00:00Z",
      ),
      reads: 0,
    },
    {
      name: "two Colors on one instance share a failure cooldown with no read",
      at: "2026-11-26T10:30:00Z",
      recordedFailure: {
        runId: "run:recent",
        failedAt: "2026-11-26T10:00:00Z",
        resetAt: "2026-12-01T00:00:00Z",
      },
      patch: withSecondModel,
      colors: ["configured", "second"],
      read: Effect.succeed(native({ credits: spendable })),
      expected: skippedFor(
        "run run:recent hit a usage limit at 2026-11-26T10:00:00Z, blocking credit checks until 2026-11-26T11:00:00.000Z",
        ["configured", "second"],
      ),
      reads: 0,
    },
  ])("$name", ({ at, recordedFailure, useCredits, patch, colors, read, expected, reads }) =>
    Effect.gen(function* () {
      const result = yield* resolveOnCredits({
        at,
        recordedFailure,
        read: () => read,
        ...(useCredits === undefined ? {} : { useCredits }),
        ...(patch ? { patch } : {}),
        ...(colors ? { colors } : {}),
      });
      assert.deepStrictEqual(result, { outcomes: [expected], reads });
    }),
  );

  it.effect.each([
    {
      name: "an unavailable instance",
      patch: (p: ServerProvider) => ({ ...p, availability: "unavailable" as const }),
      colors: ["configured"],
    },
    { name: "a Color whose model is not advertised", colors: ["missing"] },
  ])("$name makes no read and keeps the window reason", ({ patch, colors }) =>
    Effect.gen(function* () {
      const result = yield* resolveOnCredits({
        read: () => Effect.succeed(native({ credits: spendable })),
        ...(patch ? { patch } : {}),
        colors,
      });
      assert.deepStrictEqual(result, { outcomes: [skippedFor("", colors)], reads: 0 });
    }),
  );
});

describe("PrismService instance fallbacks", () => {
  const claude1 = ProviderInstanceId.make("claudeAgent");
  const claude2 = ProviderInstanceId.make("claude-2");
  const claude3 = ProviderInstanceId.make("claude-3");
  const codex2 = ProviderInstanceId.make("codex-2");
  const claudeProviderInstances = {
    [claude1]: { driver: ProviderDriverKind.make("claudeAgent"), enabled: true, config: {} },
    [claude2]: { driver: ProviderDriverKind.make("claudeAgent"), enabled: true, config: {} },
    [claude3]: { driver: ProviderDriverKind.make("claudeAgent"), enabled: true, config: {} },
  };
  const exhausted = {
    checkedAt: "2026-11-26T00:00:00Z",
    windows: [
      {
        id: "five_hour",
        kind: "session" as const,
        label: "Session",
        usedPercent: 100,
        resetsAt: "2026-12-01T00:00:00Z",
      },
    ],
  };
  const makeClaude = (id: ProviderInstanceId, overrides: Partial<ServerProvider> = {}) =>
    Effect.map(
      buildUnavailableProviderSnapshot({
        driverKind: "claudeAgent",
        instanceId: id,
        reason: "test",
        checkedAt: "2026-11-26T00:00:00Z",
      }),
      (p) => ({
        ...p,
        enabled: true,
        availability: "available" as const,
        models: [
          {
            slug: "claude-opus-5-5",
            name: "Opus",
            isCustom: false,
            capabilities: {
              optionDescriptors: [
                {
                  id: "effort",
                  label: "Effort",
                  type: "select" as const,
                  options: [
                    { id: "low", label: "Low" },
                    { id: "medium", label: "Medium" },
                    { id: "high", label: "High" },
                  ],
                },
              ],
            },
          },
        ],
        ...overrides,
      }),
    );

  it.effect("falls back to a configured instance preserving model, effort, and options", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
      const p1 = yield* makeClaude(claude1, { usageLimits: exhausted });
      const p2 = yield* makeClaude(claude2);
      const result = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* service.resolve({ projectId, role: "reviewer" });
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p1, p2]),
                Settings.layerTest({
                  providerInstances: claudeProviderInstances,
                  prismRoles: {
                    reviewer: {
                      models: [{ instanceId: claude1, model: "claude-opus-5-5", effort: "high" }],
                    },
                  },
                  prismInstanceFallbacks: { [claude1]: [claude2] },
                }),
              ),
            ),
          ),
        ),
      );
      assert.deepStrictEqual(result.modelSelection, {
        instanceId: claude2,
        model: "claude-opus-5-5",
        options: [{ id: "effort", value: "high" }],
      });
    }),
  );

  it.effect("walks transitive 3+ instance chains and terminates cleanly on cycles", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
      const p1 = yield* makeClaude(claude1, { usageLimits: exhausted });
      const p2Disabled = yield* makeClaude(claude2, { enabled: false });
      const p3 = yield* makeClaude(claude3);
      const transitive = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* service.resolve({ projectId, role: "reviewer" });
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p1, p2Disabled, p3]),
                Settings.layerTest({
                  providerInstances: claudeProviderInstances,
                  prismRoles: {
                    reviewer: { models: [{ instanceId: claude1, model: "claude-opus-5-5" }] },
                  },
                  prismInstanceFallbacks: {
                    [claude1]: [claude2],
                    [claude2]: [claude3],
                  },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(transitive.modelSelection.instanceId, claude3);

      const p2Exhausted = yield* makeClaude(claude2, { usageLimits: exhausted });
      const cycleError = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* Effect.flip(service.resolve({ projectId, role: "reviewer" }));
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p1, p2Exhausted]),
                Settings.layerTest({
                  providerInstances: claudeProviderInstances,
                  prismRoles: {
                    reviewer: { models: [{ instanceId: claude1, model: "claude-opus-5-5" }] },
                  },
                  prismInstanceFallbacks: {
                    [claude1]: [claude2],
                    [claude2]: [claude1],
                  },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(cycleError.code, "provider_unavailable");
    }),
  );

  it.effect(
    "prefers Codex credits on primary before falling back, and falls back when credits are disabled",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
        const codexWeeklyExhausted = {
          checkedAt: "2026-11-26T00:00:00Z",
          windows: [
            {
              id: "secondary",
              kind: "weekly" as const,
              label: "Weekly",
              usedPercent: 100,
              resetsAt: "2026-12-01T00:00:00Z",
            },
          ],
        };
        const p1 = { ...(yield* provider), usageLimits: codexWeeklyExhausted };
        const p2 = { ...(yield* provider), instanceId: codex2 };
        const runCase = (useCredits: boolean) =>
          Effect.gen(function* () {
            yield* registerCodexCreditRead(
              instanceId,
              Effect.succeed({
                route: "native",
                rateLimits: {
                  secondary: { usedPercent: 100, resetsAt: 1_796_083_200 },
                  credits: { hasCredits: true, unlimited: false, balance: "50" },
                },
              } satisfies CodexAccountLimits),
            );
            const service = yield* Prism.PrismService;
            return yield* service.resolve({ projectId, role: "reviewer" });
          }).pipe(
            Effect.provide(
              Prism.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(
                    registry([p1, p2]),
                    Settings.layerTest({
                      providerInstances: {
                        [instanceId]: {
                          driver: ProviderDriverKind.make("codex"),
                          enabled: true,
                          config: {},
                        },
                        [codex2]: {
                          driver: ProviderDriverKind.make("codex"),
                          enabled: true,
                          config: {},
                        },
                      },
                      prismRoles: {
                        reviewer: { models: [{ instanceId, model: "configured" }] },
                      },
                      prismUseCredits: { [instanceId]: useCredits },
                      prismInstanceFallbacks: { [instanceId]: [codex2] },
                    }),
                  ),
                ),
              ),
            ),
            Effect.provideService(CodexCreditReads, new Map()),
          );
        assert.strictEqual((yield* runCase(true)).modelSelection.instanceId, instanceId);
        assert.strictEqual((yield* runCase(false)).modelSelection.instanceId, codex2);
      }),
  );

  it.effect(
    "does not start fallbacks for a working Color slot and deduplicates Run group selections after validation",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
        const p1Ok = yield* makeClaude(claude1);
        const p1Exhausted = yield* makeClaude(claude1, { usageLimits: exhausted });
        const p2 = yield* makeClaude(claude2);
        const p3 = yield* makeClaude(claude3);

        // Single Color slot with working primary starts only primary even when count > 1.
        const singleSlot = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({ projectId, role: "reviewer", count: 2 });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1Ok, p2]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      reviewer: { models: [{ instanceId: claude1, model: "claude-opus-5-5" }] },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(
          singleSlot.modelSelections.map((s) => s.instanceId),
          [claude1],
        );

        // Slots [claude1, claude2, claude3] with claude1 -> [claude2] and claude2 having no fallback:
        // identical validated selections deduplicate so slot 3 supplies claude3.
        const deduped = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({
            projectId,
            role: "reviewer",
            count: 2,
            validate: (selection) => Effect.succeed(selection),
          });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1Exhausted, p2, p3]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      reviewer: {
                        models: [
                          { instanceId: claude1, model: "claude-opus-5-5" },
                          { instanceId: claude2, model: "claude-opus-5-5" },
                          { instanceId: claude3, model: "claude-opus-5-5" },
                        ],
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(
          deduped.modelSelections.map((s) => s.instanceId),
          [claude2, claude3],
        );

        // Color 1 with options: [] (clears inherited) falling back to claude2 and Color 2 on claude2
        // with options: undefined (inherits parent high effort in validate) produce two distinct members.
        const distinctByInheritedOptions = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({
            projectId,
            role: "reviewer",
            count: 2,
            validate: (selection) =>
              Effect.succeed(
                selection.options === undefined
                  ? { ...selection, options: [{ id: "effort", value: "high" }] }
                  : { instanceId: selection.instanceId, model: selection.model },
              ),
          });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1Exhausted, p2]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      reviewer: {
                        models: [
                          { instanceId: claude1, model: "claude-opus-5-5", options: [] },
                          { instanceId: claude2, model: "claude-opus-5-5" },
                        ],
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(distinctByInheritedOptions.modelSelections, [
          { instanceId: claude2, model: "claude-opus-5-5" },
          {
            instanceId: claude2,
            model: "claude-opus-5-5",
            options: [{ id: "effort", value: "high" }],
          },
        ]);
      }),
  );

  it.effect("skips fallback instances disabled for the project and continues to the next", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
      const p1 = yield* makeClaude(claude1, { usageLimits: exhausted });
      const p2 = yield* makeClaude(claude2);
      const p3 = yield* makeClaude(claude3);
      const result = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* service.resolve({ projectId, role: "reviewer" });
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p1, p2, p3]),
                Settings.layerTest({
                  providerInstances: claudeProviderInstances,
                  projectSettingsOverrides: {
                    [projectId]: {
                      providerInstances: { [claude2]: { enabled: false } },
                    },
                  },
                  prismRoles: {
                    reviewer: { models: [{ instanceId: claude1, model: "claude-opus-5-5" }] },
                  },
                  prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(result.modelSelection.instanceId, claude3);

      // Cross-project delegation: backup claude2 is enabled in parent project P but disabled in
      // destination project Q (targetProjectId), so Prism reads kits from P and skips claude2 for Q.
      const destinationProjectId = ProjectId.make("project:destination");
      const crossProjectResult = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* service.resolve({
          projectId,
          targetProjectId: destinationProjectId,
          role: "reviewer",
        });
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p1, p2, p3]),
                Settings.layerTest({
                  providerInstances: claudeProviderInstances,
                  projectSettingsOverrides: {
                    [projectId]: {
                      prismRoles: {
                        reviewer: { models: [{ instanceId: claude1, model: "claude-opus-5-5" }] },
                      },
                    },
                    [destinationProjectId]: {
                      providerInstances: { [claude2]: { enabled: false } },
                    },
                  },
                  prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(crossProjectResult.modelSelection.instanceId, claude3);
    }),
  );

  it.effect("enforces same-driver identity on direct, transitive, and explicit ui fallbacks", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
      const p1 = yield* makeClaude(claude1, { usageLimits: exhausted });
      const p2 = yield* makeClaude(claude2);
      const codexWithOpus = {
        ...(yield* provider),
        models: [{ slug: "claude-opus-5-5", name: "Opus", isCustom: false, capabilities: null }],
      };
      const sharedProviderInstances = {
        ...claudeProviderInstances,
        [instanceId]: { driver: ProviderDriverKind.make("codex"), enabled: true, config: {} },
      };

      // Cross-driver direct and transitive bridge (claude1 -> codex -> claude2) must not be traversed.
      const error = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* Effect.flip(service.resolve({ projectId, role: "reviewer" }));
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p1, codexWithOpus, p2]),
                Settings.layerTest({
                  providerInstances: sharedProviderInstances,
                  prismRoles: {
                    reviewer: { models: [{ instanceId: claude1, model: "claude-opus-5-5" }] },
                  },
                  prismInstanceFallbacks: {
                    [claude1]: [instanceId],
                    [instanceId]: [claude2],
                  },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(error.code, "provider_unavailable");

      // Explicit ui lane selection rejects cross-driver fallback even with the same model slug.
      const uiError = yield* Effect.gen(function* () {
        const service = yield* Prism.PrismService;
        return yield* Effect.flip(
          service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            explicit: { instanceId, model: "claude-opus-5-5" },
          }),
        );
      }).pipe(
        Effect.provide(
          Prism.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                registry([p1, codexWithOpus]),
                Settings.layerTest({
                  providerInstances: sharedProviderInstances,
                  prismRoles: {
                    worker: {
                      lanes: { ui: [{ instanceId: claude1, model: "claude-opus-5-5" }] },
                    },
                  },
                  prismInstanceFallbacks: { [claude1]: [instanceId] },
                }),
              ),
            ),
          ),
        ),
      );
      assert.strictEqual(uiError.code, "invalid_request");
    }),
  );

  it.effect(
    "skips a backup with incompatible options while preserving original options for the next backup",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
        const p1 = yield* makeClaude(claude1, { usageLimits: exhausted });
        const p2Limited = yield* makeClaude(claude2, {
          models: [
            {
              slug: "claude-opus-5-5",
              name: "Opus",
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "effort",
                    label: "Effort",
                    type: "select" as const,
                    options: [{ id: "low", label: "Low" }],
                  },
                ],
              },
            },
          ],
        });
        const p3 = yield* makeClaude(claude3);

        // Descriptor incompatibility on claude2 skips to claude3 with original effort: high.
        const descriptorFallback = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({ projectId, role: "reviewer" });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1, p2Limited, p3]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      reviewer: {
                        models: [{ instanceId: claude1, model: "claude-opus-5-5", effort: "high" }],
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(descriptorFallback.modelSelection, {
          instanceId: claude3,
          model: "claude-opus-5-5",
          options: [{ id: "effort", value: "high" }],
        });

        // Validator invalid_request on backup claude2 also skips to claude3.
        const p2Full = yield* makeClaude(claude2);
        const validatorFallback = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({
            projectId,
            role: "reviewer",
            validate: (pick) =>
              pick.instanceId === claude2
                ? Effect.fail(
                    new OrchestratorMcpFailure({
                      code: "invalid_request",
                      message: "Option rejected on backup.",
                    }),
                  )
                : Effect.succeed(pick),
          });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1, p2Full, p3]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      reviewer: {
                        models: [{ instanceId: claude1, model: "claude-opus-5-5", effort: "high" }],
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(validatorFallback.modelSelection, {
          instanceId: claude3,
          model: "claude-opus-5-5",
          options: [{ id: "effort", value: "high" }],
        });

        // Duplicate option IDs are intrinsically malformed and fail fatally even when primary is exhausted and backup/next Color exist.
        const duplicateError = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* Effect.flip(
            service.resolve({
              projectId,
              role: "reviewer",
              validate: (pick) =>
                Effect.fail(
                  new OrchestratorMcpFailure({
                    code: "invalid_request",
                    message: `validator saw ${pick.instanceId}`,
                  }),
                ),
            }),
          );
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1, p2Full, p3]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      reviewer: {
                        models: [
                          {
                            instanceId: claude1,
                            model: "claude-opus-5-5",
                            options: [
                              { id: "effort", value: "high" },
                              { id: "effort", value: "low" },
                            ],
                          },
                          { instanceId: claude3, model: "claude-opus-5-5" },
                        ],
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.strictEqual(duplicateError.code, "invalid_request");
        assert.include(duplicateError.message, "Option effort was specified more than once.");
      }),
  );

  it.effect(
    "resolves a primary instance alias to its concrete slug when looking up fallback instances",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
        const p1Alias = yield* makeClaude(claude1, {
          usageLimits: exhausted,
          models: [
            {
              slug: "claude-opus-5-5",
              name: "Opus",
              isCustom: false,
              aliases: ["default-alias"],
              capabilities: null,
            },
          ],
        });
        // claude2 maps the same alias to a DIFFERENT model and does not advertise claude-opus-5-5.
        const p2WrongModelForAlias = yield* makeClaude(claude2, {
          models: [
            {
              slug: "claude-sonnet-5-5",
              name: "Sonnet",
              isCustom: false,
              aliases: ["default-alias"],
              capabilities: null,
            },
          ],
        });
        // claude3 advertises the concrete slug without carrying the alias.
        const p3ConcreteSlug = yield* makeClaude(claude3, {
          models: [
            {
              slug: "claude-opus-5-5",
              name: "Opus",
              isCustom: false,
              capabilities: null,
            },
          ],
        });
        const result = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({ projectId, role: "reviewer" });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1Alias, p2WrongModelForAlias, p3ConcreteSlug]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      reviewer: { models: [{ instanceId: claude1, model: "default-alias" }] },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(result.modelSelection, {
          instanceId: claude3,
          model: "claude-opus-5-5",
        });

        // Mixed-case saved alias ("Fable") resolves case-insensitively across usageBlock,
        // source-model lookup, and backup advertisement.
        const p1MixedAlias = yield* makeClaude(claude1, {
          usageLimits: {
            checkedAt: "2026-11-26T00:00:00Z",
            windows: [
              {
                id: "five_hour",
                kind: "session" as const,
                label: "Session",
                usedPercent: 100,
                modelIds: ["claude-fable-5-2"],
                resetsAt: "2026-12-01T00:00:00Z",
              },
            ],
          },
          models: [
            {
              slug: "claude-fable-5-2",
              name: "Fable",
              isCustom: false,
              aliases: ["fable"],
              capabilities: null,
            },
          ],
        });
        const p2MixedAlias = yield* makeClaude(claude2, {
          models: [
            {
              slug: "claude-fable-5-2",
              name: "Fable",
              isCustom: false,
              aliases: ["fable"],
              capabilities: null,
            },
          ],
        });
        const mixedResult = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({ projectId, role: "reviewer" });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1MixedAlias, p2MixedAlias]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      reviewer: { models: [{ instanceId: claude1, model: "Fable" }] },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(mixedResult.modelSelection, {
          instanceId: claude2,
          model: "claude-fable-5-2",
        });
      }),
  );

  it.effect(
    "accepts an explicit ui lane selection on a fallback instance of a configured ui Color",
    () =>
      Effect.gen(function* () {
        const p1 = yield* makeClaude(claude1);
        const p2 = yield* makeClaude(claude2);
        const p3 = yield* makeClaude(claude3);
        yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          const accepted = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            explicit: { instanceId: claude2, model: "claude-opus-5-5" },
          });
          assert.strictEqual(accepted.modelSelection.instanceId, claude2);

          const rejected = yield* Effect.flip(
            service.resolve({
              projectId,
              role: "worker",
              lane: "ui",
              explicit: { instanceId: claude3, model: "claude-opus-5-5" },
            }),
          );
          assert.strictEqual(rejected.code, "invalid_request");
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([p1, p2, p3]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      worker: {
                        lanes: {
                          ui: [{ instanceId: claude1, model: "claude-opus-5-5" }],
                        },
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2] },
                  }),
                ),
              ),
            ),
          ),
        );

        const emptyPrimary: ServerProvider = {
          ...p1,
          status: "error",
          models: [],
        };
        const aliasBackup: ServerProvider = {
          ...p2,
          models: [
            ...p2.models,
            {
              slug: "claude-fable-5-2",
              name: "Claude Fable 5.2",
              aliases: ["fable"],
              isCustom: false,
              capabilities: null,
            },
          ],
        };
        yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          const acceptedAlias = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            explicit: { instanceId: claude2, model: "claude-fable-5-2" },
          });
          assert.deepStrictEqual(acceptedAlias.modelSelection, {
            instanceId: claude2,
            model: "claude-fable-5-2",
          });

          const rejectedOtherModel = yield* Effect.flip(
            service.resolve({
              projectId,
              role: "worker",
              lane: "ui",
              explicit: { instanceId: claude2, model: "claude-opus-5-5" },
            }),
          );
          assert.strictEqual(rejectedOtherModel.code, "invalid_request");
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([emptyPrimary, aliasBackup]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      worker: {
                        lanes: {
                          ui: [{ instanceId: claude1, model: "Fable" }],
                        },
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2] },
                  }),
                ),
              ),
            ),
          ),
        );

        // Custom primary slug colliding with an earlier stock alias on primary or backup B
        // must keep exact slug "fable" and NOT match B's stock model.
        const customPrimary: ServerProvider = {
          ...p1,
          usageLimits: {
            checkedAt: "2026-09-01T00:00:00.000Z",
            windows: [
              {
                id: "5h",
                kind: "session",
                label: "5h",
                usedPercent: 100,
                resetsAt: "2026-09-01T05:00:00.000Z",
              },
            ],
          },
          models: [
            ...p1.models,
            {
              slug: "claude-fable-5-2",
              name: "Claude Fable 5.2",
              aliases: ["fable"],
              isCustom: false,
              capabilities: null,
            },
            {
              slug: "fable",
              name: "Custom Fable",
              isCustom: true,
              capabilities: null,
            },
          ],
        };
        const exactCustomBackup: ServerProvider = {
          ...p3,
          models: [
            ...p3.models,
            {
              slug: "fable",
              name: "Custom Fable",
              isCustom: true,
              capabilities: null,
            },
          ],
        };
        yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          const rejectedCollisionUi = yield* Effect.flip(
            service.resolve({
              projectId,
              role: "worker",
              lane: "ui",
              explicit: { instanceId: claude2, model: "claude-fable-5-2" },
            }),
          );
          assert.strictEqual(rejectedCollisionUi.code, "invalid_request");

          const autoResult = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
          });
          assert.deepStrictEqual(autoResult.modelSelection, {
            instanceId: claude3,
            model: "fable",
          });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  registry([customPrimary, aliasBackup, exactCustomBackup]),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      worker: {
                        lanes: {
                          ui: [{ instanceId: claude1, model: "fable" }],
                        },
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                  }),
                ),
              ),
            ),
          ),
        );

        // Stale-unavailable backup re-probe: when primary resolved exact slug "fable" and
        // validate refreshes unavailable B to alias "fable" -> "claude-fable-5-2", skip B.
        const staleUnavailableBackup: ServerProvider = {
          ...p2,
          availability: "unavailable",
          models: [],
        };
        let dynamicProviders: readonly ServerProvider[] = [
          customPrimary,
          staleUnavailableBackup,
          exactCustomBackup,
        ];
        yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          // Case 1: validator canonicalizes alias -> "claude-fable-5-2" on refreshed B -> skip B.
          const recheckedCanonicalized = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            validate: (selection) => {
              if (selection.instanceId === claude2) {
                dynamicProviders = [customPrimary, aliasBackup, exactCustomBackup];
                return Effect.succeed({ ...selection, model: "claude-fable-5-2" });
              }
              return Effect.succeed(selection);
            },
          });
          assert.deepStrictEqual(recheckedCanonicalized.modelSelection, {
            instanceId: claude3,
            model: "fable",
          });

          // Case 2: validator keeps "fable" unchanged (like MCP) while refreshed B only has
          // stock "claude-fable-5-2" (alias "fable") -> skip B, select C.
          dynamicProviders = [customPrimary, staleUnavailableBackup, exactCustomBackup];
          const recheckedUnchangedAlias = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            validate: (selection) => {
              if (selection.instanceId === claude2) {
                dynamicProviders = [customPrimary, aliasBackup, exactCustomBackup];
              }
              return Effect.succeed(selection);
            },
          });
          assert.deepStrictEqual(recheckedUnchangedAlias.modelSelection, {
            instanceId: claude3,
            model: "fable",
          });

          // Case 3: refreshed B advertises exact "fable" but reports an exhausted 100% window -> skip B.
          const healthyExactBackup: ServerProvider = {
            ...p2,
            installed: true,
            status: "ready",
            auth: { status: "authenticated" },
            models: [
              ...p2.models,
              {
                slug: "fable",
                name: "Custom Fable",
                isCustom: true,
                capabilities: null,
              },
            ],
          };
          const exhaustedExactBackup: ServerProvider = {
            ...healthyExactBackup,
            usageLimits: {
              checkedAt: "2026-09-01T00:00:00.000Z",
              windows: [
                {
                  id: "5h",
                  kind: "session",
                  label: "5h",
                  usedPercent: 100,
                },
              ],
            },
          };
          dynamicProviders = [customPrimary, staleUnavailableBackup, exactCustomBackup];
          const recheckedExhausted = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            validate: (selection) => {
              if (selection.instanceId === claude2) {
                dynamicProviders = [customPrimary, exhaustedExactBackup, exactCustomBackup];
              }
              return Effect.succeed(selection);
            },
          });
          assert.deepStrictEqual(recheckedExhausted.modelSelection, {
            instanceId: claude3,
            model: "fable",
          });

          // Case 4: refreshed B advertises exact "fable" with available capacity -> accept B.
          dynamicProviders = [customPrimary, staleUnavailableBackup, exactCustomBackup];
          const recheckedHealthy = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            validate: (selection) => {
              if (selection.instanceId === claude2) {
                dynamicProviders = [customPrimary, healthyExactBackup, exactCustomBackup];
              }
              return Effect.succeed(selection);
            },
          });
          assert.deepStrictEqual(recheckedHealthy.modelSelection, {
            instanceId: claude2,
            model: "fable",
          });

          // Case 5: available backup with status "error" refreshes during validate into a ready
          // snapshot with a 100% exhausted usage window -> skip B, select C.
          const availableErrorBackup: ServerProvider = {
            ...healthyExactBackup,
            availability: "available",
            status: "error",
          };
          dynamicProviders = [customPrimary, availableErrorBackup, exactCustomBackup];
          const refreshedFromError = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            validate: (selection) => {
              if (selection.instanceId === claude2) {
                dynamicProviders = [customPrimary, exhaustedExactBackup, exactCustomBackup];
              }
              return Effect.succeed(selection);
            },
          });
          assert.deepStrictEqual(refreshedFromError.modelSelection, {
            instanceId: claude3,
            model: "fable",
          });

          // Case 6: unavailable backup is removed from registry before post-validation read -> skip B, select C.
          dynamicProviders = [customPrimary, staleUnavailableBackup, exactCustomBackup];
          const removedDuringValidate = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            validate: (selection) => {
              if (selection.instanceId === claude2) {
                dynamicProviders = [customPrimary, exactCustomBackup];
              }
              return Effect.succeed(selection);
            },
          });
          assert.deepStrictEqual(removedDuringValidate.modelSelection, {
            instanceId: claude3,
            model: "fable",
          });

          // Case 7: unavailable backup recovers during validate, then a concurrent failed probe
          // publishes status: "error" before post-validation read -> skip B, select C.
          dynamicProviders = [customPrimary, staleUnavailableBackup, exactCustomBackup];
          const concurrentProbeError = yield* service.resolve({
            projectId,
            role: "worker",
            lane: "ui",
            validate: (selection) => {
              if (selection.instanceId === claude2) {
                dynamicProviders = [customPrimary, availableErrorBackup, exactCustomBackup];
              }
              return Effect.succeed(selection);
            },
          });
          assert.deepStrictEqual(concurrentProbeError.modelSelection, {
            instanceId: claude3,
            model: "fable",
          });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Database.layerMemory,
                  Layer.mock(ProviderRegistry.ProviderRegistry)({
                    getProviders: Effect.sync(() => dynamicProviders),
                  }),
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      worker: {
                        lanes: {
                          ui: [{ instanceId: claude1, model: "fable" }],
                        },
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                  }),
                ),
              ),
            ),
          ),
        );

        // Case 8: Codex backup B initially has spent weekly window + spendable credits +
        // status: "error"; validation refreshes B to ready with spent weekly window AND 100%
        // individual monthly cap -> re-evaluates credit admission on refreshed snapshot and skips to C.
        yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
        const codex2 = ProviderInstanceId.make("codex-2");
        const codex3 = ProviderInstanceId.make("codex-3");
        const weeklyWindow = {
          id: "secondary",
          kind: "weekly" as const,
          label: "Weekly",
          usedPercent: 100,
          resetsAt: "2026-12-01T00:00:00Z",
        };
        const codex1Exhausted: ServerProvider = {
          ...(yield* provider),
          usageLimits: { checkedAt: "2026-11-26T00:00:00Z", windows: [weeklyWindow] },
        };
        const codex2ErrorWithWeekly: ServerProvider = {
          ...(yield* provider),
          instanceId: codex2,
          installed: true,
          status: "error",
          auth: { status: "authenticated" },
          usageLimits: { checkedAt: "2026-11-26T00:00:00Z", windows: [weeklyWindow] },
        };
        const codex2RefreshedMonthlySpent: ServerProvider = {
          ...codex2ErrorWithWeekly,
          installed: true,
          status: "ready",
          auth: { status: "authenticated" },
          usageLimits: {
            checkedAt: "2026-11-26T00:00:00Z",
            windows: [
              weeklyWindow,
              {
                ...weeklyWindow,
                id: "individual",
                kind: "monthly",
                label: "Monthly credit limit",
              },
            ],
          },
        };
        const codex3Healthy: ServerProvider = {
          ...(yield* provider),
          instanceId: codex3,
        };
        let codexProviders: readonly ServerProvider[] = [
          codex1Exhausted,
          codex2ErrorWithWeekly,
          codex3Healthy,
        ];
        let creditReads = 0;
        const validatedInstances: Array<ProviderInstanceId> = [];
        const codexRefreshedResult = yield* Effect.gen(function* () {
          yield* registerCodexCreditRead(
            codex2,
            Effect.sync(() => {
              creditReads += 1;
              return {
                route: "native",
                rateLimits: {
                  secondary: { usedPercent: 100, resetsAt: 1_796_083_200 },
                  credits: { hasCredits: true, unlimited: false, balance: "50" },
                },
              } satisfies CodexAccountLimits;
            }),
          );
          const service = yield* Prism.PrismService;
          return yield* service.resolve({
            projectId,
            role: "reviewer",
            validate: (selection) => {
              validatedInstances.push(selection.instanceId);
              if (selection.instanceId === codex2) {
                codexProviders = [codex1Exhausted, codex2RefreshedMonthlySpent, codex3Healthy];
              }
              return Effect.succeed(selection);
            },
          });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Database.layerMemory,
                  Layer.mock(ProviderRegistry.ProviderRegistry)({
                    getProviders: Effect.sync(() => codexProviders),
                  }),
                  Settings.layerTest({
                    providerInstances: {
                      [instanceId]: {
                        driver: ProviderDriverKind.make("codex"),
                        enabled: true,
                        config: {},
                      },
                      [codex2]: {
                        driver: ProviderDriverKind.make("codex"),
                        enabled: true,
                        config: {},
                      },
                      [codex3]: {
                        driver: ProviderDriverKind.make("codex"),
                        enabled: true,
                        config: {},
                      },
                    },
                    prismRoles: {
                      reviewer: { models: [{ instanceId, model: "configured" }] },
                    },
                    prismUseCredits: { [codex2]: true },
                    prismInstanceFallbacks: { [instanceId]: [codex2, codex3] },
                  }),
                ),
              ),
            ),
          ),
          Effect.provideService(CodexCreditReads, new Map()),
        );
        assert.strictEqual(creditReads, 1);
        assert.deepStrictEqual(validatedInstances, [codex2, codex3]);
        assert.strictEqual(codexRefreshedResult.modelSelection.instanceId, codex3);

        // Case 9: workspace-scoped backup catalogs: backup B advertising exact "fable" only in
        // "/repo/active" wins when workspaceRoot is "/repo/active" and is skipped for "/repo/other".
        const workspacePrimary: ServerProvider = {
          ...customPrimary,
          usageLimits: {
            checkedAt: "2026-11-26T00:00:00.000Z",
            windows: [
              {
                id: "5h",
                kind: "session",
                label: "5h",
                usedPercent: 100,
                resetsAt: "2026-12-01T00:00:00.000Z",
              },
            ],
          },
        };
        const workspaceScopedBackup: ServerProvider = {
          ...p2,
          installed: true,
          status: "ready",
          auth: { status: "authenticated" },
          workspaceSnapshots: [
            {
              cwd: "/repo/active",
              checkedAt: "2026-11-26T00:00:00.000Z",
              slashCommands: [],
              skills: [],
              models: [
                ...p2.models,
                {
                  slug: "fable",
                  name: "Workspace Fable",
                  isCustom: true,
                  capabilities: null,
                },
              ],
            },
          ],
        };
        const runWorkspaceCase = (workspaceRoot: string) =>
          Effect.gen(function* () {
            const service = yield* Prism.PrismService;
            return yield* service.resolve({
              projectId,
              workspaceRoot,
              role: "worker",
              lane: "ui",
              validate: (selection) => Effect.succeed(selection),
            });
          }).pipe(
            Effect.provide(
              Prism.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(
                    registry([workspacePrimary, workspaceScopedBackup, exactCustomBackup]),
                    Settings.layerTest({
                      providerInstances: claudeProviderInstances,
                      prismRoles: {
                        worker: {
                          lanes: {
                            ui: [{ instanceId: claude1, model: "fable" }],
                          },
                        },
                      },
                      prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                    }),
                  ),
                ),
              ),
            ),
          );
        assert.deepStrictEqual((yield* runWorkspaceCase("/repo/active")).modelSelection, {
          instanceId: claude2,
          model: "fable",
        });
        assert.deepStrictEqual((yield* runWorkspaceCase("/repo/other")).modelSelection, {
          instanceId: claude3,
          model: "fable",
        });

        // Case 10: cold workspace catalog on healthy backup B enters through the production
        // validateLaunchSelection validator and triggers ProviderRegistry.refreshWorkspaceSnapshot:
        // B wins when scan finds exact "fable", C wins on miss or alias-only match, and a warm
        // exact B wins without triggering another scan.
        const coldBackup: ServerProvider = {
          ...p2,
          installed: true,
          status: "ready",
          auth: { status: "authenticated" },
        };
        const launchableCustomBackup: ServerProvider = {
          ...exactCustomBackup,
          installed: true,
          status: "ready",
          auth: { status: "authenticated" },
        };
        const runColdWorkspaceCase = (
          outcome:
            | "exact"
            | "missing"
            | "aliasOnly"
            | "warmExact"
            | "exhaustedDuringScan"
            | "coldGlobalExcludedByFolder"
            | "unconfiguredRole",
        ) => {
          let scanCount = 0;
          const warmBackup: ServerProvider = {
            ...coldBackup,
            workspaceSnapshots: [
              {
                cwd: "/repo/active",
                checkedAt: "2026-11-26T00:00:00.000Z",
                slashCommands: [],
                skills: [],
                models: [
                  ...coldBackup.models,
                  {
                    slug: "fable",
                    name: "Warm Fable",
                    isCustom: true,
                    capabilities: null,
                  },
                ],
              },
            ],
          };
          const coldGlobalMatchBackup: ServerProvider = {
            ...coldBackup,
            models: [
              ...coldBackup.models,
              {
                slug: "fable",
                name: "Global Fable",
                isCustom: true,
                capabilities: null,
              },
            ],
          };
          const initialBackup =
            outcome === "warmExact"
              ? warmBackup
              : outcome === "coldGlobalExcludedByFolder"
                ? coldGlobalMatchBackup
                : coldBackup;
          let coldProviders: readonly ServerProvider[] = [
            workspacePrimary,
            initialBackup,
            launchableCustomBackup,
          ];
          const registryLayer = Layer.mock(ProviderRegistry.ProviderRegistry)({
            getProviders: Effect.sync(() => coldProviders),
            refreshInstance: () => Effect.sync(() => coldProviders),
            refreshWorkspaceSnapshot: ({ instanceId: targetId, cwd }) =>
              Effect.sync(() => {
                if (targetId === claude2 && cwd === "/repo/active") {
                  scanCount += 1;
                  const scannedModels =
                    outcome === "exact" ||
                    outcome === "exhaustedDuringScan" ||
                    outcome === "unconfiguredRole"
                      ? [
                          ...coldBackup.models,
                          {
                            slug: "fable",
                            name: "Scanned Fable",
                            isCustom: true,
                            capabilities: null,
                          },
                        ]
                      : outcome === "aliasOnly"
                        ? [
                            ...coldBackup.models,
                            {
                              slug: "different-slug",
                              name: "Aliased Model",
                              isCustom: true,
                              aliases: ["fable"],
                              capabilities: null,
                            },
                          ]
                        : coldBackup.models;
                  const scannedBackup: ServerProvider = {
                    ...initialBackup,
                    ...(outcome === "exhaustedDuringScan"
                      ? {
                          usageLimits: {
                            checkedAt: "2026-11-26T00:00:00.000Z",
                            windows: [
                              {
                                id: "5h",
                                kind: "session" as const,
                                label: "5h",
                                usedPercent: 100,
                              },
                            ],
                          },
                        }
                      : {}),
                    workspaceSnapshots: [
                      {
                        cwd: "/repo/active",
                        checkedAt: "2026-11-26T00:00:00.000Z",
                        slashCommands: [],
                        skills: [],
                        models: scannedModels,
                      },
                    ],
                  };
                  coldProviders = [workspacePrimary, scannedBackup, launchableCustomBackup];
                }
                return coldProviders;
              }),
          });
          const adaptersLayer = Layer.mock(Adapters.ProviderAdapterRegistryV2)({
            list: () => Effect.succeed([claude1, claude2, claude3]),
          });
          const settingsLayer = Settings.layerTest({
            providerInstances: claudeProviderInstances,
            ...(outcome === "unconfiguredRole"
              ? { defaultModelSelection: { instanceId: claude1, model: "fable" } }
              : {}),
            prismRoles:
              outcome === "unconfiguredRole"
                ? { planner: { models: [] } }
                : {
                    worker: {
                      lanes: {
                        ui: [{ instanceId: claude1, model: "fable" }],
                      },
                    },
                  },
            prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
          });
          return Effect.gen(function* () {
            const service = yield* Prism.PrismService;
            if (outcome === "unconfiguredRole") {
              const saved = yield* (yield* Settings.ServerSettingsService).getSettings;
              const inherited = yield* Prism.projectDefaultSelection(
                projectId,
                saved,
                "/repo/active",
              ).pipe(Effect.provide(registryLayer));
              const resolved = yield* service.resolve({
                projectId,
                workspaceRoot: "/repo/active",
                role: "planner",
                inherited,
                validate: (selection) =>
                  Prism.validateLaunchSelection(selection, undefined, "/repo/active").pipe(
                    Effect.provide(Layer.mergeAll(adaptersLayer, registryLayer)),
                  ),
              });
              return { modelSelection: resolved.modelSelection, scanCount };
            }
            const resolved = yield* service.resolve({
              projectId,
              workspaceRoot: "/repo/active",
              role: "worker",
              lane: "ui",
              validate: (selection) =>
                Prism.validateLaunchSelection(selection, undefined, "/repo/active").pipe(
                  Effect.provide(Layer.mergeAll(adaptersLayer, registryLayer)),
                ),
            });
            return { modelSelection: resolved.modelSelection, scanCount };
          }).pipe(
            Effect.provide(
              Layer.mergeAll(
                settingsLayer,
                Prism.layer.pipe(
                  Layer.provide(Layer.mergeAll(Database.layerMemory, registryLayer, settingsLayer)),
                ),
              ),
            ),
          );
        };
        assert.deepStrictEqual(yield* runColdWorkspaceCase("exact"), {
          modelSelection: { instanceId: claude2, model: "fable" },
          scanCount: 1,
        });
        assert.deepStrictEqual(yield* runColdWorkspaceCase("missing"), {
          modelSelection: { instanceId: claude3, model: "fable" },
          scanCount: 1,
        });
        assert.deepStrictEqual(yield* runColdWorkspaceCase("aliasOnly"), {
          modelSelection: { instanceId: claude3, model: "fable" },
          scanCount: 1,
        });
        assert.deepStrictEqual(yield* runColdWorkspaceCase("warmExact"), {
          modelSelection: { instanceId: claude2, model: "fable" },
          scanCount: 0,
        });
        assert.deepStrictEqual(yield* runColdWorkspaceCase("exhaustedDuringScan"), {
          modelSelection: { instanceId: claude3, model: "fable" },
          scanCount: 1,
        });
        assert.deepStrictEqual(yield* runColdWorkspaceCase("coldGlobalExcludedByFolder"), {
          modelSelection: { instanceId: claude3, model: "fable" },
          scanCount: 1,
        });
        assert.deepStrictEqual(yield* runColdWorkspaceCase("unconfiguredRole"), {
          modelSelection: { instanceId: claude2, model: "fable" },
          scanCount: 1,
        });

        // Case 11: unconfigured role with Run > 1 does not dispatch project fallbackModelSelection
        // alongside a healthy inherited primary.
        const healthyPrimary: ServerProvider = {
          ...workspacePrimary,
          installed: true,
          status: "ready",
          auth: { status: "authenticated" },
          usageLimits: undefined,
        };
        const runGroupRegistry = Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed([healthyPrimary, coldBackup, launchableCustomBackup]),
          refreshInstance: () =>
            Effect.succeed([healthyPrimary, coldBackup, launchableCustomBackup]),
          refreshWorkspaceSnapshot: () =>
            Effect.succeed([healthyPrimary, coldBackup, launchableCustomBackup]),
        });
        const runGroupAdapters = Layer.mock(Adapters.ProviderAdapterRegistryV2)({
          list: () => Effect.succeed([claude1, claude2, claude3]),
        });
        const runGroupSettings = Settings.layerTest({
          providerInstances: claudeProviderInstances,
          defaultModelSelection: { instanceId: claude1, model: "fable" },
          fallbackModelSelection: { instanceId: claude3, model: "fable" },
          prismRoles: { reviewer: { models: [], run: 2 } },
          prismInstanceFallbacks: { [claude1]: [claude2] },
        });
        const runGroupResult = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          const saved = yield* (yield* Settings.ServerSettingsService).getSettings;
          const inherited = yield* Prism.projectDefaultSelection(
            projectId,
            saved,
            "/repo/active",
          ).pipe(Effect.provide(runGroupRegistry));
          return yield* service.resolve({
            projectId,
            workspaceRoot: "/repo/active",
            role: "reviewer",
            inherited,
            count: 2,
            validate: (selection) =>
              Prism.validateLaunchSelection(selection, undefined, "/repo/active").pipe(
                Effect.provide(Layer.mergeAll(runGroupAdapters, runGroupRegistry)),
              ),
          });
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              runGroupSettings,
              Prism.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(Database.layerMemory, runGroupRegistry, runGroupSettings),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(runGroupResult.modelSelections, [
          { instanceId: claude1, model: "fable" },
        ]);

        // Case 12: an instance removed from the registry during its cold workspace scan is
        // rejected as provider_unavailable on explicit launch and skipped on fallback.
        let removedProviders: readonly ServerProvider[] = [
          workspacePrimary,
          coldBackup,
          launchableCustomBackup,
        ];
        const removedRegistry = Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.sync(() => removedProviders),
          refreshInstance: () => Effect.sync(() => removedProviders),
          refreshWorkspaceSnapshot: ({ instanceId: targetId }) =>
            Effect.sync(() => {
              if (targetId === claude2) {
                removedProviders = [workspacePrimary, launchableCustomBackup];
              }
              return removedProviders;
            }),
        });
        const explicitRemovedError = yield* Effect.flip(
          Prism.validateLaunchSelection(
            { instanceId: claude2, model: "claude-sonnet-4-6" },
            undefined,
            "/repo/active",
          ).pipe(Effect.provide(Layer.mergeAll(runGroupAdapters, removedRegistry))),
        );
        assert.strictEqual(explicitRemovedError.code, "provider_unavailable");

        removedProviders = [workspacePrimary, coldBackup, launchableCustomBackup];
        const fallbackAfterRemoved = yield* Effect.gen(function* () {
          const service = yield* Prism.PrismService;
          return yield* service.resolve({
            projectId,
            workspaceRoot: "/repo/active",
            role: "worker",
            lane: "ui",
            validate: (selection) =>
              Prism.validateLaunchSelection(selection, undefined, "/repo/active").pipe(
                Effect.provide(Layer.mergeAll(runGroupAdapters, removedRegistry)),
              ),
          });
        }).pipe(
          Effect.provide(
            Prism.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Database.layerMemory,
                  removedRegistry,
                  Settings.layerTest({
                    providerInstances: claudeProviderInstances,
                    prismRoles: {
                      worker: {
                        lanes: {
                          ui: [{ instanceId: claude1, model: "fable" }],
                        },
                      },
                    },
                    prismInstanceFallbacks: { [claude1]: [claude2, claude3] },
                  }),
                ),
              ),
            ),
          ),
        );
        assert.deepStrictEqual(fallbackAfterRemoved.modelSelection, {
          instanceId: claude3,
          model: "fable",
        });
      }),
  );

  it.effect(
    "spills ahead-of-pace Colors to on-pace Colors, falls back when all are hot, and keeps explicit/exhausted semantics",
    () =>
      Effect.gen(function* () {
        // 7-day window (10080 mins); at 2026-11-26T12:00:00Z, resetsAt 2026-12-01T10:48:00Z is 30% elapsed.
        yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
        const resetsAt = "2026-12-01T10:48:00.000Z";
        const claudeId = ProviderInstanceId.make("claudeAgent");
        const baseCodex = yield* provider;
        const baseClaude = yield* buildUnavailableProviderSnapshot({
          driverKind: "claudeAgent",
          instanceId: claudeId,
          reason: "test",
          checkedAt: "2026-11-26T11:55:00.000Z",
        }).pipe(
          Effect.map((p) => ({
            ...p,
            enabled: true,
            availability: "available" as const,
            models: [
              {
                slug: "claude-sonnet-4-6",
                name: "Sonnet",
                isCustom: false,
                capabilities: null,
              },
            ],
          })),
        );
        const weeklyWindow = (usedPercent: number, timed = true) => ({
          id: "weekly",
          kind: "weekly" as const,
          label: "Weekly",
          usedPercent,
          ...(timed ? { windowDurationMins: 10_080, resetsAt } : {}),
        });
        const roleSettings = Settings.layerTest({
          prismRoles: {
            worker: {
              lanes: {
                medium: [
                  { instanceId, model: "configured" },
                  { instanceId: claudeId, model: "claude-sonnet-4-6" },
                ],
              },
            },
          },
        });
        const resolveWith = (
          providers: readonly ServerProvider[],
          options?: {
            readonly explicit?: { readonly instanceId: ProviderInstanceId; readonly model: string };
            readonly count?: number;
          },
        ) =>
          Effect.gen(function* () {
            const service = yield* Prism.PrismService;
            return yield* service.resolve({
              projectId,
              role: "worker",
              lane: "medium",
              ...options,
            });
          }).pipe(
            Effect.provide(
              Prism.layer.pipe(Layer.provide(Layer.mergeAll(registry(providers), roleSettings))),
            ),
          );

        const codexHot = {
          ...baseCodex,
          usageLimits: { checkedAt: "2026-11-26T11:55:00.000Z", windows: [weeklyWindow(70)] },
        };
        const claudeOnPace = {
          ...baseClaude,
          usageLimits: { checkedAt: "2026-11-26T11:55:00.000Z", windows: [weeklyWindow(35)] },
        };
        const claudeHot = {
          ...baseClaude,
          usageLimits: { checkedAt: "2026-11-26T11:55:00.000Z", windows: [weeklyWindow(80)] },
        };
        const codexUntimed = {
          ...baseCodex,
          usageLimits: {
            checkedAt: "2026-11-26T11:55:00.000Z",
            windows: [weeklyWindow(90, false)],
          },
        };
        const codexExhausted = {
          ...baseCodex,
          usageLimits: { checkedAt: "2026-11-26T11:55:00.000Z", windows: [weeklyWindow(100)] },
        };

        // Ahead-of-pace #1 spills to on-pace #2.
        const spilled = yield* resolveWith([codexHot, claudeOnPace]);
        assert.deepStrictEqual(spilled.modelSelection, {
          instanceId: claudeId,
          model: "claude-sonnet-4-6",
        });

        // All ahead-of-pace falls back to #1 in pass 2.
        const allHot = yield* resolveWith([codexHot, claudeHot]);
        assert.deepStrictEqual(allHot.modelSelection, {
          instanceId,
          model: "configured",
        });

        // Missing window timing metadata does not falsely spill #1.
        const untimed = yield* resolveWith([codexUntimed, claudeOnPace]);
        assert.deepStrictEqual(untimed.modelSelection, {
          instanceId,
          model: "configured",
        });

        // Exhausted (>= 100%) #1 stays hard-blocked even when #2 is hot.
        const exhaustedBlocked = yield* resolveWith([codexExhausted, claudeHot]);
        assert.deepStrictEqual(exhaustedBlocked.modelSelection, {
          instanceId: claudeId,
          model: "claude-sonnet-4-6",
        });

        // Explicit selection bypasses pace spillover.
        const explicit = yield* resolveWith([codexHot, claudeOnPace], {
          explicit: { instanceId, model: "configured" },
        });
        assert.deepStrictEqual(explicit.modelSelection, {
          instanceId,
          model: "configured",
        });

        // Run group fills on-pace Colors first, then spills to ahead-of-pace Colors for remaining slots.
        const runGroup = yield* resolveWith([codexHot, claudeOnPace], { count: 2 });
        assert.deepStrictEqual(runGroup.modelSelections, [
          { instanceId: claudeId, model: "claude-sonnet-4-6" },
          { instanceId, model: "configured" },
        ]);
      }),
  );

  it.effect(
    "does not spend Codex credits ahead of a pace-deferred plan-quota Color in single or Run group selection",
    () =>
      Effect.gen(function* () {
        // 7-day window (10080 mins); at 2026-11-26T12:00:00Z, resetsAt 2026-12-01T10:48:00Z is 30% elapsed.
        yield* TestClock.setTime(Date.parse("2026-11-26T12:00:00Z"));
        const resetsAt = "2026-12-01T10:48:00.000Z";
        const claudeId = ProviderInstanceId.make("claudeAgent");
        const antigravityId = ProviderInstanceId.make("antigravity");
        const baseCodex = yield* provider;
        const baseClaude = yield* buildUnavailableProviderSnapshot({
          driverKind: "claudeAgent",
          instanceId: claudeId,
          reason: "test",
          checkedAt: "2026-11-26T11:55:00.000Z",
        }).pipe(
          Effect.map((p) => ({
            ...p,
            enabled: true,
            availability: "available" as const,
            models: [
              {
                slug: "claude-sonnet-4-6",
                name: "Sonnet",
                isCustom: false,
                capabilities: null,
              },
            ],
          })),
        );
        const baseAntigravity = yield* buildUnavailableProviderSnapshot({
          driverKind: "antigravity",
          instanceId: antigravityId,
          reason: "test",
          checkedAt: "2026-11-26T11:55:00.000Z",
        }).pipe(
          Effect.map((p) => ({
            ...p,
            enabled: true,
            availability: "available" as const,
            models: [
              {
                slug: "gemini-3-pro",
                name: "Gemini 3 Pro",
                isCustom: false,
                capabilities: null,
              },
            ],
          })),
        );
        const weeklyWindow = (usedPercent: number) => ({
          id: "secondary",
          kind: "weekly" as const,
          label: "Weekly",
          usedPercent,
          windowDurationMins: 10_080,
          resetsAt,
        });
        const claudeHot = {
          ...baseClaude,
          usageLimits: { checkedAt: "2026-11-26T11:55:00.000Z", windows: [weeklyWindow(50)] },
        };
        const claudeExhausted = {
          ...baseClaude,
          usageLimits: { checkedAt: "2026-11-26T11:55:00.000Z", windows: [weeklyWindow(100)] },
        };
        const codexExhausted = {
          ...baseCodex,
          usageLimits: { checkedAt: "2026-11-26T11:55:00.000Z", windows: [weeklyWindow(100)] },
        };
        const antigravityOnPace = {
          ...baseAntigravity,
          usageLimits: {
            checkedAt: "2026-11-26T11:55:00.000Z",
            windows: [{ ...weeklyWindow(20), id: "gemini-weekly" }],
          },
        };
        const resolveWith = (
          providers: readonly ServerProvider[],
          colors: ReadonlyArray<{
            readonly instanceId: ProviderInstanceId;
            readonly model: string;
          }>,
          count?: number,
        ) =>
          Effect.gen(function* () {
            yield* registerCodexCreditRead(
              instanceId,
              Effect.succeed({
                route: "native",
                rateLimits: {
                  secondary: { usedPercent: 100, resetsAt: 1_796_122_080 },
                  credits: { hasCredits: true, unlimited: false, balance: "50" },
                },
              } satisfies CodexAccountLimits),
            );
            const service = yield* Prism.PrismService;
            return yield* service.resolve({
              projectId,
              role: "reviewer",
              ...(count !== undefined ? { count } : {}),
            });
          }).pipe(
            Effect.provide(
              Prism.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(
                    registry(providers),
                    Settings.layerTest({
                      prismRoles: { reviewer: { models: colors } },
                      prismUseCredits: { [instanceId]: true },
                    }),
                  ),
                ),
              ),
            ),
            Effect.provideService(CodexCreditReads, new Map()),
          );

        const claudeColor = { instanceId: claudeId, model: "claude-sonnet-4-6" };
        const codexColor = { instanceId, model: "configured" };
        const antigravityColor = { instanceId: antigravityId, model: "gemini-3-pro" };

        // Single selection: pace-deferred Claude (plan quota) must win over exhausted credit-funded Codex.
        const single = yield* resolveWith([claudeHot, codexExhausted], [claudeColor, codexColor]);
        assert.deepStrictEqual(single.modelSelection, claudeColor);

        // Run group (count 2): on-pace Antigravity + pace-deferred Claude fill both slots without spending Codex credits.
        const runGroupPlanQuota = yield* resolveWith(
          [claudeHot, codexExhausted, antigravityOnPace],
          [claudeColor, codexColor, antigravityColor],
          2,
        );
        assert.deepStrictEqual(runGroupPlanQuota.modelSelections, [antigravityColor, claudeColor]);

        // Run group (count 2): pace-deferred Claude starts first, then credit-funded Codex fills the remaining slot.
        const runGroupWithCredits = yield* resolveWith(
          [claudeHot, codexExhausted],
          [claudeColor, codexColor],
          2,
        );
        assert.deepStrictEqual(runGroupWithCredits.modelSelections, [claudeColor, codexColor]);

        // Credits still activate when no plan quota remains.
        const allExhausted = yield* resolveWith(
          [claudeExhausted, codexExhausted],
          [claudeColor, codexColor],
        );
        assert.deepStrictEqual(allExhausted.modelSelection, codexColor);
      }),
  );

  it.effect(
    "routes local OpenCode capacity with leases, SQLite live runs, probe timeouts, hard skips, and credit deferral",
    () =>
      Effect.gen(function* () {
        const opencodeId = ProviderInstanceId.make("opencode");
        const localStatusUrl = "http://127.0.0.1:8000/api/status";
        const localColor = { instanceId: opencodeId, model: "omlx/qwen4" };
        const cloudOpenCodeColor = { instanceId: opencodeId, model: "openrouter/kimi-k2" };
        const codexColor = { instanceId, model: "configured" };
        const nowIso = "2026-12-24T22:00:00.000Z";
        const nowMs = Date.parse(nowIso);
        yield* TestClock.setTime(nowMs);

        const baseOpenCode = yield* buildUnavailableProviderSnapshot({
          driverKind: "opencode",
          instanceId: opencodeId,
          reason: "test",
          checkedAt: nowIso,
        });
        const opencodeProvider: ServerProvider = {
          ...baseOpenCode,
          enabled: true,
          availability: "available",
          models: [
            { slug: "omlx/qwen4", name: "Qwen 4 Local", isCustom: false, capabilities: null },
            {
              slug: "openrouter/kimi-k2",
              name: "Kimi K2 Cloud",
              isCustom: false,
              capabilities: null,
            },
          ],
        };
        const baseCodex = yield* provider;
        const codexExhausted: ServerProvider = {
          ...baseCodex,
          usageLimits: {
            checkedAt: nowIso,
            windows: [
              {
                id: "secondary",
                kind: "weekly",
                label: "Weekly",
                usedPercent: 100,
                resetsAt: "2026-12-31T22:00:00.000Z",
                windowDurationMins: 10080,
              },
            ],
          },
        };

        const insertRun = (
          runId: string,
          status: string,
          model: string,
          timestamps?: { readonly requestedAt?: string; readonly startedAt?: string },
        ) =>
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const payload = {
              modelSelection: { model },
              ...(timestamps?.startedAt !== undefined ? { startedAt: timestamps.startedAt } : {}),
            };
            yield* sql`INSERT INTO orchestration_v2_projection_runs (
              run_id, thread_id, ordinal, provider, provider_instance_id, status, requested_at, completed_at, payload_json
            ) VALUES (
              ${runId}, ${`thread:${runId}`}, 1, 'opencode', ${opencodeId}, ${status},
              ${timestamps?.requestedAt ?? nowIso}, NULL, ${JSON.stringify(payload)}
            )`;
          });

        const runScenario = <A, E>(
          options: {
            readonly providers: readonly ServerProvider[];
            readonly colors: ReadonlyArray<{
              readonly instanceId: ProviderInstanceId;
              readonly model: string;
            }>;
            readonly maxRuns?: number;
            readonly probe: (url: string) => Effect.Effect<LocalCapacityProbeResult>;
            readonly withCodexCredits?: boolean;
          },
          body: (
            service: Prism.PrismService["Service"],
            state: ReturnType<typeof makeLocalCapacityState>,
          ) => Effect.Effect<A, E, SqlClient.SqlClient>,
        ) => {
          const state = makeLocalCapacityState();
          const deps = Layer.mergeAll(
            registry(options.providers),
            Settings.layerTest({
              prismRoles: { worker: { lanes: { medium: options.colors } } },
              prismLocalCapacity: {
                omlx: {
                  statusUrl: localStatusUrl,
                  ...(options.maxRuns !== undefined ? { maxRuns: options.maxRuns } : {}),
                },
              },
              ...(options.withCodexCredits ? { prismUseCredits: { [instanceId]: true } } : {}),
            }),
          );
          return Effect.gen(function* () {
            if (options.withCodexCredits) {
              yield* registerCodexCreditRead(
                instanceId,
                Effect.succeed({
                  route: "native",
                  rateLimits: {
                    secondary: { usedPercent: 100, resetsAt: Math.floor(nowMs / 1000) + 86_400 },
                    credits: { hasCredits: true, unlimited: false, balance: "50" },
                  },
                } satisfies CodexAccountLimits),
              );
            }
            const service = yield* Prism.PrismService;
            return yield* body(service, state);
          }).pipe(
            Effect.scoped,
            Effect.provideService(CodexCreditReads, new Map()),
            Effect.provideService(LocalCapacityRegistry, state),
            Effect.provideService(LocalCapacityProbe, options.probe),
            Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))),
          );
        };

        const oldRunIso = "2026-12-24T21:59:30.000Z";

        // 1. Parallel reserve:true burst admits first locally and defers second to cloud while lease is held.
        //    Long-running agents (>15s old) still admit another local agent when GPU is free.
        yield* runScenario(
          {
            providers: [opencodeProvider],
            colors: [localColor, cloudOpenCodeColor],
            probe: () => Effect.succeed({ kind: "free" }),
          },
          (service, state) =>
            Effect.gen(function* () {
              // Read-only preview (reserve omitted) leaves zero leases.
              const preview = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(preview.modelSelection, localColor);
              assert.strictEqual(state.leases.size, 0);

              const [r1, r2] = yield* Effect.all(
                [
                  service.resolve({ projectId, role: "worker", reserve: true }),
                  service.resolve({ projectId, role: "worker", reserve: true }),
                ],
                { concurrency: "unbounded" },
              );
              const models = [r1.modelSelection.model, r2.modelSelection.model].toSorted();
              assert.deepStrictEqual(models, [localColor.model, cloudOpenCodeColor.model]);

              yield* r1.release;
              yield* r2.release;
              assert.strictEqual(state.leases.size, 0);

              // Two long-running agents (>15s) waiting on tools still admit a 3rd local agent.
              yield* insertRun("run:old-1", "running", localColor.model, {
                requestedAt: oldRunIso,
                startedAt: oldRunIso,
              });
              yield* insertRun("run:old-2", "running", localColor.model, {
                requestedAt: oldRunIso,
                startedAt: oldRunIso,
              });
              const r3 = yield* service.resolve({ projectId, role: "worker", reserve: true });
              assert.deepStrictEqual(r3.modelSelection, localColor);
              yield* r3.release;
            }),
        );

        // 2. Recent running (<15s) blocks local admission; queued and waiting rows do NOT.
        yield* runScenario(
          {
            providers: [opencodeProvider],
            colors: [localColor, cloudOpenCodeColor],
            probe: () => Effect.succeed({ kind: "free" }),
          },
          (service) =>
            Effect.gen(function* () {
              yield* insertRun("run:queued", "queued", localColor.model);
              yield* insertRun("run:waiting", "waiting", localColor.model);
              const whileOnlyQueued = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(whileOnlyQueued.modelSelection, localColor);

              yield* insertRun("run:recent", "running", localColor.model, {
                requestedAt: nowIso,
                startedAt: nowIso,
              });
              const whileRecentRunning = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(whileRecentRunning.modelSelection, cloudOpenCodeColor);
            }),
        );

        // 3. External GPU busyness defers to cloud Color 2 even with 0 local SQLite runs.
        yield* runScenario(
          {
            providers: [opencodeProvider],
            colors: [localColor, cloudOpenCodeColor],
            probe: () => Effect.succeed({ kind: "busy" }),
          },
          (service) =>
            Effect.gen(function* () {
              const resolved = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(resolved.modelSelection, cloudOpenCodeColor);
            }),
        );

        // 4. Probe timeout defers to cloud Color 2 when available, and launches locally via localBusy when alone.
        yield* runScenario(
          {
            providers: [opencodeProvider],
            colors: [localColor, cloudOpenCodeColor],
            probe: () => Effect.succeed({ kind: "timeout" }),
          },
          (service) =>
            Effect.gen(function* () {
              const withCloud = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(withCloud.modelSelection, cloudOpenCodeColor);
            }),
        );
        yield* runScenario(
          {
            providers: [opencodeProvider],
            colors: [localColor],
            probe: () => Effect.succeed({ kind: "timeout" }),
          },
          (service) =>
            Effect.gen(function* () {
              const localOnly = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(localOnly.modelSelection, localColor);
            }),
        );

        // 5. Unreachable probe hard-skips local Color to cloud Color on SAME opencode instance
        //    and never leaks statusUrl in error messages.
        yield* runScenario(
          {
            providers: [opencodeProvider],
            colors: [localColor, cloudOpenCodeColor],
            probe: () => Effect.succeed({ kind: "unreachable" }),
          },
          (service) =>
            Effect.gen(function* () {
              const fallback = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(fallback.modelSelection, cloudOpenCodeColor);
            }),
        );
        yield* runScenario(
          {
            providers: [opencodeProvider],
            colors: [localColor],
            probe: () => Effect.succeed({ kind: "unreachable" }),
          },
          (service) =>
            Effect.gen(function* () {
              const error = yield* Effect.flip(service.resolve({ projectId, role: "worker" }));
              assert.strictEqual(error.code, "provider_unavailable");
              assert.isFalse(error.message.includes(localStatusUrl));
              assert.isTrue(error.message.includes("omlx"));
            }),
        );

        // 6. Hitting maxRuns overflows to cloud when free, and still falls back locally on localBusy before paid Codex credits.
        yield* runScenario(
          {
            providers: [opencodeProvider],
            colors: [localColor, cloudOpenCodeColor],
            maxRuns: 2,
            probe: () => Effect.succeed({ kind: "free" }),
          },
          (service) =>
            Effect.gen(function* () {
              yield* insertRun("run:cap-1", "running", localColor.model, {
                requestedAt: oldRunIso,
                startedAt: oldRunIso,
              });
              yield* insertRun("run:cap-2", "running", localColor.model, {
                requestedAt: oldRunIso,
                startedAt: oldRunIso,
              });
              const resolved = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(resolved.modelSelection, cloudOpenCodeColor);
            }),
        );
        yield* runScenario(
          {
            providers: [opencodeProvider, codexExhausted],
            colors: [localColor, codexColor],
            maxRuns: 2,
            probe: () => Effect.succeed({ kind: "free" }),
            withCodexCredits: true,
          },
          (service) =>
            Effect.gen(function* () {
              yield* insertRun("run:cap-credits-1", "running", localColor.model, {
                requestedAt: oldRunIso,
                startedAt: oldRunIso,
              });
              yield* insertRun("run:cap-credits-2", "running", localColor.model, {
                requestedAt: oldRunIso,
                startedAt: oldRunIso,
              });
              const resolved = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(resolved.modelSelection, localColor);
            }),
        );
        yield* runScenario(
          {
            providers: [opencodeProvider, codexExhausted],
            colors: [localColor, codexColor],
            probe: () => Effect.succeed({ kind: "busy" }),
            withCodexCredits: true,
          },
          (service) =>
            Effect.gen(function* () {
              const resolved = yield* service.resolve({ projectId, role: "worker" });
              assert.deepStrictEqual(resolved.modelSelection, localColor);
            }),
        );
      }),
  );
});
