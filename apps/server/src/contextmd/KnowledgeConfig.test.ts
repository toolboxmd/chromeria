// oxlint-disable effecttsgo/node-builtin-import -- Exercise startup with isolated knowledge.json files.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { assert, it } from "@effect/vitest";
import { loadKnowledgeConfig } from "./KnowledgeConfig.ts";
import { reviewedDeckId } from "./Stage1.deck.ts";

it("keeps off as the default and decodes procedures, independent embedders and immutable eligibility rules", () => {
  using tmp = NodeFS.mkdtempDisposableSync(".config-");
  const home = NodeFS.realpathSync(tmp.path);
  const file = NodePath.join(home, "knowledge.json");
  const read = (config: unknown) => {
    NodeFS.writeFileSync(file, JSON.stringify(config));
    return loadKnowledgeConfig("~/knowledge.json", home);
  };
  assert.isNull(loadKnowledgeConfig(file, home));
  assert.isNull(read({ mode: "off" }));
  const bge = {
    model: "bge-m3",
    url: "http://127.0.0.1:8000/v1",
    dims: 1024,
    pooling: "cls",
    query_prefix: "",
    doc_prefix: "",
    max_tokens: 8192,
    timeout_ms: 200,
    canary: "bge-m3-cls-v1",
  };
  const pol = {
    ...bge,
    url: "https://rocky.napoleon-sun.ts.net:8452/v1",
    dims: 1792,
    model: "PolDense-1B",
    query_prefix: "[query]: ",
    max_tokens: 7999,
    canary: "poldense-1b-v1",
  };
  const config = {
    mode: "log",
    procedures: { source: "~/deck", deck_id: reviewedDeckId },
    k: { user_message: 32, tool_failure: 3, pre_tool: 32, voice: 32 },
    matched_source: "lexical_window",
    section_hint: false,
    embedders: { [bge.canary]: bge, [pol.canary]: pol },
    active_embedder: bge.canary,
    shadow_embedder: pol.canary,
    asks: { allowed_generators: ["p2_v1_seed"] },
    policy: null,
    sidecar: "~/knowledge-sidecar.sqlite",
    index: "~/contextmd-index.sqlite",
    telemetry: {
      path: "~/contextmd-obs.sqlite",
      retention_days: 14,
      max_bytes: 536870912,
      pre_tool_sample: 1,
      log_stage2_sample: 0,
    },
    sources: [
      { name: "library", root: "~/library", recursive: false },
      { name: "runbook", root: "~/runbook", recursive: true },
    ],
  };
  assert.strictEqual(read({ ...config, k: { ...config.k, tool_failure: 0 } })?.k.tool_failure, 0);
  for (const key of ["user_message", "pre_tool", "voice"])
    assert.throws(() => read({ ...config, k: { ...config.k, [key]: 0 } }));
  for (const tool_failure of [-1, 1, 4, 32, 33])
    assert.throws(() => read({ ...config, k: { ...config.k, tool_failure } }));
  const loaded = read({
    ...config,
    section_hint: undefined,
    telemetry: { ...config.telemetry, log_stage2_sample: undefined },
  })!;
  assert.isNull(loaded.policy);
  assert.isNull(read({ ...config, policy: undefined })?.policy);
  const policy = {
    policy_id: "pilot-1",
    adapter: "fixture",
    backend: "flex",
    instruction_sha: "a".repeat(64),
    procedure_min: -2,
    library_min: -0.5,
    library_inline_min: 2.5,
    runbook_min: 2,
  };
  for (const backend of ["flex", "sdpa"]) {
    const tuple = { ...policy, backend };
    assert.deepEqual(read({ ...config, policy: tuple })?.policy, tuple);
  }
  for (const invalid of [
    [],
    [policy],
    true,
    "policy",
    { ...policy, extra: 0 },
    ...Object.keys(policy).map((field) => ({ ...policy, [field]: undefined })),
    ...["policy_id", "adapter"].flatMap((field) =>
      ["", " ", " padded", "padded ", "a\nb", "a\u0080b", "a\u2028b", "a\ud800"].map((value) => ({
        ...policy,
        [field]: value,
      })),
    ),
    { ...policy, backend: "flash" },
    ...["a".repeat(63), "A".repeat(64), "z".repeat(64), policy.instruction_sha + "\n"].map(
      (instruction_sha) => ({ ...policy, instruction_sha }),
    ),
    { ...policy, library_inline_min: -0.5 },
    { ...policy, library_inline_min: -1 },
    { ...policy, library_min: "-1" },
    { ...policy, procedure_min: false },
    { ...policy, runbook_min: null },
  ])
    assert.throws(() => read({ ...config, policy: invalid }));
  NodeFS.writeFileSync(file, JSON.stringify({ ...config, policy }).replace("2.5", "1e999"));
  assert.throws(() => loadKnowledgeConfig(file, home));
  assert.isFalse(loaded.section_hint);
  assert.equal(loaded.telemetry.log_stage2_sample, 0);
  assert.strictEqual(loaded.procedures.source, NodePath.join(home, "deck"));
  assert.strictEqual(loaded.sources[1]?.root, NodePath.join(home, "runbook"));
  assert.strictEqual(loaded.embedders[pol.canary]?.dims, 1792);
  for (const [embedder, suffix] of [
    [bge, "/embeddings"],
    [pol, "/embeddings/"],
    [bge, "/models"],
    [pol, "/MoDeLs///"],
  ] as const) {
    const invalid = { ...embedder, url: embedder.url + suffix };
    assert.throws(
      () => read({ ...config, embedders: { ...config.embedders, [embedder.canary]: invalid } }),
      "Invalid knowledge embedder URL",
    );
  }
  assert.throws(() => read({ ...config, asks: { ...config.asks, allowed_status: ["candidate"] } }));
  assert.throws(() => read({ ...config, shadow_embedder: "missing" }));
  assert.throws(() =>
    read({
      ...config,
      embedders: { ...config.embedders, [bge.canary]: { ...bge, url: "http://other.invalid" } },
    }),
  );
  assert.throws(() =>
    read({ ...config, sources: [{ name: "library", root: "~/lib", recursive: true }] }),
  );
});
