// oxlint-disable effecttsgo/node-builtin-import -- Separate offline index startup, not serving.json parsing.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import type { EmbedderConfig } from "./Embedder.canaries.ts";
import type { KnowledgeSource } from "./KnowledgeRecord.ts";

const positive = Schema.Int.check(Schema.isGreaterThan(0));
const k = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 32 }));
const fraction = Schema.Finite.check(Schema.isBetween({ minimum: 0, maximum: 1 }));
const name = Schema.NonEmptyString;
const embedder = Schema.Struct({
  model: name,
  url: name,
  dims: positive,
  pooling: name,
  query_prefix: Schema.String,
  doc_prefix: Schema.String,
  max_tokens: positive,
  timeout_ms: Schema.Int.check(Schema.isBetween({ minimum: 150, maximum: 200 })),
  canary: name,
});
const policyName = name.check(
  Schema.isPattern(/^(?!\p{White_Space})[^\p{Cc}\p{Cs}\p{Zl}\p{Zp}]+(?<!\p{White_Space})$/u),
);
const policy = Schema.Struct({
  policy_id: policyName,
  adapter: policyName,
  backend: Schema.Literals(["flex", "sdpa"]),
  instruction_sha: Schema.String.check(Schema.isPattern(/^[0-9a-f]{64}$/u)),
  procedure_min: Schema.Finite,
  library_min: Schema.Finite,
  library_inline_min: Schema.Finite,
  runbook_min: Schema.Finite,
}).check(
  Schema.makeFilter(
    (p) => p.library_min < p.library_inline_min || "library_min must be below library_inline_min",
  ),
);

const full = Schema.Struct({
  mode: Schema.Literals(["off", "log", "serve"]),
  procedures: Schema.Struct({ source: name, deck_id: name }),
  k: Schema.Struct({
    user_message: k,
    tool_failure: Schema.Literals([0, 3]),
    pre_tool: k,
    voice: k,
  }),
  matched_source: Schema.Literal("lexical_window"),
  section_hint: Schema.Boolean.pipe(Schema.withDecodingDefaultKey(Effect.succeed(false))),
  embedders: Schema.Record(name, embedder),
  active_embedder: name,
  shadow_embedder: Schema.NullOr(name),
  asks: Schema.Struct({ allowed_generators: Schema.Array(name) }),
  policy: Schema.NullOr(policy).pipe(Schema.withDecodingDefaultKey(Effect.succeed(null))),
  sidecar: name,
  index: name,
  telemetry: Schema.Struct({
    path: name,
    retention_days: positive,
    max_bytes: positive,
    pre_tool_sample: fraction,
    log_stage2_sample: fraction.pipe(Schema.withDecodingDefaultKey(Effect.succeed(0))),
  }),
  sources: Schema.Array(
    Schema.Struct({
      name: Schema.Literals(["library", "runbook"]),
      root: name,
      recursive: Schema.Boolean,
    }),
  ),
});
const decode = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Union([full, Schema.Struct({ mode: Schema.Literal("off") })])),
  { onExcessProperty: "error" },
);

export type KnowledgeConfig = Omit<typeof full.Type, "embedders" | "sources" | "mode"> & {
  mode: "log" | "serve";
  embedders: Readonly<Record<string, EmbedderConfig>>;
  sources: readonly KnowledgeSource[];
};

export function loadKnowledgeConfig(path: string, home: string): KnowledgeConfig | null {
  const resolve = (p: string) => NodePath.resolve(expandHomePath(p, home));
  const file = resolve(path);
  if (!NodeFS.existsSync(file)) return null;
  const config = decode(NodeFS.readFileSync(file, "utf8"));
  if (config.mode === "off") return null;
  const { sources, embedders, active_embedder, shadow_embedder } = config;
  if (
    !Object.hasOwn(embedders, active_embedder) ||
    (shadow_embedder !== null &&
      (shadow_embedder === active_embedder || !Object.hasOwn(embedders, shadow_embedder)))
  )
    throw new Error("Invalid knowledge embedder selection");
  for (const entry of Object.values(embedders)) {
    const url = new URL(entry.url);
    const loopback =
      url.protocol === "http:" && ["127.0.0.1", "[::1]", "localhost"].includes(url.hostname);
    if (
      (!loopback && url.protocol !== "https:") ||
      url.username ||
      url.password ||
      url.search ||
      url.hash ||
      /\/(?:embeddings|models)\/*$/iu.test(url.pathname)
    )
      throw new Error("Invalid knowledge embedder URL");
  }
  if (
    new Set(sources.map((s) => s.name)).size !== sources.length ||
    sources.some((s) => s.recursive !== (s.name === "runbook"))
  )
    throw new Error("Invalid knowledge sources");
  return {
    ...config,
    mode: config.mode,
    sidecar: resolve(config.sidecar),
    index: resolve(config.index),
    telemetry: { ...config.telemetry, path: resolve(config.telemetry.path) },
    procedures: { ...config.procedures, source: resolve(config.procedures.source) },
    sources: sources.map((s) => ({ ...s, root: resolve(s.root) })),
  };
}
