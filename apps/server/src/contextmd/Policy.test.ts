import { assert, it } from "@effect/vitest";
import type { CueReply } from "./Cue.ts";
import { knowledgeRecord } from "./KnowledgeRecord.ts";
import { resolvePolicy } from "./Policy.ts";
import { knowledgeEntry } from "./Stage1.ts";

const tuple = {
  policy_id: "calibrated",
  adapter: "fixture",
  backend: "sdpa",
  instruction_sha: "b".repeat(64),
  procedure_min: -2,
  runbook_min: 2,
  library_min: -0.5,
  library_inline_min: 2.5,
} as const;
const reply = {
  status: "ok",
  ms: 10,
  waitMs: 10,
  threshold: 1,
  adapter: tuple.adapter,
  backend: tuple.backend,
  instruction_sha: tuple.instruction_sha,
  cardMeta: { card_v1: true },
} as const;
const card = (source: string, id: string) => ({
  ...knowledgeEntry(
    knowledgeRecord(source, "deploy.md", Buffer.from("# Deploy\nSteps"))!,
    "",
    0,
    false,
  ),
  id,
  long: false,
});
const library = card("library", "agentsmd-fake");
const project = card("project:abcdef123456", "runbook/faq");
const runbook = card("runbook", "library/faq");
const { card: _card, ...pin } = { ...library, id: "pin" };
const snapshot = {
  config: { mode: "serve", policy: tuple },
  cueSet: [pin, library, project, runbook],
} as const;

it("uses independent inclusive logit boundaries from collection metadata, not ids", () => {
  const policy = resolvePolicy(reply, { libraryMinScore: 5, libraryInlineMinScore: 6 }, snapshot);
  assert.isNull(policy.mismatch);
  for (const [entry, minimum] of [
    [pin, -2],
    [runbook, 2],
    [library, -0.5],
    [project, -0.5],
  ] as const) {
    const collection = policy.collection(entry);
    assert.isTrue(policy.fire(collection, minimum));
    assert.isFalse(policy.fire(collection, minimum - 1e-6));
    for (const score of [Infinity, -Infinity, NaN]) {
      assert.isFalse(policy.fire(collection, score));
      assert.isFalse(policy.canInline(collection, score));
    }
    assert.isFalse(policy.canInline(collection, 2.5 - 1e-6));
    const eligible = entry === library || entry === project;
    assert.equal(policy.canInline(collection, 2.5), eligible);
    assert.equal(policy.canInline(collection, 99), eligible);
  }
});

it("falls back to the reply threshold only for procedures if the tuple cannot be verified", () => {
  const { adapter: _adapter, ...noAdapter } = reply;
  const { backend: _backend, ...noBackend } = reply;
  const { instruction_sha: _sha, ...noSha } = reply;
  for (const [reason, live] of [
    ["card_v1", { ...reply, cardMeta: {} }],
    ["card_v1", { ...reply, cardMeta: { card_v1: 1 } }],
    ["adapter", noAdapter],
    ["adapter", { ...reply, adapter: "fixture " }],
    ["backend", noBackend],
    ["backend", { ...reply, backend: "flex" }],
    ["instruction_sha", noSha],
    ["instruction_sha", { ...reply, instruction_sha: "a".repeat(64) }],
  ] as const) {
    const policy = resolvePolicy(live, {}, snapshot);
    assert.equal(policy.mismatch, reason);
    assert.isNull(policy.policyId);
    assert.isTrue(policy.fire("procedure", 1));
    assert.isFalse(policy.fire("procedure", 1 - 1e-6));
    assert.isFalse(policy.fire("library", 99));
    assert.isFalse(policy.fire("runbook", 99));
    assert.isFalse(policy.canInline("library", 99));
  }
});

it("does not require card metadata for a procedures-only request, even with no policy or a different adapter", () => {
  const legacy: CueReply = { status: "ok", ms: 1, waitMs: 1, adapter: "other", threshold: 1 };
  for (const policy of [tuple, null]) {
    const resolved = resolvePolicy(
      legacy,
      {},
      { config: { mode: "serve", policy }, cueSet: [pin] },
    );
    assert.isNull(resolved.mismatch);
    assert.isNull(resolved.policyId);
    assert.isTrue(resolved.fire("procedure", 1));
    assert.isFalse(resolved.fire("procedure", 1 - 1e-6));
  }
});
