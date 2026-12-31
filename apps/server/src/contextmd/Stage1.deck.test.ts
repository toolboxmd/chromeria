// oxlint-disable effecttsgo/node-builtin-import -- Validate provenance at the real filesystem boundary.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeCryptoServices from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { reviewedManifest, procedures, reviewedDeckId } from "./Stage1.deck.ts";
import { load } from "./Store.ts";

const manifest = [
  ["agentsmd-code-review", "acd19a01349c4a67f4f72a9e2e773ea2424280ce1172dfdd4c66d124f55e7652"],
  ["agentsmd-diagnosis", "df7dbc74b9a01abb678ad1092456429cad5bf88f7cc6468c2d9475e43badaf14"],
  ["agentsmd-elon-method", "133ac12910162924517bc966f23308519ddd599d9b243308d1cc317dacc0287b"],
  ["agentsmd-finalization", "ca7dd7baa92af921b7e3b5733e180cd96bcea63a30be5e7dd4ef4f422b17f4f7"],
  ["agentsmd-grilling", "d44af593c68166aaaee69013a821fa532fc6096b3f763c8596c77d996a5b155c"],
  [
    "agentsmd-project-direction",
    "6447bc0153960f6c8f70906ec5bc9c038b437df29a6b8214c67fcae2ebe84657",
  ],
  ["agentsmd-prototype", "59b4720e95acc6bcac67580b0ee13381fda1ea27c9937ddfecc2b65add4a33d9"],
  ["agentsmd-reconciliation", "dc7f8724a1713054294530de85e9ec478a33ea8ec08d461af0862de15d778bcb"],
  ["agentsmd-reflection", "9518c8a1431f77955d4b6b05630667f6839f0e831b1be414cdcccd997966ae57"],
  ["agentsmd-research", "71d9ae4bc4190f9692e3eb94758d6f4053c9fb0b2940efd20d5da83fb4a33353"],
  ["agentsmd-software-design", "33ff6b87e2973c95d4b300efc685542ea1a831afec60c70871610a616d2b142b"],
  ["agentsmd-specify", "502efd2f7b4d34addbb234eeca8979258f5ed80a1e507f79c611af316c3de5bf"],
  ["agentsmd-wayfinder", "cd6cb28cf198a9694f898bcbecfdfeff904c9f446c12486c03656c1064bf3fc3"],
] as const;

it("accepts live_v1, live_v2 and reviewed_v2 atomically, never a mixture", () => {
  const changed: Record<string, string> = {
    "agentsmd-diagnosis": "54c93863286c8fd1d020fbc8e47d9b0ecd76deb61a0fa25080b8cd251d753d0a",
    "agentsmd-reflection": "60866d7b0ec4afdaf60782692ca69d5227a997c68f6c805d99573a2c79f3a027",
    "agentsmd-research": "e4509a1f68cd32b90860f689735c3ffaa2c4f752aa94f579c69e7a8fc8abe0cd",
    "agentsmd-software-design": "e39bb4410102e231986218bb1b38bafb370edd4c5922bca6ff05a2b32e7bf154",
  };
  const live = manifest.map(([id, digest]) => [id, changed[id] ?? digest] as const);
  const liveV2CodeReview = "fb1804160d633c1a2464d9adf5bf51009a36df1b69c5ca027e579f7dde188426";
  const liveV2 = live.map(
    ([id, digest]) => [id, id === "agentsmd-code-review" ? liveV2CodeReview : digest] as const,
  );
  assert.strictEqual(
    NodeCrypto.createHash("sha256").update(JSON.stringify(live)).digest("hex"),
    "89396e8daf8691f0f2bbd7ea01d0f1ab6a002dfe0800ae3b75140d41e835e560",
  );
  assert.strictEqual(
    NodeCrypto.createHash("sha256").update(JSON.stringify(liveV2)).digest("hex"),
    "f59924aee204b634b7d3bf793f6d74bd806439e6abd5886efd2cf8710a521cc1",
  );
  assert.equal(reviewedManifest(live).deck_status, "ok");
  assert.equal(reviewedManifest(liveV2).deck_status, "ok");
  assert.equal(reviewedManifest(manifest).deck_status, "ok");
  for (const id of Object.keys(changed)) {
    const mixed = live.map((row, i) => (row[0] === id ? manifest[i]! : row));
    assert.deepStrictEqual(reviewedManifest(mixed), { deck_status: "mismatch", reason: "digest" });
    const mixedV2 = liveV2.map((row, i) => (row[0] === id ? manifest[i]! : row));
    assert.deepStrictEqual(reviewedManifest(mixedV2), {
      deck_status: "mismatch",
      reason: "digest",
    });
  }
  const mixedReviewedV2 = manifest.map(
    ([id, digest]) => [id, id === "agentsmd-code-review" ? liveV2CodeReview : digest] as const,
  );
  assert.deepStrictEqual(reviewedManifest(mixedReviewedV2), {
    deck_status: "mismatch",
    reason: "digest",
  });
});

const services = Layer.merge(NodeServices.layer, NodeCryptoServices.layer);

it.effect("retains foreign and duplicate claims before Store dedup in either order", () =>
  Effect.gen(function* () {
    using tmp = NodeFS.mkdtempDisposableSync(".deck-");
    const root = NodeFS.realpathSync(tmp.path);
    const foreign = NodePath.join(root, "project");
    NodeFS.mkdirSync(foreign);
    const file = "agentsmd-diagnosis.md";
    const text = "---\nname: Diagnosis\napplies: Tests\n---\nx";
    NodeFS.writeFileSync(NodePath.join(root, file), text);
    NodeFS.writeFileSync(NodePath.join(foreign, file), text);
    const project = { directory: foreign, registered: false };
    const config = { source: root, deck_id: reviewedDeckId };
    for (const sources of [
      [root, project],
      [project, root],
    ]) {
      const library = yield* load(sources, new Map());
      assert.strictEqual(library.cue.length, 1);
      assert.strictEqual(
        library.cue[0]?.file,
        NodePath.join(sources[0] === project ? foreign : root, file),
      );
      assert.strictEqual(library.provenance?.length, 2);
      assert.deepStrictEqual(procedures(library, config), {
        deck_status: "mismatch",
        reason: "foreign_root",
      });
    }
    NodeFS.writeFileSync(
      NodePath.join(root, "other.md"),
      text.replace("name:", "id: agentsmd-diagnosis\nname:"),
    );
    assert.deepStrictEqual(procedures(yield* load([root], new Map()), config), {
      deck_status: "mismatch",
      reason: "duplicate",
    });
  }).pipe(Effect.provide(services)),
);

const pointer = "---\ncommand: diagnose\n---\nx";

function servingSources(source: string) {
  const exact = NodePath.join(source, "contextmd");
  const shared = NodePath.join(source, "library");
  NodeFS.mkdirSync(exact);
  NodeFS.mkdirSync(shared);
  NodeFS.writeFileSync(NodePath.join(exact, "agentsmd-diagnosis.md"), pointer);
  const sources = [
    { directory: exact, registered: true, exactOnly: true },
    { directory: shared, registered: true, exactOnly: true },
    source,
    shared,
  ];
  return { exact, shared, sources };
}

it.effect(
  "pins the ordered reviewed manifest and fails closed on changed, extra or absent claims",
  () =>
    Effect.gen(function* () {
      assert.strictEqual(
        NodeCrypto.createHash("sha256").update(JSON.stringify(manifest)).digest("hex"),
        "77327e296b7c6b8e2da4506e466d06023451ab241463fe49397020de911e23c0",
      );
      using tmp = NodeFS.mkdtempDisposableSync(".deck-");
      const source = NodeFS.realpathSync(tmp.path);
      const config = { source, deck_id: reviewedDeckId };
      const text = "---\nname: Different\napplies: Tests\n---\nx";
      for (const [id] of manifest) NodeFS.writeFileSync(NodePath.join(source, id + ".md"), text);
      const { exact, shared, sources } = servingSources(source);
      const project = NodePath.join(source, "project");
      NodeFS.mkdirSync(project);
      const roots = [{ directory: project, registered: false }, ...sources];
      const library = yield* load(roots, new Map());
      assert.strictEqual(library.entries[0]?.id, "agentsmd-diagnosis");
      assert.strictEqual(library.provenance.length, manifest.length);
      assert.deepStrictEqual(procedures(library, config), {
        deck_status: "mismatch",
        reason: "digest",
      });
      for (const [root, content, reason] of [
        [exact, text.replace("name:", "command: extra\nname:"), "foreign_root"],
        [shared, pointer, "foreign_root"],
        [project, pointer, "foreign_root"],
        [source, pointer, "missing_doc"],
      ] as const) {
        const file = NodePath.join(root, "agentsmd-extra.md");
        NodeFS.writeFileSync(file, content);
        assert.deepStrictEqual(procedures(yield* load(roots, new Map()), config), {
          deck_status: "mismatch",
          reason,
        });
        NodeFS.unlinkSync(file);
      }
      NodeFS.writeFileSync(NodePath.join(source, "agentsmd-extra.md"), text);
      assert.deepStrictEqual(procedures(yield* load([source], new Map()), config), {
        deck_status: "mismatch",
        reason: "count",
      });
      assert.strictEqual(procedures(yield* load([], new Map()), config).deck_status, "mismatch");
    }).pipe(Effect.provide(services)),
);

const scratch = process.env.CONTEXTMD_REPLAY;
if (scratch)
  it.effect(
    "accepts exactly the reviewed wire docs in manifest order, not an exact-only source",
    () =>
      Effect.gen(function* () {
        using tmp = NodeFS.mkdtempDisposableSync(".reviewed-");
        const source = NodeFS.realpathSync(tmp.path);
        const deck = NodeFS.readFileSync(
          NodePath.join(scratch, "step4_evals/tracka_2x2", reviewedDeckId + ".md"),
          "utf8",
        );
        assert.strictEqual(
          NodeCrypto.createHash("sha256").update(deck).digest("hex"),
          "eab1419eea7663988179fdb2b80674fc0f16caf40666239ed3892620dfd1007a",
        );
        for (const section of deck.split(/(?:^|(?<=\n))### /u).slice(1)) {
          const end = section.indexOf("\n");
          NodeFS.writeFileSync(
            NodePath.join(source, section.slice(0, end) + ".md"),
            section.slice(end + 1),
          );
        }
        const config = { source, deck_id: reviewedDeckId };
        const library = yield* load(servingSources(source).sources, new Map());
        const result = procedures(library, config);
        assert.deepStrictEqual(
          result.deck_status === "ok" && result.entries.map((e) => e.id),
          manifest.map(([id]) => id),
        );
        const exact = yield* load(
          [{ directory: source, registered: true, exactOnly: true }],
          new Map(),
        );
        assert.strictEqual(procedures(exact, config).deck_status, "mismatch");
      }).pipe(Effect.provide(services)),
  );
