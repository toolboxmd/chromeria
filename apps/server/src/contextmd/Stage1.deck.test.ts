// oxlint-disable effecttsgo/node-builtin-import -- Validate provenance at the real filesystem boundary.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeCryptoServices from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { manifest, procedures, reviewedDeckId } from "./Stage1.deck.ts";
import { load } from "./Store.ts";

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
      assert.deepStrictEqual(procedures(yield* load([source], new Map()), config), {
        deck_status: "mismatch",
        reason: "digest",
      });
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
        const library = yield* load([source], new Map());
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
