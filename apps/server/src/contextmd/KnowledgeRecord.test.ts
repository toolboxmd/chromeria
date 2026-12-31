// oxlint-disable effecttsgo/node-builtin-import -- Fixtures use real inode changes and symlinks.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { assert, it } from "@effect/vitest";
import { knowledgeRecord, walkKnowledge } from "./KnowledgeRecord.ts";
import { terms } from "./KnowledgeRanking.ts";

const record = (md: string, path = "my-doc.md") =>
  knowledgeRecord("library", path, Buffer.from(md))!;

it("uses separate YAML retrieval and literal card titles, and path-specific passages", () => {
  const text = "---\ntitle: [yes, n, null, 3.0, 7, 2012-01-02]\nname: abc\napplies: x\n---\nx";
  const item = record(text);
  assert.strictEqual(item.retrieval_title, "True, n, None, 3.0, 7, 2012-01-02");
  assert.strictEqual(item.card_title, "abc");
  assert.strictEqual(item.blob_sha, "258dd3be15bd8f35c46af94cd8d1f4e376712a71");
  assert.strictEqual(item.version12, "4dbf0f121849");
  for (const header of ["broken: [", "[not, mapping]", "bad: !unknown test"]) {
    const md = `---\n${header}\n---\n## Section\ntext`;
    const a = record(md),
      b = record(md, "other.md");
    assert.strictEqual(a.front_matter, "lint");
    assert.strictEqual(a.card_title, "Section");
    assert.strictEqual(a.passages[0]?.text, "my doc\nSection\ntext");
    assert.strictEqual(a.blob_sha, b.blob_sha);
    assert.notStrictEqual(a.passages[0]?.text_sha, b.passages[0]?.text_sha);
  }
});

// Python 3.11.18, PyYAML 6.0.5: safe_load, then str (per element for lists).
it.each([
  ["[00:05, 0:30, -01:30, 1:30, 1:60, 09:30.5]", "00:05, 0:30, -01:30, 90, 1:60, 570.5"],
  ["2024-01-02T00:00:00Z", "2024-01-02 00:00:00+00:00"],
  ["2001-12-15 2:59:43.1 -5", "2001-12-15 02:59:43.100000-05:00"],
  ["2024-01-02T00:00:00.1234567+02:00", "2024-01-02 00:00:00.123456+02:00"],
  ["2024-02-29 12:15:00", "2024-02-29 12:15:00"],
  [
    "[0.00001, 0.0001, 1.5e-08, 10000000000000000.0, -0.0, .nan, -.inf]",
    "1e-05, 0.0001, 1.5e-08, 1e+16, -0.0, nan, -inf",
  ],
  [
    `{foo: [yes, null, x], nested: {name: "it's ok", note: "line\\nnext"}, date: 2020-12-31}`,
    `{'foo': [True, None, 'x'], 'nested': {'name': "it's ok", 'note': 'line\\nnext'}, 'date': datetime.date(2020, 12, 31)}`,
  ],
  [
    "[[2012-01-02T01:02:00+02:00, day], {x: 0.00001}]",
    "[datetime.datetime(2012, 1, 2, 1, 2, tzinfo=datetime.timezone(datetime.timedelta(seconds=7200))), 'day'], {'x': 1e-05}",
  ],
  ["&v {v: *v}", "{'v': {...}}"],
])("renders retrieval metadata like PyYAML: %s", (source, expected) => {
  const item = record(`---\ntitle: ${source}\n---\nbody`);
  assert.strictEqual(item.retrieval_title, expected);
  assert.strictEqual(item.passages[0]?.title, expected);
});

it("keeps zero-prefixed times as strings in retrieval and authored applicability", () => {
  const item = record(`---
title: {start: 09:00, stop: 09:30}
applies: [deploy, 09:00]
---
body`);
  assert.strictEqual(item.retrieval_title, "{'start': '09:00', 'stop': '09:30'}");
  assert.strictEqual(item.passages[0]?.header, "deploy, 09:00");
  assert.isTrue(item.reviewed);
});

it("matches PyYAML rounding for fractional times in titles and routing", () => {
  const longClock = `3${":00".repeat(21)}.0`;
  const item = record(`---
title: {time: 01:10:00.19, long: ${longClock}}
applies: [deploy, 01:10:00.19, ${longClock}]
---
body`);
  assert.strictEqual(
    item.retrieval_title,
    "{'time': 4200.1900000000005, 'long': 6.581085192113357e+37}",
  );
  assert.strictEqual(item.passages[0]?.header, "deploy, 4200.1900000000005, 6.581085192113357e+37");
  assert.isFalse(item.reviewed);
});

it("requires validated authored applicability independently of literal routing cards", () => {
  const read = (value: string) => record(`---\napplies: ${value}\n---\nbody`);
  for (const value of [
    "null",
    "  ",
    "# comment",
    "|",
    "[",
    "''",
    "'  '",
    "false",
    "[]",
    "[null]",
    "{x: y}",
  ]) {
    assert.isFalse(read(value).reviewed, value);
  }
  assert.strictEqual(read("null").card_applies, "null");
  assert.strictEqual(read("[").card_applies, "[");
  for (const value of ["deploy", "|\n  deploy", "[deploy, rollback]"]) {
    assert.isTrue(read(value).reviewed, value);
  }
});

it("keeps P2 LF-only regex anchors distinct from splitlines and normalizes tokens only", () => {
  const md =
    "# Alpha\r\n## Beta\rA\vB\fC\x1cD\x1dE\x1eF\x85G\u2028H\u2029I\r\n\r\n~~~js\n# inside\n~~~\nŁódź\u0345\u1c89ß";
  const doc = record(md);
  assert.strictEqual(doc.retrieval_title, "Alpha");
  assert.strictEqual(doc.card_title, "Alpha");
  assert.strictEqual(doc.card_applies, "~~~js ~~~ Łódź\u0345\u1c89ß");
  const part = doc.passages[0]!;
  assert.strictEqual(
    part.text,
    "Alpha\nBeta\nA\nB\nC\nD\nE\nF\nG\nH\nI\n\n~~~js\n# inside\n~~~\nŁódź\u0345\u1c89ß",
  );
  assert.strictEqual(part.start, md.indexOf("A\v"));
  assert.deepStrictEqual(
    [...terms(part.text).keys()],
    ["alpha", "beta", "js", "inside", "łódźι", "ss"],
  );
});

it("clips huge headings on every continuation and preserves progress even with no body", () => {
  const huge = "🐈".repeat(1500);
  for (const path of [`# ${huge}`, `# title\n## one\n### ${huge}`]) {
    const doc = record(path + "\n" + "🔧".repeat(121));
    assert.strictEqual(doc.lint, "oversized_heading");
    assert.deepStrictEqual(
      doc.passages.map((p) => Array.from(p.body).length),
      [50, 50, 21],
    );
    assert.deepStrictEqual(
      doc.passages.map((p) => Array.from(p.text).length),
      [1200, 1200, 1171],
    );
  }
  const empty = record(`# ${huge}`);
  assert.deepStrictEqual(
    empty.passages.map((p) => p.text),
    ["🐈".repeat(1149)],
  );
  const routing = record(
    "---\napplies: x\ncommand: [a, b]\ndescription: d\n---\n# abc\n## hi\n### nested\n" +
      "p".repeat(650) +
      ". " +
      "q".repeat(650),
  );
  assert.deepStrictEqual(
    routing.passages.map((p) => p.header),
    ["x\nd\na, b\nhi > nested", "hi > nested"],
  );
  assert.strictEqual(routing.passages[0]?.body, "p".repeat(650) + ".");
});

it("walks Runbook recursively, deduplicates canonical project roots and rejects reserved names before indexing", () => {
  using tmp = NodeFS.mkdtempDisposableSync(".walk-");
  const root = NodeFS.realpathSync(tmp.path);
  const write = (file: string, content = "x") => {
    const path = NodePath.join(root, file);
    NodeFS.mkdirSync(NodePath.dirname(path), { recursive: true });
    NodeFS.writeFileSync(path, content);
  };
  for (const file of [
    "library/README.md",
    "library/sub/not.md",
    "runbook/sub/README.md",
    "runbook/sub/ChAnGeS.md",
    "runbook/.dot/a.md",
    "runbook/archive/a.md",
    "runbook/sub/_archive/a.md",
    "My Repo/library/note.md",
    "runbook/agentsmd-bypass.md",
  ])
    write(file);
  write("library/t.md", "---\nid: custom\ntarget: ../alias/README.md\n---\nbody");
  write("library/u.md", "---\nid: custom\n---\nignored");
  write("runbook/sub/d.md", "---\nid: agentsmd-extra\n---\nignored");
  write("library/big.md", "x".repeat(1048577));
  const library = NodePath.join(root, "library"),
    alias = NodePath.join(root, "alias");
  NodeFS.symlinkSync(library, alias, "dir");
  NodeFS.symlinkSync(
    NodePath.join(library, "README.md"),
    NodePath.join(root, "runbook", "escape.md"),
  );
  const sources = [
    { name: "project", root: alias, recursive: false },
    { name: "runbook", root: NodePath.join(root, "runbook"), recursive: true },
    { name: "library", root: library, recursive: false },
    { name: "project", root: NodePath.join(root, "My Repo", "library"), recursive: false },
  ] as const;
  const { records, lint } = walkKnowledge(sources);
  assert.deepStrictEqual(
    records.map((r) => r.wire_id),
    ["runbook/sub/README.md", "library/README.md", "custom", "note"],
  );
  assert.isTrue(records[0]!.long);
  assert.strictEqual(records[2]?.target, records[1]?.self);
  assert.match(records[3]!.canonical_id, /^project:my-repo-[0-9a-f]{12}\/note\.md$/u);
  assert.deepStrictEqual(lint.map((l) => l.split(": ").at(-1)).sort(), [
    "id_collision",
    "reserved_namespace",
    "reserved_namespace",
    "too_large",
  ]);
});

it("reconciles random edits, deletes, stamp-only updates and duplicate winners like a clean walk", () => {
  using root = NodeFS.mkdtempDisposableSync(".history-");
  const dir = NodeFS.realpathSync(root.path);
  const sources = [{ name: "library", root: dir, recursive: false }] as const;
  let previous = walkKnowledge(sources);
  let seed = 123;
  function next() {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed;
  }
  for (let i = 0; i < 60; i++) {
    const file = NodePath.join(dir, `${next() % 7}.md`);
    NodeFS.rmSync(file, { force: true });
    if (next() % 4)
      NodeFS.writeFileSync(file, `---\nid: item-${next() % 4}\n---\n# v${next() % 3}\na`);
    previous = walkKnowledge(sources, previous.files, new Set([file]));
    assert.deepStrictEqual(previous, walkKnowledge(sources));
  }
});
