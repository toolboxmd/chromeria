import { expect, it } from "@effect/vitest";
import { knowledgeEntry } from "./Stage1.ts";
import { knowledgeRecord } from "./KnowledgeRecord.ts";
import { cueCandidate } from "./Select.ts";
import {
  invalidWireText,
  prepareCard,
  cardFields,
  lexicalWindow,
  redact,
} from "./KnowledgeCard.ts";

it("merges overlapping SECRET branches and iterates marker-containing matches to stability", () => {
  for (const [source, expected] of [
    ["password=eyJabcdefghij.abcdefghij.abcdefghij", "[redacted]"],
    ["AKIA" + "A".repeat(16) + "sk-" + "x".repeat(20), "[redacted][redacted]"],
    ["see ://ab:://cd:password=abc/defghijklmn@@ ok", "see [redacted] ok"],
    ["-----BEGIN RSA PRIVATE KEY-----", "[redacted]"],
    ["Bearer\x85abcdefghijkł", "[redacted]"],
    ["ſECRET\x1c=\nabcdefghijkł", "[redacted]"],
    ['API_KEY": "abcdefghijkl"', '[redacted]"'],
    ["\u0345sk-" + "a".repeat(20), "\u0345[redacted]"],
    ["\u1c89sk-" + "a".repeat(20), "\u1c89[redacted]"],
  ] as const) {
    expect(redact(source)).toBe(expected);
    expect(redact(expected)).toBe(expected);
    expect(cardFields(source, "x").card_applies).toBe(expected);
  }
  expect(cardFields("😀://ab:://cd:password=abc/defghijklmn@@", "x").spans).toEqual([[1, 39]]);
});

it("masks either fragment of a winning 320-point window without changing the original selection or offsets", () => {
  const credential = "ghp_" + "q".repeat(24);
  const front = "---\nname: 📕\napplies: 'use " + credential + "'\n---\n";
  const offset = Array.from(front).length;
  for (const position of [241, 280, 560]) {
    const body = "😀".repeat(position) + credential + "😀".repeat(90) + " needle";
    const card = cardFields(front + body, "stem");
    expect(card.card_applies).toBe("use [redacted]");
    const hit = lexicalWindow(card, position === 241 ? "needle" : "😀");
    const start = position === 241 ? 256 : 0;
    expect(hit.start).toBe(offset + start);
    expect(hit.end).toBe(offset + Math.min(start + 320, Array.from(body).length));
    expect(hit.matched).not.toContain("q");
    if (position !== 560) expect(hit.matched).toContain("[redacted]");
    else expect(hit.matched).not.toContain("[redacted]");
  }
  const end = cardFields("😀".repeat(350) + "needle" + "😀".repeat(204) + credential, "stem");
  const hit = lexicalWindow(end, "needle");
  expect(hit.start).toBe(256);
  expect(hit.matched.endsWith("[redacted]")).toBe(true);
});

it("keeps matched text, offsets and wire cards identical across cold and repeated queries", () => {
  const front = "---\nname: 📕\napplies: password=abcdefghijkl\n---\n";
  for (const body of [
    "",
    "first " + "😀".repeat(240) + "ghp_" + "q".repeat(24) + "\ud800\x00 last",
    "first " + "a".repeat(320) + "\u2028last Bearer\x85abcdefghijkl",
  ]) {
    const fields = cardFields(front + body, "stem");
    const read = (card: typeof fields, query: string) => {
      const hit = lexicalWindow(card, query);
      return {
        ...hit,
        ...prepareCard("runbook", card.card_title, "ops", card.card_applies, hit.matched),
      };
    };
    for (const query of ["first", "last", "", "last", "first"]) {
      expect(read(fields, query)).toStrictEqual(read(cardFields(front + body, "stem"), query));
    }
  }
});

it("masks through heading removal and the 450-point lead, including across lines", () => {
  const prefix = "😀".repeat(443);
  const card = cardFields(
    "## 💡 password=abcdefghijkl\n# two\n" + prefix + "password=abcdefghijkl",
    "stem",
  );
  expect(card.card_title).toBe("💡 [redacted]");
  expect(card.card_applies).toBe(prefix + "[redacted]");
  expect(cardFields("use\npassword=\nabcdefghijkl", "stem").card_applies).toBe("use [redacted]");
  expect(cardFields("password=\n# omitted\nabcdefghijkl", "stem").card_applies).toBe("[redacted]");
  expect(cardFields("## first\rline\u2028next\n\x85body\n", "stem")).toMatchObject({
    card_title: "first line next",
    card_applies: "body",
  });
});

it("stabilizes every full card field and fallback before clipping, preserving boundary spaces", () => {
  for (const [field, n] of [
    ["title", 140],
    ["scope", 120],
    ["applies", 360],
    ["matched", 240],
  ] as const) {
    for (const text of [
      "😀".repeat(n - 1) + " x",
      "😀".repeat(n) + " x",
      "😀".repeat(n),
      "😀".repeat(n + 1),
    ]) {
      const { card } = prepareCard("library", text, text, text, text);
      expect(Array.from(card[field])).toEqual(Array.from(text).slice(0, n + 1));
      expect(Array.from(card[field].trimEnd()).slice(0, n)).toEqual(Array.from(text).slice(0, n));
    }
    const prefix = "😀".repeat(n - 10);
    const secret = prefix + "password=eyJabcdefghij.abcdefghij.abcdefghij";
    const { card, doc } = prepareCard("runbook", secret, secret, secret, secret);
    expect(card[field]).toBe(prefix + "[redacted]");
    expect(doc).toBe(prefix + "[redacted]: " + prefix + "[redacted]");
  }
  expect(prepareCard("library", "password", "", "abcdefghijkl", "").doc).toBe("[redacted]");
  const value = "a".repeat(2500);
  const { card, doc } = prepareCard("library", value, value, value, value);
  expect(card.title.length + card.scope.length + card.applies.length + card.matched.length).toBe(
    864,
  );
  expect(doc.length).toBe(2000);
  expect(invalidWireText("😀\t\n\r")).toBe(false);
  for (const bad of ["\x00", "\x7f", "\x9f", "\ud800", "\u2028", "\u2029"]) {
    expect(invalidWireText(bad)).toBe(true);
    expect(prepareCard("library", "a" + bad + "  b", "", "", "").card.title).toBe("a b");
  }
});

it("displays authored YAML instead of the lossy routing value and keeps section hints outside the pointer", () => {
  const profile = {
    harness: "cli",
    delivering: [],
    carry_to: null,
    limit_bytes: 2000,
    settle_within_ms: 0,
    session_start_limit_bytes: 0,
    new_epoch_sources: [],
    templates: { context: null, deny: null },
    heads: { context: "", deny: "" },
  };
  const record = knowledgeRecord(
    "runbook",
    "ops/test.md",
    Buffer.from(
      "---\nname: Publish\napplies: |\n  Before launch\n  or rollback\n---\n## Deploy\nPerform checks.",
    ),
    "/root",
    "/real",
  )!;
  expect(record.card_applies).toBe("|");
  const entry = knowledgeEntry(record, "Perform checks.", record.passages[0]!.start, true);
  expect(entry.card?.scope).toBe("runbook/ops");
  const text = cueCandidate(entry, profile, 3).text;
  expect(text).toContain("Publish applies when: Before launch\nor rollback");
  expect(text).toContain('Read /real in full. Start at "Deploy".');
  const unreviewed = knowledgeEntry(
    knowledgeRecord("library", "README.md", Buffer.from("# Deploy\nChecks"))!,
    "",
    0,
    false,
  );
  expect(cueCandidate(unreviewed, profile, 3).text).toBe(
    "Deploy\nCue judged that this may help now; if it does not, ignore this. # Deploy\nChecks",
  );
});
