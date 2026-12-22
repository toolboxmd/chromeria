import { expect, it } from "@effect/vitest";
import { cardFields, lexicalWindow, redact } from "./KnowledgeCard.ts";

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
    expect(card.reviewed).toBe(true);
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
