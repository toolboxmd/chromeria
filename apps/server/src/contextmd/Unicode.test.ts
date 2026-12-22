// oxlint-disable-next-line effecttsgo/node-builtin-import -- Compare compact digests of the Python oracle's exhaustive output.
import * as NodeCrypto from "node:crypto";
import { expect, it } from "@effect/vitest";
import {
  AZ,
  ALNUM,
  BOUNDARY,
  DIGIT,
  LINEBREAK,
  SPACE,
  UNASSIGNED,
  WORD,
  casefold,
  compare,
  ignorecase,
  lstrip,
  nfc,
  rstrip,
  splitlines,
  strip,
} from "./Unicode.ts";

it("matches the Python 3.11.18 tables and full casefold at every code point, including lone surrogates", () => {
  // For each r_ref class (then a..z), 0x110000 bytes, 1 for membership and 0 otherwise.
  const classes = [WORD, DIGIT, SPACE, LINEBREAK, UNASSIGNED, AZ].map((c) => `[${c}]`);
  const patterns = [...classes, ...Array.from("abcdefghijklmnopqrstuvwxyz", ignorecase)].map(
    (s) => new RegExp(s, "u"),
  );
  const domain = 0x110000;
  const members = new Uint8Array(patterns.length * domain);
  // Python ordinals from str.casefold(chr(cp)), each sequence terminated by -1, all little endian int32.
  const folds = Buffer.alloc(domain * 16);
  let offset = 0;
  for (let cp = 0; cp < domain; cp++) {
    const c = String.fromCodePoint(cp);
    for (let i = 0; i < patterns.length; i++) {
      if (patterns[i]!.test(c)) members[i * domain + cp] = 1;
    }
    for (const point of casefold(c)) offset = folds.writeInt32LE(point.codePointAt(0)!, offset);
    offset = folds.writeInt32LE(-1, offset);
  }
  expect(NodeCrypto.createHash("sha256").update(members).digest("hex")).toBe(
    "c756fb99f74eed496eda557fc8c26bb9c2a2319a300e7a169168ca95d05d4894",
  );
  expect(NodeCrypto.createHash("sha256").update(folds.subarray(0, offset)).digest("hex")).toBe(
    "b8c4f00923b83efcd4ebef361effc69d06061a7445d5540c6ae1af80e09dc7a2",
  );
});

it("ports whitespace, boundaries, case closures and normalization without runtime Unicode properties", () => {
  expect(strip("\x1c\x85\ufeff\n")).toBe("\ufeff");
  expect(lstrip("\x1c\x85xy ")).toBe("xy ");
  expect(rstrip(" xy\x1c\x85")).toBe(" xy");
  expect(strip("😀x😀", "😀")).toBe("x");
  expect(splitlines("a\r\nb\rc\vd\fe\x1cf\x1dg\x1eh\x85i\u2028j\u2029\n")).toEqual([
    ..."abcdefghij",
    "",
  ]);
  expect(splitlines("")).toEqual([]);
  expect(casefold("ßİﬃΣς\u0345\u1c89")).toBe("ssi\u0307ffiσσ\u03b9\u1c89");
  expect(nfc("a\u0301\u{1e030}e\u0308")).toBe("á\u{1e030}ë");
  expect(nfc("\u{105d2}\u0307")).toBe("\u{105d2}\u0307");
  expect(new RegExp(`[${ALNUM}]`, "u").test("_")).toBe(false);
  expect(
    [..."😀a\u0345b\u1c89c😀".matchAll(new RegExp(BOUNDARY, "gu"))].map((m) => m.index),
  ).toEqual([2, 3, 4, 5, 6, 7]);
  expect(new RegExp(ignorecase("isk"), "u").test("ıſK")).toBe(true);
  expect(compare("\u{10000}", "\ue000")).toBeGreaterThan(0);
});
