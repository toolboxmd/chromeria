import { expect, it } from "@effect/vitest";
import { packCandidates, unpackCandidates } from "./PackedCandidates.ts";

const p = { score: null, state: "not_scored", fired: true } as const;
const k = {
  ...p,
  index: 0,
  bm25: 0,
  dense_doc: null,
  dense_ask: 1,
  fused: -0.5,
  tokens: 127,
  locator: 16383,
};
it("round-trips full packed-v1 decks across dictionary widths and the shadow column", () => {
  for (const [dictionarySize, shadow, size] of [
    [256, false, 487],
    [256, true, 551],
    [257, true, 583],
    [65536, true, 583],
  ] as const) {
    const format = { dictionarySize, shadow };
    const deck = {
      pins: Array.from({ length: 13 }, () => p),
      knowledge: Array.from({ length: 32 }, (_, i) => ({
        ...k,
        index: dictionarySize - i - 1,
        score: i / 32,
        fired: i % 2 === 0,
        state: (["not_scored", "scored", "rejected", "not_admitted"] as const)[i % 4]!,
        ...(shadow ? { shadow_dense: -i / 8 } : {}),
      })),
    };
    const blob = packCandidates(deck, format, () => {
      throw new Error();
    });
    expect(blob.length).toBe(size);
    expect(blob.subarray(0, 3)).toEqual(Buffer.from([0, 126, 7]));
    expect(unpackCandidates(blob, format, 13, 45)).toEqual(deck);
    expect(() => unpackCandidates(blob.subarray(1), format, 13, 45)).toThrow();
  }
});
it("saturates half floats but rejects unrepresentable flags, indices and oversized decks", () => {
  const format = { dictionarySize: 256, shadow: false };
  let errors = 0;
  const pack = (knowledge: (typeof k)[]) =>
    packCandidates({ pins: [], knowledge }, format, () => errors++);
  const blob = pack([{ ...k, bm25: -100000 }]);
  expect(errors).toBe(1);
  expect(unpackCandidates(blob, format, 0, 1).knowledge[0]?.bm25).toBe(-65504);
  for (const bad of [
    { tokens: 128 },
    { locator: 16384 },
    { index: 256 },
    { index: -1 },
    { locator: 1.5 },
  ])
    expect(() => pack([{ ...k, ...bad }])).toThrow();
  expect(() => pack(Array.from({ length: 50 }, () => k))).toThrow();
});
