const states = ["scored", "not_admitted", "rejected", "not_scored"] as const;
interface Pin {
  state: (typeof states)[number];
  fired: boolean;
  score: number | null;
}
interface Candidate extends Pin {
  index: number;
  bm25: number | null;
  dense_doc: number | null;
  dense_ask: number | null;
  fused: number | null;
  shadow_dense?: number | null;
  locator: number;
  tokens: number;
}
interface Layout {
  dictionarySize: number;
  shadow: boolean;
}
interface Deck {
  pins: readonly Pin[];
  knowledge: readonly Candidate[];
}

function check(value: number, limit: number) {
  if (!Number.isInteger(value) || value < 0 || value >= limit)
    throw new RangeError("packed-v1 field overflow");
  return value;
}

function layout({ dictionarySize, shadow }: Layout, pins: number, count: number) {
  const width = check(dictionarySize, 65537) <= 256 ? 1 : 2;
  const bytes = check(pins, 14) * 3 + check(count, 33) * (width + 13 + (shadow ? 2 : 0));
  if (bytes > 600) throw new RangeError("packed-v1 size");
  return { bytes, width };
}

export function packCandidates(deck: Deck, format: Layout, overflow: () => void) {
  const { bytes, width } = layout(format, deck.pins.length, deck.knowledge.length);
  const buffer = Buffer.alloc(bytes);
  const data = new DataView(buffer.buffer, buffer.byteOffset, bytes);
  let at = 0;
  function half(value: number | null) {
    if (value === null) data.setUint16(at, 0x7e00, true);
    else {
      if (!Number.isFinite(value)) throw new RangeError("nonfinite candidate");
      if (Math.abs(value) > 65504) overflow();
      data.setFloat16(at, Math.min(65504, Math.max(-65504, value)), true);
    }
    at += 2;
  }
  const flags = (p: Pin) => check(states.indexOf(p.state), 4) | (p.fired ? 4 : 0);
  for (const p of deck.pins) {
    half(p.score);
    buffer[at++] = flags(p);
  }
  for (const k of deck.knowledge) {
    at = buffer.writeUIntLE(check(k.index, format.dictionarySize), at, width);
    half(k.bm25);
    half(k.dense_doc);
    half(k.dense_ask);
    half(k.fused);
    half(k.score);
    if (format.shadow) half(k.shadow_dense ?? null);
    const word = check(k.locator, 16384) | (check(k.tokens, 128) << 14) | (flags(k) << 21);
    at = buffer.writeUIntLE(word, at, 3);
  }
  return buffer;
}

export function unpackCandidates(
  blob: Uint8Array,
  format: Layout,
  pinCount: number,
  candCount: number,
): Deck {
  const count = candCount - pinCount;
  const { bytes, width } = layout(format, pinCount, count);
  if (blob.byteLength !== bytes) throw new RangeError("packed-v1 length");
  const buffer = Buffer.from(blob);
  const data = new DataView(buffer.buffer, buffer.byteOffset, bytes);
  let at = 0;
  function half() {
    const n = data.getFloat16(at, true);
    at += 2;
    return Number.isNaN(n) ? null : n;
  }
  const flags = (n: number) => ({ state: states[n & 3]!, fired: (n & 4) !== 0 });
  const pins = Array.from({ length: pinCount }, () => ({ score: half(), ...flags(buffer[at++]!) }));
  const knowledge = Array.from({ length: count }, () => {
    const index = check(buffer.readUIntLE(at, width), format.dictionarySize);
    at += width;
    const scores = {
      bm25: half(),
      dense_doc: half(),
      dense_ask: half(),
      fused: half(),
      score: half(),
      ...(format.shadow ? { shadow_dense: half() } : {}),
    };
    const word = buffer.readUIntLE(at, 3);
    at += 3;
    return {
      index,
      ...scores,
      locator: word & 16383,
      tokens: (word >> 14) & 127,
      ...flags(word >> 21),
    };
  });
  return { pins, knowledge };
}
