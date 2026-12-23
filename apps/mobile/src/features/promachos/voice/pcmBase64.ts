const BASE64_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const WHITESPACE_RE = /[\r\n\s]/;
const WHITESPACE_GLOBAL_RE = /[\r\n\s]+/g;
const EQUALS_CODE = 61;
// Chunk size divisible by 4, well below JS argument-stack limits for String.fromCharCode.apply.
const ENCODE_CHUNK_CHARS = 8192;

const BASE64_CODES = (() => {
  const table = new Uint8Array(64);
  for (let i = 0; i < 64; i += 1) {
    table[i] = BASE64_CHARS.charCodeAt(i);
  }
  return table;
})();

const BASE64_LOOKUP = (() => {
  const table = new Uint8Array(128).fill(255);
  for (let i = 0; i < BASE64_CHARS.length; i += 1) {
    table[BASE64_CHARS.charCodeAt(i)] = i;
  }
  return table;
})();

export function base64ToUint8Array(base64: string): Uint8Array {
  const cleaned = WHITESPACE_RE.test(base64) ? base64.replace(WHITESPACE_GLOBAL_RE, "") : base64;
  const len = cleaned.length;
  if (len === 0) return new Uint8Array(0);
  const padding =
    len >= 2 && cleaned.charCodeAt(len - 1) === EQUALS_CODE
      ? cleaned.charCodeAt(len - 2) === EQUALS_CODE
        ? 2
        : 1
      : 0;
  const outputLength = ((len * 3) >> 2) - padding;
  if (outputLength <= 0) return new Uint8Array(0);
  const bytes = new Uint8Array(outputLength);
  let outIndex = 0;
  const fullGroupsEnd = len - (padding > 0 ? 4 : len & 3);
  for (let i = 0; i < fullGroupsEnd; i += 4) {
    const triple =
      (BASE64_LOOKUP[cleaned.charCodeAt(i) & 127]! << 18) |
      (BASE64_LOOKUP[cleaned.charCodeAt(i + 1) & 127]! << 12) |
      (BASE64_LOOKUP[cleaned.charCodeAt(i + 2) & 127]! << 6) |
      BASE64_LOOKUP[cleaned.charCodeAt(i + 3) & 127]!;
    bytes[outIndex++] = (triple >> 16) & 0xff;
    bytes[outIndex++] = (triple >> 8) & 0xff;
    bytes[outIndex++] = triple & 0xff;
  }
  if (fullGroupsEnd < len) {
    const a = BASE64_LOOKUP[cleaned.charCodeAt(fullGroupsEnd) & 127] ?? 0;
    const b =
      fullGroupsEnd + 1 < len
        ? (BASE64_LOOKUP[cleaned.charCodeAt(fullGroupsEnd + 1) & 127] ?? 0)
        : 0;
    const c =
      fullGroupsEnd + 2 < len
        ? (BASE64_LOOKUP[cleaned.charCodeAt(fullGroupsEnd + 2) & 127] ?? 0)
        : 0;
    const d =
      fullGroupsEnd + 3 < len
        ? (BASE64_LOOKUP[cleaned.charCodeAt(fullGroupsEnd + 3) & 127] ?? 0)
        : 0;
    const triple = (a << 18) | (b << 12) | (c << 6) | d;
    if (outIndex < outputLength) bytes[outIndex++] = (triple >> 16) & 0xff;
    if (outIndex < outputLength) bytes[outIndex++] = (triple >> 8) & 0xff;
    if (outIndex < outputLength) bytes[outIndex++] = triple & 0xff;
  }
  return bytes;
}

export function uint8ArrayToBase64(bytes: Uint8Array): string {
  const len = bytes.length;
  if (len === 0) return "";
  const fullTriplesEnd = len - (len % 3);
  const totalChars = Math.ceil(len / 3) * 4;
  const chunkBuf = new Array<number>(Math.min(ENCODE_CHUNK_CHARS, totalChars));
  const chunks: string[] = [];
  let chunkPos = 0;

  for (let i = 0; i < fullTriplesEnd; i += 3) {
    const triple = (bytes[i]! << 16) | (bytes[i + 1]! << 8) | bytes[i + 2]!;
    chunkBuf[chunkPos++] = BASE64_CODES[(triple >> 18) & 0x3f]!;
    chunkBuf[chunkPos++] = BASE64_CODES[(triple >> 12) & 0x3f]!;
    chunkBuf[chunkPos++] = BASE64_CODES[(triple >> 6) & 0x3f]!;
    chunkBuf[chunkPos++] = BASE64_CODES[triple & 0x3f]!;
    if (chunkPos === ENCODE_CHUNK_CHARS) {
      chunks.push(String.fromCharCode(...chunkBuf));
      chunkPos = 0;
    }
  }

  const rem = len - fullTriplesEnd;
  if (rem === 1) {
    const b0 = bytes[fullTriplesEnd]!;
    chunkBuf[chunkPos++] = BASE64_CODES[(b0 >> 2) & 0x3f]!;
    chunkBuf[chunkPos++] = BASE64_CODES[(b0 << 4) & 0x3f]!;
    chunkBuf[chunkPos++] = EQUALS_CODE;
    chunkBuf[chunkPos++] = EQUALS_CODE;
  } else if (rem === 2) {
    const triple = (bytes[fullTriplesEnd]! << 8) | bytes[fullTriplesEnd + 1]!;
    chunkBuf[chunkPos++] = BASE64_CODES[(triple >> 10) & 0x3f]!;
    chunkBuf[chunkPos++] = BASE64_CODES[(triple >> 4) & 0x3f]!;
    chunkBuf[chunkPos++] = BASE64_CODES[(triple << 2) & 0x3f]!;
    chunkBuf[chunkPos++] = EQUALS_CODE;
  }

  if (chunkPos > 0) {
    chunkBuf.length = chunkPos;
    chunks.push(String.fromCharCode(...chunkBuf));
  }
  return chunks.length === 1 ? chunks[0]! : chunks.join("");
}
