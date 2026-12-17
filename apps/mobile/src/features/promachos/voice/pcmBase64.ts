const BASE64_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

const BASE64_LOOKUP = (() => {
  const table = new Uint8Array(128).fill(255);
  for (let i = 0; i < BASE64_CHARS.length; i += 1) {
    table[BASE64_CHARS.charCodeAt(i)] = i;
  }
  return table;
})();

export function base64ToUint8Array(base64: string): Uint8Array {
  const cleaned = base64.replace(/[\r\n\s]+/g, "");
  if (cleaned.length === 0) return new Uint8Array(0);
  let padding = 0;
  if (cleaned.endsWith("==")) padding = 2;
  else if (cleaned.endsWith("=")) padding = 1;
  const outputLength = Math.floor((cleaned.length * 3) / 4) - padding;
  if (outputLength <= 0) return new Uint8Array(0);
  const bytes = new Uint8Array(outputLength);
  let outIndex = 0;
  for (let i = 0; i < cleaned.length; i += 4) {
    const a = BASE64_LOOKUP[cleaned.charCodeAt(i) & 127] ?? 0;
    const b = BASE64_LOOKUP[cleaned.charCodeAt(i + 1) & 127] ?? 0;
    const c = i + 2 < cleaned.length ? (BASE64_LOOKUP[cleaned.charCodeAt(i + 2) & 127] ?? 0) : 0;
    const d = i + 3 < cleaned.length ? (BASE64_LOOKUP[cleaned.charCodeAt(i + 3) & 127] ?? 0) : 0;
    const triple = (a << 18) | (b << 12) | (c << 6) | d;
    if (outIndex < outputLength) bytes[outIndex++] = (triple >> 16) & 0xff;
    if (outIndex < outputLength) bytes[outIndex++] = (triple >> 8) & 0xff;
    if (outIndex < outputLength) bytes[outIndex++] = triple & 0xff;
  }
  return bytes;
}

export function uint8ArrayToBase64(bytes: Uint8Array): string {
  if (bytes.length === 0) return "";
  const parts: string[] = [];
  for (let i = 0; i < bytes.length; i += 3) {
    const b0 = bytes[i] ?? 0;
    const b1 = i + 1 < bytes.length ? (bytes[i + 1] ?? 0) : 0;
    const b2 = i + 2 < bytes.length ? (bytes[i + 2] ?? 0) : 0;
    const triple = (b0 << 16) | (b1 << 8) | b2;
    parts.push(
      BASE64_CHARS[(triple >> 18) & 0x3f]!,
      BASE64_CHARS[(triple >> 12) & 0x3f]!,
      i + 1 < bytes.length ? BASE64_CHARS[(triple >> 6) & 0x3f]! : "=",
      i + 2 < bytes.length ? BASE64_CHARS[triple & 0x3f]! : "=",
    );
  }
  return parts.join("");
}
