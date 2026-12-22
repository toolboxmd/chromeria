import { AZ, DIGIT, LINEBREAK, SPACE, UNASSIGNED, WORD, folds, letters } from "./Unicode.tables.ts";

export { AZ, DIGIT, LINEBREAK, SPACE, UNASSIGNED, WORD };

export const ALNUM = WORD.replace(String.raw`\u{5f}`, "");
export const BOUNDARY = `(?:(?<=[${WORD}])(?![${WORD}])|(?<![${WORD}])(?=[${WORD}]))`;

export function ignorecase(pattern: string) {
  return pattern.replace(/[A-Za-z]/gu, (letter) => letters[letter.toLowerCase()]!);
}

const foldable = new RegExp(`[${Object.keys(folds).join("")}]`, "gu");
export function casefold(text: string) {
  return text.replace(foldable, (letter) => folds[letter]!);
}

// Newer Unicode versions can give an inert character a nonzero combining class.
const assigned = new RegExp(`[^${UNASSIGNED}]+`, "gu");
export function nfc(text: string) {
  return text.replace(assigned, (part) => part.normalize("NFC"));
}

const lineBreak = new RegExp(`\\r\\n|[${LINEBREAK}]`, "u");
export function splitlines(text: string) {
  const lines = text.split(lineBreak);
  if (lines.at(-1) === "") lines.pop();
  return lines;
}

const blank = new RegExp(`[${SPACE}]`, "u");
function edges(text: string, chars: string | undefined, left: boolean, right: boolean) {
  const points = Array.from(text);
  const skip = (point: string) => (chars === undefined ? blank.test(point) : chars.includes(point));
  let start = 0;
  let end = points.length;
  if (left) while (start < end && skip(points[start]!)) start++;
  if (right) while (end > start && skip(points[end - 1]!)) end--;
  return start || end < points.length ? points.slice(start, end).join("") : text;
}

export const strip = (text: string, chars?: string) => edges(text, chars, true, true);
export const lstrip = (text: string, chars?: string) => edges(text, chars, true, false);
export const rstrip = (text: string, chars?: string) => edges(text, chars, false, true);

export function compare(a: string, b: string) {
  for (let i = 0; i < a.length && i < b.length; i++) {
    const x = a.codePointAt(i)!;
    const y = b.codePointAt(i)!;
    if (x !== y) return x - y;
    if (x > 0xffff) i++;
  }
  return a.length - b.length;
}
