import { BOUNDARY, SPACE, WORD, casefold, ignorecase, strip } from "./Unicode.ts";

type Span = [number, number];
const marker = "[redacted]";
const keyword = ["api[_-]?key", "password", "passwd", "secret", "token", "bearer"]
  .map(ignorecase)
  .join("|");

// Independent zero-width lookaheads keep left context, overlapping starts and same-start alternatives.
const branches = [
  "-----BEGIN (?:[A-Z0-9 ]+ )?PRIVATE KEY-----",
  `(?:gh[pousr]_|github_pat_|${BOUNDARY}sk-(?:proj-)?|xox[baprs]-|hf_|AIza)[${WORD}-]{20,}`,
  "AKIA[A-Z0-9]{16}",
  String.raw`eyJ[${WORD}-]{10,}\.[${WORD}-]{10,}\.[${WORD}-]{10,}`,
  `://[^${SPACE}/:@]{2,}:[^${SPACE}/@]{5,}@`,
  `(?:${keyword})${BOUNDARY}["']?(?:[${SPACE}]*[:=][${SPACE}]*|(?<=${ignorecase("bearer")})[${SPACE}]+)["']?[${WORD}+/=-]{12,}`,
].map((branch) => new RegExp(`(?=(${branch}))`, "gu"));

function merge(spans: Span[]) {
  const result: Span[] = [];
  for (const [start, end] of spans.sort((a, b) => a[0] - b[0])) {
    const last = result.at(-1);
    if (last && last[1] > start) last[1] = Math.max(last[1], end);
    else result.push([start, end]);
  }
  return result;
}

function secretPass(text: string) {
  const hits: Span[] = [];
  for (const branch of branches) {
    // matchAll clones these large Unicode regexes. Only pay that cost on a hit.
    if (text.search(branch) === -1) continue;
    for (const m of text.matchAll(branch)) hits.push([m.index, m.index + m[1]!.length]);
  }
  return merge(hits);
}

// Regex indices are UTF-16 offsets. Each unit in a replacement inherits the entire
// original code-point interval, so a later match can swallow even part of a marker.
function secrets(text: string) {
  const spans: Span[] = [];
  let starts: number[] = [];
  let ends: number[] = [];
  for (;;) {
    const hits = secretPass(text);
    if (!hits.length) return { text, spans: merge(spans) };
    if (!starts.length) {
      let cp = 0;
      for (const point of text) {
        for (let i = 0; i < point.length; i++) {
          starts.push(cp);
          ends.push(cp + 1);
        }
        cp++;
      }
    }
    const nextStarts: number[] = [];
    const nextEnds: number[] = [];
    let cursor = 0;
    let next = "";
    function copy(until: number) {
      next += text.slice(cursor, until);
      while (cursor < until) {
        nextStarts.push(starts[cursor]!);
        nextEnds.push(ends[cursor]!);
        cursor++;
      }
    }
    for (const [from, to] of hits) {
      copy(from);
      const start = starts[from]!;
      const end = ends[to - 1]!;
      spans.push([start, end]);
      next += marker;
      for (let j = 0; j < marker.length; j++) {
        nextStarts.push(start);
        nextEnds.push(end);
      }
      cursor = to;
    }
    copy(text.length);
    starts = nextStarts;
    ends = nextEnds;
    text = next;
  }
}

export const redact = (text: string) => secrets(text).text;

const whitespace = new RegExp(`[${SPACE}]+`, "gu");
const blank = new RegExp(`[${SPACE}]`, "u");
const flat = (s: string) => strip(s.replace(whitespace, " "));
const outbound = (s: string) =>
  redact(flat(s.replace(/[\x00-\x1f\x7f-\x9f\ud800-\udfff\u2028\u2029]/gu, " ")));

interface Piece {
  text: string;
  offset: number;
}

// Flatten and count before masking. Spaces between words are represented by
// the first source separator, and removed headings do not consume the limit.
function masked(pieces: Piece[], spans: Span[], limit = Infinity) {
  let index = 0;
  let previous = -1;
  let count = 0;
  let result = "";
  let space = -1;
  function emit(c: string, offset: number) {
    while (index < spans.length && spans[index]![1] <= offset) index++;
    const hit = index < spans.length && spans[index]![0] <= offset;
    if (!hit) result += c;
    else if (previous !== index) result += marker;
    previous = hit ? index : -1;
    count++;
  }
  for (const piece of pieces) {
    let pos = piece.offset;
    for (const c of piece.text) {
      if (blank.test(c)) {
        if (space < 0) space = pos;
      } else {
        if (count && space >= 0) emit(" ", space);
        if (count === limit) return outbound(result);
        space = -1;
        emit(c, pos);
        if (count === limit) return outbound(result);
      }
      pos++;
    }
    if (space < 0) space = pos;
  }
  return outbound(result);
}

function* lines(text: string, offset: number) {
  for (const m of text.matchAll(/(?:^|(?<=\n))[^\n]*/gu)) {
    yield { text: m[0], offset };
    offset += Array.from(m[0]).length + 1;
  }
}

export function cardFields(md: string, stem: string) {
  const { spans } = secrets(md);
  const front = /^---\n(.*?)\n---\n/su.exec(md);
  const bodyOffset = Array.from(front?.[0] ?? "").length;
  const body = md.slice(front?.[0].length ?? 0);
  const fields = new Map<string, Piece>();
  for (const { text, offset } of lines(front?.[1] ?? "", 4)) {
    const field = /^(name|title|applies):[ \t]*([^\n]+)$/u.exec(text);
    if (!field) continue;
    const value = field[2]!;
    fields.set(field[1]!, { text: value, offset: offset + text.length - value.length });
  }
  const headings: Piece[] = [];
  const lead: Piece[] = [];
  for (const piece of lines(body, bodyOffset)) {
    if (!/^#+ /u.test(piece.text)) lead.push(piece);
    const heading = /^#+ +([^\n]+)$/u.exec(piece.text);
    if (heading)
      headings.push({
        text: heading[1]!,
        offset: piece.offset + piece.text.length - heading[1]!.length,
      });
  }
  const title = fields.get("name") ?? fields.get("title") ?? headings[0];
  const card_title = title ? masked([title], spans) : outbound(stem);
  const field = fields.get("applies");
  const applies = strip(field?.text ?? "", "'\"");
  const card_applies =
    field && applies
      ? masked([{ text: applies, offset: field.offset + field.text.indexOf(applies) }], spans)
      : masked(lead, spans, 450) || masked(headings, spans) || card_title;
  return { card_title, card_applies, body, bodyOffset, spans } as const;
}

const words = new RegExp(`[${WORD}]{3,}`, "gu");
const terms = (s: string) => new Set(casefold(s).match(words));

type CardFields = ReturnType<typeof cardFields>;
interface Window {
  readonly text: string;
  readonly start: number;
  readonly end: number;
  readonly terms: readonly string[];
}
const windowCache = new WeakMap<CardFields, readonly Window[]>();

function windows(card: CardFields) {
  const cached = windowCache.get(card);
  if (cached) return cached;
  const points = Array.from(card.body);
  const result: Window[] = [];
  for (let i = 0; i < points.length; i += 256) {
    const slice = points.slice(i, i + 320);
    const text = slice.join("");
    const start = card.bodyOffset + i;
    result.push({ text, start, end: start + slice.length, terms: [...terms(flat(text))] });
  }
  windowCache.set(card, result);
  return result;
}

export function lexicalWindow(card: CardFields, query: string) {
  const keywords = terms(query);
  let score = -1;
  let best: Window | undefined;
  for (const window of windows(card)) {
    let hits = 0;
    for (const word of window.terms) if (keywords.has(word)) hits++;
    if (hits > score) {
      score = hits;
      best = window;
    }
  }
  if (!best) return { matched: "", start: card.bodyOffset, end: card.bodyOffset };
  const { text, start, end } = best;
  return { matched: masked([{ text, offset: start }], card.spans), start, end };
}

export function prepareCard(
  type: "library" | "runbook",
  title: string,
  scope: string,
  applies: string,
  matched: string,
) {
  const clip = (s: string, n: number) => Array.from(outbound(s)).slice(0, n).join("");
  const card = {
    type,
    title: clip(title, 141),
    scope: clip(scope, 121),
    applies: clip(applies, 361),
    matched: clip(matched, 241),
  };
  const doc = clip(title + ": " + applies, 2000);
  return { card, doc };
}

export const invalidWireText = (s: string) =>
  /[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f\ud800-\udfff\u2028\u2029]/u.test(s);
