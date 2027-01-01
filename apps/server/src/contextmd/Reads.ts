/**
 * Which files a tool call read, so a pointer rule lifts once its target is read in full. Only a
 * plain whole-file read lifts it: a file tool without range options, or one shell `cat`-style call;
 * any other shape or a truncated result is partial. A missed full read only costs the deny cap.
 */
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import type { Read } from "./Selection.ts";

const FULL_READERS = new Set(["cat", "less", "more", "bat", "batcat", "nl", "view"]);
const PARTIAL_READERS = new Set(["sed", "head", "tail", "awk", "rg", "grep"]);
const RANGE_FIELDS = [
  "offset",
  "limit",
  "start_line",
  "end_line",
  "startLine",
  "endLine",
  "view_range",
  "pages",
  "StartLine",
  "EndLine",
  "ByteOffset",
];
/** File-reading tools and the input fields naming their file: Claude Code, OpenCode, Grok, Antigravity. */
const READ_TOOLS: Record<string, string | ReadonlyArray<string>> = {
  Read: "file_path",
  read: "filePath",
  read_file: ["target_file", "Path"],
};
/** Options that keep a reader's output whole; any other option makes the read partial. */
const WHOLE_OPTIONS: Record<string, ReadonlySet<string>> = {
  cat: new Set(["-n", "-b", "-s", "-v", "-A", "-e", "-t"]),
  nl: new Set(["-ba"]),
  bat: new Set(["-p", "-pp", "--plain", "--paging=never", "--color=never", "--style=plain"]),
  batcat: new Set(["-p", "-pp", "--plain", "--paging=never", "--color=never", "--style=plain"]),
  less: new Set(),
  more: new Set(),
  view: new Set(),
};
/** Unquoted shell syntax that can hide, condition, redirect or substitute a read. */
const UNQUOTED_SHELL_SYNTAX = /[;|&<>`$(){}[\]*?!\\\n'"]/u;
/** Expansion characters that remain active inside double quotes. */
const DOUBLE_QUOTED_UNSAFE = /[`$\\"\n]/u;
/** Characters disallowed inside single quotes for a literal path token. */
const SINGLE_QUOTED_UNSAFE = /['\n]/u;
/** Operands a full read refuses: `..` after a symlink or `cd -` can name another file. */
const UNSAFE_PATH = /(?:^|\/)\.\.(?:\/|$)|^-$/u;
/**
 * Truncation markers each harness writes, checked against live hook payloads on 2026-10-13, for
 * Claude Code, Codex, Grok and the OpenCode and Grok read tools, and on 2026-12-31 for
 * Antigravity. Keep the list in step with `TRUNCATED` below when a harness changes its wording.
 */
const TRUNCATED = new RegExp(
  [
    String.raw`\b\d+ (?:tokens|chars|characters|lines|bytes) (?:truncated|omitted)\b`,
    String.raw`omitted \d+ of \d+ lines`,
    String.raw`\[\+\d+ chars\]`,
    String.raw`\[\.\.\. truncated \(\d+ chars total\)\]`,
    String.raw`Output (?:was )?truncated`,
    String.raw`\(output truncated\)`,
    String.raw`Output capped at \d+`,
    String.raw`truncated output \(original token count`,
    String.raw`\[truncated: showing`,
    String.raw`Output too large`,
    String.raw`line truncated to \d+ chars`,
    String.raw`File has more lines`,
    String.raw`truncated at the \d+-byte limit`,
    String.raw`<truncated \d+ of \d+ bytes`,
    String.raw`<truncated \d+ lines>`,
    String.raw`The tool's output was truncated`,
    String.raw`\[Earlier output truncated\]`,
  ].join("|"),
  "iu",
);
/** Grok's and OpenCode's read footer: cut unless it names a total that its range covers. */
const SHOWN_FOOTER = /\(Showing lines (\d+)-(\d+)(?: of (\d+))?/giu;
const cutByFooter = (s: string) =>
  [...s.matchAll(SHOWN_FOOTER)].some(
    ([, from, to, total]) => total === undefined || from !== "1" || to !== total,
  );
/** Antigravity's `read_file` result opens with its range; anything after it is file content. */
const ANTIGRAVITY_RANGE = /^Showing lines (\d+)-(\d+) of (\d+)\b/u;
const cutByAntigravityRange = (response: unknown) => {
  const result =
    typeof response === "object" && response !== null
      ? (response as Record<string, unknown>)["result"]
      : undefined;
  const range = typeof result === "string" ? ANTIGRAVITY_RANGE.exec(result) : null;
  return range !== null && (Number(range[1]) > 1 || Number(range[2]) < Number(range[3]));
};
const SEGMENT = /(\|\||&&|;|\n|\|)/u;
const WORD = /'([^']*)'|"([^"]*)"|(\S+)/gu;
const WRAPPERS = new Set(["command", "exec", "nohup", "time", "env", "sudo"]);

const strings = (value: unknown): string[] => {
  if (typeof value === "string") return [value];
  if (Array.isArray(value)) return value.flatMap(strings);
  if (typeof value === "object" && value !== null) return Object.values(value).flatMap(strings);
  return [];
};

/** Fewer lines returned than the file has (Claude Code's Read result: `file.numLines`). */
const cutByMetadata = (value: unknown): boolean => {
  if (Array.isArray(value)) return value.some(cutByMetadata);
  if (typeof value !== "object" || value === null) return false;
  const o = value as Record<string, unknown>;
  const { numLines, totalLines, startLine } = o;
  if (typeof numLines === "number" && typeof totalLines === "number" && numLines < totalLines)
    return true;
  if (typeof startLine === "number" && startLine > 1) return true;
  // Claude Code's Read also says so outright, even when the line counts match.
  if (Object.entries(o).some(([k, v]) => /truncat/iu.test(k) && v === true)) return true;
  // Claude Code saved a long shell output to a file and showed only its start.
  if (typeof o["persistedOutputPath"] === "string" && o["persistedOutputPath"] !== "") return true;
  // Grok's read_file: fewer lines returned than the file has, with no footer in the hook.
  const { total_lines: total, raw_output: raw } = o;
  if (typeof total === "number" && typeof raw === "string" && raw.split("\n").length < total)
    return true;
  return Object.values(o).some(cutByMetadata);
};

const words = (segment: string) =>
  [...segment.matchAll(WORD)].map((m) => m[1] ?? m[2] ?? m[3] ?? "");

const existing = Effect.fn("contextmd.existingFiles")(function* (
  candidates: ReadonlyArray<string>,
  base: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* HostProcess.HomeDirectory;
  const out: string[] = [];
  for (const candidate of candidates) {
    const resolved = path.resolve(base, expandHomePath(candidate, home));
    const info = yield* fs.stat(resolved).pipe(Effect.option);
    if (Option.isNone(info) || info.value.type !== "File") continue;
    const real = yield* fs.realPath(resolved).pipe(Effect.orElseSucceed(() => resolved));
    if (!out.includes(real)) out.push(real);
  }
  return out;
});

const readerName = (word: string | undefined) =>
  (word ?? "").slice((word ?? "").lastIndexOf("/") + 1);

/**
 * Split a simple command into `&&` steps without breaking inside quotes. Returns null if any
 * quote is unclosed or a `;` appears outside quotes: a step after `;` runs even when the one
 * before it failed, and the call still exits 0. Other unsafe operators fail each step's words.
 */
const splitSafeSteps = (command: string): ReadonlyArray<string> | null => {
  const steps: string[] = [];
  let start = 0;
  let quote: "'" | '"' | null = null;
  for (let i = 0; i < command.length; i++) {
    const ch = command[i]!;
    if (quote !== null) {
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === "'" || ch === '"') {
      quote = ch;
      continue;
    }
    if (ch === ";") return null;
    if (ch === "&" && command[i + 1] === "&") {
      steps.push(command.slice(start, i));
      i += 1;
      start = i + 1;
    }
  }
  if (quote !== null) return null;
  steps.push(command.slice(start));
  return steps;
};

interface StepWord {
  readonly text: string;
  /** The shell expands `~` only in an unquoted word. */
  readonly quoted: boolean;
}

/**
 * Parse one simple step into literal words. Each word must be either entirely unquoted
 * (free of shell metacharacters and globs) or a single whole `'...'` or `"..."` literal
 * (free of expansion characters). Mixed adjacent quotes like `"a.md"-n` are rejected.
 */
const safeStepWords = (step: string): ReadonlyArray<StepWord> | null => {
  const trimmed = step.replace(/\s+2>\/dev\/null\s*$/u, "").trim();
  if (trimmed === "") return null;
  const out: StepWord[] = [];
  let i = 0;
  while (i < trimmed.length) {
    while (i < trimmed.length && (trimmed[i] === " " || trimmed[i] === "\t")) i += 1;
    if (i >= trimmed.length) break;
    const ch = trimmed[i]!;
    if (ch === "'" || ch === '"') {
      const end = trimmed.indexOf(ch, i + 1);
      if (end < 0) return null;
      // Reject concatenated tokens like `"file"-n`.
      const next = trimmed[end + 1];
      if (next !== undefined && next !== " " && next !== "\t") return null;
      const body = trimmed.slice(i + 1, end);
      if (ch === "'" ? SINGLE_QUOTED_UNSAFE.test(body) : DOUBLE_QUOTED_UNSAFE.test(body)) {
        return null;
      }
      out.push({ text: body, quoted: true });
      i = end + 1;
    } else {
      let end = i;
      while (end < trimmed.length && trimmed[end] !== " " && trimmed[end] !== "\t") end += 1;
      const token = trimmed.slice(i, end);
      if (UNQUOTED_SHELL_SYNTAX.test(token)) return null;
      out.push({ text: token, quoted: false });
      i = end;
    }
  }
  return out.length > 0 ? out : null;
};

/**
 * The files of a command whose every `&&` step is either `cd <dir>` or a plain whole-file
 * `<reader> [options] <files>` (including cleanly quoted literal paths, #87).
 */
const fullRead = Effect.fn("contextmd.fullRead")(function* (command: string, cwd: string) {
  const path = yield* Path.Path;
  const home = yield* HostProcess.HomeDirectory;
  const steps = splitSafeSteps(command);
  if (steps === null || steps.length === 0) return null;
  let base = cwd;
  const allFiles: string[] = [];
  // Absolute, so `existing` cannot expand a quoted `~` again.
  const resolve = (w: StepWord) =>
    path.resolve(base, w.quoted ? w.text : expandHomePath(w.text, home));
  for (const step of steps) {
    const parsed = safeStepWords(step);
    if (parsed === null) return null;
    const ws = parsed.map((w) => w.text);
    if (ws[0] === "cd") {
      if (ws.length !== 2 || UNSAFE_PATH.test(ws[1]!)) return null;
      base = resolve(parsed[1]!);
      continue;
    }
    const allowed = WHOLE_OPTIONS[readerName(ws[0])];
    if (allowed === undefined || ws.length < 2) return null;
    const args = parsed.slice(1);
    if (args.some(({ text: a }) => (a.startsWith("-") || a.startsWith("+")) && !allowed.has(a)))
      return null;
    const operands = args.filter(({ text: a }) => !a.startsWith("-"));
    if (operands.length === 0 || operands.some(({ text: a }) => UNSAFE_PATH.test(a))) return null;
    const files = yield* existing(operands.map(resolve), base);
    // Every operand must be a file that exists: anything else is not a plain read.
    if (files.length !== operands.length) return null;
    for (const f of files) if (!allFiles.includes(f)) allFiles.push(f);
  }
  return allFiles.length > 0 ? allFiles : null;
});

/** Reader operands anywhere in a command, for the log; these never lift. */
const partialReads = Effect.fn("contextmd.partialReads")(function* (command: string, cwd: string) {
  const path = yield* Path.Path;
  const home = yield* HostProcess.HomeDirectory;
  const parts = command.split(SEGMENT);
  let base = cwd;
  const out: string[] = [];
  for (let i = 0; i < parts.length; i += 2) {
    const ws = words(parts[i]!);
    while (ws.length > 0 && (WRAPPERS.has(ws[0]!) || /^[A-Za-z_][A-Za-z0-9_]*=/u.test(ws[0]!)))
      ws.shift();
    const name = readerName(ws[0]);
    if (name === "cd" && ws[1] !== undefined) {
      base = path.resolve(base, expandHomePath(ws[1], home));
      continue;
    }
    if (!FULL_READERS.has(name) && !PARTIAL_READERS.has(name)) continue;
    const operands = ws.slice(1).filter((a) => !a.startsWith("-") && !a.startsWith("+"));
    for (const file of yield* existing(operands, base)) if (!out.includes(file)) out.push(file);
  }
  return out;
});

const shellReads = Effect.fn("contextmd.shellReads")(function* (command: string, cwd: string) {
  const full = yield* fullRead(command.trim(), cwd);
  if (full !== null) return full.map((p): Read => ({ path: p, kind: "shell_full" }));
  return (yield* partialReads(command, cwd)).map((p): Read => ({ path: p, kind: "shell_partial" }));
});

/**
 * The files one tool call read, with how it read them; `response` is the tool's result, and
 * `harness` scopes markers only that harness writes.
 */
export const reads = Effect.fn("contextmd.reads")(function* (
  tool: string,
  toolInput: unknown,
  cwd: string | null,
  shellTools: ReadonlyArray<string>,
  response?: unknown,
  harness?: string,
) {
  const base = cwd ?? "/";
  const input = (typeof toolInput === "object" && toolInput !== null ? toolInput : {}) as Record<
    string,
    unknown
  >;
  let found: Read[] = [];
  if (shellTools.includes(tool)) {
    const command = input["command"] ?? input["cmd"] ?? input["CommandLine"];
    if (typeof command !== "string") return [] as Read[];
    found = yield* shellReads(command, base);
  } else if (READ_TOOLS[tool] !== undefined) {
    const fields = READ_TOOLS[tool];
    const target = (typeof fields === "string" ? [fields] : fields)
      .map((f) => input[f])
      .find((v) => typeof v === "string");
    if (typeof target !== "string") return [] as Read[];
    // `..` after a symlinked directory names another file than the collapsed path.
    if (target.split("/").includes("..")) return [] as Read[];
    const kind = RANGE_FIELDS.some((f) => input[f] !== undefined && input[f] !== null)
      ? "read_partial"
      : "read_tool";
    found = (yield* existing([target], base)).map((p): Read => ({ path: p, kind }));
  }
  const cut =
    cutByMetadata(response) ||
    strings(response).some((s) => TRUNCATED.test(s) || cutByFooter(s)) ||
    (harness === "antigravity" &&
      READ_TOOLS[tool] !== undefined &&
      cutByAntigravityRange(response));
  // A file read in full by one segment stays full even if another segment only grepped it.
  const byPath = new Map<string, Read>();
  for (const r of found) {
    const kind = !cut
      ? r.kind
      : r.kind === "shell_full"
        ? "shell_partial"
        : r.kind === "read_tool"
          ? "read_partial"
          : r.kind;
    const prior = byPath.get(r.path);
    if (prior === undefined || kind === "shell_full" || kind === "read_tool")
      byPath.set(r.path, { path: r.path, kind });
  }
  return [...byPath.values()];
});
