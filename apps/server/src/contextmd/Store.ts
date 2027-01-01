/** Flat Libraries share one YAML header parser and exact-key/Cue projections. */
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Hex from "effect/encoding/Hex";

import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { normalizeError, type EntryKeys } from "./Matcher.ts";

export const MAX_ENTRY_BYTES = 1800;
const FILE_CONCURRENCY = 8;
const MAX_ID_CHARS = 120;
const KEY_FIELDS = ["command", "path", "write-path", "error"];
const FIELDS = ["id", ...KEY_FIELDS, "must-know-before", "name", "applies", "target"];
const CONTROL = /[\x00-\x08\x0a-\x1f\x7f-\x9f]/u;
const PLAIN_INVALID = /[\uFEFF\uFFFE\uFFFF]/u;
const ERROR_BLANK =
  /^[\u0009-\u000d\u001c-\u001f\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff]+$/u;
const NUMBER =
  /^(?:0o[0-7]+|[-+]?[0-9]+|0x[0-9a-fA-F]+|[-+]?\.(?:inf|Inf|INF)|\.nan|\.NaN|\.NAN|[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)[eE][-+]?[0-9]+|[-+]?(?:\.[0-9]+|[0-9]+\.[0-9]*))$/u;
type Value = string | boolean | number | null | ReadonlyArray<Value>;

// oxlint-disable-next-line effecttsgo/extends-native-error -- Synchronous parser errors retain their positional constructor and instanceof contract.
export class EntryError extends Error {
  readonly code: string;
  readonly reason: string;
  readonly line: number | null;
  readonly field: string | null;
  constructor(
    code: string,
    reason: string,
    line: number | null = null,
    field: string | null = null,
  ) {
    super(`${line === null ? "" : `line ${line}: `}${reason}`);
    this.code = code;
    this.reason = reason;
    this.line = line;
    this.field = field;
  }
}

export interface Entry extends EntryKeys {
  readonly id: string;
  readonly version: string;
  readonly text: string;
  readonly mustKnowBefore: boolean;
  readonly file: string;
  readonly self: string;
  readonly target: string | null;
  readonly long: boolean;
  readonly legacy: string | null;
  /**
   * Null when a configured source holds the entry, so its target is trusted. Otherwise the
   * directory a deny may inline the target from: the project checkout, never beyond it.
   */
  readonly inlineRoot: string | null;
}
export interface CueEntry {
  readonly reviewed: boolean;
  readonly section?: string;
  readonly card?: ReturnType<typeof import("./KnowledgeCard.ts").prepareCard>["card"];
  readonly doc?: string;
  readonly id: string;
  readonly version: string;
  readonly name: string;
  readonly applies: string;
  readonly text: string;
  readonly file: string;
  readonly self: string;
  readonly target: string | null;
  readonly long: boolean;
  readonly legacy: string | null;
}
export interface Source {
  readonly exactOnly?: boolean;
  readonly directory: string;
  readonly registered: boolean;
  /** An unregistered Library's checkout, which bounds the targets its denies inline (else the Library). */
  readonly root?: string;
}
interface Provenance {
  readonly root: string;
  readonly registered: boolean;
  readonly self: string;
  readonly id: string;
  readonly doc: string | null;
}
export interface Refresh {
  readonly names: Map<string, readonly string[]>;
  readonly dirty: ReadonlyMap<string, FileSystem.WatchEvent>;
}
export interface Library {
  readonly provenance?: readonly Provenance[];
  readonly names?: Map<string, readonly string[]>;
  readonly entries: ReadonlyArray<Entry>;
  readonly cue: ReadonlyArray<CueEntry>;
  readonly owners: Record<string, string | null>;
  readonly errors: ReadonlyArray<string>;
  readonly legacy: ReadonlyArray<string>;
}
interface Parsed {
  readonly id: string;
  readonly version: string;
  readonly fields: Readonly<Record<string, Value>>;
  readonly body: string;
  readonly long: boolean;
  readonly commands: ReadonlyArray<ReadonlyArray<string>>;
  readonly paths: ReadonlyArray<string>;
  readonly writePaths: ReadonlyArray<string>;
  readonly rawErrors: ReadonlyArray<string>;
  readonly mustKnowBefore: boolean;
  readonly name: string | null;
  readonly applies: string | null;
  readonly target: string | null;
  readonly exact: boolean;
  readonly legacy: string | null;
}
export type ParseCache = Map<
  string,
  {
    readonly stamp: string;
    readonly self: string;
    strict?: Parsed | EntryError;
    tolerant?: Parsed | EntryError;
  }
>;
const trim = (v: string) => v.replace(/^[ \t]+|[ \t]+$/gu, "");

const scalar = (value: string, line: number, tolerant = false): Value => {
  if (value === "") return null;
  let out: string;
  if (value.startsWith("'")) {
    out = "";
    let closed = false;
    for (let i = 1; i < value.length; i++) {
      if (value[i] === "'") {
        if (value[i + 1] === "'") {
          out += "'";
          i++;
          continue;
        }
        if (trim(value.slice(i + 1)) !== "")
          throw new EntryError("syntax", "unexpected text after quoted value", line);
        closed = true;
        break;
      }
      out += value[i];
    }
    if (!closed) throw new EntryError("syntax", "unclosed quoted value", line);
  } else if (value.startsWith('"')) {
    try {
      // YAML permits raw tabs. Preserve existing escapes so backslash + raw tab stays invalid.
      const decoded: unknown = JSON.parse(
        value.replace(/\\[\s\S]|\t/gu, (part) => (part === "\t" ? "\\t" : part)),
      );
      if (typeof decoded !== "string") throw new Error("not a string");
      out = decoded;
    } catch {
      throw new EntryError("syntax", "invalid quoted value", line);
    }
  } else {
    if (PLAIN_INVALID.test(value))
      throw new EntryError("syntax", "invalid character in plain value or comment", line);
    if (/[ \t]#/u.test(value))
      throw new EntryError("syntax", "trailing comments are unsupported; quote the value", line);
    const legacy = "*@`%".includes(value[0]!) || /:[ \t]|:$/u.test(value);
    if ("-?:,[]{}#&*!|>'\"%@`".includes(value[0]!) || legacy) {
      if (!(
        tolerant &&
        legacy &&
        !"['\"".includes(value[0]!) &&
        !"-?:,]{}#&!|>".includes(value[0]!)
      ))
        throw new EntryError("syntax", "quote the value", line);
    }
    if (!legacy) {
      if (["~", "null", "Null", "NULL"].includes(value)) return null;
      if (["true", "True", "TRUE", "false", "False", "FALSE"].includes(value))
        return value.toLowerCase() === "true";
      if (NUMBER.test(value)) return 0; // Numeric fields are rejected by the typed header.
    }
    out = value;
  }
  if (CONTROL.test(out) || /[\uD800-\uDFFF]/u.test(out))
    throw new EntryError("syntax", "control character or lone surrogate in value", line);
  return out;
};

const fieldValue = (value: string, line: number, tolerant: boolean): Value => {
  if (!value.startsWith("[")) return scalar(value, line, tolerant);
  if (!value.endsWith("]")) throw new EntryError("syntax", "unclosed flow list", line);
  const inner = value.slice(1, -1);
  if (trim(inner) === "") return [];
  const parts: string[] = [];
  let start = 0,
    quote: string | null = null;
  for (let i = 0; i < inner.length; i++) {
    const c = inner[i]!;
    if (quote !== null) {
      if (quote === '"' && c === "\\") {
        i++;
        continue;
      }
      if (c === quote) {
        if (quote === "'" && inner[i + 1] === "'") {
          i++;
          continue;
        }
        quote = null;
      }
    } else if ((c === "'" || c === '"') && trim(inner.slice(start, i)) === "") quote = c;
    else if ("[]{}".includes(c))
      throw new EntryError("syntax", "nested collections are unsupported", line);
    else if (c === ",") {
      parts.push(trim(inner.slice(start, i)));
      start = i + 1;
    }
  }
  parts.push(trim(inner.slice(start)));
  if (quote !== null || parts.some((p) => p === ""))
    throw new EntryError("syntax", "invalid flow list", line);
  return parts.map((p) => scalar(p, line));
};

const MISSING_FRONT_MATTER = "missing front matter";

const strict = (fileName: string, text: string, version: string, tolerant: boolean): Parsed => {
  text = text.replace(/^\uFEFF/u, "").replace(/\r\n/gu, "\n");
  if (text.includes("\r"))
    throw new EntryError(
      "encoding",
      "bare carriage return",
      text.slice(0, text.indexOf("\r")).split("\n").length,
    );
  const lines = text.split("\n");
  if (lines[0]!.replace(/[ \t]+$/u, "") !== "---")
    throw new EntryError("no_header", MISSING_FRONT_MATTER);
  const end = lines.findIndex((l, i) => i > 0 && l.replace(/[ \t]+$/u, "") === "---");
  if (end < 0) throw new EntryError("no_header", "front matter is not closed");
  const fields = new Map<string, Value>(),
    locations = new Map<string, number>();
  for (let i = 1; i < end; i++) {
    const line = lines[i]!;
    if (CONTROL.test(line)) throw new EntryError("encoding", "control character in header", i + 1);
    if (trim(line) === "") continue;
    if (/^ *#/u.test(line)) {
      if (PLAIN_INVALID.test(line))
        throw new EntryError("syntax", "invalid character in plain value or comment", i + 1);
      continue;
    }
    const m = /^([A-Za-z_][A-Za-z0-9_-]*):(?:[ \t]+(.*))?$/su.exec(line);
    if (m === null) throw new EntryError("syntax", "expected a field at column zero", i + 1);
    const name = m[1]!,
      value = trim(m[2] ?? "");
    if (fields.has(name) && !(tolerant && KEY_FIELDS.includes(name)))
      throw new EntryError("duplicate_field", "repeated field; use a flow list", i + 1, name);
    const parsed = fieldValue(value, i + 1, tolerant);
    if (fields.has(name)) {
      const old = fields.get(name)!;
      fields.set(name, [
        ...(Array.isArray(old) ? old : [old]),
        ...(Array.isArray(parsed) ? parsed : [parsed]),
      ]);
    } else {
      fields.set(name, parsed);
      locations.set(name, i + 1);
    }
  }
  const unknown = [...fields.keys()].filter((k) => !FIELDS.includes(k)).sort();
  if (unknown.length > 0)
    throw new EntryError("unknown_field", `unknown fields: ${unknown.join(", ")}`);
  for (const name of FIELDS) {
    if (!fields.has(name)) continue;
    const value = fields.get(name)!;
    if (value === null || value === "" || (Array.isArray(value) && value.length === 0))
      throw new EntryError("empty_value", "empty field value", locations.get(name), name);
    const values: ReadonlyArray<Value> =
      Array.isArray(value) && KEY_FIELDS.includes(name) ? value : [value];
    for (const item of values) {
      if (item === null || item === "")
        throw new EntryError("empty_value", "empty field value", locations.get(name), name);
      if (name === "must-know-before" ? typeof item !== "boolean" : typeof item !== "string")
        throw new EntryError("wrong_type", "wrong field type", locations.get(name), name);
      if (name === "command" && typeof item === "string" && trim(item) === "")
        throw new EntryError("empty_value", "empty command key", locations.get(name), name);
      if (name === "error" && typeof item === "string" && ERROR_BLANK.test(item))
        throw new EntryError("empty_value", "empty error key", locations.get(name), name);
    }
  }
  const string = (name: string): string | null => {
    const v = fields.get(name);
    return typeof v === "string" ? v : null;
  };
  const values = (name: string): ReadonlyArray<string> => {
    const v = fields.get(name);
    if (typeof v === "string") return [v];
    return Array.isArray(v) ? v.filter((item): item is string => typeof item === "string") : [];
  };
  const id = string("id") ?? fileName.slice(0, -3);
  if (id === "") throw new EntryError("empty_value", "empty entry id", null, "id");
  if ([...id].length > MAX_ID_CHARS)
    throw new EntryError(
      "id_too_long",
      `id is ${[...id].length} characters, over ${MAX_ID_CHARS}`,
      null,
      "id",
    );
  const body = lines
    .slice(end + 1)
    .join("\n")
    .replace(/^[ \t\n]+|[ \t\n]+$/gu, "");
  if (body === "") throw new EntryError("empty_body", "empty body");
  const exact = KEY_FIELDS.some((k) => fields.has(k)),
    cue = fields.has("name") || fields.has("applies");
  if (!exact && !cue)
    throw new EntryError("no_matcher", "no command, path, write-path or error key or Cue fields");
  if (cue && !(fields.has("name") && fields.has("applies")))
    throw new EntryError("cue_incomplete", `no ${fields.has("name") ? "applies" : "name"}`);
  if (fields.get("must-know-before") === true && !exact)
    throw new EntryError("must_know_without_key", "must-know-before needs an exact key");
  return {
    id,
    version,
    fields: Object.fromEntries(fields),
    body,
    long: Buffer.byteLength(body, "utf8") > MAX_ENTRY_BYTES,
    commands: values("command").map((c) => trim(c).split(/[ \t]+/u)),
    paths: values("path"),
    writePaths: values("write-path"),
    rawErrors: values("error"),
    mustKnowBefore: fields.get("must-know-before") === true,
    name: string("name"),
    applies: string("applies"),
    target: string("target"),
    exact,
    legacy: null,
  };
};

/** Pure parsing stays separate from the filesystem-dependent active targets. */
const parseText = (fileName: string, text: string, version: string, tolerant: boolean): Parsed => {
  try {
    return strict(fileName, text, version, false);
  } catch (error) {
    if (!(error instanceof EntryError) || !tolerant) throw error;
    return { ...strict(fileName, text, version, true), legacy: error.message };
  }
};

export const parseBytes = (
  fileName: string,
  raw: Uint8Array,
  version: string,
  tolerant: boolean,
) => {
  try {
    let text: string;
    try {
      text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(raw);
    } catch {
      throw new EntryError("encoding", "not UTF-8");
    }
    return parseText(fileName, text, version, tolerant);
  } catch (error) {
    if (!(error instanceof EntryError)) throw error;
    return error;
  }
};

/** The commit checked out in the repository holding `directory`, read without git. */
export const headCommit = Effect.fn("contextmd.headCommit")(function* (directory: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const read = (p: string) =>
    fs.readFileString(p).pipe(
      Effect.map((t) => t.trim()),
      Effect.option,
    );
  let d = yield* fs.realPath(directory).pipe(Effect.orElseSucceed(() => path.resolve(directory)));
  while (true) {
    let dot = path.join(d, ".git");
    const info = yield* fs.stat(dot).pipe(Effect.option);
    if (Option.isSome(info) && info.value.type === "File") {
      const pointer = yield* read(dot);
      if (Option.isNone(pointer)) return null;
      dot = path.resolve(d, pointer.value.split(":").slice(1).join(":").trim());
    }
    if (Option.isSome(info)) {
      const head = yield* read(path.join(dot, "HEAD"));
      if (Option.isNone(head)) return null;
      if (!head.value.startsWith("ref: ")) return head.value;
      const ref = head.value.slice(5);
      const commondir = yield* read(path.join(dot, "commondir"));
      const common = Option.isSome(commondir) ? path.resolve(dot, commondir.value) : dot;
      for (const root of [dot, common]) {
        const sha = yield* read(path.join(root, ref));
        if (Option.isSome(sha)) return sha.value;
      }
      const packed = yield* read(path.join(common, "packed-refs"));
      if (Option.isSome(packed)) {
        for (const line of packed.value.split("\n")) {
          const [sha, name] = line.split(" ");
          if (name === ref && sha) return sha;
        }
      }
      return null;
    }
    const parent = path.dirname(d);
    if (parent === d) return null;
    d = parent;
  }
});

/**
 * Discover the checkout containing the joined thread directory, never the hook's cwd, and its
 * `library/`. Both paths are canonical.
 */
export const projectLibrary = Effect.fn("contextmd.projectLibrary")(function* (threadDir: string) {
  const home = yield* HostProcess.HomeDirectory;
  const fs = yield* FileSystem.FileSystem,
    path = yield* Path.Path;
  const original = yield* fs.realPath(expandHomePath(threadDir, home)).pipe(Effect.option);
  if (Option.isNone(original)) return null;
  const info = yield* fs.stat(original.value).pipe(Effect.option);
  if (Option.isNone(info) || info.value.type !== "Directory") return null;
  let root = original.value;
  for (let d = original.value; ; d = path.dirname(d)) {
    const dot = yield* fs.stat(path.join(d, ".git")).pipe(Effect.option);
    if (Option.isSome(dot) && (dot.value.type === "File" || dot.value.type === "Directory")) {
      root = d;
      break;
    }
    if (path.dirname(d) === d) break;
  }
  const library = path.join(root, "library"),
    stat = yield* fs.stat(library).pipe(Effect.option);
  return Option.isSome(stat) && stat.value.type === "Directory"
    ? { root, library: yield* fs.realPath(library).pipe(Effect.orElseSucceed(() => library)) }
    : null;
});

export const libraryDir = Effect.fn("contextmd.libraryDir")(function* (threadDir: string) {
  return (yield* projectLibrary(threadDir))?.library ?? null;
});

/** One load returns both matcher views; cached parses never freeze active source or target identity. */
export const load = Effect.fn("contextmd.loadStore")(function* (
  sources: ReadonlyArray<Source | string>,
  cache: ParseCache,
  refresh?: Refresh,
) {
  const home = yield* HostProcess.HomeDirectory;
  const fs = yield* FileSystem.FileSystem,
    path = yield* Path.Path,
    crypto = yield* Digest.Digest;
  const normalized = yield* Effect.forEach(
    sources,
    (s) => {
      const source: Source = typeof s === "string" ? { directory: s, registered: true } : s;
      const real = (p: string) => {
        const lexical = path.resolve(expandHomePath(p, home));
        return fs.realPath(lexical).pipe(Effect.orElseSucceed(() => lexical));
      };
      return Effect.all([
        real(source.directory),
        source.root === undefined ? Effect.undefined : real(source.root),
      ]).pipe(
        Effect.map(([directory, root]) => ({
          ...source,
          directory,
          ...(root === undefined ? {} : { root }),
        })),
      );
    },
    { concurrency: FILE_CONCURRENCY },
  );
  const registered = new Set(normalized.filter((s) => s.registered).map((s) => s.directory));
  const cueRoots = new Set(
    normalized.filter((s) => s.registered && !s.exactOnly).map((s) => s.directory),
  );
  const entries: Entry[] = [],
    cue: CueEntry[] = [],
    owners: Record<string, string | null> = {},
    errors: string[] = [],
    legacy: string[] = [];
  const roots = new Set<string>(),
    exactIds = new Map<string, string>(),
    cueIds = new Map<string, string>();
  const unique = normalized.filter((source) => {
    if (roots.has(source.directory)) return false;
    roots.add(source.directory);
    return true;
  });
  const directories = yield* Effect.forEach(
    unique,
    Effect.fnUntraced(function* (source) {
      const root = source.directory;
      const names = refresh?.names.get(root);
      if (names && refresh) {
        const list = new Set(names);
        for (const [file, event] of refresh.dirty) {
          if (path.dirname(file) !== root) continue;
          if (event._tag === "Remove") list.delete(path.basename(file));
          else list.add(path.basename(file));
        }
        return { type: "directory" as const, source, listed: Option.some([...list]) };
      }
      const info = yield* fs.stat(root).pipe(Effect.option);
      if (Option.isNone(info) || info.value.type !== "Directory") {
        return { type: "missing" as const, source };
      }
      const listed = yield* fs.readDirectory(root).pipe(Effect.option);
      return { type: "directory" as const, source, listed };
    }),
    { concurrency: FILE_CONCURRENCY },
  );
  // Commit reads overlap one cross-directory file pass. Stat and realPath share
  // a turn. Fold in source, then name, order so completion cannot choose a
  // duplicate id or resolve a rejected target.
  const existingRoots = directories.flatMap((directory) =>
    directory.type === "directory" ? [directory.source.directory] : [],
  );
  const jobs = directories.flatMap((directory) => {
    if (directory.type !== "directory" || Option.isNone(directory.listed)) return [];
    const root = directory.source.directory;
    return directory.listed.value
      .filter((name) => name.endsWith(".md") && name.toLowerCase() !== "readme.md")
      .sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)))
      .map((name) => ({ root, name, file: path.join(root, name) }));
  });
  const files = new Set(jobs.map(({ file }) => file));
  for (const file of cache.keys()) {
    if (roots.has(path.dirname(file)) && !files.has(file)) cache.delete(file);
  }
  const [ownerList, loaded] = yield* Effect.all(
    [
      // A commit need not touch the watched directory.
      Effect.forEach(existingRoots, (root) => headCommit(root), { concurrency: FILE_CONCURRENCY }),
      Effect.forEach(
        jobs,
        Effect.fnUntraced(function* ({ root, name, file }) {
          const mode = registered.has(root) ? "tolerant" : "strict";
          let hit = cache.get(file);
          // A symlink can change contents or resolve elsewhere without a watch event.
          if (
            !hit?.[mode] ||
            hit.self !== file ||
            !refresh?.names.has(root) ||
            refresh.dirty.has(file)
          ) {
            const [stat, self] = yield* Effect.all(
              [
                fs.stat(file).pipe(Effect.option),
                fs.realPath(file).pipe(Effect.orElseSucceed(() => file)),
              ],
              { concurrency: 2 },
            );
            if (Option.isNone(stat)) {
              return { type: "error" as const, file, reason: "unreadable" };
            }
            if (stat.value.type !== "File") return null;
            const stamp = `${Option.match(stat.value.mtime, { onNone: () => 0, onSome: (d) => d.getTime() })}:${stat.value.size}:${Option.getOrNull(stat.value.ino)}:${self}`;

            if (hit === undefined || hit.stamp !== stamp) {
              hit = { stamp, self };
              cache.set(file, hit);
            }
          }
          const self = hit.self;
          let result = hit[mode];
          if (result === undefined) {
            const raw = yield* fs.readFile(file).pipe(Effect.option);
            if (Option.isNone(raw)) {
              return { type: "error" as const, file, reason: "unreadable" };
            }
            const version = Hex.encode(yield* crypto.digest(Digest.sha256, raw.value)).slice(0, 12);
            result = parseBytes(name, raw.value, version, mode === "tolerant");
            hit[mode] = result;
          }
          const changelog = name.toLowerCase() === "changes.md";
          if (result instanceof EntryError) {
            if (changelog && result.reason === MISSING_FRONT_MATTER) return null;
            return { type: "error" as const, file, reason: result.message };
          }
          return { type: "entry" as const, file, self, result, changelog };
        }),
        { concurrency: FILE_CONCURRENCY },
      ),
    ],
    { concurrency: "unbounded" },
  );
  const provenance: Provenance[] = [];
  const names = new Map<string, readonly string[]>();
  let ownerIndex = 0;
  let loadedIndex = 0;
  const accepted: Array<(typeof loaded)[number] & { type: "entry"; inlineRoot: string | null }> =
    [];
  for (const directory of directories) {
    const { source } = directory;
    const root = source.directory;
    if (directory.type === "missing") {
      if (source.registered) errors.push(`${root}: not a directory`);
      continue;
    }
    owners[root] = ownerList[ownerIndex] ?? null;
    ownerIndex += 1;
    if (Option.isNone(directory.listed)) {
      errors.push(`${root}: unreadable directory`);
      continue;
    }
    names.set(root, directory.listed.value);
    const exactOnly = registered.has(root) && !cueRoots.has(root);
    // A directory also configured by the user stays trusted when its project copy came first.
    const inlineRoot = registered.has(root) ? null : (source.root ?? root);
    const count = jobs.filter((job) => job.root === root).length;
    for (const item of loaded.slice(loadedIndex, loadedIndex + count)) {
      if (item === null) continue;
      if (item.type === "error") {
        errors.push(`${item.file}: ${item.reason}`);
        continue;
      }
      const { file, result } = item;
      const pureExact = exactOnly && result.name === null && result.applies === null;
      if (!pureExact && result.id.startsWith("agentsmd-")) {
        provenance.push({
          root,
          registered: cueRoots.has(root),
          self: item.self,
          id: result.id,
          doc:
            result.name === null || result.applies === null
              ? null
              : result.name + ": " + result.applies,
        });
      }
      // Append-only history contributes provenance but is not Cue guidance.
      if (item.changelog && !result.exact) continue;
      const isCue = !item.changelog && result.name !== null;
      const prior =
        (result.exact ? exactIds.get(result.id) : undefined) ??
        (isCue ? cueIds.get(result.id) : undefined);
      if (prior !== undefined) {
        errors.push(`${file}: id '${result.id}' already used by ${prior}`);
        continue;
      }
      if (result.exact) exactIds.set(result.id, file);
      if (isCue) cueIds.set(result.id, file);
      accepted.push({
        ...item,
        inlineRoot,
        ...(item.changelog ? { result: { ...result, name: null, applies: null } } : {}),
      });
    }
    loadedIndex += count;
  }
  // Resolve only accepted targets, with the same fresh identity checks as entry files.
  const resolved = yield* Effect.forEach(
    accepted,
    Effect.fnUntraced(function* ({ file, self, result, inlineRoot }) {
      let target: string | null = null;
      if (result.target !== null) {
        const lexical = path.resolve(path.dirname(file), expandHomePath(result.target, home));
        target = yield* fs.realPath(lexical).pipe(Effect.orElseSucceed(() => lexical));
      }
      const common = {
        id: result.id,
        version: result.version,
        text: result.body,
        file,
        self,
        target,
        long: result.long,
        legacy: result.legacy,
      };
      return { result, common, inlineRoot };
    }),
    { concurrency: FILE_CONCURRENCY },
  );
  for (const { result, common, inlineRoot } of resolved) {
    if (result.exact) {
      entries.push({
        ...common,
        inlineRoot,
        commands: result.commands,
        paths: result.paths,
        writePaths: result.writePaths,
        errors: result.rawErrors.map(normalizeError),
        mustKnowBefore: result.mustKnowBefore,
      });
    }
    if (result.name !== null && result.applies !== null) {
      cue.push({ ...common, reviewed: true, name: result.name, applies: result.applies });
    }
    if (result.legacy !== null) legacy.push(`${common.file}: ${result.legacy}`);
  }
  return { entries, cue, owners, errors, legacy, provenance, names } satisfies Library;
});
