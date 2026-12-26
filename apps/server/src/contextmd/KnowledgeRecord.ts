// oxlint-disable effecttsgo/node-builtin-import -- Synchronous background reconciler uses bigint inode stamps and Git object identities.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as DateTime from "effect/DateTime";
import { parseDocument, isMap } from "yaml";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { cardFields } from "./KnowledgeCard.ts";
import { MAX_ENTRY_BYTES, EntryError, parseBytes } from "./Store.ts";
import { casefold, compare, SPACE, splitlines, strip, UNASSIGNED } from "./Unicode.ts";

const digest = (text: string | Uint8Array) =>
  NodeCrypto.createHash("sha256").update(text).digest("hex");
const join = (...parts: string[]) => parts.filter(Boolean).join("\n");
const front = /^---[ \t]*\r?\n(.*?)\r?\n---[ \t]*(?:\r?\n|$)/su;
const h1 = new RegExp(`(?:^|(?<=\\n))#[${SPACE}]+([^\\n]+)`, "u");
const heading = new RegExp(`^ {0,3}(#{1,6})[${SPACE}]+([^\\n]+)`, "u");
const space = new RegExp(`[${SPACE}]`, "u");

// Date loses both the source offset and sub-millisecond precision. Keep
// PyYAML's distinction between a date and a midnight datetime, even in repr.
const timestamp =
  /^(\d{4})-(\d\d?)-(\d\d?)(?:(?<=-\d\d-\d\d)|(?:[Tt]|[ \t]+)(\d\d?):(\d\d):(\d\d)(?:\.(\d*))?(?:[ \t]*(Z|([+-])(\d\d?)(?::(\d\d))?))?)$/u;
const two = (n: number) => String(n).padStart(2, "0");

class Timestamp {
  readonly text: string;
  readonly repr: string;

  constructor(source: string) {
    const [, year, month, day, hour, minute, second, fraction = "", zone, sign, zh, zm] =
      timestamp.exec(source)!;
    const date = `${year}-${two(Number(month))}-${two(Number(day))}`;
    if (!Number(year) || DateTime.formatIsoDateUtc(DateTime.makeUnsafe(date)) !== date)
      throw new Error("invalid date");
    const parts = [year, month, day].map(Number);
    if (!hour) {
      this.text = date;
      this.repr = `datetime.date(${parts.join(", ")})`;
      return;
    }
    const micros = Number(fraction.slice(0, 6).padEnd(6, "0"));
    const offset = Number(zh ?? 0) * 60 + Number(zm ?? 0);
    if (Number(hour) > 23 || Number(minute) > 59 || Number(second) > 59 || offset >= 1440)
      throw new Error("invalid time");
    parts.push(Number(hour), Number(minute));
    if (Number(second) || micros) parts.push(Number(second));
    if (micros) parts.push(micros);
    let text = `${date} ${two(Number(hour))}:${minute}:${second}`;
    if (micros) text += "." + String(micros).padStart(6, "0");
    let tz = "";
    if (zone) {
      const negative = sign === "-" && offset > 0;
      text += `${negative ? "-" : "+"}${two(Math.floor(offset / 60))}:${two(offset % 60)}`;
      const delta = negative
        ? `days=-1, seconds=${(1440 - offset) * 60}`
        : `seconds=${offset * 60}`;
      tz = ", tzinfo=datetime.timezone" + (offset ? `(datetime.timedelta(${delta}))` : ".utc");
    }
    this.text = text;
    this.repr = `datetime.datetime(${parts.join(", ")}${tz})`;
  }
}

// PyYAML adds seconds first with exact integer weights. Order and precision affect indexed text.
function sexagesimalFloat(source: string) {
  let value = 0;
  let base = 1n;
  for (const part of source.replaceAll(/[-+_]/gu, "").split(":").reverse()) {
    value += Number(part) * Number(base);
    base *= 60n;
  }
  return source.startsWith("-") ? -value : value;
}

function metadata(header: string): Map<unknown, unknown> | null {
  try {
    const doc = parseDocument(header, {
      version: "1.1",
      uniqueKeys: false,
      intAsBigInt: true,
      // PyYAML accepts yes/no and on/off, but not single-letter y/n.
      customTags: (tags) =>
        tags.map((tag) => {
          if (typeof tag === "string" || !tag.test) return tag;
          if (tag.tag.endsWith(":timestamp"))
            return { ...tag, test: timestamp, resolve: (source: string) => new Timestamp(source) };
          if (tag.tag.endsWith(":bool"))
            return { ...tag, test: new RegExp(`^(?![YyNn]$)${tag.test.source}`, "u") };
          // PyYAML requires a nonzero first digit for sexagesimal integers, not floats.
          if (tag.tag.endsWith(":int") && tag.format === "TIME")
            return { ...tag, test: /^[-+]?[1-9][0-9_]*(?::[0-5]?[0-9])+$/u };
          if (tag.tag.endsWith(":int") && !tag.format)
            return { ...tag, test: /^[-+]?(?:0|[1-9][0-9_]*)$/u };
          if (tag.tag.endsWith(":float") && tag.format === "TIME")
            return { ...tag, resolve: sexagesimalFloat };
          if (tag.tag.endsWith(":float") && tag.format === "EXP")
            return {
              ...tag,
              test: /^(?:[-+]?[0-9][0-9_]*\.[0-9_]*|\.[0-9][0-9_]*)[eE][-+][0-9]+$/u,
            };
          if (tag.tag.endsWith(":float") && tag.test.test("1.0"))
            return { ...tag, test: /^(?:[-+]?[0-9][0-9_]*\.[0-9_]*|\.[0-9][0-9_]*)$/u };
          return tag;
        }),
    });
    if (!isMap(doc.contents) || doc.errors.length || doc.warnings.length) return null;
    return doc.toJS({ mapAsMap: true });
  } catch {
    return null;
  }
}

const nonprintable = new RegExp(`[\\p{C}\\p{Z}${UNASSIGNED}]`, "u");

function quoted(text: string) {
  const quote = text.includes("'") && !text.includes('"') ? '"' : "'";
  let out = quote;
  for (const c of text) {
    if (c === quote || c === "\\") out += "\\" + c;
    else if (c === "\n") out += "\\n";
    else if (c === "\r") out += "\\r";
    else if (c === "\t") out += "\\t";
    else if (c !== " " && nonprintable.test(c)) {
      const hex = c.codePointAt(0)!.toString(16);
      out +=
        hex.length <= 2
          ? "\\x" + hex.padStart(2, "0")
          : hex.length <= 4
            ? "\\u" + hex.padStart(4, "0")
            : "\\U" + hex.padStart(8, "0");
    } else out += c;
  }
  return out + quote;
}

function scalar(value: unknown, parents?: Set<unknown>): string {
  if (value === null) return "None";
  if (typeof value === "boolean") return value ? "True" : "False";
  if (typeof value === "string") return parents ? quoted(value) : value;
  if (value instanceof Timestamp) return parents ? value.repr : value.text;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) return Number.isNaN(value) ? "nan" : value < 0 ? "-inf" : "inf";
    if (Object.is(value, -0)) return "-0.0";
    if (Math.abs(value) >= 1e16 || (value !== 0 && Math.abs(value) < 1e-4))
      return value.toExponential().replace(/e-(\d)$/u, "e-0$1");
    if (Number.isInteger(value)) return String(value) + ".0";
  }
  if (Array.isArray(value) || value instanceof Map) {
    const stack = parents ?? new Set<unknown>();
    if (stack.has(value)) return Array.isArray(value) ? "[...]" : "{...}";
    stack.add(value);
    const repr = (item: unknown) => scalar(item, stack);
    const text = Array.isArray(value)
      ? `[${value.map(repr).join(", ")}]`
      : `{${Array.from(value, ([k, v]) => `${repr(k)}: ${repr(v)}`).join(", ")}}`;
    stack.delete(value);
    return text;
  }
  return String(value);
}

function authoredApplies(value: unknown) {
  const values = Array.isArray(value) ? value : [value];
  return (
    values.length > 0 && values.every((item) => typeof item === "string" && strip(item) !== "")
  );
}

export interface Passage {
  readonly section: string | undefined;
  readonly ix: number;
  readonly title: string;
  readonly header: string;
  readonly body: string;
  readonly text: string;
  readonly text_sha: string;
  readonly header_sha: string;
  readonly start: number;
  readonly end: number;
}

function passages(title: string, routing: string, body: string, offset: number) {
  const clipped = Array.from(title).slice(0, 1149).join("");
  const room = Math.max(0, 1149 - Array.from(clipped).length - Number(Boolean(clipped)));
  let oversized = title !== clipped;
  const path = new Map<number, string>();
  const out: Passage[] = [];
  let buf: string[] = [];
  const positions: number[] = [];
  function flush(empty = false) {
    const hd = [...path.values()].filter((s) => s !== title).join(" > ");
    const headers = [join(routing, hd), hd].map((text) => Array.from(text).slice(0, room).join(""));
    let first = 0;
    while (first < buf.length && space.test(buf[first]!)) first++;
    while (buf.length > first && space.test(buf.at(-1)!)) buf.pop();
    while (empty || first < buf.length) {
      const header = headers[Number(out.length !== 0)]!;
      if (header !== (out.length ? hd : join(routing, hd))) oversized = true;
      const cap = 1199 - Array.from(join(clipped, header)).length;
      let end = Math.min(first + cap, buf.length);
      if (end < buf.length) {
        const lo = first + Math.floor(cap / 2);
        // The delimiter's first point stays on the left, even for ". " and double LF.
        for (const sep of ["\n\n", "\n", ". ", " "]) {
          let k = end - sep.length;
          while (k >= lo && !(buf[k] === sep[0] && (sep.length === 1 || buf[k + 1] === sep[1])))
            k--;
          if (k >= lo) {
            end = k + 1;
            break;
          }
        }
      }
      let last = end;
      while (last > first && space.test(buf[last - 1]!)) last--;
      const chunk = buf.slice(first, last).join("");
      const text = join(clipped, header, chunk);
      out.push({
        section: [...path.values()].at(-1),
        ix: out.length,
        title: clipped,
        header,
        body: chunk,
        text,
        text_sha: digest(text),
        header_sha: digest(header),
        start: positions[first] ?? offset,
        end: last === 0 ? offset : positions[last - 1]! + 1,
      });
      if (empty) break;
      first = end;
      while (first < buf.length && space.test(buf[first]!)) first++;
    }
    buf = [];
    positions.length = 0;
  }
  let fence: string | undefined;
  let unit = 0,
    point = offset;
  for (const line of splitlines(body)) {
    const marker = /^ {0,3}(`{3,}|~{3,})/u.exec(line)?.[1];
    if (marker) {
      if (!fence) fence = marker;
      else if (marker.startsWith(fence)) fence = undefined;
    }
    const match = !fence && heading.exec(line);
    if (match) {
      flush();
      const depth = match[1]!.length;
      for (const key of path.keys()) if (key >= depth) path.delete(key);
      path.set(depth, strip(match[2]!));
      point += Array.from(line).length;
    } else {
      for (const c of line) {
        positions.push(point++);
        buf.push(c);
      }
      positions.push(point);
      buf.push("\n");
    }
    unit += line.length;
    const separator = body.startsWith("\r\n", unit) ? 2 : 1;
    unit += separator;
    point += separator;
  }
  flush();
  if (!out.length) {
    path.clear();
    flush(true);
  }
  return { passages: out, oversized };
}

export interface KnowledgeRecord {
  readonly source: string;
  readonly rel_path: string;
  readonly blob_sha: string;
  readonly sha256: string;
  readonly canonical_id: string;
  readonly wire_id: string;
  readonly version12: string;
  readonly retrieval_title: string;
  readonly card_title: string;
  readonly card_applies: string;
  readonly reviewed: boolean;
  readonly displayApplies: string;
  readonly card: ReturnType<typeof cardFields>;
  readonly file: string;
  readonly self: string;
  readonly long: boolean;
  readonly target: string | null;
  readonly bytes: number;
  readonly body_bytes: number;
  readonly text: string;
  readonly front_matter: "none" | "ok" | "lint";
  readonly lint: string | null;
  readonly passages: readonly Passage[];
}

export function knowledgeRecord(
  source: string,
  rel_path: string,
  raw: Uint8Array,
  root = "",
  self = "",
  home = "",
): KnowledgeRecord | null {
  const file = NodePath.join(root, rel_path);
  const name = NodePath.basename(file);
  const stem = NodePath.basename(name, ".md");
  const collection = source.startsWith("project:")
    ? `project:${casefold(NodePath.basename(NodePath.dirname(root)))
        .replace(/[^a-z0-9]+/gu, "-")
        .replace(/^-|-$/gu, "")}-${source.slice(8)}`
    : source;
  const canonical_id = `${collection}/${rel_path}`;
  const sha256 = digest(raw);
  const version12 = sha256.slice(0, 12);
  const md = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(raw);
  const m = front.exec(md);
  const meta = m ? metadata(m[1]!) : null;
  const body = md.slice(m?.[0].length ?? 0);
  const field = (key: string) => {
    const value: unknown = meta?.get(key);
    return value == null
      ? ""
      : Array.isArray(value)
        ? value.map((item) => scalar(item)).join(", ")
        : strip(scalar(value));
  };
  const parsed = parseBytes(name, raw, version12, source === "library");
  const legacy = parsed instanceof EntryError ? null : parsed;
  const wire_id =
    source === "runbook" || casefold(name) === "readme.md"
      ? canonical_id
      : (legacy?.id ?? (field("id") || stem));
  if ([wire_id, stem, field("id"), legacy?.id].some((id) => id?.startsWith("agentsmd-")))
    return null;
  const target = legacy?.target ?? field("target");
  const retrieval_title =
    field("title") || field("name") || strip(h1.exec(body)?.[1] ?? "") || stem.replaceAll("-", " ");
  const routing = join(field("applies"), field("description"), field("command"));
  const parts = passages(retrieval_title, routing, body, Array.from(m?.[0] ?? "").length);
  const card = cardFields(md, stem);
  const text = legacy?.body ?? strip(body);
  const body_bytes = Buffer.byteLength(text);
  return {
    source,
    rel_path,
    canonical_id,
    wire_id,
    sha256,
    version12,
    blob_sha: NodeCrypto.createHash("sha1")
      .update(`blob ${raw.byteLength}\0`)
      .update(raw)
      .digest("hex"),
    retrieval_title,
    card,
    card_title: card.card_title,
    card_applies: card.card_applies,
    displayApplies: field("applies"),
    reviewed: authoredApplies(meta?.get("applies")),
    file,
    self: self || file,
    target: target ? NodePath.resolve(NodePath.dirname(file), expandHomePath(target, home)) : null,
    bytes: raw.byteLength,
    body_bytes,
    text,
    long: source === "runbook" || body_bytes > MAX_ENTRY_BYTES,
    front_matter: m ? (meta ? "ok" : "lint") : "none",
    lint:
      [m && !meta ? "front_matter" : "", parts.oversized ? "oversized_heading" : ""]
        .filter(Boolean)
        .join(",") || null,
    passages: parts.passages,
  };
}

export interface KnowledgeSource {
  readonly name: "library" | "runbook" | "project";
  readonly root: string;
  readonly recursive: boolean;
}

// Source-specific metadata cannot be shared when a project lives under a Runbook.
export function walkKey(source: string, file: string) {
  return source + "\0" + file;
}

export interface WalkFile {
  readonly lexicalTarget?: string;
  readonly stamp: { readonly mtime_ns: bigint; readonly size: bigint; readonly ino: bigint };
  readonly record: KnowledgeRecord | null;
  readonly lint?: string;
}

export function real(file: string) {
  try {
    return NodeFS.realpathSync(file);
  } catch {
    return file;
  }
}

function inside(root: string, file: string) {
  const relative = NodePath.relative(root, file);
  return (
    relative !== ".." && !relative.startsWith(".." + NodePath.sep) && !NodePath.isAbsolute(relative)
  );
}

function eligible(relative: string, recursive: boolean) {
  const segments = relative.split("/");
  const name = segments.pop()!;
  return (
    (recursive || !segments.length) &&
    !segments.some(
      (segment) => segment.startsWith(".") || segment === "archive" || segment === "_archive",
    ) &&
    name.endsWith(".md") &&
    casefold(name) !== "changes.md"
  );
}

function readRecord(
  source: string,
  root: string,
  file: string,
  previous: WalkFile | undefined,
  home: string,
): WalkFile | undefined {
  const stat = NodeFS.lstatSync(file, { bigint: true, throwIfNoEntry: false });
  if (!stat?.isFile()) return;
  const stamp = { mtime_ns: stat.mtimeNs, size: stat.size, ino: stat.ino };
  if (stat.size > 1048576n) return { stamp, record: null, lint: "too_large" };
  const self = NodeFS.realpathSync(file);
  if (!inside(root, self)) return;
  if (
    previous &&
    previous.stamp.mtime_ns === stamp.mtime_ns &&
    previous.stamp.size === stamp.size &&
    previous.stamp.ino === stamp.ino
  )
    return previous;
  const bytes = NodeFS.readFileSync(self);
  if (previous?.record && digest(bytes) === previous.record.sha256) return { ...previous, stamp };
  const record = knowledgeRecord(
    source,
    NodePath.relative(root, file).split(NodePath.sep).join("/"),
    bytes,
    root,
    self,
    home,
  );
  if (!record) return { stamp, record: null, lint: "reserved_namespace" };
  if (Array.from(record.wire_id).length > 120) return { stamp, record: null, lint: "id_too_long" };
  return record.target ? { stamp, record, lexicalTarget: record.target } : { stamp, record };
}

export function walkKnowledge(
  sources: readonly KnowledgeSource[],
  previous: ReadonlyMap<string, WalkFile> = new Map(),
  changed?: ReadonlySet<string>,
  home = "",
) {
  const files = new Map<string, WalkFile>();
  const records: KnowledgeRecord[] = [];
  const lint: string[] = [];
  const roots = sources.map((s) => ({
    ...s,
    root: real(NodePath.resolve(expandHomePath(s.root, home))),
  }));
  const registered = new Set(roots.filter((s) => s.name !== "project").map((s) => s.root));
  const visited = new Set<string>();
  const globals = new Set<string>();
  for (const { root, name, recursive } of roots) {
    if (visited.has(root) || (name === "project" && registered.has(root))) continue;
    visited.add(root);
    const source = name === "project" ? `project:${digest(root).slice(0, 12)}` : name;
    // Separate projects are never in the same scope and cannot shadow each other.
    const ids = name === "project" ? new Set<string>() : globals;
    const prefix = walkKey(source, "");
    const priorPaths = [...previous.keys()]
      .filter((k) => k.startsWith(prefix))
      .map((k) => k.slice(prefix.length));
    const deep = name === "runbook" && recursive;
    const candidates = new Set<string>();
    const add = (file: string) => {
      const rel = NodePath.relative(root, file).split(NodePath.sep).join("/");
      if (inside(root, file) && eligible(rel, deep)) candidates.add(file);
    };
    const list = (directory: string) => {
      try {
        for (const entry of NodeFS.readdirSync(directory, { withFileTypes: true })) {
          const file = NodePath.join(directory, entry.name);
          if (entry.isFile()) add(file);
          else if (
            deep &&
            entry.isDirectory() &&
            !entry.name.startsWith(".") &&
            !["archive", "_archive"].includes(entry.name)
          )
            list(file);
        }
      } catch {
        lint.push(`${directory}: unreadable`);
      }
    };
    const delta = changed && [...changed].filter((file) => inside(root, file));
    // A rename or directory event may stand for arbitrarily many descendants.
    const reconcile =
      !delta ||
      delta.some(
        (file) =>
          !file.endsWith(".md") ||
          priorPaths.some((path) => path.startsWith(file + NodePath.sep)) ||
          NodeFS.lstatSync(file, { throwIfNoEntry: false })?.isDirectory(),
      );
    if (reconcile) list(root);
    else {
      for (const file of priorPaths) add(file);
      for (const file of delta) add(file);
    }
    for (const file of [...candidates].sort(compare)) {
      let item: WalkFile | undefined;
      const key = walkKey(source, file);
      const prior = previous.get(key);
      try {
        item =
          !reconcile && prior && !changed?.has(file)
            ? prior
            : readRecord(source, root, file, prior, home);
      } catch {
        lint.push(`${file}: unreadable`);
      }
      if (!item) continue;
      // Even unchanged files can name an alias outside every watched directory.
      if (item.lexicalTarget && item.record) {
        const target = real(item.lexicalTarget);
        if (target !== item.record.target) item = { ...item, record: { ...item.record, target } };
      }
      files.set(key, item);
      const record = item.record;
      if (item.lint || record?.lint) lint.push(`${file}: ${item.lint ?? record?.lint}`);
      if (!record) continue;
      if (ids.has(record.wire_id)) {
        lint.push(`${file}: id_collision`);
        continue;
      }
      ids.add(record.wire_id);
      records.push(record);
    }
  }
  return { files, records, lint };
}
