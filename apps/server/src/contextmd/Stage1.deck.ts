// oxlint-disable effecttsgo/node-builtin-import -- Synchronous snapshot validation must compare canonical roots and exact UTF-8 digests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { isProcedure, scoreEntry } from "./Cue.ts";
import { invalidWireText } from "./KnowledgeCard.ts";
import type { CueEntry, Library } from "./Store.ts";

export const reviewedDeckId = "deck_51dd81b5f5bab60b";
const approved = {
  live_v1: "89396e8daf8691f0f2bbd7ea01d0f1ab6a002dfe0800ae3b75140d41e835e560",
  live_v2: "f59924aee204b634b7d3bf793f6d74bd806439e6abd5886efd2cf8710a521cc1",
  reviewed_v2: "77327e296b7c6b8e2da4506e466d06023451ab241463fe49397020de911e23c0",
};

export function reviewedManifest(rows: readonly (readonly [string, string])[]) {
  const digest = NodeCrypto.createHash("sha256").update(JSON.stringify(rows)).digest("hex");
  return Object.values(approved).includes(digest)
    ? ({ deck_status: "ok" } as const)
    : ({ deck_status: "mismatch", reason: "digest" } as const);
}

type Deck =
  | { readonly deck_status: "mismatch"; readonly reason: string }
  | { readonly deck_status: "ok"; readonly entries: readonly CueEntry[] };

const mismatch = (reason: string): Deck => ({ deck_status: "mismatch", reason });
const cache = new WeakMap<Library, { source: string; result: Deck }>();

function check(library: Library, source: string): Deck {
  let root: string;
  try {
    root = NodeFS.realpathSync(source);
  } catch {
    return mismatch("missing_root");
  }
  const seen = new Map<string, string>();
  for (const item of library.provenance ?? []) {
    if (!item.registered || item.root !== root || NodePath.dirname(item.self) !== root)
      return mismatch("foreign_root");
    if (seen.has(item.id)) return mismatch("duplicate");
    if (!item.doc) return mismatch("missing_doc");
    seen.set(item.id, item.doc);
  }
  const entries = library.cue
    .filter((e) => isProcedure(e.id))
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  if (seen.size !== 13 || entries.length !== 13) return mismatch("count");
  const rows: [string, string][] = [];
  for (const entry of entries) {
    const { id, doc } = scoreEntry(entry);
    if (invalidWireText(doc) || seen.get(id) !== doc) return mismatch("digest");
    rows.push([id, NodeCrypto.createHash("sha256").update(doc).digest("hex")]);
  }
  const status = reviewedManifest(rows);
  return status.deck_status === "ok" ? { ...status, entries } : status;
}

export function procedures(
  library: Library,
  config: { readonly source: string; readonly deck_id: string },
): Deck {
  if (config.deck_id !== reviewedDeckId) return mismatch("deck_id");
  const old = cache.get(library);
  if (old?.source === config.source) return old.result;
  const result = check(library, config.source);
  cache.set(library, { source: config.source, result });
  return result;
}
