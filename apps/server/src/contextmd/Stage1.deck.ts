// oxlint-disable effecttsgo/node-builtin-import -- Synchronous snapshot validation must compare canonical roots and exact UTF-8 digests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import { isProcedure, scoreEntry } from "./Cue.ts";
import { invalidWireText } from "./KnowledgeCard.ts";
import type { CueEntry, Library } from "./Store.ts";

export const reviewedDeckId = "deck_51dd81b5f5bab60b";
export const manifest = [
  ["agentsmd-code-review", "acd19a01349c4a67f4f72a9e2e773ea2424280ce1172dfdd4c66d124f55e7652"],
  ["agentsmd-diagnosis", "df7dbc74b9a01abb678ad1092456429cad5bf88f7cc6468c2d9475e43badaf14"],
  ["agentsmd-elon-method", "133ac12910162924517bc966f23308519ddd599d9b243308d1cc317dacc0287b"],
  ["agentsmd-finalization", "ca7dd7baa92af921b7e3b5733e180cd96bcea63a30be5e7dd4ef4f422b17f4f7"],
  ["agentsmd-grilling", "d44af593c68166aaaee69013a821fa532fc6096b3f763c8596c77d996a5b155c"],
  [
    "agentsmd-project-direction",
    "6447bc0153960f6c8f70906ec5bc9c038b437df29a6b8214c67fcae2ebe84657",
  ],
  ["agentsmd-prototype", "59b4720e95acc6bcac67580b0ee13381fda1ea27c9937ddfecc2b65add4a33d9"],
  ["agentsmd-reconciliation", "dc7f8724a1713054294530de85e9ec478a33ea8ec08d461af0862de15d778bcb"],
  ["agentsmd-reflection", "9518c8a1431f77955d4b6b05630667f6839f0e831b1be414cdcccd997966ae57"],
  ["agentsmd-research", "71d9ae4bc4190f9692e3eb94758d6f4053c9fb0b2940efd20d5da83fb4a33353"],
  ["agentsmd-software-design", "33ff6b87e2973c95d4b300efc685542ea1a831afec60c70871610a616d2b142b"],
  ["agentsmd-specify", "502efd2f7b4d34addbb234eeca8979258f5ed80a1e507f79c611af316c3de5bf"],
  ["agentsmd-wayfinder", "cd6cb28cf198a9694f898bcbecfdfeff904c9f446c12486c03656c1064bf3fc3"],
] as const;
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
  const cue = library.cue.filter((e) => isProcedure(e.id));
  if (seen.size !== manifest.length || cue.length !== manifest.length) return mismatch("count");
  const entries: CueEntry[] = [];
  for (const [id, digest] of manifest) {
    const entry = cue.find((e) => e.id === id);
    if (!entry) return mismatch("missing");
    const { doc } = scoreEntry(entry);
    if (
      invalidWireText(doc) ||
      seen.get(id) !== doc ||
      NodeCrypto.createHash("sha256").update(doc).digest("hex") !== digest
    )
      return mismatch("digest");
    entries.push(entry);
  }
  return { deck_status: "ok", entries };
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
