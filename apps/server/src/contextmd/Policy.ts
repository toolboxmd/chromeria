import { isProcedure, type CueReply } from "./Cue.ts";
import type { KnowledgeConfig } from "./KnowledgeConfig.ts";
import type { ServingConfig } from "./Select.ts";
import type { CueEntry } from "./Store.ts";

export type Collection = "procedure" | "library" | "runbook";
export type Policy = ReturnType<typeof resolvePolicy>;
export type LegacyThresholds = Pick<ServingConfig, "libraryMinScore" | "libraryInlineMinScore">;

function mismatchReason(reply: CueReply, tuple: KnowledgeConfig["policy"]) {
  if (!tuple) return "policy";
  if (reply.cardMeta?.card_v1 !== true) return "card_v1";
  if (reply.adapter !== tuple.adapter) return "adapter";
  if (reply.backend !== tuple.backend) return "backend";
  if (reply.instruction_sha !== tuple.instruction_sha) return "instruction_sha";
  return null;
}

export function resolvePolicy(
  reply: CueReply,
  legacy: LegacyThresholds = {},
  snapshot?: {
    config: Pick<KnowledgeConfig, "mode" | "policy">;
    cueSet: readonly CueEntry[];
  },
) {
  const servingCards =
    snapshot?.config.mode === "serve" &&
    reply.status === "ok" &&
    snapshot.cueSet.some((e) => e.card);
  const tuple = servingCards ? snapshot.config.policy : null;
  const mismatch = servingCards ? mismatchReason(reply, tuple) : null;
  const calibrated = mismatch ? null : tuple;
  const procedureMinScore = calibrated?.procedure_min ?? reply.threshold ?? Infinity;
  const libraryMinScore =
    calibrated?.library_min ?? Math.max(procedureMinScore, legacy.libraryMinScore ?? 2);
  const runbookMinScore = calibrated?.runbook_min ?? libraryMinScore;
  const libraryInlineMinScore =
    calibrated?.library_inline_min ?? legacy.libraryInlineMinScore ?? 2.5;
  const shortlist = reply.scoredIds && new Set(reply.scoredIds);

  return {
    mismatch,
    policyId: calibrated?.policy_id ?? null,
    collection(entry: CueEntry): Collection {
      // Stage 1 normalizes project cards to Library. Only legacy requests mix untyped entries.
      return entry.card?.type ?? (snapshot || isProcedure(entry.id) ? "procedure" : "library");
    },
    admitted(collection: Collection, id: string) {
      if (
        snapshot &&
        collection !== "procedure" &&
        (!shortlist || reply.cardMeta?.card_v1 !== true)
      )
        return false;
      return shortlist?.has(id) ?? true;
    },
    fire(collection: Collection, score: number) {
      if (!Number.isFinite(score)) return false;
      if (collection === "procedure") return score >= procedureMinScore;
      if (mismatch) return false;
      return score >= (collection === "runbook" ? runbookMinScore : libraryMinScore);
    },
    canInline(collection: Collection, score: number) {
      return (
        collection === "library" &&
        !mismatch &&
        Number.isFinite(score) &&
        score >= libraryInlineMinScore
      );
    },
  };
}
