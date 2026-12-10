/**
 * What a failed, uncommitted Color start means for its slot. `retry` is not a refusal, so a
 * replay may get past it; `hold` waits for an instance to become usable again unless another
 * candidate can take the start; `final` can never commit, so without a candidate the round ends.
 */
export type StartRefusal =
  | { readonly type: "retry" }
  | { readonly type: "hold" }
  | { readonly type: "final"; readonly tryFallback: boolean; readonly reason: string };

type Failure = { readonly _tag?: unknown; readonly code?: unknown };

/** The innermost reason in a cause chain; outer dispatch wrappers only name the command. */
function reasonOf(error: unknown): string {
  let reason = "the start was rejected";
  for (let node = error; typeof node === "object" && node !== null;) {
    const { cause, detail, message } = node as {
      cause?: unknown;
      detail?: unknown;
      message?: unknown;
    };
    const own = [cause, detail, message].find(
      (value): value is string => typeof value === "string" && value.trim().length > 0,
    );
    if (own !== undefined) reason = own;
    node = cause;
  }
  return reason.replace(/\.+$/, "");
}

/** `rejected` is whether the command's receipt is rejected, which no replay can undo. */
export function startRefusal(error: unknown, rejected: boolean): StartRefusal {
  const { _tag, code } = (typeof error === "object" && error !== null ? error : {}) as Failure;
  if (
    _tag === "ThreadManagementProviderInstanceDisabledError" ||
    (_tag === "OrchestratorMcpFailure" &&
      (code === "provider_unavailable" || code === "model_unavailable"))
  )
    return { type: "hold" };
  // A malformed candidate stops the slot; it never skips ahead to the next one.
  if (_tag === "OrchestratorMcpFailure" && code === "invalid_request")
    return { type: "final", tryFallback: false, reason: reasonOf(error) };
  if (rejected) return { type: "final", tryFallback: true, reason: reasonOf(error) };
  return { type: "retry" };
}
