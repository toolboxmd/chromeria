import type { PeerGrant } from "@t3tools/contracts/peerAuthority";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import * as Effect from "effect/Effect";
import type * as Atom from "effect/reactivity/Atom";
import type * as EnvironmentRegistry from "../connection/registry.ts";
import {
  type AtomCommandResult,
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "./runtime.ts";

export type PeerGrantPermission =
  | "resourceScope"
  | "onward"
  | "preview"
  | "device"
  | "browserExport"
  | "vault";

export function isPeerGrantPermissionEnabled(grant: PeerGrant, key: PeerGrantPermission) {
  return key === "resourceScope" ? grant.resourceScope === "environment-resources" : grant[key];
}

export function setPeerGrantPermission<G extends PeerGrant>(
  grant: G,
  key: PeerGrantPermission,
  enabled: boolean,
): G {
  if (key === "resourceScope")
    return { ...grant, resourceScope: enabled ? "environment-resources" : "created-work" };
  // The vault follows Browser access, the only way it is used, unless turned off on its own.
  if (key === "preview") return { ...grant, preview: enabled, vault: enabled };
  return { ...grant, [key]: enabled };
}

/** Changes whenever the saved permissions change, so an editor can adopt them without remounting. */
export const peerGrantRevision = (grant: PeerGrant) =>
  `${grant.resourceScope}:${grant.onward}:${grant.preview}:${grant.device}:${grant.browserExport}:${grant.vault}`;

/** Shows `next` at once and saves it; a failed save shows `previous` again. Interruptions stay silent. */
export async function autosavePeerGrant<G, A, E>(input: {
  readonly previous: G;
  readonly next: G;
  readonly show: (grant: G) => void;
  readonly save: (grant: G) => Promise<AtomCommandResult<A, E>>;
  readonly onError: (error: unknown) => void;
}) {
  input.show(input.next);
  const result = await input.save(input.next);
  if (result._tag === "Success") return;
  input.show(input.previous);
  if (!isAtomCommandInterrupted(result)) input.onError(squashAtomCommandFailure(result));
}

export function createPeerGrantState<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry.EnvironmentRegistry | R, E>,
) {
  const list = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "peer-grants:list",
    tag: WS_METHODS.peerGrantsList,
  });
  const update = createEnvironmentRpcCommand(runtime, {
    label: "peer-grants:update",
    tag: WS_METHODS.peerGrantsUpdate,
    onSuccess: (target, registry) =>
      Effect.sync(() => registry.refresh(list({ environmentId: target.environmentId, input: {} }))),
  });
  return { list, update };
}
