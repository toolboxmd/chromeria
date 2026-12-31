import type { AuthRenewalLocalSlot } from "@t3tools/contracts/auth";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SessionRenewal from "../src/authorization/renewal.ts";
import * as ManagedRelay from "../src/relay/managedRelay.ts";

/** The slot secret every staged pairing slot carries; its commitment rides the bearer exchange. */
export const STAGED_SLOT_SECRET = "slot-secret";

// Fork: a paired-session renewal store that stages one fixed slot and renews nothing.
export const layerStagingRenewal = Layer.succeed(
  SessionRenewal.SessionRenewal,
  SessionRenewal.SessionRenewal.of({
    stage: (input) =>
      Effect.succeed({
        ...input,
        epoch: "epoch-1",
        current: STAGED_SLOT_SECRET,
        generation: 0,
        pending: null,
        accessToken: null,
        expiresAt: null,
        renewAfter: null,
      } as AuthRenewalLocalSlot),
    complete: () => Effect.void,
    ensure: () => Effect.succeed({ _tag: "Unsupported" }),
    enrollExisting: () => Effect.void,
    read: () => Effect.succeed({ revision: 0, active: null, provisional: [] }),
  }),
);

// The story runtime always holds a signer; this one cannot sign, like a device without a key.
export const layerUnusableDpopSigner = Layer.succeed(
  ManagedRelay.ManagedRelayDpopSigner,
  ManagedRelay.ManagedRelayDpopSigner.of({
    thumbprint: Effect.fail(
      new ManagedRelay.ManagedRelayDpopKeyLoadError({ keyStore: "indexed-db", cause: "no key" }),
    ),
    createProof: (input) =>
      Effect.fail(
        new ManagedRelay.ManagedRelayDpopProofCreationError({ ...input, cause: "no key" }),
      ),
  }),
);
