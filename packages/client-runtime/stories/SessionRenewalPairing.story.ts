import { renewalCommitment } from "@t3tools/shared/sessionRenewal";
import { describe, expect, it } from "@effect/vitest";
import * as Layer from "effect/Layer";

import {
  layerStagingRenewal,
  layerUnusableDpopSigner,
  STAGED_SLOT_SECRET,
} from "../testkit/SessionRenewal.ts";
import { expectStep } from "../testkit/story/Actors.ts";
import * as Story from "../testkit/story/Story.ts";

const { Onboarding } = Story;

const sentRenewalCommitment = (ref: ReturnType<typeof Story.Host.define>, sent: boolean) =>
  expectStep(
    `renewal commitment ${sent ? "sent" : "not sent"} to ${ref.environmentId}`,
    (state) => {
      expect(
        state
          .host(ref)
          .httpRequests.some((request) =>
            (request.body ?? "").includes(renewalCommitment(STAGED_SLOT_SECRET)),
          ),
      ).toBe(sent);
    },
  );

// Fork: on a Chromeria host the paired-session renewal store wins over DPoP pairing.
describe("Fork: pairing with the paired-session renewal store", () => {
  it.effect.each([
    {
      name: "a Chromeria host that renews and a device key",
      chromeria: true,
      signer: true,
      credential: "BearerConnectionCredential",
    },
    {
      name: "an upstream host that renews and a device key",
      chromeria: false,
      signer: true,
      credential: "DpopConnectionCredential",
    },
    {
      name: "an upstream host that renews, without a device key",
      chromeria: false,
      signer: false,
      credential: "BearerConnectionCredential",
    },
  ] as const)("pairs with $name as $credential", ({ chromeria, signer, credential }) => {
    const host = Story.Host.define(`env-renewal-${chromeria}-${signer}`, {
      label: "Renewal Host",
      httpBaseUrl: "https://renewal.example.test",
      dpopEnabled: true,
      capabilities: {
        repositoryIdentity: true,
        connectionProbe: true,
        accessTokenRenewal: true,
        ...(chromeria ? { githubIssues: true } : {}),
      },
    });
    return Story.make({
      name: `pairing-renewal-store-${chromeria}-${signer}`,
      hosts: [host],
      extraLayer: signer
        ? layerStagingRenewal
        : Layer.merge(layerStagingRenewal, layerUnusableDpopSigner),
    })(
      Story.Client.pair(host),
      Onboarding.expectStorage(host, { credential: { tag: credential } }),
      sentRenewalCommitment(host, credential === "BearerConnectionCredential"),
    );
  });
});
