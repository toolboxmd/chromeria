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

const { Connection, Onboarding } = Story;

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

  it.effect("redeems key-bound pairDirectly codes with DPoP on a Chromeria host", () => {
    const lanOrigin = "http://192.168.1.44:3773";
    const host = Story.Host.define("env-renewal-pair-directly", {
      label: "Chromeria Direct Host",
      httpBaseUrl: "https://chromeria-direct.example.test",
      aliasOrigins: [lanOrigin],
      dpopEnabled: true,
      capabilities: {
        repositoryIdentity: true,
        connectionProbe: true,
        accessTokenRenewal: true,
        sessionKeyPairing: true,
        githubIssues: true,
      },
    });
    return Story.make({
      name: "pair-directly-chromeria-with-renewal-store",
      initialCloudAccount: { accountId: "account-1" },
      hosts: [host],
      extraLayer: layerStagingRenewal,
    })(
      Story.Relay.linkHost(host, { httpBaseUrl: "https://chromeria-direct.example.test" }),
      Story.Client.registerRelay(host),
      Story.Client.awaitConnected(host, { minGeneration: 1 }),
      Connection.pushDiscovery(host, {
        directEndpoints: [{ httpBaseUrl: lanOrigin, kind: "lan" }],
      }),
      Story.settle(12),
      Onboarding.pairDirectly(host),
      Onboarding.expectRoutes(host, { pairedOverConnect: true }),
      Onboarding.expectStorage(host, {
        credential: {
          connectionId: `bearer:${host.environmentId}:${lanOrigin}`,
          tag: "DpopConnectionCredential",
        },
      }),
      expectStep(`DPoP proof sent on /oauth/token to ${lanOrigin}`, (state) => {
        const directTokenRequests = state
          .host(host)
          .httpRequests.filter((request) => request.url === `${lanOrigin}/oauth/token`);
        expect(directTokenRequests.length).toBeGreaterThan(0);
        expect(directTokenRequests.at(-1)?.headers.dpop).toBeDefined();
      }),
      sentRenewalCommitment(host, false),
    );
  });
});
