import {
  SecretProviderId,
  SecretProviderKind,
  SecretRequestError,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  secretRequestAnswerInput,
  secretRequestDisplay,
  secretRequestFailureMessage,
  secretRequestFields,
  secretRequestLink,
  secretRequestReasonParts,
  secretRequestSources,
} from "./secretRequest.ts";

const item = {
  id: TurnItemId.make("turn-item:secret-request:1"),
  threadId: ThreadId.make("thread-1"),
};

describe("secretRequestDisplay", () => {
  it("never offers the form for a request inherited from another thread", () => {
    expect(secretRequestDisplay({ secretStatus: "pending" }, "inherited")).toEqual({
      kind: "pending-elsewhere",
      label: "Waiting for an answer in the original thread",
    });
    expect(secretRequestDisplay({ secretStatus: "saved" }, "inherited")).toMatchObject({
      outcome: "saved",
    });
  });
});

describe("secretRequestAnswerInput", () => {
  const single = { ...item, label: "Webhook secret" };
  it("refuses a blank save and sends the value exactly as typed", () => {
    expect(
      secretRequestAnswerInput(single, { type: "save", values: new Map([["secret", "   "]]) }),
    ).toBeNull();
    expect(
      secretRequestAnswerInput(single, {
        type: "save",
        values: new Map([["secret", " whsec_1 "]]),
      }),
    ).toEqual({
      threadId: item.threadId,
      turnItemId: item.id,
      answer: { type: "save", secret: " whsec_1 " },
    });
    expect(secretRequestAnswerInput(single, { type: "decline" })).toEqual({
      threadId: item.threadId,
      turnItemId: item.id,
      answer: { type: "decline" },
    });
  });

  it("saves every field of a multi-field card together, or not at all", () => {
    const card = {
      ...single,
      fields: [
        { name: "client_id", label: "Client ID" },
        { name: "client_secret", label: "Client secret" },
      ],
    };
    expect(
      secretRequestAnswerInput(card, { type: "save", values: new Map([["client_id", "id-1"]]) }),
    ).toBeNull();
    expect(
      secretRequestAnswerInput(card, {
        type: "save",
        values: new Map([
          ["client_id", " id-1 "],
          ["client_secret", "cs-2"],
          ["stray", "x"],
        ]),
      }),
    ).toEqual({
      threadId: item.threadId,
      turnItemId: item.id,
      answer: { type: "save", secrets: { client_id: " id-1 ", client_secret: "cs-2" } },
    });
  });

  it("leaves an empty optional field out, labels it, and still needs every required field", () => {
    const card = {
      ...single,
      fields: [
        { name: "email", label: "Email", secret: false },
        { name: "password", label: "Password" },
        { name: "host", label: "Host", optional: true },
      ],
    };
    expect(secretRequestFields(card).map((field) => field.label)).toEqual([
      "Email",
      "Password",
      "Host (optional)",
    ]);
    expect(
      secretRequestAnswerInput(card, { type: "save", values: new Map([["host", "h:1"]]) }),
    ).toBeNull();
    expect(
      secretRequestAnswerInput(card, {
        type: "save",
        values: new Map([
          ["email", "a@acme.dev"],
          ["password", "pw"],
          ["host", "  "],
        ]),
      })?.answer,
    ).toEqual({ type: "save", secrets: { email: "a@acme.dev", password: "pw" } });
    expect(
      secretRequestAnswerInput(card, {
        type: "save",
        values: new Map([
          ["email", "a"],
          ["password", "pw"],
          ["host", "h:1"],
        ]),
      })?.answer,
    ).toEqual({ type: "save", secrets: { email: "a", password: "pw", host: "h:1" } });
    // A card of only optional fields still needs one value.
    const allOptional = { ...single, fields: [{ name: "host", label: "Host", optional: true }] };
    expect(secretRequestAnswerInput(allOptional, { type: "save", values: new Map() })).toBeNull();
  });

  it("reads fields named like Object properties from their own values", () => {
    const card = {
      ...single,
      fields: [
        { name: "constructor", label: "Constructor" },
        { name: "tostring", label: "To string" },
      ],
    };
    expect(secretRequestAnswerInput(card, { type: "save", values: new Map() })).toBeNull();
    expect(
      secretRequestAnswerInput(card, {
        type: "save",
        values: new Map([
          ["constructor", "c-1"],
          ["tostring", "t-2"],
        ]),
      })?.answer,
    ).toEqual({ type: "save", secrets: { constructor: "c-1", tostring: "t-2" } });
  });
});

describe("secretRequestLink", () => {
  it.each([
    [
      "Open this link and sign in: https://a.dev/x?s=1. Then paste the code.",
      "https://a.dev/x?s=1",
    ],
    ["Open [https://a.dev/x?s=1](https://a.dev/x?s=1) and sign in.", "https://a.dev/x?s=1"],
    ["Open **https://a.dev/x?s=1** and sign in.", "https://a.dev/x?s=1"],
    ["Open https://a.dev or https://b.dev.", undefined],
    ["Open [https://a.dev](https://b.dev).", undefined],
    ["Paste the code the CLI printed.", undefined],
  ])("finds the one link in a reason: %s", (reason, href) => {
    expect(secretRequestLink({ reason })?.href).toBe(href);
  });
});

describe("secretRequestReasonParts", () => {
  it("keeps balanced parentheses in the link and the trailing punctuation in the reason", () => {
    const url = "https://a.dev/page_(keys)";
    const after = ")".repeat(32_000) + ".";
    expect(secretRequestReasonParts({ url, reason: "Open " + url + after })).toEqual({
      before: "Open ",
      link: { href: url, host: "a.dev" },
      after,
    });
  });

  it("uses the original span when the host or root path normalizes", () => {
    expect(secretRequestReasonParts({ reason: "Go to https://A.dev?state=abc." })).toEqual({
      before: "Go to ",
      link: { href: "https://a.dev/?state=abc", host: "a.dev" },
      after: ".",
    });
    expect(
      secretRequestReasonParts({
        url: "https://a.dev/keys",
        reason:
          "Skip https://a.dev/keys_ and https://a.dev/keys/ for [https://a.dev/keys](https://a.dev/keys).",
      }),
    ).toMatchObject({
      before: "Skip https://a.dev/keys_ and https://a.dev/keys/ for ",
      after: ".",
    });
  });

  it("shows a link once: in place when the reason has it, else after the reason", () => {
    expect(
      secretRequestReasonParts({ reason: "Sign in at https://a.dev/login. Then paste it." }),
    ).toEqual({
      before: "Sign in at ",
      link: { href: "https://a.dev/login", host: "a.dev" },
      after: ". Then paste it.",
    });
    expect(
      secretRequestReasonParts({ url: "https://a.dev", reason: "Open https://a.dev to sign in" }),
    ).toMatchObject({ before: "Open ", after: " to sign in" });
    expect(
      secretRequestReasonParts({ url: "https://a.dev/keys", reason: "to create checkouts " }),
    ).toMatchObject({
      before: "to create checkouts ",
      link: { href: "https://a.dev/keys" },
      after: "",
    });
    expect(
      secretRequestReasonParts({
        url: "https://a.dev",
        reason: "Not https://a.dev-old or https://a.dev.io: open https://a.dev, then paste.",
      }),
    ).toMatchObject({
      before: "Not https://a.dev-old or https://a.dev.io: open ",
      after: ", then paste.",
    });
    expect(
      secretRequestReasonParts({ reason: "Did you open https://a.dev? Paste it." }),
    ).toMatchObject({ before: "Did you open ", after: "? Paste it." });
    expect(
      secretRequestReasonParts({ reason: "Open [keys](https://a.dev/keys) and copy one." }),
    ).toMatchObject({ before: "Open keys (", after: ") and copy one." });
    expect(
      secretRequestReasonParts({
        url: "https://a.dev",
        reason: "Use https://b.dev/?next=https://a.dev",
      }),
    ).toMatchObject({ before: "Use https://b.dev/?next=https://a.dev ", after: "" });
    expect(secretRequestReasonParts({ reason: "Paste the code." })).toEqual({
      before: "Paste the code.",
      link: null,
      after: "",
    });
  });
});

describe("secretRequestFailureMessage", () => {
  it("passes through server errors but hides anything that could echo the payload", () => {
    expect(
      secretRequestFailureMessage(new SecretRequestError({ reason: "already_answered" })),
    ).toBe("This secret request was already answered.");
    expect(secretRequestFailureMessage(new Error('Expected string, got "whsec_1"'))).toBe(
      "Could not answer the request. Try again.",
    );
    expect(secretRequestFailureMessage(undefined)).toBe("Could not answer the request. Try again.");
  });
});

describe("secretRequestSources", () => {
  const onePassword = SecretProviderId.make("1password");
  const providers = {
    [onePassword]: {
      kind: SecretProviderKind.make("one_password"),
      label: "1Password",
      config: { account: "my" },
    },
    [SecretProviderId.make("later")]: {
      kind: SecretProviderKind.make("from_a_newer_build"),
      label: "Later",
      config: {},
    },
  };

  it("answers with a reference only in the provider's syntax", () => {
    const [source] = secretRequestSources({ secretRequestReferences: true }, providers);
    if (source === undefined) throw new Error("expected a source");
    const item = { id: TurnItemId.make("item-1"), threadId: ThreadId.make("thread-1") };
    expect(
      secretRequestAnswerInput(item, {
        type: "reference",
        source,
        reference: " op://vault/item/field ",
      })?.answer,
    ).toEqual({
      type: "reference",
      reference: { provider: onePassword, reference: "op://vault/item/field" },
    });
    expect(
      secretRequestAnswerInput(item, { type: "reference", source, reference: "vault/item" }),
    ).toBeNull();
    for (const fields of [
      [{ name: "token", label: "Token" }],
      [
        { name: "id", label: "ID" },
        { name: "token", label: "Token" },
      ],
    ]) {
      expect(
        secretRequestAnswerInput(
          { ...item, fields },
          {
            type: "reference",
            source,
            reference: "op://vault/item/field",
          },
        ),
      ).toBeNull();
    }
  });
});
