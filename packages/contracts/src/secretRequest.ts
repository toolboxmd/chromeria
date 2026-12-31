import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";

import { ThreadId, TrimmedNonEmptyString, TurnItemId } from "./baseSchemas.ts";
import { SecretReference } from "./secretReference.ts";

/** The http(s) page a secret card may open, or null for anything else. */
export function secretRequestPageUrl(value: string): URL | null {
  // React Native's URL has no `canParse`.
  try {
    const url = new URL(value);
    return (url.protocol === "https:" || url.protocol === "http:") && url.host !== "" ? url : null;
  } catch {
    return null;
  }
}

/** A field's name doubles as its file name, so it stays a plain lowercase word. */
export const SecretRequestFieldName = TrimmedNonEmptyString.check(
  Schema.isMaxLength(64),
  Schema.isPattern(/^[a-z0-9_-]+$/),
  // The one key a plain object cannot hold as its own property.
  Schema.makeFilter((name: string) => name !== "__proto__", { expected: "not __proto__" }),
);

/** A typed secret, kept exactly as entered: spaces can be part of a password. */
const SecretValue = Schema.String.check(
  Schema.makeFilter((value: string) => value.trim().length > 0, {
    expected: "a non-blank secret",
  }),
);

/** One input on a secret request card. Carries what is asked, never the value. */
export const SecretRequestField = Schema.Struct({
  name: SecretRequestFieldName,
  label: TrimmedNonEmptyString,
  placeholder: Schema.optional(TrimmedNonEmptyString),
  /** `false` shows what the user types, such as an email. */
  secret: Schema.optional(Schema.Boolean),
  /** May be left empty; the answer and the agent's `files` then leave it out. */
  optional: Schema.optional(Schema.Boolean).annotate({
    description: "true: may be left empty, then missing from `files`.",
  }),
});
export type SecretRequestField = typeof SecretRequestField.Type;

/** The name of the one field a request without `fields` asks for. */
export const SECRET_REQUEST_SINGLE_FIELD_NAME = "secret";

const SecretRequestFieldValues = Schema.Record(SecretRequestFieldName, SecretValue);

const SecretRequestFieldsSave = Schema.Struct({
  type: Schema.Literal("save"),
  secrets: SecretRequestFieldValues,
});

/** Upstream clients name the field values `values`; decoded as `secrets`. */
const UpstreamSecretRequestFieldsSave = Schema.Struct({
  type: Schema.Literal("save"),
  values: SecretRequestFieldValues,
}).pipe(
  Schema.decodeTo(
    SecretRequestFieldsSave,
    SchemaTransformation.transform({
      decode: ({ type, values }) => ({ type, secrets: values }),
      encode: ({ type, secrets }) => ({ type, values: secrets }),
    }),
  ),
);

/**
 * The user's answer to an agent's request for a secret. A card without
 * `fields` is saved with `secret`; a card with `fields` is saved with every
 * required field's value in `secrets`, keyed by name; an optional field left empty is omitted. The server writes the values to
 * private files for the agent; the thread learns only the status.
 */
export const SecretRequestAnswerInput = Schema.Struct({
  threadId: ThreadId,
  turnItemId: TurnItemId,
  answer: Schema.Union([
    Schema.Struct({ type: Schema.Literal("save"), secret: SecretValue }),
    SecretRequestFieldsSave,
    UpstreamSecretRequestFieldsSave,
    Schema.Struct({ type: Schema.Literal("decline") }),
    /** Read once through a configured secret provider; only servers advertising `secretRequestReferences` accept it. */
    Schema.Struct({ type: Schema.Literal("reference"), reference: SecretReference }),
  ]),
});
export type SecretRequestAnswerInput = typeof SecretRequestAnswerInput.Type;

/** A key pasted into the composer, kept out of chat in an owner-only file like a `file` answer. */
export const SecretStorePastedInput = Schema.Union([
  Schema.Struct({
    threadId: ThreadId,
    value: TrimmedNonEmptyString.check(Schema.isMaxLength(4096)),
  }),
  /** Read once through a configured secret provider; only servers advertising `pastedSecretReferences` accept it. */
  Schema.Struct({ threadId: ThreadId, reference: SecretReference }),
]);
export type SecretStorePastedInput = typeof SecretStorePastedInput.Type;

export const SecretStorePastedResult = Schema.Struct({ file: Schema.String });
export type SecretStorePastedResult = typeof SecretStorePastedResult.Type;

/** What the agent reads when its card ends without a secret. */
export const SECRET_REQUEST_UNSAVED_NOTE = {
  declined:
    "The user declined. Don't ask for it in chat or another way; say what's blocked and go on without it.",
  cancelled:
    "The card closed with the run. Ask again with a new clientRequestId only if the secret is still needed.",
  timed_out:
    "No answer in time. Don't ask in chat; ask again with a new clientRequestId only if it is still needed.",
} as const;

/**
 * What the agent reads with a saved file. `sudo -S` reads the file only after pam_fprintd gives up,
 * and its prompt stays in the command's output.
 */
export const SECRET_FILE_NOTE =
  "If this is for `sudo -S`: first run `grep -r pam_fprintd /etc/pam.d; fprintd-list $USER` on its own, where sudo will run. If sudo uses pam_fprintd and a finger is enrolled, call `send_to_user` before each sudo: touch the fingerprint reader, or wait 30 seconds for the password to be used.";

const SECRET_REQUEST_FAILURE_MESSAGES = {
  load_failed: "Could not load the secret request.",
  not_found: "This secret request no longer exists.",
  already_answered: "This secret request was already answered.",
  agent_stopped: "The agent that asked has stopped, so this secret can't be used.",
  fields_mismatch: "Fill in every required field of this request.",
  store_failed: "Could not store the secret.",
  reference_unreadable: "Could not read the secret from the secret provider.",
  record_failed: "Saved the secret, but could not update the request.",
  invalid_ref: "That secretRef is not valid.",
  read_failed: "Could not read the secret.",
  ref_unavailable:
    "That secretRef was already used or does not exist. Ask the user again with request_secret.",
  ref_expired: "That secretRef expired. Ask the user again with request_secret.",
  consume_failed: "Could not use that secretRef. Try again.",
} as const;

export const SecretRequestFailureReason = Schema.Literals(
  Object.keys(SECRET_REQUEST_FAILURE_MESSAGES) as Array<
    keyof typeof SECRET_REQUEST_FAILURE_MESSAGES
  >,
);
export type SecretRequestFailureReason = typeof SecretRequestFailureReason.Type;

export class SecretRequestError extends Schema.TaggedError<SecretRequestError>()(
  "SecretRequestError",
  {
    reason: SecretRequestFailureReason,
    /** The secret provider a `reference_unreadable` answer named. */
    provider: Schema.optionalKey(Schema.String),
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {
  override get message(): string {
    if (this.reason === "reference_unreadable" && this.provider !== undefined) {
      return `Could not read the secret from the secret provider "${this.provider}". Unlock it and try again, or enter the value.`;
    }
    return SECRET_REQUEST_FAILURE_MESSAGES[this.reason];
  }
}
