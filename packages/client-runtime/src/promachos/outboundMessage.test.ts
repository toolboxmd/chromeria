import { expect, it } from "vite-plus/test";
import { TurnItemId } from "@t3tools/contracts/baseSchemas";
import {
  OutboundMessageError,
  type OutboundMailFields,
  type OutboundMessage,
} from "@t3tools/contracts/outboundMessage";
import {
  createOutboundMailDraft,
  outboundMessageDisplay,
  type OutboundMailResult,
} from "./items.ts";

const base = {
  channel: "mail",
  revision: 1,
  chips: [],
  envelope: {
    from: "a@example.org",
    to: "b@example.org",
    cc: "",
    replyToMessageId: null,
    subject: "Lunch",
    body: "Today?",
    attachments: [],
  },
} as const;
it.each([
  [{ ...base, status: "draft" }, true, false, "Draft"],
  [{ ...base, status: "failed", error: "Unknown outcome" }, true, false, "Failed"],
  [{ ...base, status: "sending", claimed: false }, false, false, "Sending"],
  [{ ...base, status: "sent", messageId: "sent-1" }, false, true, "Sent"],
  [{ ...base, status: "discarded" }, false, true, "Discarded"],
  [{ ...base, status: "replaced", replacedBy: TurnItemId.make("next") }, false, true, "Replaced"],
] satisfies Array<[OutboundMessage, boolean, boolean, string]>)(
  "displays %o",
  (message, editable, collapsed, label) => {
    expect(outboundMessageDisplay(message)).toEqual({
      editable,
      collapsed,
      label,
      summary: `Mail · ${label} · b@example.org`,
      error: message.status === "failed" ? message.error : null,
    });
  },
);

const draft: OutboundMessage = { ...base, status: "draft" };
const fields = (body: string): OutboundMailFields => ({
  to: "b@example.org",
  subject: "Lunch",
  body,
  attachmentIds: [],
});
const saved = (revision: number, body: string, status = "draft" as const): OutboundMessage => ({
  ...base,
  status,
  revision,
  envelope: { ...base.envelope, body },
});

function harness(initial: OutboundMessage = draft) {
  const calls: Array<{ kind: string; revision: number; value: OutboundMailFields | string }> = [];
  const answers: Array<(result: OutboundMailResult) => void> = [];
  const timers: Array<() => void> = [];
  const call = (kind: string) => (revision: number, value: OutboundMailFields | string) =>
    new Promise<OutboundMessage>((resolve, reject) => {
      calls.push({ kind, revision, value });
      answers.push((result) =>
        result.ok
          ? resolve(result.message)
          : reject(
              result.failure.kind === "unavailable"
                ? new Error(result.failure.message)
                : new OutboundMessageError({ code: "conflict", message: result.failure.message }),
            ),
      );
    });
  const mail = createOutboundMailDraft({
    initial,
    transport: { edit: call("edit"), send: call("send"), chip: call("chip") },
    onChange: () => undefined,
    schedule: (run) => {
      timers.push(run);
      return () => timers.splice(timers.indexOf(run), 1);
    },
  });
  // The draft chains each RPC behind the previous one; a few microtasks let a chained call start.
  const settle = async () => {
    for (const _ of [1, 2, 3, 4, 5]) await Promise.resolve();
  };
  const flushTimers = async () => {
    for (const run of timers.splice(0)) run();
    await settle();
  };
  const answer = async (result: OutboundMailResult) => {
    await settle();
    answers.shift()!(result);
    await settle();
  };
  return { mail, calls, flushTimers, answer };
}

it("coalesces edits into one save and serializes the next on the answered revision", async () => {
  const { mail, calls, flushTimers, answer } = harness();
  mail.edit(fields("Today at 1?"));
  mail.edit(fields("Today at 12?"));
  await flushTimers();
  expect(calls).toEqual([{ kind: "edit", revision: 1, value: fields("Today at 12?") }]);
  mail.edit(fields("Today at noon?"));
  await flushTimers();
  expect(calls).toHaveLength(1);
  await answer({ ok: true, message: saved(2, "Today at 12?") });
  expect(calls[1]).toEqual({ kind: "edit", revision: 2, value: fields("Today at noon?") });
  await answer({ ok: true, message: saved(3, "Today at noon?") });
  expect(mail.state()).toMatchObject({ unsaved: false, saving: false, conflict: false });
});

it("keeps local edits on a conflict and saves the next edit over the newest revision", async () => {
  const { mail, calls, flushTimers, answer } = harness();
  mail.edit(fields("Mine"));
  await flushTimers();
  mail.receive(saved(2, "Theirs"));
  await answer({ ok: false, failure: { kind: "conflict", message: "Changed" } });
  expect(mail.state()).toMatchObject({ conflict: true, unsaved: true, fields: fields("Mine") });
  mail.edit(fields("Mine, again"));
  await flushTimers();
  expect(calls[1]).toEqual({ kind: "edit", revision: 2, value: fields("Mine, again") });
});

it("sends the shown fields instead of waiting for the autosave", async () => {
  const { mail, calls, answer } = harness();
  mail.edit(fields("Typed just now"));
  const sent = mail.send();
  await answer({ ok: true, message: saved(2, "Typed just now", "sending" as never) });
  expect(calls).toEqual([{ kind: "send", revision: 1, value: fields("Typed just now") }]);
  expect(await sent).toMatchObject({ ok: true });
  expect(mail.state()).toMatchObject({ unsaved: false, pending: null });
});

it("saves unsaved edits before a chip so the agent revises what the user sees", async () => {
  const { mail, calls, answer } = harness();
  mail.edit(fields("Shorter"));
  void mail.chip("More casual");
  await answer({ ok: true, message: saved(2, "Shorter") });
  expect(calls.map(({ kind, revision }) => [kind, revision])).toEqual([
    ["edit", 1],
    ["chip", 2],
  ]);
});

it("drops local edits once another device sends the mail", () => {
  const { mail } = harness();
  mail.edit(fields("Unsent words"));
  mail.receive({ ...saved(2, "Sent words"), status: "sent", messageId: "m-1" });
  expect(mail.state()).toMatchObject({ unsaved: false, fields: fields("Sent words") });
});

it("keeps offline edits when another device saves before a chip can flush them", async () => {
  const { mail, calls, flushTimers, answer } = harness(saved(0, "Original"));
  mail.edit(fields("Offline edit"));
  await flushTimers();
  await answer({ ok: false, failure: { kind: "unavailable", message: "Offline" } });
  expect(mail.state().failure?.kind).toBe("unavailable");
  mail.receive(saved(1, "Their edit"));
  const request = mail.chip("Shorter");
  const failure = { kind: "conflict", message: "Changed" } as const;
  await answer({ ok: false, failure });
  expect(calls.map((call) => [call.kind, call.revision])).toEqual([
    ["edit", 0],
    ["edit", 0],
  ]);
  expect(await request).toEqual({ ok: false, failure });
  expect(mail.state()).toMatchObject({
    fields: fields("Offline edit"),
    unsaved: true,
    conflict: true,
    failure,
    pending: null,
  });
});

it("sends the visible native editor fields when the watch has newer text", async () => {
  const { mail, calls, answer } = harness();
  const shown = { ...mail.state().fields, body: "Still visible" };
  mail.receive({
    ...saved(2, "Remote"),
    envelope: {
      ...base.envelope,
      to: "other@example.org",
      subject: "Remote subject",
      body: "Remote",
    },
  });
  const sent = mail.send(shown);
  await answer({
    ok: true,
    message: { ...saved(3, shown.body), status: "sending", claimed: false },
  });
  expect(await sent).toMatchObject({ ok: true });
  expect(calls).toEqual([{ kind: "send", revision: 2, value: shown }]);
});
