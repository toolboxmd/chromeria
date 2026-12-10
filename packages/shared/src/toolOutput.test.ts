import { describe, expect, it } from "vite-plus/test";

import {
  commandIndicatesFailure,
  compactDynamicToolOutput,
  compactT3McpToolOutput,
  createSavedBrowserTabJudge,
  savedBrowserTabState,
  resourcesFromToolItem,
  mcpToolResultOutput,
  SEND_TO_USER_MAX_LENGTH,
  SEND_TO_USER_STATUS_JOB_MAX_LENGTH,
  SEND_TO_USER_STATUS_MAX_LENGTH,
  sentMessageFromToolItem,
  statusLineFromToolItem,
  toolOutputImages,
  toolOutputIndicatesFailure,
} from "./toolOutput.ts";

describe("compactDynamicToolOutput", () => {
  const previewResource = {
    type: "preview",
    environmentId: "environment-b",
    threadId: "thread-b",
    tabId: "tab-1",
    serverEpoch: "epoch-1",
  };
  const deviceResource = {
    type: "device",
    environmentId: "environment-b",
    threadId: "thread-b",
    hostId: "local",
    deviceId: "device-1",
    platform: "ios",
    toolSessionId: "12345678-1234-4234-8234-123456789abc",
  };
  const assetResource = {
    _tag: "peer-attachment",
    threadId: "thread-b",
    reference: {
      environmentId: "environment-b",
      attachmentId: "attachment-1",
      owner: "a".repeat(64),
      digest: "b".repeat(64),
      name: "capture.png",
      mimeType: "image/png",
      sizeBytes: 68,
    },
  };

  const downloadResource = {
    _tag: "native-browser-download",
    resource: previewResource,
    downloadId: "550e8400-e29b-41d4-a716-446655440000",
    name: "report.txt",
    mimeType: "application/octet-stream",
    sizeBytes: 1024 * 1024 * 1024,
    digest: "c".repeat(64),
  };
  it("keeps only canonical browser download metadata within the existing compaction budget", () => {
    const output = {
      downloads: [{ resource: downloadResource, path: "/private/b", url: "http://private/token" }],
    };
    expect(compactDynamicToolOutput(output)).toEqual({ resources: [downloadResource] });
    expect(compactDynamicToolOutput(compactDynamicToolOutput(output))).toEqual({
      resources: [downloadResource],
    });
    expect(resourcesFromToolItem({ status: "failed", output })).toEqual([]);
    expect(
      compactDynamicToolOutput({
        downloads: [{ resource: { ...downloadResource, path: "/private/b" } }],
      }),
    ).toBeUndefined();
  });

  it("retains up to twenty bounded downloads, deduplicating the current tab across envelopes", () => {
    const epoch = "550e8400-e29b-41d4-a716-446655440000";
    const browser = {
      ...previewResource,
      environmentId: "b33f8400-e29b-41d4-a716-446655440000",
      threadId:
        "thread:delegated-task:command%3Amcp%3A85cbf26d-4b23-45fc-92db-01903bb425f1%3Adelegate-task%3A379-383-publication-authority-fix-sol-medium-v1",
      tabId: `tab-1_${epoch}`,
      serverEpoch: epoch,
    };
    for (let count = 1; count <= 20; count++) {
      const downloads = Array.from({ length: count }, (_, index) => ({
        ...downloadResource,
        resource: browser,
        downloadId: `550e8400-e29b-41d4-a716-${String(index).padStart(12, "0")}`,
      }));
      const expected = { resources: [browser, ...downloads] };
      expect(new TextEncoder().encode(JSON.stringify(expected)).byteLength).toBeLessThanOrEqual(
        16_384,
      );
      const status = {
        resource: browser,
        tabs: [{ resource: browser, path: "/private/tab" }],
        downloads: downloads.map((resource) => ({ resource, path: "/private/download" })),
      };
      for (const output of [status, { structuredContent: status }, JSON.stringify(status)]) {
        const compact = compactDynamicToolOutput(output);
        expect(compact).toEqual(expected);
        expect(compactDynamicToolOutput(compact)).toEqual(expected);
        expect(resourcesFromToolItem({ status: "completed", output: compact })).toEqual(
          expected.resources,
        );
      }
    }
  });

  it("rejects malformed or private resources after a valid multi-download prefix", () => {
    const valid = Array.from({ length: 20 }, () => downloadResource);
    for (const invalid of [
      { ...downloadResource, digest: "invalid" },
      { ...downloadResource, ticket: "private" },
      { ...downloadResource, resource: { ...previewResource, path: "/private" } },
      { ...downloadResource, extra: { nested: { deeper: { value: "private" } } } },
      { ...downloadResource, name: "x".repeat(16_385) },
    ]) {
      expect(compactDynamicToolOutput({ resources: [...valid, invalid] })).toBeUndefined();
    }
    expect(compactDynamicToolOutput({ resources: valid })).toEqual({
      resources: [downloadResource],
    });
    expect(
      compactDynamicToolOutput({ resources: Array.from({ length: 33 }, () => downloadResource) }),
    ).toBeUndefined();
    // Deduplication must not let repeated candidate scans escape the byte cap.
    expect(
      compactDynamicToolOutput({
        resources: Array.from({ length: 32 }, () => ({
          ...previewResource,
          environmentId: "e".repeat(512),
        })),
      }),
    ).toBeUndefined();
  });

  it("keeps canonical qualified resources through envelopes and repeated compaction", () => {
    for (const resource of [previewResource, deviceResource, assetResource]) {
      const metadata = { resources: [resource] };
      for (const value of [
        { resource, ticket: "private", response: "private" },
        { structuredContent: { resource }, content: "private" },
        { content: [{ text: JSON.stringify({ resource }) }] },
        metadata,
      ]) {
        const compact = compactDynamicToolOutput(value);
        expect(compact).toEqual(metadata);
        expect(compactDynamicToolOutput(compact)).toEqual(metadata);
      }
    }
    expect(compactDynamicToolOutput({ tabs: [{ resource: previewResource }] })).toEqual({
      resources: [previewResource],
    });
    expect(
      compactDynamicToolOutput({
        type: "batch",
        results: [
          { type: "artifact", resource: assetResource },
          { type: "artifacts", resources: [assetResource] },
        ],
      }),
    ).toEqual({ resources: [assetResource] });
    expect(
      resourcesFromToolItem({ status: "completed", output: { resource: previewResource } }),
    ).toEqual([previewResource]);
    expect(
      resourcesFromToolItem({ status: "failed", output: { resource: previewResource } }),
    ).toEqual([]);
    expect(
      resourcesFromToolItem({ status: "cancelled", output: { resource: previewResource } }),
    ).toEqual([]);
  });

  it.each([
    ["another epoch, listed after it was seen", "epoch-2", 2, 1, "hidden"],
    ["another epoch, listed before it was seen", "epoch-2", 2, 2, "unconfirmed"],
    ["the listed epoch", "epoch-1", 2, 1, "shown"],
    ["no list yet", null, 0, 0, "shown"],
  ] as const)(
    "judges a saved browser tab from %s by receive order",
    (_, serverEpoch, listSeq, seenAtListSeq, expected) => {
      const [preview, device] = resourcesFromToolItem({
        status: "completed",
        output: { resources: [previewResource, deviceResource] },
      });
      // previewResource is a tab of epoch-1 owned by thread-b in environment-b.
      const owner = { environmentId: "environment-b", threadId: "thread-b", serverEpoch, listSeq };
      expect(savedBrowserTabState(preview!, seenAtListSeq, owner)).toBe(expected);
      expect(savedBrowserTabState(device!, seenAtListSeq, owner)).toBe("shown");
      // Shown in another thread or environment, it is never judged.
      for (const elsewhere of [
        { ...owner, environmentId: "environment-c" },
        { ...owner, threadId: "thread-c" },
      ])
        expect(savedBrowserTabState(preview!, seenAtListSeq, elsewhere)).toBe("shown");
    },
  );

  it("judges a saved tab only in its owning thread and shares one refresh per list", () => {
    const [tab] = resourcesFromToolItem({
      status: "completed",
      output: { resource: { ...previewResource, serverEpoch: "epoch-new", tabId: "tab-new" } },
    });
    const judge = createSavedBrowserTabJudge();
    const owner = { environmentId: "environment-b", threadId: "thread-b" };
    // A committed read: retain the thread, record, then judge.
    const commit = (list: { serverEpoch: string; listSeq: number }) => {
      judge.retain(owner);
      judge.record([tab!], { ...owner, ...list });
      return judge.judge([tab!], { ...owner, ...list });
    };
    // In a linked caller thread whose own list is newer, it is never judged or recorded.
    const caller = { environmentId: "environment-a", threadId: "thread-a", serverEpoch: "x" };
    judge.retain(caller);
    judge.record([tab!], { ...caller, listSeq: 3 });
    expect(judge.judge([tab!], { ...caller, listSeq: 3 })).toEqual({
      shown: [tab],
      unconfirmedAtListSeq: null,
    });
    // In its owner, whose cached list (#8) is from the old run: it waits for a newer list.
    expect(commit({ serverEpoch: "epoch-old", listSeq: 8 })).toEqual({
      shown: [tab],
      unconfirmedAtListSeq: 8,
    });
    expect(judge.claimRefresh(owner, 8)).toBe(true);
    expect(judge.claimRefresh(owner, 8)).toBe(false);
    // The newer list names its run, so it stays; a later list from another run hides it.
    expect(commit({ serverEpoch: "epoch-new", listSeq: 9 }).shown).toEqual([tab]);
    expect(commit({ serverEpoch: "epoch-next", listSeq: 10 }).shown).toEqual([]);
  });

  it("records first reads only in a committed thread with a settled list", () => {
    const [tab] = resourcesFromToolItem({
      status: "completed",
      output: { resource: { ...previewResource, serverEpoch: "epoch-new", tabId: "tab-gap" } },
    });
    const judge = createSavedBrowserTabJudge();
    const owner = { environmentId: "environment-b", threadId: "thread-b" };
    // A render React abandons only judges: nothing is kept, and no refresh can be claimed.
    expect(judge.judge([tab!], { ...owner, serverEpoch: "epoch-old", listSeq: 4 })).toEqual({
      shown: [tab],
      unconfirmedAtListSeq: 4,
    });
    expect(judge.claimRefresh(owner, 4)).toBe(false);
    judge.retain(owner);
    // Browser capability off (or no list yet): a synthetic empty list records nothing.
    judge.record([tab!], { ...owner, serverEpoch: null, listSeq: 0 });
    expect(judge.judge([tab!], { ...owner, serverEpoch: null, listSeq: 0 }).shown).toEqual([tab]);
    // Its first committed read is at the warm list (#5) from before the tab: it waits, so the
    // abandoned read at #4 did not count.
    judge.record([tab!], { ...owner, serverEpoch: "epoch-old", listSeq: 5 });
    expect(judge.judge([tab!], { ...owner, serverEpoch: "epoch-old", listSeq: 5 })).toEqual({
      shown: [tab],
      unconfirmedAtListSeq: 5,
    });
  });

  it("settles a long history with one refresh and keeps nothing after its thread is gone", async () => {
    const tabs = Array.from(
      { length: 1_500 },
      (_, index) =>
        resourcesFromToolItem({
          status: "completed",
          output: { resource: { ...previewResource, tabId: `tab-${index}` } },
        })[0]!,
    );
    const judge = createSavedBrowserTabJudge();
    const owner = { environmentId: "environment-b", threadId: "thread-b" };
    const release = judge.retain(owner);
    // The history is read against list #5 from a newer run: one shared refresh.
    judge.record(tabs, { ...owner, serverEpoch: "epoch-2", listSeq: 5 });
    const first = judge.judge(tabs, { ...owner, serverEpoch: "epoch-2", listSeq: 5 });
    expect(first.unconfirmedAtListSeq).toBe(5);
    expect(judge.claimRefresh(owner, 5)).toBe(true);
    // Every later list settles all 1,500 tabs, so nothing asks again.
    for (const listSeq of [6, 7, 8]) {
      judge.record(tabs, { ...owner, serverEpoch: "epoch-2", listSeq });
      const later = judge.judge(tabs, { ...owner, serverEpoch: "epoch-2", listSeq });
      expect(later).toEqual({ shown: [], unconfirmedAtListSeq: null });
    }
    // A release followed by a retain in the same commit (an effect replay) keeps the memory.
    release();
    const replay = judge.retain(owner);
    await Promise.resolve();
    expect(judge.judge(tabs, { ...owner, serverEpoch: "epoch-2", listSeq: 9 }).shown).toEqual([]);
    // Once nothing renders the thread after the commit, its memory goes; reading it starts over.
    replay();
    await Promise.resolve();
    expect(judge.judge(tabs, { ...owner, serverEpoch: "epoch-2", listSeq: 9 })).toEqual({
      shown: tabs,
      unconfirmedAtListSeq: 9,
    });
  });

  it("does not turn failed, malformed or unbounded resource output into navigation", () => {
    for (const resource of [
      { ...previewResource, tabId: "" },
      { ...previewResource, ticket: "private" },
      { ...deviceResource, toolSessionId: "guessed" },
      { ...assetResource, reference: { ...assetResource.reference, digest: "invalid" } },
      { ...previewResource, serverEpoch: "x".repeat(1_000_000) },
    ])
      expect(compactDynamicToolOutput({ resource })).toBeUndefined();
    expect(compactDynamicToolOutput({ isError: true, resource: previewResource })).toEqual({
      isError: true,
    });
    expect(
      compactDynamicToolOutput({
        content: [
          { text: JSON.stringify({ resource: previewResource }) },
          { text: JSON.stringify({ isError: true }) },
        ],
      }),
    ).toEqual({ isError: true });
    const cyclic = { ...assetResource, reference: { ...assetResource.reference, extra: {} } };
    cyclic.reference.extra = cyclic;
    expect(compactDynamicToolOutput({ resource: cyclic })).toBeUndefined();
  });

  it("bounds final metadata after resource extraction from structured objects", () => {
    const resource = {
      ...previewResource,
      environmentId: "e".repeat(4_100),
      threadId: "t".repeat(4_100),
    };
    expect(compactDynamicToolOutput({ taskId: "task-1", resource })).toEqual({
      taskId: "task-1",
      resources: [resource],
    });
    const resources = Array.from({ length: 32 }, (_, index) => ({
      ...previewResource,
      tabId: `tab-${index}`,
      threadId: "t".repeat(256),
      environmentId: "e".repeat(256),
    }));
    const output = compactDynamicToolOutput({ taskId: "task-1", resources });
    expect(new TextEncoder().encode(JSON.stringify(output)).byteLength).toBeLessThanOrEqual(8_192);
    // Dropping the whole list avoids suggesting that an incomplete list is complete.
    expect(output).toEqual({ taskId: "task-1" });
    expect(
      compactDynamicToolOutput({ resources: Array.from({ length: 33 }, () => previewResource) }),
    ).toBeUndefined();
  });

  it("enforces the exact resource metadata ceiling in serialized UTF-8 bytes", () => {
    const bytes = (value: unknown) => new TextEncoder().encode(JSON.stringify(value)).byteLength;
    const empty = { resources: [{ ...previewResource, threadId: "" }] };
    const remaining = 16_384 - bytes(empty);
    const resource = {
      ...previewResource,
      threadId: "é".repeat(Math.floor(remaining / 2)) + "x".repeat(remaining % 2),
    };
    const metadata = { resources: [resource] };
    expect(bytes(metadata)).toBe(16_384);
    expect(compactDynamicToolOutput(metadata)).toEqual(metadata);
    expect(compactDynamicToolOutput(JSON.stringify(metadata))).toEqual(metadata);
    expect(compactDynamicToolOutput(compactDynamicToolOutput(metadata))).toEqual(metadata);
    const beyond = { resources: [{ ...resource, threadId: resource.threadId + "x" }] };
    expect(bytes(beyond)).toBe(16_385);
    expect(compactDynamicToolOutput(beyond)).toBeUndefined();
    expect(compactDynamicToolOutput(JSON.stringify(beyond))).toBeUndefined();
    expect(compactDynamicToolOutput({ ...beyond, taskId: "retained" })).toEqual({
      taskId: "retained",
    });
  });

  it("keeps the exact non-resource metadata ceiling at 8192 UTF-8 bytes", () => {
    const batch = (target: number) => {
      const metadata = { threads: Array.from({ length: 32 }, () => ({ threadId: "x" })) };
      let remaining = target - new TextEncoder().encode(JSON.stringify(metadata)).byteLength;
      for (const entry of metadata.threads) {
        const count = Math.min(remaining, 255);
        entry.threadId += "x".repeat(count);
        remaining -= count;
      }
      expect(remaining).toBe(0);
      return metadata;
    };
    const atLimit = batch(8_192);
    expect(new TextEncoder().encode(JSON.stringify(atLimit)).byteLength).toBe(8_192);
    expect(compactDynamicToolOutput(atLimit)).toEqual(atLimit);
    const beyond = batch(8_193);
    expect(new TextEncoder().encode(JSON.stringify(beyond)).byteLength).toBe(8_193);
    expect(compactDynamicToolOutput(beyond)).toBeUndefined();
  });

  it("extracts IDs through the MCP result envelopes used by T3 summaries", () => {
    const metadata = { threadId: "thread-1", messageId: "message-1" };
    const json = JSON.stringify({ ...metadata, response: "Private response body" });
    for (const value of [
      { ...metadata, response: "Private response body" },
      { structuredContent: JSON.parse(json), content: "Ignored alternative body" },
      [{ type: "text", text: json }],
      { content: [{ text: { text: json } }], isError: false },
      json,
    ]) {
      expect(compactDynamicToolOutput(value)).toEqual(metadata);
    }
  });

  it("keeps a send_to_user message up to its limit, even in 3-byte characters", () => {
    const longest = "界".repeat(SEND_TO_USER_MAX_LENGTH);
    for (const sentMessage of ["Draft:\n\n> Hi Sam,", longest]) {
      const json = JSON.stringify({ sentMessage, message: "Shown to the user." });
      expect(compactDynamicToolOutput([{ type: "text", text: json }])).toEqual({ sentMessage });
    }
    expect(compactDynamicToolOutput({ sentMessage: `${longest}界` })).toBeUndefined();
    // OpenCode 2 Code Mode reports a script's nested send_to_user call as one `execute` item.
    const output = JSON.stringify({ sentMessage: "Draft", message: "Shown to the user." });
    expect(sentMessageFromToolItem({ toolName: "execute", output })).toBe("Draft");
    expect(compactT3McpToolOutput("t3-code.send_to_user", output)).toEqual({
      sentMessage: "Draft",
    });
    expect(
      compactT3McpToolOutput("t3-code.preview_recording_stop", {
        structuredContent: { id: "thread-rec-1", path: "/tmp/rec.webm" },
      }),
    ).toEqual({ id: "thread-rec-1" });
    expect(
      compactT3McpToolOutput("t3-code.preview_recording_stop", { isError: true, id: "ignored" }),
    ).toEqual({ isError: true });
    expect(compactT3McpToolOutput("other.send_to_user", output)).toBeUndefined();
  });

  it("keeps a send_to_user statusLine up to 140 chars and rejects malformed or error outputs", () => {
    const longest = "界".repeat(SEND_TO_USER_STATUS_MAX_LENGTH);
    const withJob = {
      kind: "done" as const,
      text: longest,
      job: {
        kind: "pull_request" as const,
        id: "https://github.com/toolboxmd/chromeria/pull/1259",
      },
    };
    const withoutJob = { kind: "changed" as const, text: "New schedule: daily 08:00" };
    const withLongScheduleId = {
      kind: "changed" as const,
      text: "Daily report schedule updated",
      job: {
        kind: "scheduled_task" as const,
        id: `scheduled-task:${"a".repeat(248)}`,
      },
    };
    const withMultiByteScheduleId = {
      kind: "started" as const,
      text: "Multi-byte clientRequestId schedule",
      job: {
        kind: "scheduled_task" as const,
        id: `scheduled-task:command:mcp:thread%3Aenv%3Athread-1:schedule-task:${encodeURIComponent("界".repeat(256))}`,
      },
    };
    expect(withMultiByteScheduleId.job.id.length).toBeGreaterThan(2_048);
    for (const statusLine of [withJob, withoutJob, withLongScheduleId, withMultiByteScheduleId]) {
      const json = JSON.stringify({ statusLine, message: "Status line shown." });
      expect(compactDynamicToolOutput([{ type: "text", text: json }])).toEqual({ statusLine });
      expect(
        statusLineFromToolItem({ toolName: "mcp__t3-code__send_to_user", output: json }),
      ).toEqual(statusLine);
      expect(statusLineFromToolItem({ toolName: "execute", output: json })).toBe(undefined);
      expect(
        sentMessageFromToolItem({ toolName: "mcp__t3-code__send_to_user", output: json }),
      ).toBe(undefined);
    }
    expect(compactDynamicToolOutput({ statusLine: withoutJob }, "t3_thread_read")).toBe(undefined);
    expect(
      compactT3McpToolOutput("t3-code.send_to_user", { statusLine: withJob, message: "ok" }),
    ).toEqual({ statusLine: withJob });
    expect(
      compactT3McpToolOutput("t3-code.send_to_user", {
        statusLine: withMultiByteScheduleId,
        message: "ok",
      }),
    ).toEqual({ statusLine: withMultiByteScheduleId });
    expect(
      statusLineFromToolItem({
        toolName: "other.send_to_user",
        output: { statusLine: withoutJob },
      }),
    ).toBe(undefined);
    expect(
      statusLineFromToolItem({
        toolName: "mcp__t3-code__send_to_user",
        output: { isError: true, statusLine: withoutJob },
      }),
    ).toBe(undefined);
    for (const invalid of [
      { kind: "done", text: `${longest}界` },
      { kind: "done", text: "   " },
      { kind: "shipped", text: "Invalid kind" },
      { kind: "done", text: "Bad job kind", job: { kind: "issue", id: "123" } },
      { kind: "done", text: "Blank job id", job: { kind: "delegated_task", id: "  " } },
      {
        kind: "done",
        text: "Oversized job id",
        job: {
          kind: "scheduled_task",
          id: "x".repeat(SEND_TO_USER_STATUS_JOB_MAX_LENGTH + 1),
        },
      },
    ]) {
      expect(compactDynamicToolOutput({ statusLine: invalid }), JSON.stringify(invalid)).toBe(
        undefined,
      );
    }
  });

  it("keeps explicit envelope failure while dropping error text and arbitrary output", () => {
    for (const failure of [
      { isError: true },
      { is_error: true },
      { _tag: "OrchestratorMcpFailure" },
      { error: { message: "Private error" } },
    ]) {
      expect(
        compactDynamicToolOutput({
          ...failure,
          structuredContent: { threadId: "thread-1", error: "Private details" },
        }),
      ).toEqual({ isError: true, threadId: "thread-1" });
    }
    expect(compactDynamicToolOutput("Private plain text")).toBeUndefined();
    expect(compactDynamicToolOutput({ result: { body: "Private result" } })).toBeUndefined();
  });

  it("bounds parsing and envelope scanning while preserving an outer failure marker", () => {
    const oversizedJson = JSON.stringify({ threadId: "hidden", body: "😄".repeat(5_000) });
    for (const content of [
      "x".repeat(1_000_000),
      oversizedJson,
      Array.from({ length: 33 }, () => ({ text: JSON.stringify({ threadId: "hidden" }) })),
      { content: { content: { content: { content: { threadId: "too-deep" } } } } },
    ]) {
      expect(compactDynamicToolOutput({ isError: true, content })).toEqual({ isError: true });
    }
    expect(compactDynamicToolOutput({ threadId: "known", body: "x".repeat(1_000_000) })).toEqual({
      threadId: "known",
    });
  });
});

describe("toolOutputIndicatesFailure", () => {
  it("preserves the command failure phrases across shells without copying the output", () => {
    for (const text of [
      "FILE NOT FOUND",
      "No files found",
      "ENOENT",
      "No such file or directory",
      "CommandNotFoundException",
      "command not found",
      "Cannot find path 'a' because it does not exist",
      "The term 'example' is not recognized",
      "is not recognized as the name of a cmdlet",
      "A parameter cannot be found that matches parameter name",
      "<exited with exit code 2>",
      "Exited with exit code 1",
      "exit code: 127",
      "clean exit first, then ExIt CoDe: 3",
    ])
      expect(toolOutputIndicatesFailure(text)).toBe(true);
  });

  it("does not mark successful exit codes or incomplete failure phrases", () => {
    for (const text of [
      "Done",
      "exit code: 0",
      "Exited with exit code 0",
      "cannot find path",
      "is not recognized",
      "exit",
      "not found",
      "the path cannot be found",
    ]) {
      expect(toolOutputIndicatesFailure(text)).toBe(false);
    }
  });
});

describe("commandIndicatesFailure", () => {
  it("reads a failure at the end of long output without an exit code", () => {
    const log = "compiling module\n".repeat(4_000);
    expect(commandIndicatesFailure({ output: `${log}<exited with exit code 1>` })).toBe(true);
    expect(commandIndicatesFailure({ output: `${log}<exited with exit code 0>` })).toBe(false);
  });
});

describe("toolOutputImages", () => {
  const mcpImage = { type: "image", data: "AAAA", mimeType: "image/png" };
  const claudeImage = {
    type: "image",
    source: { type: "base64", media_type: "image/JPEG", data: "BBBB" },
  };
  const text = { type: "text", text: "{}" };

  it("finds images in each place providers store them, in order", () => {
    expect(toolOutputImages({ content: [text, claudeImage, mcpImage] })).toEqual([
      { mimeType: "image/jpeg", data: "BBBB" },
      { mimeType: "image/png", data: "AAAA" },
    ]);
    expect(toolOutputImages([mcpImage])).toEqual([{ mimeType: "image/png", data: "AAAA" }]);
    expect(toolOutputImages(mcpImage)).toEqual([{ mimeType: "image/png", data: "AAAA" }]);
    const structuredContent = { screenshot: { mimeType: "image/png", width: 728, height: 354 } };
    const content = [text, mcpImage];
    const output = mcpToolResultOutput({ content, structuredContent });
    expect(toolOutputImages(output)).toEqual([{ mimeType: "image/png", data: "AAAA" }]);
    expect(output).toEqual({ content, structuredContent });
    expect(mcpToolResultOutput({ content: [text], structuredContent })).toBe(structuredContent);
    expect(mcpToolResultOutput({ content })).toBe(content);
    expect(mcpToolResultOutput({ content: [text], structuredContent: {} })).toEqual([text]);
    expect(mcpToolResultOutput({ content: [text], structuredContent: [] })).toEqual([text]);
  });

  it("skips types the server must not serve inline", () => {
    expect(
      toolOutputImages([
        { ...mcpImage, mimeType: "image/svg+xml" },
        { ...mcpImage, mimeType: "text/html" },
        { type: "image", source: { type: "url", url: "https://example.com/a.png" } },
      ]),
    ).toEqual([]);
  });
});
