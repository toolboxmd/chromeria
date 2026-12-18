import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import { describe, expect, it } from "@effect/vitest";
import {
  BUILTIN_REGENERABLE_IGNORED_PATHS,
  compileRegenerablePatterns,
  formatIgnoredFilesReason,
  inspectIgnoredDirectoryPruned,
  isRegenerableIgnoredPath,
  mayContainRegenerableChild,
} from "./regenerableIgnoredPaths.ts";

describe("regenerableIgnoredPaths", () => {
  it("matches every built-in regenerable pattern at root, nested, and descendant levels", () => {
    for (const pattern of BUILTIN_REGENERABLE_IGNORED_PATHS) {
      if (pattern.endsWith("/")) {
        expect(isRegenerableIgnoredPath(pattern)).toBe(true);
        expect(isRegenerableIgnoredPath(`apps/web/${pattern}`)).toBe(true);
        expect(isRegenerableIgnoredPath(`${pattern}nested/file.txt`)).toBe(true);
        expect(isRegenerableIgnoredPath(`packages/foo/${pattern}a/b.js`)).toBe(true);
      } else {
        const sample = pattern.replaceAll("*", "tsconfig");
        expect(isRegenerableIgnoredPath(sample)).toBe(true);
        expect(isRegenerableIgnoredPath(`packages/shared/${sample}`)).toBe(true);
      }
    }
    expect(isRegenerableIgnoredPath("tsconfig.tsbuildinfo")).toBe(true);
    expect(isRegenerableIgnoredPath("packages/shared/tsconfig.tsbuildinfo")).toBe(true);
    expect(isRegenerableIgnoredPath(".pytest_cache/")).toBe(true);
    expect(isRegenerableIgnoredPath(".ruff_cache/")).toBe(true);
    expect(isRegenerableIgnoredPath(".expo/")).toBe(true);
  });

  it("keeps non-regenerable ignored files and directories", () => {
    expect(isRegenerableIgnoredPath("_work/")).toBe(false);
    expect(isRegenerableIgnoredPath("sources/external/x/_work/results.jsonl")).toBe(false);
    expect(isRegenerableIgnoredPath(".env")).toBe(false);
    expect(isRegenerableIgnoredPath("apps/web/.env.local")).toBe(false);
    // Directory-only built-in pattern must not exempt a regular file with the same name.
    expect(isRegenerableIgnoredPath("build")).toBe(false);
    expect(isRegenerableIgnoredPath("dist")).toBe(false);
    // Literal backslash in a POSIX filename is not a directory separator.
    expect(isRegenerableIgnoredPath("build\\notes.txt")).toBe(false);
    expect(isRegenerableIgnoredPath("node_modules\\keep.txt")).toBe(false);
  });

  it("supports custom project patterns with anchoring, globs, and Windows separators", () => {
    const extra = [
      "_work/",
      "/generated-root/",
      "apps/mobile/out/",
      "*.tsbuildinfo",
      "tmp\\cache-*",
    ];
    expect(isRegenerableIgnoredPath("_work/", extra)).toBe(true);
    expect(isRegenerableIgnoredPath("deep/nested/_work/run.jsonl", extra)).toBe(true);
    expect(isRegenerableIgnoredPath("generated-root/", extra)).toBe(true);
    expect(isRegenerableIgnoredPath("nested/generated-root/", extra)).toBe(false);
    expect(isRegenerableIgnoredPath("apps/mobile/out/", extra)).toBe(true);
    expect(isRegenerableIgnoredPath("other/apps/mobile/out/", extra)).toBe(false);
    expect(isRegenerableIgnoredPath("packages/shared/tsconfig.tsbuildinfo", extra)).toBe(true);
    expect(isRegenerableIgnoredPath("tmp/cache-123/blob", extra)).toBe(true);
    expect(isRegenerableIgnoredPath("other/tmp/cache-123/blob", extra)).toBe(false);
  });

  it("detects when an ignored parent directory may contain regenerable children", () => {
    const patterns = compileRegenerablePatterns(["apps/web/out/"]);
    expect(mayContainRegenerableChild("apps/", patterns)).toBe(true);
    expect(mayContainRegenerableChild("apps/web/", patterns)).toBe(true);
    expect(mayContainRegenerableChild("unrelated/", patterns)).toBe(false);
    expect(
      mayContainRegenerableChild("apps/mobile/", compileRegenerablePatterns(["apps/*/out/"])),
    ).toBe(true);
    expect(mayContainRegenerableChild("plain-file.txt", patterns)).toBe(false);
  });

  it.effect("protects the next ignored directory when earlier walks consumed the budget", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = yield* fs.makeTempDirectoryScoped();
      const patterns = compileRegenerablePatterns(["*/build/"]);
      const budget = { remaining: 1 };
      for (const dir of ["a", "b"]) {
        yield* fs.makeDirectory(`${root}/${dir}/build`, { recursive: true });
      }
      yield* fs.writeFileString(`${root}/b/draft`, "keep");
      expect(yield* inspectIgnoredDirectoryPruned(root, "a/", patterns, "", budget)).toEqual({
        complete: true,
        paths: [],
      });
      expect(yield* inspectIgnoredDirectoryPruned(root, "b/", patterns, "", budget)).toEqual({
        complete: false,
        paths: ["b/"],
      });
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it("formats a concise report reason without dumping a full path list", () => {
    expect(formatIgnoredFilesReason(["_work/"])).toBe("has ignored files (_work/)");
    expect(formatIgnoredFilesReason(["_work/", ".env", "notes.txt"])).toBe(
      "has ignored files (_work/ and 2 more)",
    );
  });
});
