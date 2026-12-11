// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as Effect from "effect/Effect";

/**
 * Built-in git-ignored paths that are regenerable build/dependency outputs and
 * therefore safe for worktree cleanup to remove under `any-local-files`.
 */
export const BUILTIN_REGENERABLE_IGNORED_PATHS: ReadonlyArray<string> = [
  "node_modules/",
  ".gradle/",
  "build/",
  "dist/",
  ".next/",
  ".turbo/",
  ".cache/",
  "__pycache__/",
  ".venv/",
  ".pytest_cache/",
  ".ruff_cache/",
  "target/",
  "coverage/",
  ".vite-hooks/",
  ".t3/",
  ".expo/",
  "*.tsbuildinfo",
];

interface CompiledPattern {
  readonly dirOnly: boolean;
  readonly fileOnly: boolean;
  readonly anchored: boolean;
  readonly body: string;
  readonly exactRegex: RegExp;
  readonly descendantRegex: RegExp | null;
}

function escapeRegexChar(char: string): string {
  return /[\\^$.*+?()[\]{}|]/.test(char) ? `\\${char}` : char;
}

function globToRegexSource(glob: string): string {
  let out = "";
  for (let i = 0; i < glob.length; i++) {
    const char = glob[i]!;
    if (char === "*") {
      if (glob[i + 1] === "*") {
        if (glob[i + 2] === "/") {
          out += "(?:.*/)?";
          i += 2;
        } else {
          out += ".*";
          i += 1;
        }
      } else {
        out += "[^/]*";
      }
      continue;
    }
    if (char === "?") {
      out += "[^/]";
      continue;
    }
    out += escapeRegexChar(char);
  }
  return out;
}

function normalizeEntry(entry: string): string {
  // Git always emits POSIX `/` separators; backslashes in entries are literal filename characters.
  return entry.replace(/^(?:\.\/)+/, "");
}

function compileOne(rawPattern: string, fileOnly = false): CompiledPattern | null {
  let normalized = rawPattern
    .trim()
    .replaceAll("\\", "/")
    .replace(/^(?:\.\/)+/, "");
  if (normalized === "" || normalized === "/") return null;
  const leadingSlash = normalized.startsWith("/");
  if (leadingSlash) normalized = normalized.replace(/^\/+/, "");
  const dirOnly = normalized.endsWith("/");
  const body = dirOnly ? normalized.replace(/\/+$/, "") : normalized;
  if (body === "") return null;
  const anchored = leadingSlash || body.includes("/");
  const source = globToRegexSource(body);
  const prefix = anchored ? "^" : "(?:^|/)";
  const exactRegex = dirOnly
    ? new RegExp(`${prefix}${source}/$`)
    : fileOnly
      ? new RegExp(`${prefix}${source}$`)
      : new RegExp(`${prefix}${source}/?$`);
  const descendantRegex = fileOnly ? null : new RegExp(`${prefix}${source}/`);
  return { dirOnly, fileOnly, anchored, body, exactRegex, descendantRegex };
}

export function compileRegenerablePatterns(
  extraPatterns: ReadonlyArray<string> = [],
): ReadonlyArray<CompiledPattern> {
  const compiled: CompiledPattern[] = [];
  const builtinSet = new Set(BUILTIN_REGENERABLE_IGNORED_PATHS);
  for (const pattern of BUILTIN_REGENERABLE_IGNORED_PATHS) {
    const item = compileOne(pattern, !pattern.endsWith("/"));
    if (item !== null) compiled.push(item);
  }
  for (const pattern of extraPatterns) {
    if (builtinSet.has(pattern.trim())) continue;
    const item = compileOne(pattern, false);
    if (item !== null) compiled.push(item);
  }
  return compiled;
}

export function matchesCompiledRegenerablePath(
  entry: string,
  patterns: ReadonlyArray<CompiledPattern>,
): boolean {
  const normalized = normalizeEntry(entry);
  if (normalized === "") return false;
  for (const pattern of patterns) {
    if (
      pattern.exactRegex.test(normalized) ||
      (pattern.descendantRegex !== null && pattern.descendantRegex.test(normalized))
    ) {
      return true;
    }
  }
  return false;
}

export function isRegenerableIgnoredPath(
  entry: string,
  extraPatterns: ReadonlyArray<string> = [],
): boolean {
  return matchesCompiledRegenerablePath(entry, compileRegenerablePatterns(extraPatterns));
}

/**
 * True when an ignored directory does not match a pattern itself, yet a
 * pattern could match paths nested inside it (so the caller should inspect
 * its contents before treating the whole directory as non-regenerable).
 */
export function mayContainRegenerableChild(
  dirEntry: string,
  patterns: ReadonlyArray<CompiledPattern>,
): boolean {
  const normalized = normalizeEntry(dirEntry);
  if (!normalized.endsWith("/")) return false;
  for (const pattern of patterns) {
    if (!pattern.anchored) return true;
    if (pattern.body.startsWith(normalized) || pattern.body.includes("**")) return true;
  }
  return false;
}

const MAX_PRUNED_WALK_ENTRIES = 5_000;
const MAX_PRUNED_WALK_DEPTH = 16;

/**
 * Walks an ignored directory while pruning regenerable subtrees immediately so
 * huge caches (like nested `node_modules/`) do not overflow inspection limits.
 */
export const inspectIgnoredDirectoryPruned = Effect.fn(
  "RegenerableIgnoredPaths.inspectIgnoredDirectoryPruned",
)(function* (
  worktreePath: string,
  dirEntry: string,
  patterns: ReadonlyArray<CompiledPattern>,
  matchPrefix = "",
) {
  const normalizedDir = normalizeEntry(dirEntry);
  const normalizedPrefix = matchPrefix.replace(/^\/+|\/+$/g, "");
  const matchTarget = (rel: string) =>
    normalizedPrefix !== "" ? `${normalizedPrefix}/${rel}` : rel;
  const nonRegenerable: string[] = [];
  let sawRegenerable = false;
  let visited = 0;
  let complete = true;

  const walk = async (relDir: string, depth: number): Promise<void> => {
    if (!complete) return;
    if (depth > MAX_PRUNED_WALK_DEPTH || visited >= MAX_PRUNED_WALK_ENTRIES) {
      complete = false;
      return;
    }
    const fullDir = `${worktreePath}/${relDir.replace(/\/+$/, "")}`;
    let dirents: Array<import("node:fs").Dirent>;
    try {
      dirents = await NodeFSP.readdir(fullDir, { withFileTypes: true });
    } catch {
      complete = false;
      return;
    }
    dirents.sort((a, b) => a.name.localeCompare(b.name));
    for (const dirent of dirents) {
      if (!complete) return;
      visited++;
      if (visited > MAX_PRUNED_WALK_ENTRIES) {
        complete = false;
        return;
      }
      const childRel = dirent.isDirectory()
        ? `${relDir}${dirent.name}/`
        : `${relDir}${dirent.name}`;
      if (matchesCompiledRegenerablePath(matchTarget(childRel), patterns)) {
        sawRegenerable = true;
        continue;
      }
      if (dirent.isDirectory()) {
        await walk(childRel, depth + 1);
      } else {
        nonRegenerable.push(childRel);
      }
    }
  };

  yield* Effect.tryPromise({
    try: () => walk(normalizedDir, 0),
    catch: () => {
      complete = false;
    },
  }).pipe(Effect.ignore);

  if (nonRegenerable.length === 0 && complete) {
    return { paths: [] as ReadonlyArray<string>, complete: true };
  }
  // Keep the collapsed directory name when nothing inside was regenerable.
  if (!sawRegenerable) {
    return { paths: [normalizedDir] as ReadonlyArray<string>, complete };
  }
  return {
    paths: (nonRegenerable.length > 0 ? nonRegenerable : [normalizedDir]) as ReadonlyArray<string>,
    complete,
  };
});

export function formatIgnoredFilesReason(paths: ReadonlyArray<string>): string {
  const first = paths[0] ?? "unknown";
  if (paths.length <= 1) return `has ignored files (${first})`;
  return `has ignored files (${first} and ${paths.length - 1} more)`;
}
