// oxlint-disable effecttsgo/node-builtin-import -- the walk reads directory entries with their types in one call.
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
  readonly anchored: boolean;
  readonly body: string;
  readonly exactRegex: RegExp;
  readonly descendantRegex: RegExp;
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

function compileOne(rawPattern: string): CompiledPattern | null {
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
    : new RegExp(`${prefix}${source}/?$`);
  const descendantRegex = new RegExp(`${prefix}${source}/`);
  return { dirOnly, anchored, body, exactRegex, descendantRegex };
}

export function compileRegenerablePatterns(
  extraPatterns: ReadonlyArray<string> = [],
): ReadonlyArray<CompiledPattern> {
  const compiled: CompiledPattern[] = [];
  for (const pattern of [...BUILTIN_REGENERABLE_IGNORED_PATHS, ...extraPatterns]) {
    const item = compileOne(pattern);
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
    if (pattern.exactRegex.test(normalized) || pattern.descendantRegex.test(normalized)) {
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

// Only a rooted pattern warrants expanding an otherwise protected ignored directory.
// Unanchored names still match at any depth during an inspection.
export function mayContainRegenerableChild(
  dirEntry: string,
  patterns: ReadonlyArray<CompiledPattern>,
): boolean {
  const normalized = normalizeEntry(dirEntry);
  if (!normalized.endsWith("/")) return false;
  const segments = normalized.slice(0, -1).split("/");
  return patterns.some((pattern) => {
    if (!pattern.anchored) return false;
    const parts = pattern.body.split("/");
    for (const [index, segment] of segments.entries()) {
      const part = parts[index];
      if (!part) return false;
      if (part.includes("**")) return true;
      if (!new RegExp(`^${globToRegexSource(part)}$`).test(segment)) return false;
    }
    return parts.length > segments.length;
  });
}

export const makeIgnoredInspectionBudget = () => ({ remaining: 5_000 });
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
  matchPrefix: string,
  budget: ReturnType<typeof makeIgnoredInspectionBudget>,
) {
  const normalizedDir = normalizeEntry(dirEntry);
  const normalizedPrefix = matchPrefix.replace(/^\/+|\/+$/g, "");
  const matchTarget = (rel: string) =>
    normalizedPrefix !== "" ? `${normalizedPrefix}/${rel}` : rel;
  const nonRegenerable: string[] = [];
  let sawRegenerable = false;
  let complete = true;

  const walk = async (relDir: string, depth: number): Promise<void> => {
    if (!complete) return;
    if (depth > MAX_PRUNED_WALK_DEPTH || budget.remaining <= 0) {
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
      if (--budget.remaining < 0) {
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
