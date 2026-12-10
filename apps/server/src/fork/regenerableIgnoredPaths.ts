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
  "target/",
  "coverage/",
  ".vite-hooks/",
  ".t3/",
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
  return entry.replaceAll("\\", "/").replace(/^(?:\.\/)+/, "");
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

export function formatIgnoredFilesReason(paths: ReadonlyArray<string>): string {
  const first = paths[0] ?? "unknown";
  if (paths.length <= 1) return `has ignored files (${first})`;
  return `has ignored files (${first} and ${paths.length - 1} more)`;
}
