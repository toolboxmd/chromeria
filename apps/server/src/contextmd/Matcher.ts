/**
 * Exact keys from structured tool input: command words, paths and error text. Command keys keep
 * unquoted words and whitespace-free quoted words, drop prose and heredoc bodies, and scan
 * substitutions and shell `-c` scripts anywhere; ContextMD's `keys.py` follows the same rule.
 */

// ContextMD's keys.py uses the same ASCII whitespace set.
const WHITESPACE = " \t\n\r\v\f";
const HAS_WHITESPACE = new RegExp(`[${WHITESPACE}]`, "u");
const WHITESPACE_RUN = new RegExp(`[${WHITESPACE}]+`, "gu");
const WHITESPACE_EDGE = new RegExp(`^[${WHITESPACE}]+|[${WHITESPACE}]+$`, "gu");
const WORD_BREAK = new RegExp("[" + WHITESPACE + ";&|()<>`$\"'\\\\{}]+", "u");
// `Path` is Antigravity's `edit_file`, `write_file` and `read_file` field.
const PATH_FIELDS = [
  "file_path",
  "notebook_path",
  "path",
  "filePath",
  "target_file",
  "Path",
] as const;
const PATCH_FIELDS = ["patchText", "command", "patch", "input"] as const;
const PATCH_TOOLS = new Set(["apply_patch", "applypatch", "patch", "patch_file", "patchfile"]);
const WRITE_TOOLS = new Set([
  "edit",
  "write",
  "multiedit",
  "multi_edit",
  "notebookedit",
  "notebook_edit",
  "edit_file",
  "editfile",
  "write_file",
  "writefile",
  "write_to_file",
  "create_file",
  "createfile",
  "delete_file",
  "deletefile",
  "patch",
  "patch_file",
  "patchfile",
  "apply_patch",
  "applypatch",
  "search_replace",
  "replace_file_content",
  "multi_replace_file_content",
  "replace_in_file",
  "str_replace_editor",
  "str_replace_based_edit_tool",
  "update_file",
  "insert_text",
]);
const SHELL_WRITE_COMMANDS = new Set([
  "tee",
  "mv",
  "cp",
  "rm",
  "rmdir",
  "touch",
  "install",
  "chmod",
  "chown",
  "chgrp",
  "truncate",
  "ln",
  "mkdir",
  "mktemp",
  "dd",
  "rsync",
  "patch",
  "ed",
  "ex",
  "sponge",
]);
const SHELL_KEYWORDS = new Set(["then", "do", "else", "elif", "!", "{"]);
const SHELL_WRAPPERS: Readonly<Record<string, ReadonlySet<string>>> = {
  env: new Set(["-u", "-C", "-S"]),
  sudo: new Set(["-u", "-g", "-C", "-h", "-p", "-r", "-t"]),
  command: new Set(),
  exec: new Set(["-a"]),
  nohup: new Set(),
  time: new Set(),
  timeout: new Set(["-k", "-s", "--kill-after", "--signal"]),
  xargs: new Set(["-I", "-L", "-n", "-P", "-d", "-E", "-s"]),
};
const DEST_ONLY_VALUE_FLAGS: Readonly<Record<string, ReadonlySet<string>>> = {
  cp: new Set(["-S", "--suffix"]),
  install: new Set([
    "-g",
    "--group",
    "-m",
    "--mode",
    "-o",
    "--owner",
    "-S",
    "--suffix",
    "-Z",
    "--context",
  ]),
  ln: new Set(["-S", "--suffix"]),
  rsync: new Set([
    "-e",
    "--rsh",
    "--exclude",
    "--include",
    "--exclude-from",
    "--include-from",
    "--files-from",
    "--filter",
    "-f",
    "--compare-dest",
    "--copy-dest",
    "--link-dest",
    "--backup-dir",
    "--suffix",
    "--bwlimit",
    "--chmod",
    "--chown",
    "--log-file",
    "--temp-dir",
    "-T",
  ]),
};
const GIT_VALUE_FLAGS = new Set(["-C", "-c", "--git-dir", "--work-tree"]);
const GIT_WRITE_SUBCOMMANDS = new Set(["apply", "mv", "rm", "restore"]);
const PYTHON_WRITE_PATTERN =
  /\.write_(?:text|bytes)\b|\.write(?:lines)?\s*\(|\bopen\s*\([^)]*,\s*(?:mode\s*=\s*)?['"][rbtU]*[wa+x][rbtUwa+x]*['"]|\.open\s*\(\s*(?:mode\s*=\s*)?['"][rbtU]*[wa+x][rbtUwa+x]*['"]|\b(?:os\.(?:unlink|remove|rename|replace|chmod|mkdir|makedirs|rmdir)|shutil\.(?:copy|copy2|copyfile|copytree|move|rmtree))|\.(?:unlink|rename|replace|touch)\s*\(/u;
const NODE_WRITE_PATTERN =
  /\b(?:writeFile|writeFileSync|appendFile|appendFileSync|createWriteStream|rmSync|unlinkSync|renameSync|copyFileSync|truncateSync|chmodSync|mkdirSync|writeSync)\b|\bfs\.promises\.(?:writeFile|appendFile|rm|unlink|rename|copyFile|truncate|chmod|mkdir)\b|\bBun\.write\b|\bDeno\.write(?:Text|File)/u;
const RUBY_WRITE_PATTERN =
  /\bFile\.(?:write|open|delete|unlink|rename|truncate|chmod)\b|\bFileUtils\.(?:rm|mv|cp|touch|mkdir)/u;
const PERL_WRITE_PATTERN =
  /\bopen\s*\([^)]*,\s*['"]\+?>>?['"]|\b(?:unlink|rename|chmod|truncate)\b/u;

const pushUnique = (target: string[], items: ReadonlyArray<string>) => {
  for (const item of items) {
    if (item !== "" && !target.includes(item)) target.push(item);
  }
};

const redirectPath = (target: string): ReadonlyArray<string> => {
  const shaped = shellPaths([target]);
  if (shaped.length > 0) return shaped;
  if (
    target !== "" &&
    !target.includes("://") &&
    !target.startsWith("-") &&
    !target.startsWith("$")
  ) {
    return [target];
  }
  return [];
};

const destinationOperands = (
  args: ReadonlyArray<string>,
  valueFlags: ReadonlySet<string>,
): ReadonlyArray<string> => {
  const operands: string[] = [];
  let targetDir: string | null = null;
  let afterDoubleDash = false;
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!;
    if (!afterDoubleDash && arg === "--") {
      afterDoubleDash = true;
      continue;
    }
    if (!afterDoubleDash && arg.startsWith("-")) {
      if (arg === "-t" || arg === "--target-directory") {
        if (i + 1 < args.length) {
          targetDir = args[i + 1]!;
          i += 1;
        }
        continue;
      }
      if (arg.startsWith("--target-directory=")) {
        targetDir = arg.slice("--target-directory=".length);
        continue;
      }
      if (valueFlags.has(arg) && i + 1 < args.length) {
        i += 1;
      }
      continue;
    }
    operands.push(arg);
  }
  if (targetDir !== null) return [targetDir];
  if (operands.length >= 2) return [operands[operands.length - 1]!];
  return operands;
};

const hasInPlaceFlag = (args: ReadonlyArray<string>, scriptFlags: ReadonlySet<string>) => {
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!;
    if (arg === "--") return false;
    if (scriptFlags.has(arg)) {
      i += 1;
      continue;
    }
    if (arg === "--in-place" || arg.startsWith("--in-place=") || /^-[A-Za-z0-9]*i/u.test(arg))
      return true;
  }
  return false;
};

const segmentWriteInfo = (
  tokens: ReadonlyArray<string>,
  heredocBodies: ReadonlyArray<string>,
): { readonly isWrite: boolean; readonly paths: ReadonlyArray<string> } => {
  let i = 0;
  while (i < tokens.length) {
    const tok = tokens[i]!;
    if (SHELL_KEYWORDS.has(tok) || /^[A-Za-z_][A-Za-z0-9_]*=/u.test(tok)) {
      i += 1;
      continue;
    }
    const name = basename(tok);
    const valueFlags = SHELL_WRAPPERS[name];
    if (valueFlags !== undefined) {
      i += 1;
      while (i < tokens.length && tokens[i]!.startsWith("-")) {
        const flag = tokens[i]!;
        i += 1;
        if (flag === "--") break;
        if (valueFlags.has(flag) && i < tokens.length) i += 1;
      }
      if (name === "timeout" && i < tokens.length) i += 1;
      continue;
    }
    if (name === "uv" && tokens[i + 1] === "run") {
      i += 2;
      while (i < tokens.length && tokens[i]!.startsWith("-")) i += 1;
      continue;
    }
    break;
  }
  const head = tokens[i];
  if (head === undefined) return { isWrite: false, paths: [] };
  const cmd = basename(head);
  const args = tokens.slice(i + 1);
  if (cmd === "dd") {
    const outputs: string[] = [];
    for (const arg of args) {
      if (arg.startsWith("of=")) pushUnique(outputs, redirectPath(arg.slice(3)));
    }
    return outputs.length > 0 ? { isWrite: true, paths: outputs } : { isWrite: false, paths: [] };
  }
  const destFlags = DEST_ONLY_VALUE_FLAGS[cmd];
  if (destFlags !== undefined) {
    return { isWrite: true, paths: shellPaths(destinationOperands(args, destFlags)) };
  }
  if (SHELL_WRITE_COMMANDS.has(cmd)) return { isWrite: true, paths: shellPaths(args) };
  if (cmd === "sed" && hasInPlaceFlag(args, new Set(["-e", "-f"]))) {
    return { isWrite: true, paths: shellPaths(args) };
  }
  if (cmd === "perl" || cmd === "ruby") {
    if (hasInPlaceFlag(args, new Set(["-e", "-E"]))) {
      return { isWrite: true, paths: shellPaths(args) };
    }
    const segmentText = [...args, ...heredocBodies].join("\n");
    const pattern = cmd === "ruby" ? RUBY_WRITE_PATTERN : PERL_WRITE_PATTERN;
    if (pattern.test(segmentText)) {
      return { isWrite: true, paths: shellPaths(words(segmentText)) };
    }
  }
  if (cmd === "git") {
    let j = 0;
    while (j < args.length && args[j]!.startsWith("-")) {
      const flag = args[j]!;
      j += 1;
      if (GIT_VALUE_FLAGS.has(flag) && j < args.length) j += 1;
    }
    const sub = args[j];
    if (sub !== undefined && GIT_WRITE_SUBCOMMANDS.has(sub)) {
      return { isWrite: true, paths: shellPaths(args.slice(j + 1)) };
    }
    if (sub === "checkout") {
      const dashDash = args.indexOf("--", j + 1);
      if (dashDash >= 0) {
        return { isWrite: true, paths: shellPaths(args.slice(dashDash + 1)) };
      }
    }
  }
  if (/^python(?:3(?:\.\d+)?)?$/u.test(cmd)) {
    const segmentText = [...args, ...heredocBodies].join("\n");
    if (PYTHON_WRITE_PATTERN.test(segmentText)) {
      return { isWrite: true, paths: shellPaths(words(segmentText)) };
    }
  }
  if (cmd === "node" || cmd === "bun" || cmd === "deno") {
    const segmentText = [...args, ...heredocBodies].join("\n");
    if (NODE_WRITE_PATTERN.test(segmentText)) {
      return { isWrite: true, paths: shellPaths(words(segmentText)) };
    }
  }
  return { isWrite: false, paths: [] };
};

const applyPatchPaths = (toolInput: Record<string, unknown>): ReadonlyArray<string> => {
  const patch = PATCH_FIELDS.map((f) => toolInput[f]).find(
    (v): v is string => typeof v === "string" && v !== "",
  );
  if (patch === undefined) return [];
  const out: string[] = [];
  for (const m of patch.matchAll(/^\*\*\* (?:(?:Add|Update|Delete) File|Move to): (.+)$/gmu)) {
    const file = m[1]!.trim();
    if (file !== "" && !out.includes(file)) out.push(file);
  }
  return out;
};

/**
 * Words of a shell command that name a file, so `path:` keys match files reached through
 * the shell: anything with a `/` or a leading `~`, a `file:` URI without its query,
 * the value of `VAR=path`, and a bare name with an extension (relative to the cwd). No
 * general shell parsing: a word is a path by its shape. Web URLs are not paths.
 */
const shellPaths = (ws: ReadonlyArray<string>) => {
  const out: string[] = [];
  for (const word of ws) {
    let w = word.replace(/^[A-Za-z_][A-Za-z0-9_]*=/u, "");
    if (w.startsWith("file:")) w = w.replace(/^file:(?:\/\/)?/u, "").replace(/[?#].*$/u, "");
    else if (w.includes("://") || w.startsWith("-")) continue;
    const shaped = w.includes("/") || w.startsWith("~") || /^[^/]+\.[A-Za-z0-9]{1,10}$/u.test(w);
    if (shaped && w !== "" && !out.includes(w)) out.push(w);
  }
  return out;
};

// Literal markers use the same ASCII shell boundaries in both languages, including Unicode.
const HEREDOC_START = new RegExp(
  String.raw`^<<(-?)[${WHITESPACE.slice(0, 2)}]*(['"]?)([^${WHITESPACE};&|()<>'"\\]+)\2(?=$|[${WHITESPACE};&|()<>])`,
  "u",
);
const SHELL_BREAK = new RegExp(`[${WHITESPACE};&|()<>]`, "u");
const REDIRECTION = /^(?:[0-9]+)?(<<<|[<>][&<>|]?)/u;

/** A quote inside an expansion belongs to that expansion, not the enclosing string. */
const quotedEnd = (text: string, start: number): number => {
  const quote = text[start];
  const ansi = quote === "'" && text[start - 1] === "$";
  let i = start + 1;
  while (i < text.length) {
    if (text[i] === quote) return i;
    if ((quote === '"' || ansi) && text[i] === "\\") {
      i += 2;
      continue;
    }
    const expansion = quote === '"' ? expansionAt(text, i) : null;
    i = expansion === null ? i + 1 : expansion.end;
  }
  return i;
};

/** Find a balanced expansion boundary, ignoring delimiters in quotes or nested expansions. */
const expansionEnd = (text: string, start: number, close: string): number => {
  let i = start;
  let depth = 0;
  while (i < text.length) {
    const ch = text[i];
    if (ch === "\\") {
      i += 2;
      continue;
    }
    if (depth === 0 && text.startsWith(close, i)) return i;
    // Legacy backtick boundaries are found before the body is parsed as shell code.
    if (close === "`") {
      i += 1;
      continue;
    }
    if (ch === "'" || ch === '"') {
      i = quotedEnd(text, i) + 1;
      continue;
    }
    const expansion = expansionAt(text, i);
    if (expansion !== null) {
      i = expansion.end;
      continue;
    }
    if (ch === (close === "}" ? "{" : "(")) depth += 1;
    else if (depth > 0 && ch === close[0]) depth -= 1;
    i += 1;
  }
  return text.length;
};

const expansionAt = (
  text: string,
  start: number,
): { body: string; end: number; command: boolean } | null => {
  const backtick = text[start] === "`";
  const arithmetic = text.startsWith("$((", start);
  const parameter = text.startsWith("${", start);
  if (!backtick && !parameter && !text.startsWith("$(", start)) return null;
  const width = backtick ? 1 : arithmetic ? 3 : 2;
  const close = backtick ? "`" : parameter ? "}" : arithmetic ? "))" : ")";
  const stop = expansionEnd(text, start + width, close);
  let body = text.slice(start + width, stop);
  // Backticks remove one escape layer before the shell reads their command body.
  if (backtick) body = body.replace(/\\([$`\\])/gu, "$1");
  return {
    body,
    end: Math.min(stop + close.length, text.length),
    command: !arithmetic && !parameter,
  };
};

/** Keep executable substitutions in expanded data; skip escape pairs so parity is preserved. */
const substitutions = (text: string): string => {
  const out: string[] = [];
  let i = 0;
  while (i < text.length) {
    if (text[i] === "\\") {
      i += 2;
      continue;
    }
    const expansion = expansionAt(text, i);
    if (expansion === null) {
      i += 1;
      continue;
    }
    out.push(expansion.command ? visibleCommand(expansion.body) : substitutions(expansion.body));
    i = expansion.end;
  }
  return out.join(" ; ");
};
const SHELLS = new Set(["sh", "bash", "zsh", "dash", "ksh"]);
const ANSI_ESCAPES: Record<string, string> = {
  a: "\x07",
  b: "\b",
  e: "\x1b",
  E: "\x1b",
  f: "\f",
  n: "\n",
  r: "\r",
  t: "\t",
  v: "\v",
  "\\": "\\",
  "'": "'",
  '"': '"',
  "?": "?",
};
const ANSI_NUMBER =
  /^\\(?:([0-7]{1,3})|x([A-Fa-f0-9]{1,2})|u([A-Fa-f0-9]{1,4})|U([A-Fa-f0-9]{1,8}))/u;

/** One shell word: dequote its value, retaining unquoted fragments and executed substitutions. */
const shellWord = (text: string, start: number) => {
  let i = start;
  let quote = "";
  let quoted = false;
  let ansiStart = 0;
  let value = "";
  let plain = "";
  const runs: string[] = [];
  const rawRuns: string[] = [];
  while (i < text.length) {
    const ch = text[i]!;
    if (quote === "" && SHELL_BREAK.test(ch)) break;
    if (ch === quote || (quote === "$'" && ch === "'")) {
      if (quote === "$'") {
        // Bash cannot keep a NUL in a word; only this ANSI-C segment ends there.
        const nul = value.indexOf("\0", ansiStart);
        if (nul >= 0) value = value.slice(0, nul);
      }
      quote = "";
      i += 1;
      continue;
    }
    if (quote === "" && text.startsWith("$'", i)) {
      quote = "$'";
      quoted = true;
      ansiStart = value.length;
      i += 2;
      continue;
    }
    if (quote === "" && (ch === "'" || ch === '"')) {
      quote = ch;
      quoted = true;
      i += 1;
      continue;
    }
    if (ch === "\\" && quote !== "'") {
      const next = text[i + 1] ?? "";
      if (quote === "$'") {
        const numeric = ANSI_NUMBER.exec(text.slice(i));
        if (numeric !== null) {
          const digits = numeric[1] ?? numeric[2] ?? numeric[3] ?? numeric[4]!;
          const code = Number.parseInt(digits, numeric[1] === undefined ? 16 : 8);
          value += code <= 0x10ffff ? String.fromCodePoint(code) : numeric[0];
          i += numeric[0].length;
        } else {
          value += ANSI_ESCAPES[next] ?? ch + next;
          i += 2;
        }
        continue;
      }
      if (quote === "" || '$`"\\\n'.includes(next)) {
        if (next !== "\n") value += next;
      } else value += ch + next;
      if (quote === "" && next !== "\n") plain += next;
      i += 2;
      continue;
    }
    const expansion = quote === "'" || quote === "$'" ? null : expansionAt(text, i);
    if (expansion !== null) {
      const raw = text.slice(i, expansion.end);
      value += raw;
      if (quote === "" && !expansion.command) plain += raw;
      runs.push(expansion.command ? visibleCommand(expansion.body) : substitutions(expansion.body));
      if (expansion.command) rawRuns.push(expansion.body);
      else rawRuns.push(...rawSubstitutions(expansion.body));
      i = expansion.end;
      continue;
    }
    value += ch;
    if (quote === "") plain += ch;
    i += 1;
  }
  return { value, plain, quoted, runs: runs.join(" ; "), rawRuns, end: i };
};

const rawSubstitutions = (text: string): ReadonlyArray<string> => {
  const out: string[] = [];
  let i = 0;
  while (i < text.length) {
    if (text[i] === "\\") {
      i += 2;
      continue;
    }
    const expansion = expansionAt(text, i);
    if (expansion === null) {
      i += 1;
      continue;
    }
    if (expansion.command) out.push(expansion.body);
    else out.push(...rawSubstitutions(expansion.body));
    i = expansion.end;
  }
  return out;
};

/** Collect shell write intent and exact written paths using the same lexer as `visibleCommand`. */
const collectShellWrites = (
  command: string,
): { readonly isWrite: boolean; readonly writePaths: ReadonlyArray<string> } => {
  const text = command;
  let i = 0;
  let shell: "none" | "options" | "script" = "none";
  let pendingRedir: string | null = null;
  let hasWrite = false;
  const writePaths: string[] = [];
  const segment: string[] = [];
  const heredocs: Array<{ word: string; expands: boolean; stripTabs: boolean }> = [];
  const mergeNested = (nested: {
    readonly isWrite: boolean;
    readonly writePaths: ReadonlyArray<string>;
  }) => {
    if (nested.isWrite) hasWrite = true;
    pushUnique(writePaths, nested.writePaths);
  };
  const flushRedir = (target: string | null) => {
    if (pendingRedir === null) return;
    const op = pendingRedir;
    pendingRedir = null;
    if (op === ">&" && target !== null && (target === "-" || /^\d+$/u.test(target))) return;
    if (target === "/dev/null") return;
    if (target !== null && target !== "") {
      hasWrite = true;
      pushUnique(writePaths, redirectPath(target));
    }
  };
  const flushSegment = (heredocBodies: ReadonlyArray<string> = []) => {
    if (segment.length === 0) return;
    const info = segmentWriteInfo(segment, heredocBodies);
    segment.length = 0;
    if (info.isWrite) {
      hasWrite = true;
      pushUnique(writePaths, info.paths);
    }
  };
  while (i < text.length) {
    const ch = text[i]!;
    const redirection = REDIRECTION.exec(text.slice(i));
    const operator = redirection === null ? i : i + redirection[0].length - redirection[1]!.length;
    const opening = redirection?.[1] === "<<" ? HEREDOC_START.exec(text.slice(operator)) : null;
    if (opening !== null) {
      heredocs.push({
        word: opening[3]!,
        expands: opening[2] === "",
        stripTabs: opening[1] === "-",
      });
      i = operator + opening[0].length;
      continue;
    }
    if (ch === "\n" && heredocs.length > 0) {
      flushRedir(null);
      shell = "none";
      let j = i + 1;
      const bodies: string[] = [];
      for (const { word, expands, stripTabs } of heredocs) {
        const end = new RegExp(
          `(^|\\n)${stripTabs ? "\\t*" : ""}${escape(word)}(?=\\n|$)`,
          "u",
        ).exec(text.slice(j));
        const stop = end === null ? text.length : j + end.index + end[0].length;
        const body = text.slice(j, end === null ? text.length : j + end.index);
        bodies.push(body);
        if (expands) {
          for (const sub of rawSubstitutions(body)) {
            mergeNested(collectShellWrites(sub));
          }
        }
        j = stop;
      }
      heredocs.length = 0;
      flushSegment(bodies);
      i = j;
      continue;
    }
    if (HAS_WHITESPACE.test(ch)) {
      if (ch === "\n") {
        flushRedir(null);
        flushSegment();
        shell = "none";
      }
      i += 1;
      continue;
    }
    if (ch === "&" && text[i + 1] === ">") {
      i += 1;
      continue;
    }
    if (/[;&|()]/u.test(ch)) {
      flushRedir(null);
      flushSegment();
      shell = "none";
      i += 1;
      continue;
    }
    if (redirection !== null) {
      flushRedir(null);
      const op = redirection[1]!;
      if (op === ">" || op === ">>" || op === ">|" || op === "<>" || op === ">&") {
        pendingRedir = op;
      }
      i += redirection[0].length;
      continue;
    }
    const word = shellWord(text, i);
    for (const sub of word.rawRuns) {
      mergeNested(collectShellWrites(sub));
    }
    if (pendingRedir !== null) {
      flushRedir(word.value);
      i = word.end;
      continue;
    }
    if (shell === "script") {
      shell = "none";
      mergeNested(collectShellWrites(word.value));
      i = word.end;
      continue;
    }
    if ((!word.quoted || !HAS_WHITESPACE.test(word.value)) && SHELLS.has(basename(word.value))) {
      shell = "options";
    } else if (shell === "options" && /^-[A-Za-z]*c[A-Za-z]*$/u.test(word.value)) {
      shell = "script";
    }
    segment.push(word.value);
    i = word.end;
  }
  flushRedir(null);
  flushSegment();
  return { isWrite: hasWrite, writePaths };
};

/**
 * Keep single quoted tokens anywhere; only quoted text with whitespace is a mention.
 * Shell names count anywhere; only the first script word after their `-c` options is scanned.
 */
const visibleCommand = (command: string): string => {
  const text = command;
  let out = "";
  let i = 0;
  let shell: "none" | "options" | "script" = "none";
  const heredocs: Array<{ word: string; expands: boolean; stripTabs: boolean }> = [];
  while (i < text.length) {
    const ch = text[i]!;
    const redirection = REDIRECTION.exec(text.slice(i));
    const operator = redirection === null ? i : i + redirection[0].length - redirection[1]!.length;
    // An unquoted `<<WORD` opens a heredoc: its body, from the next line to WORD, is data.
    const opening = redirection?.[1] === "<<" ? HEREDOC_START.exec(text.slice(operator)) : null;
    if (opening !== null) {
      heredocs.push({
        word: opening[3]!,
        expands: opening[2] === "",
        stripTabs: opening[1] === "-",
      });
      out += " ";
      i = operator + opening[0].length;
      continue;
    }
    if (ch === "\n" && heredocs.length > 0) {
      // Skip each pending heredoc body up to its terminator line.
      let j = i + 1;
      let kept = "";
      for (const { word, expands, stripTabs } of heredocs) {
        const end = new RegExp(
          `(^|\\n)${stripTabs ? "\\t*" : ""}${escape(word)}(?=\\n|$)`,
          "u",
        ).exec(text.slice(j));
        const stop = end === null ? text.length : j + end.index + end[0].length;
        // An unquoted marker expands the body: its substitutions run.
        if (expands)
          kept += ` ${substitutions(text.slice(j, end === null ? text.length : j + end.index))} `;
        j = stop;
      }
      heredocs.length = 0;
      out += `${kept}\n`;
      i = j;
      continue;
    }
    if (HAS_WHITESPACE.test(ch) || /[;&|()]/u.test(ch)) {
      if (/[\n;&|()]/u.test(ch)) shell = "none";
      out += ch;
      i += 1;
      continue;
    }
    if (redirection !== null) {
      // A here-string consumes one word, without opening a body on following lines.
      out += redirection[0];
      i += redirection[0].length;
      continue;
    }
    const word = shellWord(text, i);
    let kept = word.quoted ? (HAS_WHITESPACE.test(word.value) ? "" : word.value) : word.plain;
    if (shell === "script") {
      kept = visibleCommand(word.value);
      shell = "none";
    } else if (
      (!word.quoted || !HAS_WHITESPACE.test(word.value)) &&
      SHELLS.has(word.value.slice(word.value.lastIndexOf("/") + 1))
    )
      shell = "options";
    else if (shell === "options" && /^-[A-Za-z]*c[A-Za-z]*$/u.test(word.value)) shell = "script";
    out += ` ${kept} ${word.runs} `;
    i = word.end;
  }
  return out;
};

/** Tool input whose shape the exact-key matcher cannot read. */
// oxlint-disable-next-line effecttsgo/extends-native-error -- Synchronous parser errors retain their positional constructor and instanceof contract.
export class Unsupported extends Error {}

export interface Keys {
  readonly words: ReadonlyArray<string>;
  /** Absolute paths, before they are made repository-relative. */
  readonly paths: ReadonlyArray<string>;
  /** Paths written by this call, before they are made repository-relative. */
  readonly writePaths: ReadonlyArray<string>;
  readonly isWrite: boolean;
  readonly error: string | null;
}

export const words = (command: string) => command.split(WORD_BREAK).filter((w) => w !== "");

const basename = (word: string) => word.slice(word.lastIndexOf("/") + 1);

/** `key` appears as consecutive words; its first word may be an executable path. */
export const hasCommand = (have: ReadonlyArray<string>, key: ReadonlyArray<string>) =>
  have.some(
    (w, i) =>
      (w === key[0] || basename(w) === key[0]) &&
      key.slice(1).every((k, j) => have[i + 1 + j] === k),
  );

/** Error signature: lowercase, digits collapsed, whitespace collapsed. */
export const normalizeError = (text: string) =>
  text
    .toLowerCase()
    .replace(/\d+/gu, "#")
    .replace(WHITESPACE_RUN, " ")
    .replace(WHITESPACE_EDGE, "");

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/** Keys for one tool call; throws `Unsupported` for shapes it cannot read. */
export const extract = (
  tool: string,
  toolInput: unknown,
  error: string | null,
  shellTools: ReadonlyArray<string>,
): Keys => {
  if (!isObject(toolInput)) throw new Unsupported(`${tool}: input is not an object`);
  const signature = error ? normalizeError(error) : null;
  if (shellTools.includes(tool)) {
    const command = toolInput["command"] ?? toolInput["cmd"] ?? toolInput["CommandLine"];
    if (typeof command !== "string") throw new Unsupported(`${tool}: no command`);
    const shellWrites = collectShellWrites(command);
    return {
      words: words(visibleCommand(command)),
      paths: shellPaths(words(command)),
      writePaths: shellWrites.writePaths,
      isWrite: shellWrites.isWrite,
      error: signature,
    };
  }
  const normalizedTool = tool.toLowerCase();
  const fieldPaths = PATH_FIELDS.map((f) => toolInput[f]).filter(
    (v): v is string => typeof v === "string" && v !== "",
  );
  const paths =
    fieldPaths.length > 0
      ? fieldPaths
      : PATCH_TOOLS.has(normalizedTool)
        ? applyPatchPaths(toolInput)
        : [];
  if (paths.length === 0 && signature === null) {
    throw new Unsupported(`${tool}: no command or path`);
  }
  const isWrite = WRITE_TOOLS.has(normalizedTool);
  return {
    words: [],
    paths,
    writePaths: isWrite ? paths : [],
    isWrite,
    error: signature,
  };
};

const escape = (c: string) => c.replace(/[.*+?^${}()|[\]\\/]/gu, "\\$&");

const globRegexCache = new Map<string, RegExp>();

/** `**` spans directories, `*` and `?` stay inside one path part. */
export const globRegex = (pattern: string) => {
  const cached = globRegexCache.get(pattern);
  if (cached !== undefined) return cached;
  let out = "";
  let i = 0;
  while (i < pattern.length) {
    if (pattern.startsWith("**/", i)) {
      out += "(?:.*/)?";
      i += 3;
    } else if (pattern.startsWith("**", i)) {
      out += ".*";
      i += 2;
    } else if (pattern[i] === "*") {
      out += "[^/]*";
      i += 1;
    } else if (pattern[i] === "?") {
      out += "[^/]";
      i += 1;
    } else {
      out += escape(pattern[i]!);
      i += 1;
    }
  }
  const compiled = new RegExp(`^${out}$`, "u");
  if (globRegexCache.size >= 4096) {
    const oldest = globRegexCache.keys().next().value;
    if (oldest !== undefined) globRegexCache.delete(oldest);
  }
  globRegexCache.set(pattern, compiled);
  return compiled;
};

export interface EntryKeys {
  readonly commands: ReadonlyArray<ReadonlyArray<string>>;
  readonly paths: ReadonlyArray<string>;
  readonly writePaths?: ReadonlyArray<string>;
  readonly errors: ReadonlyArray<string>;
}

/** The first key of an entry that matches, as `kind:value`, else null. */
export const firstMatch = (
  entry: EntryKeys,
  keys: Keys,
  relativePaths: ReadonlyArray<string>,
  relativeWritePaths?: ReadonlyArray<string>,
) => {
  for (const prefix of entry.commands) {
    if (hasCommand(keys.words, prefix)) return `command:${prefix.join(" ")}`;
  }
  for (const pattern of entry.paths) {
    const rx = globRegex(pattern);
    if (relativePaths.some((p) => rx.test(p))) return `path:${pattern}`;
  }
  if (keys.isWrite) {
    const writeTargets = relativeWritePaths ?? relativePaths;
    for (const pattern of entry.writePaths ?? []) {
      const rx = globRegex(pattern);
      if (writeTargets.some((p) => rx.test(p))) return `write-path:${pattern}`;
    }
  }
  if (keys.error !== null) {
    for (const signature of entry.errors) {
      if (keys.error.includes(signature)) return `error:${signature}`;
    }
  }
  return null;
};
