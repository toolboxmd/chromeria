import {
  AZ,
  BOUNDARY as boundary,
  DIGIT,
  SPACE,
  WORD,
  ignorecase as ic,
  strip,
} from "./Unicode.ts";

const space = `[${SPACE}]`,
  token = `[^${SPACE}]+`;
const choices = (words: string) =>
  `(?:${words
    .split("|")
    .map((word) => ic(word))
    .join("|")})`;
const cutoff = new RegExp(
  `<${choices("t3_code_instructions|t3_code_orchestration_instructions|additional_metadata|runtime_info|t3_context|assistant_citations|t3_code_tool_use")}${boundary}|\n\n(?:${ic("provider context handoff")}\\.|${ic("context handoff ")}\\()`,
  "u",
);
const tag = choices("system-reminder|skill|environment_context|permissions instructions");
const internal = new RegExp(`<${tag}${boundary}.*?</${tag}>`, "gsu");
const request = new RegExp(`</?${ic("user_request")}>`, "gu");
const email = new RegExp(`${boundary}[${WORD}.%+-]+@[${WORD}.-]+\\.[${AZ}]{2,}${boundary}`, "gu");
const key = choices("password|token|apikey|api_key|api-key|secret|passwd");
const secret = new RegExp(
  `${boundary}(?:${ic("bearer")}${space}+|${key}${space}*[:=]${space}*)${token}|${boundary}${choices("ghp_|gho_|ghu_|ghs_|ghr_|sk-|xoxb-|xoxp-")}${token}|[${WORD}+/=-]{48,}`,
  "gu",
);

const bol = "(?:^|(?<=\n))";
const prefix = `\\[${ic("t3 code")}:`;
const note = new RegExp(`${bol}${prefix}[^\n]*?${ic("not the user")}[^\n]*?\\]${space}*`, "gu");
const alnum = `[${AZ}0-9]`;
const id = new RegExp(
  `${boundary}(?=${alnum}{7,}${boundary})(?=${alnum}*[${DIGIT}]${alnum}*[${DIGIT}])(?=${alnum}*[${AZ}])${alnum}{7,}${boundary}`,
  "gu",
);
const origin = new RegExp(
  `${bol}(?:${prefix} [^\n]*?\\]|\\[${ic("from thread ")}[^\n]*?\\]|${choices("delegated task node:|run group run-group:")}[^\n]*)${space}*`,
  "gu",
);
const quote = new RegExp(`\\[assistant-quote-[${DIGIT}]+\\]`, "gu");
const ignore = new RegExp(
  `^${choices("keep-warm ping|the user pressed|<monitor-event|<system|you are in a side chat|task notification|<task-notification|context handoff|<environment_context|<instructions>")}`,
  "u",
);

export function messageText(raw: string): string {
  const end = raw.search(cutoff);
  const extracted = strip(
    (end === -1 ? raw : raw.slice(0, end))
      .replace(internal, " ")
      .replace(request, "")
      .replace(email, "[email]")
      .replace(secret, "[redacted]"),
  );
  const text = strip(
    extracted.replace(note, "").replace(id, "[id]").replace(origin, "").replace(quote, ""),
  );
  return ignore.test(text) ? "" : text;
}

export function goalPlusLatest(first: string, tail: readonly string[]): string {
  const full = tail.join("\n\n");
  const points = Array.from(full);
  return points.length <= 3000
    ? full
    : Array.from(first).slice(0, 995).join("") + "\n[…]\n" + points.slice(-2000).join("");
}
