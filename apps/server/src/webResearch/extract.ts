import { html as parse5Html, parse, type DefaultTreeAdapterTypes } from "parse5";
import type { PageStatus } from "./schemas.ts";

type Node = DefaultTreeAdapterTypes.Node;
type Element = DefaultTreeAdapterTypes.Element;

const children = (node: Node): ReadonlyArray<Node> => ("childNodes" in node ? node.childNodes : []);
const attribute = (element: Element, name: string) =>
  element.attrs.find((attr) => attr.name === name)?.value;
const plain = (node: Node): string =>
  "value" in node ? node.value : children(node).map(plain).join("");
const compact = (text: string) => text.replace(/\s+/g, " ").trim();
const blocks = new Set([
  "address",
  "article",
  "aside",
  "blockquote",
  "div",
  "dl",
  "dt",
  "dd",
  "fieldset",
  "figcaption",
  "figure",
  "footer",
  "header",
  "main",
  "nav",
  "ol",
  "p",
  "section",
  "ul",
]);
const omitted = new Set(["style", "template", "svg", "canvas", "noscript"]);
const MAX_TEXT_CHARS = 4 * 1024 * 1024;
const MAX_LINK_JSON_BYTES = 32 * 1024 * 1024;

/** Full-document extraction: article-only readers lose venue tables and structured facts. */
export const extract = (html: string, url: string) => {
  const document = parse(html);
  let title: string | undefined;
  let refresh: string | undefined;
  let password = false;
  const structured: Array<string> = [];
  const links: Array<{ url: string; label: string }> = [];
  let linkBytes = 2;
  const joinChildren = (node: Node, depth: number): string => {
    const parts: Array<string> = [];
    let length = 0;
    for (const child of children(node)) {
      const text = visit(child, depth + 1);
      length += text.length;
      if (length > MAX_TEXT_CHARS)
        throw new RangeError("Research page text exceeds the extraction limit.");
      parts.push(text);
    }
    return parts.join("");
  };
  const visit = (node: Node, depth = 0): string => {
    if (depth > 512) throw new RangeError("Research page nesting exceeds the extraction limit.");
    if ("value" in node) return node.value.replace(/\s+/g, " ");
    if (!("tagName" in node)) return joinChildren(node, depth);
    const tag = node.tagName;
    if (omitted.has(tag)) return "";
    if (attribute(node, "hidden") !== undefined || attribute(node, "aria-hidden") === "true")
      return "";
    if (
      title === undefined &&
      tag === "title" &&
      node.namespaceURI === parse5Html.NS.HTML &&
      node.parentNode?.nodeName === "head"
    )
      title = compact(plain(node)).slice(0, 500);
    if (tag === "input" && attribute(node, "type")?.toLowerCase() === "password") password = true;
    if (tag === "meta" && attribute(node, "http-equiv")?.toLowerCase() === "refresh") {
      const match = /^\s*(\d+(?:\.\d+)?)\s*;\s*url\s*=\s*(.*?)\s*$/i.exec(
        attribute(node, "content") ?? "",
      );
      if (match?.[2] && Number(match[1]) <= 1) refresh = match[2].replace(/^['"]|['"]$/g, "");
    }
    if (tag === "script") {
      if (attribute(node, "type")?.toLowerCase() === "application/ld+json") {
        structured.push(plain(node).trim());
      }
      return "";
    }
    // Inspect metadata before dropping head so redirects and JSON-LD are retained.
    const inner = joinChildren(node, depth);
    if (tag === "head") return "";
    if (/^h[1-6]$/.test(tag)) return `\n\n${"#".repeat(Number(tag[1]))} ${inner.trim()}\n\n`;
    if (tag === "br") return "\n";
    if (tag === "li") return `\n- ${inner.trim()}\n`;
    if (tag === "a") {
      const href = attribute(node, "href");
      if (href) {
        const target = URL.parse(href, url);
        if (target && ["http:", "https:", "mailto:", "tel:"].includes(target.protocol)) {
          if (["http:", "https:"].includes(target.protocol)) {
            const link = { url: target.href, label: compact(inner).slice(0, 256) };
            // Bound encoded metadata independently: nested anchors can repeat label text.
            linkBytes += Buffer.byteLength(JSON.stringify(link), "utf8") + 1;
            if (linkBytes > MAX_LINK_JSON_BYTES)
              throw new RangeError("Research page links exceed the extraction limit.");
            links.push(link);
          }
          return `[${inner.trim() || target.href}](${target.href})`;
        }
      }
    }
    if (tag === "tr") return `\n| ${inner.trim()}\n`;
    if (tag === "td" || tag === "th") return `${compact(inner).replaceAll("|", "\\|")} | `;
    if (tag === "table") return `\n\n${inner.trim()}\n\n`;
    return blocks.has(tag) ? `\n\n${inner.trim()}\n\n` : inner;
  };
  const rendered = visit(document)
    // Match each whitespace run once, even when no newline follows it.
    .replace(/[\t ]+/g, (spaces: string, offset: number, source: string) =>
      source[offset + spaces.length] === "\n" ? "" : spaces,
    )
    .replace(/\n[\t ]+/g, "\n")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
  const text = [rendered, ...structured.map((json) => `JSON-LD:\n${json}`)]
    .filter(Boolean)
    .join("\n\n");
  if (text.length > MAX_TEXT_CHARS)
    throw new RangeError("Research page text exceeds the extraction limit.");
  return { title: title ?? "", text, refresh, password, visibleText: compact(rendered), links };
};

// One whole line. A sentence before or after it, on this line or another, does not match.
const JAVASCRIPT_INSTRUCTION_LINE =
  /^(?:please\s+)?(?:you\s+(?:need|must)\s+to\s+)?enable\s+javascript(?:\s+to\s+[A-Za-z0-9][A-Za-z0-9'’,-]*(?:\s+[A-Za-z0-9][A-Za-z0-9'’,-]*){0,5})?[.!]?(?:\s+(?:javascript\s+is\s+(?:required|disabled)|this\s+(?:page|site|app)\s+requires\s+javascript)[.!]?)?$/i;
const HEADING_LINE = /^#{1,6} .+$/;
const MARKDOWN_LINK = /\[[^\]\n]{1,256}\]\((?:https?:\/\/|mailto:|tel:)[^)\s]+\)/g;

const linksOnlyLine = (line: string) =>
  line.includes("](") && line.replace(MARKDOWN_LINK, "").trim() === "";

/** Headings and links stay on their own lines in page text, so prose beside an instruction stays readable. */
const instructionalJavascriptShell = (text: string) => {
  let instruction = false;
  for (const raw of text.split("\n")) {
    const line = raw.trim();
    if (line === "" || HEADING_LINE.test(line) || linksOnlyLine(line)) continue;
    if (!instruction && JAVASCRIPT_INSTRUCTION_LINE.test(line)) {
      instruction = true;
      continue;
    }
    return false;
  }
  return instruction;
};

export const CHALLENGE_TITLE =
  /just a moment|attention required|security check|verify (?:that )?you are human|access denied|robot check/;

/** Classify the document itself, so a footer's login link is not mistaken for a wall. */
export const classify = (
  page: ReturnType<typeof extract>,
  status: number,
): typeof PageStatus.Type => {
  const title = page.title.toLowerCase();
  const lead = page.visibleText.slice(0, 2000).toLowerCase();
  const short = page.visibleText.length < 4000;
  if (
    status === 429 ||
    CHALLENGE_TITLE.test(title) ||
    (short &&
      /checking your browser|verify (?:that )?you are human|complete the (?:security )?captcha|cf-chl-|unusual traffic|suspected automated|try again later/.test(
        lead,
      ))
  )
    return "challenge";
  if (status >= 400)
    return status === 401 ? "login" : status === 403 ? "challenge" : "origin_error";
  if (
    /\b(?:500 internal server error|502 bad gateway|503 service unavailable|504 gateway|website not found|site not found|account suspended|domain (?:is )?for sale|error (?:500|502|503|504|520|521|522|523|524))\b/.test(
      title,
    ) ||
    (short &&
      /\b(?:origin (?:is )?(?:unreachable|down)|(?:http\s+|error code[: ]+)?(?:500 internal server error|502 bad gateway|503 service unavailable|504 gateway timeout)|error code[: ]+(?:500|502|503|504|520|521|522|523|524)|this domain (?:is|may be) for sale|buy this domain|domain has expired|upstream connect error)\b/.test(
        lead,
      ))
  )
    return "origin_error";
  if (
    (page.password && short) ||
    /^(?:log ?in|sign ?in)(?:\s*[|:-]|$)/.test(title) ||
    (short &&
      /(?:log ?in|sign ?in) to (?:continue|view|see)|you must (?:log ?in|sign ?in)|you need to (?:log ?in|sign ?in)/.test(
        lead,
      ))
  )
    return "login";
  if (
    /before you continue|consent required|cookie consent|privacy choices/.test(title) ||
    (short &&
      /before you continue to|(?:please )?(?:accept|enable) (?:all )?cookies to (?:continue|view|access)|consent (?:is )?required/.test(
        lead,
      ))
  )
    return "consent";
  // A short page of headings, links, and one instruction line has no readable prose.
  // Longer input skips this check, so a plain-text heading run cannot blow the regex stack.
  return (page.visibleText.length < 80 || (short && instructionalJavascriptShell(page.text))) &&
    !page.text.includes("JSON-LD:")
    ? "thin"
    : "ok";
};
