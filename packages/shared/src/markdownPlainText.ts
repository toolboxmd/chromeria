import type { Nodes, Root, RootContent } from "mdast";
import { decodeString } from "micromark-util-decode-string";
import remarkCjkFriendly from "remark-cjk-friendly";
import remarkCjkFriendlyGfmStrikethrough from "remark-cjk-friendly-gfm-strikethrough";
import remarkGfm from "remark-gfm";
import remarkMath from "remark-math";
import remarkParse from "remark-parse";
import { unified } from "unified";
import { remarkGithubAlerts } from "./markdownGithubAlerts.ts";
import { parseMarkdownWithMath } from "./markdownMath.ts";

// Fork: plain-text copy for blockquotes and messages (toolboxmd/chromeria#1446).

// CJK emphasis closes next to CJK punctuation, as the chat renderer's does.
const parser = unified()
  .use(remarkParse)
  .use(remarkGfm)
  .use(remarkCjkFriendly)
  .use(remarkCjkFriendlyGfmStrikethrough)
  .use(remarkMath, { singleDollarTextMath: true })
  .freeze();

function parse(markdown: string): Root {
  const tree = parseMarkdownWithMath(markdown, parser);
  remarkGithubAlerts()(tree);
  return tree;
}

// Raw HTML the chat renders: breaks and block ends become line breaks, other tags drop.
function htmlText(html: string): string {
  const text = html
    .replace(/<!--[\s\S]*?-->/g, "")
    .replace(/<br\b(?:"[^"]*"|'[^']*'|[^"'>])*>/gi, "\n")
    .replace(/<\/(?:p|div|h[1-6]|blockquote|pre|ul|ol|table)>\s*/gi, "\n\n")
    .replace(/<\/(?:li|tr)>\s*/gi, "\n")
    .replace(/<\/?[A-Za-z](?:"[^"]*"|'[^']*'|[^"'>])*>/g, "");
  // HTML has no backslash escapes, so doubled backslashes come back as written.
  return decodeString(text.replaceAll("\\", "\\\\"));
}

const indent = (text: string, prefix: string) =>
  text.replace(/\n(?=.)/g, `\n${" ".repeat(prefix.length)}`);

function inline(node: Nodes): string {
  switch (node.type) {
    case "text":
    case "inlineCode":
      return node.value;
    case "html":
      return htmlText(node.value);
    case "inlineMath":
      return `$${node.value}$`;
    case "break":
      return "\n";
    case "image":
    case "imageReference":
      return node.alt ?? "";
    case "footnoteReference":
      return `[${node.label ?? node.identifier}]`;
    case "link": {
      const label = node.children.map(inline).join("");
      return label.trim() ? label : node.url;
    }
    default:
      return "children" in node ? node.children.map(inline).join("") : "";
  }
}

function blocks(nodes: ReadonlyArray<RootContent>): string {
  return nodes
    .map(block)
    .filter((text) => text.length > 0)
    .join("\n\n");
}

function block(node: RootContent): string {
  switch (node.type) {
    case "paragraph":
    case "heading":
      return inline(node);
    case "blockquote":
      return blocks(node.children);
    case "code":
      return node.value;
    case "math":
      return `$$\n${node.value}\n$$`;
    case "list": {
      const start = node.start ?? 1;
      return node.children
        .map((item, index) => {
          const marker = node.ordered ? `${start + index}. ` : "- ";
          const check = item.checked === true ? "[x] " : item.checked === false ? "[ ] " : "";
          const body = item.children
            .map(block)
            .filter((text) => text.length > 0)
            .join(item.spread ? "\n\n" : "\n");
          return marker + check + indent(body, marker + check);
        })
        .join(node.spread ? "\n\n" : "\n");
    }
    case "table":
      return node.children
        .map((row) => row.children.map((cell) => inline(cell).trim()).join("\t"))
        .join("\n");
    case "footnoteDefinition":
      return `[${node.label ?? node.identifier}] ${indent(blocks(node.children), "    ")}`;
    case "html":
      return htmlText(node.value).replace(/^\s*\n|\n\s*$/g, "");
    case "thematicBreak":
    case "definition":
    case "yaml":
      return "";
    default:
      return inline(node);
  }
}

/** Markdown as the plain text a reader sees: no quote markers, emphasis, headings or link syntax. */
export function markdownToPlainText(markdown: string): string {
  // No trim: blocks start and end with text, and code keeps its edge lines and spaces.
  return blocks(parse(markdown).children);
}
