import type { Nodes, Root, RootContent } from "mdast";
import { remarkGithubAlerts } from "./markdownGithubAlerts.ts";
import { parseMarkdownWithMath } from "./markdownMath.ts";

// Fork: plain-text copy for blockquotes and messages (toolboxmd/chromeria#1446).

function parse(markdown: string): Root {
  const tree = parseMarkdownWithMath(markdown);
  remarkGithubAlerts()(tree);
  return tree;
}

const indent = (text: string, prefix: string) =>
  text.replace(/\n(?=.)/g, `\n${" ".repeat(prefix.length)}`);

function inline(node: Nodes): string {
  switch (node.type) {
    case "text":
    case "inlineCode":
    case "html":
      return node.value;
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
      return node.value;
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
  return blocks(parse(markdown).children).trim();
}
