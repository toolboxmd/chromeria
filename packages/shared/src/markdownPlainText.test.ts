import { describe, expect, it } from "vite-plus/test";
import { markdownToPlainText } from "./markdownPlainText.ts";

describe("markdownToPlainText", () => {
  it.each([
    ["quote markers", "> Dear Sir,\n>\n> Thank you.", "Dear Sir,\n\nThank you."],
    ["nested quotes", "> outer\n>\n> > inner\n> > more", "outer\n\ninner\nmore"],
    ["emphasis", "**bold**, *italic*, _also_ and ~~gone~~", "bold, italic, also and gone"],
    ["headings", "# Title\n\n## Sub\n\nBody", "Title\n\nSub\n\nBody"],
    ["inline code", "Run `vp i` now", "Run vp i now"],
    [
      "links",
      "See [the docs](https://example.com) or <https://t3.codes>",
      "See the docs or https://t3.codes",
    ],
    ["escapes", "1\\. not a list \\*literal\\*", "1. not a list *literal*"],
    ["images", "![a cat](cat.png)", "a cat"],
    ["fenced code", "```ts\nconst a = 1;\n```", "const a = 1;"],
    [
      "unordered lists",
      "- one\n- **two**\n  - nested\n- three",
      "- one\n- two\n  - nested\n- three",
    ],
    ["ordered lists", "3. first\n4. second", "3. first\n4. second"],
    ["task lists", "- [x] done\n- [ ] open", "- [x] done\n- [ ] open"],
    ["alerts", "> [!NOTE]\n> Remember this.", "Remember this."],
    ["thematic breaks", "Above\n\n---\n\nBelow", "Above\n\nBelow"],
    ["tables", "| a | b |\n| - | - |\n| 1 | **2** |", "a\tb\n1\t2"],
    ["hard breaks", "line one  \nline two", "line one\nline two"],
    ["inline HTML breaks", "**Dear Sir,**<br>Thank you.", "Dear Sir,\nThank you."],
    ["HTML blocks", "<p>First &amp; one.</p><p>Second.</p>", "First & one.\n\nSecond."],
    [
      "HTML entities and break attributes",
      '<p>Fee &pound;25.<br class="line">Ref 123 in C:\\dir.</p>',
      "Fee £25.\nRef 123 in C:\\dir.",
    ],
    ["repeated breaks", "Dear Sir,<br><br><br>Thank you.", "Dear Sir,\n\n\nThank you."],
    ["trailing code spaces", "```text\nACCOUNT01   \n```", "ACCOUNT01   "],
    ["empty code edge lines", "```text\n\nACCOUNT01   \n\n```", "\nACCOUNT01   \n"],
    [
      "quoted > in HTML attributes",
      '<p>Balance due.<br title="Amount > 0">Please pay within 30 days.</p>',
      "Balance due.\nPlease pay within 30 days.",
    ],
    ["CJK emphasis", "**已返回总部工作。**据美联社报道", "已返回总部工作。据美联社报道"],
    [
      "leading code indentation",
      "```py\n  # Configuration\nenabled = True\n```",
      "  # Configuration\nenabled = True",
    ],
  ])("strips %s", (_name, markdown, expected) => {
    expect(markdownToPlainText(markdown)).toBe(expected);
  });
});
