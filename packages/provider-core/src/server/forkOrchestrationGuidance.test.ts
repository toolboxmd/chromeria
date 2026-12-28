import { PRISM_DELEGATE_ROLES, PRISM_ROLE_DESCRIPTIONS } from "@t3tools/contracts/prism";
import { T3_CODE_TOOL_USE_INSTRUCTIONS } from "@t3tools/shared/forkToolInstructions";
import { describe, expect, it } from "vite-plus/test";

import {
  T3_CODE_BROWSER_TOOL_INSTRUCTIONS,
  T3_CODE_ORCHESTRATION_INSTRUCTIONS,
  T3_CODE_ORCHESTRATION_SECTIONS,
} from "./orchestrationInstructions.ts";

// Fork: Prism delegation guidance must survive upstream copy cuts.
describe("fork orchestration guidance", () => {
  it("names every Prism delegate role where agents read their guidance", () => {
    for (const role of PRISM_DELEGATE_ROLES) {
      expect(T3_CODE_ORCHESTRATION_INSTRUCTIONS).toContain(PRISM_ROLE_DESCRIPTIONS[role]);
      expect(T3_CODE_TOOL_USE_INSTRUCTIONS).not.toContain(PRISM_ROLE_DESCRIPTIONS[role]);
      expect(T3_CODE_TOOL_USE_INSTRUCTIONS).toContain(role);
    }
    expect(T3_CODE_ORCHESTRATION_INSTRUCTIONS).toContain(
      "When the user assigns research, design, review, judging or roasting as a task",
    );
    expect(T3_CODE_ORCHESTRATION_INSTRUCTIONS).toContain(
      'Delegate browser/desktop driving to `prismRole: "computer-use"` by default, including checks you start yourself',
    );
    expect(T3_CODE_ORCHESTRATION_INSTRUCTIONS).toContain(
      "A page open plus one snapshot, read or screenshot stays inline",
    );
    expect(T3_CODE_ORCHESTRATION_INSTRUCTIONS).toContain("unless the user chose another tool");
  });

  it("keeps each orchestration section under Codex's entry limit", () => {
    for (const section of [
      ...T3_CODE_ORCHESTRATION_SECTIONS,
      T3_CODE_BROWSER_TOOL_INSTRUCTIONS.trim(),
    ]) {
      expect(new TextEncoder().encode(section).length).toBeLessThan(4_000);
    }
  });

  it("documents the browser authentication order and scopes web_read login limits", () => {
    expect(T3_CODE_BROWSER_TOOL_INSTRUCTIONS).toContain("existing CLI or API login/token");
    expect(T3_CODE_BROWSER_TOOL_INSTRUCTIONS).toContain("preview_import_login");
    expect(T3_CODE_BROWSER_TOOL_INSTRUCTIONS).toContain("preview_fill_credential");
    expect(T3_CODE_BROWSER_TOOL_INSTRUCTIONS).toContain(
      "Ask the user to sign in only when access is unavailable",
    );
    expect(T3_CODE_ORCHESTRATION_INSTRUCTIONS).toContain("`web_read` never runs automated login");
    expect(T3_CODE_ORCHESTRATION_INSTRUCTIONS).toContain("`preview_fill_credential`");
  });
});
