import { PRISM_DELEGATE_ROLES, PRISM_ROLE_DESCRIPTIONS } from "@t3tools/contracts/prism";
import { describe, expect, it } from "vite-plus/test";

import { taskPrompt } from "../../delegatedTaskModes.ts";
import { OrchestratorToolkit } from "./tools.ts";

// Fork: tool copy upstream trims must keep these rules.
describe("fork orchestrator tool guidance", () => {
  it("delegate_task lists every Prism role without repeating the guide", () => {
    const description = OrchestratorToolkit.tools.delegate_task.description ?? "";
    for (const role of PRISM_DELEGATE_ROLES) expect(description).toContain(role);
    for (const role of PRISM_DELEGATE_ROLES)
      expect(description).not.toContain(PRISM_ROLE_DESCRIPTIONS[role]);
  });

  it("tells a computer-use child it is the driver, so it does not delegate again", () => {
    expect(taskPrompt({ task: "Open /pricing.", prismRole: "computer-use", role: "test" })).toBe(
      "Act as the computer-use sub-agent for this task.\n\nOpen /pricing.",
    );
    const writing = {
      task: "Draft a reply.",
      prismRole: "writer",
      role: "implementation",
    } as const;
    expect(taskPrompt(writing)).toContain("Act as the writer");
    expect(taskPrompt({ ...writing, prismRole: "auditor", task: "Check queue races." })).toContain(
      "Act as the auditor",
    );
    expect(taskPrompt({ ...writing, bare: {} })).toBe(writing.task);
    expect(taskPrompt({ task: "Open /pricing.", prismRole: "reviewer" })).toBe("Open /pricing.");
  });

  it("schedule_task explains the 55-minute thread binding", () => {
    const description = OrchestratorToolkit.tools.schedule_task.description ?? "";
    expect(description).toContain("55 minutes");
    expect(description).toContain("bindToCurrentThread=true");
    expect(description).toContain("bindToCurrentThread=false");
  });
});
