import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { expect, it } from "vite-plus/test";
import { modelFields } from "./executionAccounting.ts";

it("records the selected Antigravity thought level", () => {
  expect(
    modelFields({
      instanceId: ProviderInstanceId.make("antigravity"),
      model: "gemini-4-neon",
      options: [{ id: "thought_level", value: "high" }],
    }),
  ).toEqual({ requestedModel: "gemini-4-neon", effort: "high" });
});
