import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import { describe, expect, it } from "vite-plus/test";

import { decodeJsonReply, fromRunner } from "./textGenerationOperations.ts";
import { toJsonSchemaObject } from "./textGenerationUtils.ts";

const captchaAnswerFrom = (
  reply: string,
  extra?: {
    readonly accessibilityTree?: string;
    readonly previousFailure?: string;
  },
) => {
  let schema: unknown;
  let prompt = "";
  const textGeneration = fromRunner(
    "test",
    (request) => {
      schema = toJsonSchemaObject(request.outputSchema);
      prompt = request.prompt;
      return decodeJsonReply(request, "test", reply);
    },
    { enforcesOutputSchema: true },
  );
  return textGeneration
    .generateCaptchaAnswer({
      cwd: "/",
      modelSelection: { instanceId: ProviderInstanceId.make("test"), model: "test" },
      ...extra,
    })
    .pipe(
      Effect.map((answer) => ({ answer, schema, prompt })),
      Effect.runPromise,
    );
};

describe("generateCaptchaAnswer", () => {
  it("sends a schema that lists every property as required, as OpenAI strict mode demands", async () => {
    const { schema } = await captchaAnswerFrom('{"present":false}');
    const { properties, required } = schema as {
      properties: Record<string, unknown>;
      required: ReadonlyArray<string>;
    };
    expect([...required].toSorted()).toEqual(Object.keys(properties).toSorted());
    expect(properties.kind).toMatchObject({ anyOf: expect.arrayContaining([{ type: "null" }]) });
  });

  it("decodes answers that omit or null the unused fields", async () => {
    expect((await captchaAnswerFrom('{"present":false}')).answer).toEqual({ present: false });
    expect(
      (
        await captchaAnswerFrom(
          '{"present":true,"kind":"click","text":null,"locator":"aria-ref=e1","x":null,"y":null,"source":null,"target":null,"key":null,"values":null}',
        )
      ).answer,
    ).toEqual({ present: true, kind: "click", locator: "aria-ref=e1" });
  });

  it("decodes a grid answer's remaining tiles and Verify", async () => {
    expect(
      (
        await captchaAnswerFrom(
          '{"present":true,"kind":"click","text":null,"locator":"#tile-1","x":null,"y":null,"source":null,"target":null,"key":null,"values":null,"steps":[{"locator":"#tile-2","x":null,"y":null},{"locator":null,"x":12,"y":34},{"locator":null,"x":null,"y":null}]}',
        )
      ).answer,
    ).toEqual({
      present: true,
      kind: "click",
      locator: "#tile-1",
      steps: [{ locator: "#tile-2" }, { x: 12, y: 34 }, {}],
    });
  });

  it("includes previousFailure and accessibilityTree in the prompt when provided", async () => {
    const { prompt } = await captchaAnswerFrom('{"present":false}', {
      accessibilityTree: '- button "Verify" [ref=t3-a-1-e2]',
      previousFailure: 'The solver\'s click did not land: No element matches "#stale".',
    });
    expect(prompt).toContain('No element matches "#stale".');
    expect(prompt).toContain('button "Verify" [ref=t3-a-1-e2]');
  });
});
