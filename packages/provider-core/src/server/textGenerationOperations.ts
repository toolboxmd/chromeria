import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import { TextGenerationError } from "@t3tools/contracts/git";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { formatGeneratedBranchName, sanitizeFeatureBranchName } from "@t3tools/shared/git";
import { extractJsonObject } from "@t3tools/shared/schemaJson";

import type { CaptchaAnswerGenerationResult, ProviderTextGeneration } from "./textGeneration.ts";
import {
  buildBranchNamePrompt,
  buildCommitMessagePrompt,
  buildPrContentPrompt,
  buildReviewGuidePrompt,
  buildThreadTitlePrompt,
} from "./textGenerationPrompts.ts";
import {
  sanitizeCommitSubject,
  sanitizePrTitle,
  sanitizeThreadTitle,
} from "./textGenerationUtils.ts";

export const TranscriptionPostProcessingOutput = Schema.Struct({ transcription: Schema.String });

// OpenAI strict structured outputs require every key, so unused fields are null on the wire;
// decoding still accepts them absent for runners that only read plain JSON.
const unusedAsNull = <S extends Schema.Top>(schema: S) =>
  Schema.NullOr(schema).pipe(Schema.withDecodingDefaultKey(Effect.succeed(null)));

export const CaptchaAnswerStepOutput = Schema.Struct({
  locator: unusedAsNull(Schema.String),
  x: unusedAsNull(Schema.Finite),
  y: unusedAsNull(Schema.Finite),
});

export const CaptchaAnswerOutput = Schema.Struct({
  present: Schema.Boolean,
  kind: unusedAsNull(Schema.Literals(["type", "click", "hold", "drag", "press", "select"])),
  text: unusedAsNull(Schema.String),
  locator: unusedAsNull(Schema.String),
  x: unusedAsNull(Schema.Finite),
  y: unusedAsNull(Schema.Finite),
  source: unusedAsNull(Schema.String),
  target: unusedAsNull(Schema.String),
  toX: unusedAsNull(Schema.Finite),
  toY: unusedAsNull(Schema.Finite),
  key: unusedAsNull(Schema.String),
  values: unusedAsNull(Schema.Array(Schema.String)),
  steps: unusedAsNull(Schema.Array(CaptchaAnswerStepOutput)),
});

const CAPTCHA_ANSWER_PROMPT =
  'Read the captcha widget in the attached page screenshot and answer with one JSON object. 1. "present" is false, with no other fields, when the widget needs nothing more from you: its checkbox already shows [checked] in the page tree, or it is gone; a checked checkbox is done, so never click it again. 2. Otherwise "present" is true and "kind" is one of type, click, hold, drag, press or select for the next action toward completing it, with the fields that action needs: text for type; locator written as aria-ref=<ref> exactly as the page tree shows it, or a selector, or x and y in page pixels for click; the same for hold, which presses and keeps the button down until the check fills, for a widget that says to press and hold; source and target locators for drag, or, for a slider handle the page tree does not show, x and y on the handle and toX and toY in page pixels where it must end, at the far end of its track or at the gap the puzzle piece fits; key for press; values and locator for select. A widget that timed out and shows a Retry or Try again button needs that button clicked first; the next read shows the fresh widget. 3. Batch every follow-up click that is already visible on the page in order in steps: for an image grid, put the first matching tile in locator (or x and y) and the remaining matching tiles plus the Verify button in steps; for a text or select widget with a visible Submit/Verify button, put that button click in steps. Once a grid is open, act only on its tiles or its Verify or Skip button, never the checkbox again. 4. For an image grid, first read its instruction: which object, and whether it says to click verify once there are none left. Its tiles appear in the page tree in reading order, left to right then top to bottom, so in a 3x3 grid the fifth tile is the centre and in a 4x4 grid the fifth tile starts the second row: find the matching squares in the screenshot by row and column, then take their refs by that order instead of guessing pixels. In a 4x4 grid, pick every square that shows any part of the object. A tile with a checkmark is already selected; clicking it again unselects it, so leave it out. When the instruction says to click verify once there are none left, every clicked tile is replaced by a new image: click only the matching tiles and leave Verify out, and press Verify alone on a later read once no visible tile matches. A tile that is blank or still fading in is loading; if nothing else matches, answer present true with kind null to read the page again. When no tile matches, press the Skip or Verify button. This response format overrides any output-format instructions above. Do not include Markdown fences or commentary.';

const captchaAnswerPrompt = (
  accessibilityTree: string | undefined,
  previousFailure: string | undefined,
): string => {
  const parts = [CAPTCHA_ANSWER_PROMPT];
  if (previousFailure !== undefined) {
    parts.push(
      `Previous action failed: ${previousFailure}. Choose a different valid aria-ref from the page tree or x and y coordinates.`,
    );
  }
  if (accessibilityTree !== undefined) {
    parts.push(`Page accessibility tree; use its aria-refs as locators:\n${accessibilityTree}`);
  }
  return parts.join("\n\n");
};

// Only for runners that decode JSON from plain text: with an enforced schema, also asking for
// a JSON object makes some models put a JSON string inside the "transcription" field.
const TRANSCRIPTION_JSON_REPLY_INSTRUCTION =
  'Return only a JSON object with a single "transcription" string containing the cleaned transcript. This response format overrides any output-format instructions above. Do not include Markdown fences or commentary.';

export type Operation = keyof ProviderTextGeneration;

export interface Request<S extends Schema.Top> {
  readonly operation: Operation;
  readonly cwd: string;
  readonly prompt: string;
  readonly outputSchema: S;
  readonly modelSelection: ModelSelection;
  readonly attachments?: ReadonlyArray<ChatAttachment> | undefined;
  /** Bounds the model's answer; a runner that times it itself excludes its provider's startup. */
  readonly responseTimeout?: `${number} ${Duration.Unit}` | undefined;
  /** Investigate cwd with read-only tools across turns; fail if the runner cannot guarantee read-only access. */
  readonly investigate?:
    | {
        readonly timeoutMs: number;
        /** cwd holds the content under review; paths the user configured resolve here instead. */
        readonly projectCwd: string;
      }
    | undefined;
}

const INVESTIGATION_TIMEOUT_MS = 15 * 60_000;

export const investigationUnsupported = (operation: Operation, provider: string) =>
  new TextGenerationError({
    operation,
    detail: `${provider} cannot investigate a checkout read-only. Choose another review guide model, or source control writer model when none is set.`,
  });

export type Runner = <S extends Schema.Top>(
  request: Request<S>,
) => Effect.Effect<S["Type"], TextGenerationError, S["DecodingServices"]>;

export const withoutInvestigation =
  (provider: string, run: Runner): Runner =>
  (request) =>
    request.investigate
      ? Effect.fail(investigationUnsupported(request.operation, provider))
      : run(request);

export const timeoutResponse =
  (request: Pick<Request<Schema.Top>, "operation" | "responseTimeout">) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E | TextGenerationError, R> => {
    const duration = request.responseTimeout;
    return duration === undefined
      ? effect
      : effect.pipe(
          Effect.timeoutOrElse({
            duration,
            orElse: () =>
              Effect.fail(
                new TextGenerationError({
                  operation: request.operation,
                  detail: `Timed out after ${duration}.`,
                }),
              ),
          }),
        );
  };

export const decodeJsonReply = <S extends Schema.Top>(
  request: Pick<Request<S>, "operation" | "outputSchema">,
  provider: string,
  text: string,
) => {
  const decodeOutput = Schema.decodeEffect(Schema.fromJsonString(request.outputSchema));
  return decodeOutput(extractJsonObject(text)).pipe(
    Effect.mapError(
      (cause) =>
        new TextGenerationError({
          operation: request.operation,
          detail: `${provider} returned invalid structured output.`,
          cause,
        }),
    ),
  );
};

export const generatedThreadTitle = (raw: string) => {
  const title = sanitizeThreadTitle(raw);
  // Some models echo the output schema's key instead of a title.
  return title.toLowerCase() === "title"
    ? Effect.fail(
        new TextGenerationError({
          operation: "generateThreadTitle",
          detail: 'The model returned the placeholder title "title".',
        }),
      )
    : Effect.succeed(title);
};

export function fromRunner(
  name: string,
  runner: Runner,
  options?: {
    readonly timesResponse?: boolean;
    /** The runner makes the model reply in `outputSchema`, so prompts need not ask for JSON. */
    readonly enforcesOutputSchema?: boolean;
  },
): ProviderTextGeneration {
  const run: Runner = options?.timesResponse
    ? runner
    : (request) => runner(request).pipe(timeoutResponse(request));

  const generateCommitMessage: ProviderTextGeneration["generateCommitMessage"] = Effect.fn(
    `${name}.generateCommitMessage`,
  )(function* (input) {
    const generated = yield* run({
      operation: "generateCommitMessage",
      cwd: input.cwd,
      modelSelection: input.modelSelection,
      ...buildCommitMessagePrompt({
        branch: input.branch,
        stagedSummary: input.stagedSummary,
        stagedPatch: input.stagedPatch,
        includeBranch: input.includeBranch === true,
        policy: input.policy,
      }),
    });
    return {
      subject: sanitizeCommitSubject(generated.subject),
      body: generated.body.trim(),
      ...("branch" in generated && typeof generated.branch === "string"
        ? { branch: sanitizeFeatureBranchName(generated.branch) }
        : {}),
    };
  });

  const generatePrContent: ProviderTextGeneration["generatePrContent"] = Effect.fn(
    `${name}.generatePrContent`,
  )(function* (input) {
    const generated = yield* run({
      operation: "generatePrContent",
      cwd: input.cwd,
      modelSelection: input.modelSelection,
      ...buildPrContentPrompt({
        baseBranch: input.baseBranch,
        headBranch: input.headBranch,
        commitSummary: input.commitSummary,
        diffSummary: input.diffSummary,
        diffPatch: input.diffPatch,
        policy: input.policy,
        changeRequestTemplate: input.changeRequestTemplate,
        threadContext: input.threadContext,
        producedBy: input.producedBy,
      }),
    });
    return { title: sanitizePrTitle(generated.title), body: generated.body.trim() };
  });

  const generateBranchName: ProviderTextGeneration["generateBranchName"] = Effect.fn(
    `${name}.generateBranchName`,
  )(function* (input) {
    const generated = yield* run({
      operation: "generateBranchName",
      cwd: input.cwd,
      modelSelection: input.modelSelection,
      attachments: input.attachments,
      responseTimeout: input.responseTimeout,
      ...buildBranchNamePrompt({
        message: input.message,
        attachments: input.attachments,
        naming: input.naming,
      }),
    });
    return { branch: formatGeneratedBranchName(generated.branch, input.naming) };
  });

  const generateThreadTitle: ProviderTextGeneration["generateThreadTitle"] = Effect.fn(
    `${name}.generateThreadTitle`,
  )(function* (input) {
    const generated = yield* run({
      operation: "generateThreadTitle",
      cwd: input.cwd,
      modelSelection: input.modelSelection,
      attachments: input.attachments,
      ...buildThreadTitlePrompt({
        message: input.message,
        projectTitle: input.projectTitle,
        previousTitle: input.previousTitle,
        forkSource: input.forkSource,
        referencedThreadTitles: input.referencedThreadTitles,
        linkedContext: input.linkedContext,
        attachments: input.attachments,
        instructions: input.instructions,
      }),
    });
    return {
      title: yield* generatedThreadTitle(generated.title),
      ...(generated.needsRefinement ? { needsRefinement: true } : {}),
      ...("declined" in generated && generated.declined ? { declined: true } : {}),
    };
  });

  const generateTranscriptionPostProcessing: ProviderTextGeneration["generateTranscriptionPostProcessing"] =
    Effect.fn(`${name}.generateTranscriptionPostProcessing`)(function* (input) {
      return yield* run({
        operation: "generateTranscriptionPostProcessing",
        cwd: input.cwd,
        prompt: options?.enforcesOutputSchema
          ? input.prompt
          : `${input.prompt}\n\n${TRANSCRIPTION_JSON_REPLY_INSTRUCTION}`,
        outputSchema: TranscriptionPostProcessingOutput,
        modelSelection: input.modelSelection,
      });
    });

  const generateReviewGuide: ProviderTextGeneration["generateReviewGuide"] = Effect.fn(
    `${name}.generateReviewGuide`,
  )(function* (input) {
    return yield* run({
      operation: "generateReviewGuide",
      cwd: input.cwd,
      modelSelection: input.modelSelection,
      investigate: { timeoutMs: INVESTIGATION_TIMEOUT_MS, projectCwd: input.projectCwd },
      ...buildReviewGuidePrompt(input),
    });
  });

  const generateCaptchaAnswer: ProviderTextGeneration["generateCaptchaAnswer"] = Effect.fn(
    `${name}.generateCaptchaAnswer`,
  )(function* (input) {
    return yield* run({
      operation: "generateCaptchaAnswer",
      cwd: input.cwd,
      modelSelection: input.modelSelection,
      attachments: input.attachments,
      responseTimeout: input.responseTimeout,
      prompt: captchaAnswerPrompt(input.accessibilityTree, input.previousFailure),
      outputSchema: CaptchaAnswerOutput,
    }).pipe(
      Effect.map((answer): CaptchaAnswerGenerationResult => ({
        present: answer.present,
        kind: answer.kind ?? undefined,
        text: answer.text ?? undefined,
        locator: answer.locator ?? undefined,
        x: answer.x ?? undefined,
        y: answer.y ?? undefined,
        source: answer.source ?? undefined,
        target: answer.target ?? undefined,
        toX: answer.toX ?? undefined,
        toY: answer.toY ?? undefined,
        key: answer.key ?? undefined,
        values: answer.values ?? undefined,
        steps: answer.steps?.map((step) => ({
          locator: step.locator ?? undefined,
          x: step.x ?? undefined,
          y: step.y ?? undefined,
        })),
      })),
    );
  });

  return {
    generateCommitMessage,
    generatePrContent,
    generateBranchName,
    generateThreadTitle,
    generateReviewGuide,
    generateCaptchaAnswer,
    generateTranscriptionPostProcessing,
  } satisfies ProviderTextGeneration;
}
