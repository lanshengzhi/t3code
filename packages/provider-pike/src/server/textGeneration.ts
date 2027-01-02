import { TextGenerationError } from "@t3tools/contracts/git";
import type * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { providerProbeEnvironment } from "@t3tools/provider-core/server/snapshotProbe";
import type { ProviderTextGeneration } from "@t3tools/provider-core/server/textGeneration";
import * as TextGenerationOperations from "@t3tools/provider-core/server/textGenerationOperations";
import {
  normalizeCliError,
  toJsonSchemaObject,
} from "@t3tools/provider-core/server/textGenerationUtils";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { PikeSettings } from "../settings.ts";
import { isPikeThinkingLevel } from "./catalog.ts";
import type { PikeDaemonSupervisor } from "./daemonSupervisor.ts";
import {
  PikeGenerateErrorWire,
  decodePikeGenerateTextResponse,
  type PikeGenerateTextRequestWire,
  type PikeGenerateTextResponseWire,
} from "./hostProtocolSchema.ts";
import { resolvePikeNativeAttachments } from "./safety.ts";

const DEFAULT_GENERATE_TIMEOUT_MS = 120_000;
const CLI_GRACE_TIMEOUT_MS = 5_000;

const isTextGenerationError = Schema.is(TextGenerationError);
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decodeJson = Schema.decodeSync(Schema.fromJsonString(Schema.Unknown));
const decodeCliErrorEnvelope = Schema.decodeUnknownOption(
  Schema.Struct({
    error: PikeGenerateErrorWire,
  }),
);
const textEncoder = new TextEncoder();

function normalizeModelForGenerate(model: string): string | undefined {
  const trimmed = model.trim();
  if (trimmed.length === 0 || trimmed === "default") return undefined;
  return trimmed;
}

function resolveRequestTimeoutMs(request: TextGenerationOperations.Request<Schema.Top>): number {
  if (request.investigate !== undefined) {
    return Math.max(1_000, Math.trunc(request.investigate.timeoutMs));
  }
  if (request.responseTimeout !== undefined) {
    const millis = Duration.toMillis(request.responseTimeout);
    if (Number.isFinite(millis) && millis > 0) {
      return Math.max(1_000, Math.trunc(millis));
    }
  }
  return DEFAULT_GENERATE_TIMEOUT_MS;
}

function buildGenerateTextRequest(
  request: TextGenerationOperations.Request<Schema.Top>,
  host: ProviderHost.ProviderHost["Service"],
  timeoutMs: number,
): PikeGenerateTextRequestWire {
  const model = normalizeModelForGenerate(request.modelSelection.model);
  const rawThinking = getModelSelectionStringOptionValue(request.modelSelection, "thinking")
    ?.trim()
    .toLowerCase();
  const thinking =
    rawThinking !== undefined && isPikeThinkingLevel(rawThinking) ? rawThinking : undefined;
  const attachments = resolvePikeNativeAttachments(request.attachments, host.resolveAttachmentPath);
  const extraReadRoots: Array<string> = [];
  if (request.investigate !== undefined) {
    const projectCwd = request.investigate.projectCwd.trim();
    if (projectCwd.length > 0 && projectCwd !== request.cwd.trim()) {
      extraReadRoots.push(projectCwd);
    }
  }

  return {
    ...(model !== undefined ? { model } : {}),
    ...(thinking !== undefined ? { thinking } : {}),
    prompt: request.prompt,
    ...(attachments.length > 0 ? { attachments } : {}),
    output_schema: {
      name: request.operation,
      json_schema: toJsonSchemaObject(request.outputSchema),
      strict: true,
    },
    timeout_ms: timeoutMs,
    ...(request.investigate !== undefined
      ? {
          investigate: {
            cwd: request.cwd,
            ...(extraReadRoots.length > 0 ? { extra_read_roots: extraReadRoots } : {}),
            timeout_ms: timeoutMs,
          },
        }
      : {}),
  };
}

function extractCliErrorDetail(stdout: string, stderr: string, exitCode: number): string {
  const trimmedOut = stdout.trim();
  if (trimmedOut.length > 0) {
    try {
      const parsed = decodeJson(trimmedOut);
      const envelope = decodeCliErrorEnvelope(parsed);
      if (Option.isSome(envelope) && envelope.value.error.message.trim().length > 0) {
        return envelope.value.error.message.trim();
      }
    } catch {
      // Fall through to stderr / exit-code summary.
    }
  }
  const trimmedErr = stderr.trim();
  if (trimmedErr.length > 0) {
    return trimmedErr.slice(0, 500);
  }
  return `Pike generate exited with status ${exitCode}.`;
}

export interface MakePikeTextGenerationInput {
  readonly settings: PikeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly daemonSupervisor: PikeDaemonSupervisor;
  readonly host: ProviderHost.ProviderHost["Service"];
}

export const makePikeTextGeneration = Effect.fn("PikeTextGeneration.make")(function* (
  input: MakePikeTextGenerationInput,
): Effect.fn.Return<ProviderTextGeneration, never, ChildProcessSpawner.ChildProcessSpawner> {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  const runViaCli = Effect.fn("PikeTextGeneration.runViaCli")(function* (
    operation: TextGenerationOperations.Operation,
    cwd: string,
    wireRequest: PikeGenerateTextRequestWire,
    timeoutMs: number,
  ): Effect.fn.Return<PikeGenerateTextResponseWire, TextGenerationError> {
    const binaryPath = input.settings.binaryPath.trim() || "pike";
    const env = providerProbeEnvironment(input.environment);
    const spawnCommand = yield* resolveSpawnCommand(binaryPath, ["generate", "--json"], {
      env,
    }).pipe(
      Effect.mapError((cause) =>
        normalizeCliError("pike", operation, cause, "Failed to resolve Pike binary."),
      ),
    );

    const payloadBytes = textEncoder.encode(encodeJson(wireRequest));
    const command = ChildProcess.make(spawnCommand.command, spawnCommand.args, {
      cwd,
      env,
      stdin: "pipe",
      stdout: "pipe",
      stderr: "pipe",
    });

    const cliResult = yield* Effect.scoped(
      Effect.gen(function* () {
        const handle = yield* spawner.spawn(command);
        const [, stdout, stderr, exitCode] = yield* Effect.all(
          [
            Stream.run(Stream.make(payloadBytes), handle.stdin),
            Stream.mkString(Stream.decodeText(handle.stdout)),
            Stream.mkString(Stream.decodeText(handle.stderr)),
            handle.exitCode,
          ],
          { concurrency: 4 },
        );
        return { stdout, stderr, exitCode };
      }),
    ).pipe(
      Effect.timeoutOption(timeoutMs + CLI_GRACE_TIMEOUT_MS),
      Effect.mapError((cause) =>
        normalizeCliError("pike", operation, cause, "Pike text generation failed."),
      ),
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(
              new TextGenerationError({
                operation,
                detail: `Pike text generation timed out after ${timeoutMs} ms.`,
              }),
            ),
          onSome: (value) => Effect.succeed(value),
        }),
      ),
    );

    if (cliResult.exitCode !== 0) {
      return yield* new TextGenerationError({
        operation,
        detail: extractCliErrorDetail(cliResult.stdout, cliResult.stderr, cliResult.exitCode),
      });
    }

    return yield* Effect.try({
      try: () => decodePikeGenerateTextResponse(decodeJson(cliResult.stdout)),
      catch: (cause) =>
        new TextGenerationError({
          operation,
          detail: "Pike returned invalid JSON from 'pike generate --json'.",
          cause,
        }),
    });
  });

  const runPikeGenerate: TextGenerationOperations.Runner = Effect.fn(
    "PikeTextGeneration.runPikeGenerate",
  )(function* (request) {
    const timeoutMs = resolveRequestTimeoutMs(request);
    const wireRequest = buildGenerateTextRequest(request, input.host, timeoutMs);

    const runningSocket = yield* input.daemonSupervisor.runningSocketPath;
    const response: PikeGenerateTextResponseWire =
      runningSocket !== undefined && input.daemonSupervisor.generateText !== undefined
        ? yield* input.daemonSupervisor
            .generateText({
              request: wireRequest,
              timeoutMs: timeoutMs + CLI_GRACE_TIMEOUT_MS,
            })
            .pipe(
              Effect.mapError(
                (cause) =>
                  new TextGenerationError({
                    operation: request.operation,
                    detail: cause.detail || "Pike daemon text generation failed.",
                    cause,
                  }),
              ),
            )
        : yield* runViaCli(request.operation, request.cwd, wireRequest, timeoutMs);

    if (response.json !== undefined) {
      const decodeStructured = Schema.decodeUnknownEffect(request.outputSchema);
      return yield* decodeStructured(response.json).pipe(
        Effect.mapError(
          (cause) =>
            new TextGenerationError({
              operation: request.operation,
              detail: "Pike returned invalid structured output.",
              cause,
            }),
        ),
      );
    }

    const trimmedText = response.text.trim();
    if (trimmedText.length === 0) {
      return yield* new TextGenerationError({
        operation: request.operation,
        detail: "Pike returned empty output.",
      });
    }
    return yield* TextGenerationOperations.decodeJsonReply(request, "Pike", trimmedText);
  });

  const safeRunner: TextGenerationOperations.Runner = (request) =>
    runPikeGenerate(request).pipe(
      Effect.mapError((cause) =>
        isTextGenerationError(cause)
          ? cause
          : new TextGenerationError({
              operation: request.operation,
              detail: "Pike text generation failed.",
              cause,
            }),
      ),
    );

  return TextGenerationOperations.fromRunner("PikeTextGeneration", safeRunner, {
    timesResponse: true,
    enforcesOutputSchema: true,
  });
});
