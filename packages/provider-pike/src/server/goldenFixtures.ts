import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import {
  decodePikeCompactSessionData,
  decodePikeDaemonAttachData,
  decodePikeDaemonPingData,
  decodePikeForkSessionData,
  decodePikeGetSnapshotData,
  decodePikeInboundFrame,
  decodePikeInitializeData,
  decodePikeInjectHistoryData,
  decodePikeResumeRunData,
  decodePikeSetPlanModeData,
  decodePikeSubmitPromptData,
  decodePikeSwitchBranchData,
} from "./hostProtocolSchema.ts";
import {
  decodePikeDaemonProbeResponse,
  decodePikeDaemonWorkspaceResponse,
  decodePikeProbeResultJson,
} from "./probeSchema.ts";

export const PIKE_GOLDEN_FIXTURE_FILES = [
  "01_handshake_and_turn_streaming.jsonl",
  "02_approvals_and_elicitation.jsonl",
  "03_steering_interrupt_and_resume.jsonl",
  "04_mcp_auth_refresh.jsonl",
  "05_probe_ready_catalog.json",
  "06_probe_unauthenticated_and_0600_warning.json",
  "07_daemon_workspace_snapshot_undecided_and_trusted.jsonl",
  "08_plan_mode_and_read_only_ceiling.jsonl",
  "09_planning_tools_and_structured_questions.jsonl",
  "10_branch_rollback_and_restart_durability.jsonl",
  "11_concurrent_fork_and_context_handoff.jsonl",
  "12_compaction_and_full_history_hydration.jsonl",
] as const;

export type PikeGoldenFixtureFile = (typeof PIKE_GOLDEN_FIXTURE_FILES)[number];

const GOLDEN_TEST_FILTER = "--test-case=*Host Protocol Golden*";

const GoldenTranscriptLineSchema = Schema.Struct({
  dir: Schema.Literals(["c2s", "s2c"]),
  frame: Schema.Record(Schema.String, Schema.Unknown),
});
const decodeGoldenTranscriptLine = Schema.decodeSync(
  Schema.fromJsonString(GoldenTranscriptLineSchema),
);

class PikeGoldenFixtureError extends Schema.TaggedError<
  PikeGoldenFixtureError,
  { readonly brand: unique symbol }
>()("PikeGoldenFixtureError", {
  detail: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return this.detail;
  }
}

export interface ValidatedGoldenFixtureFile {
  readonly file: PikeGoldenFixtureFile;
  readonly byteLength: number;
  readonly frameCount: number;
}

export interface GoldenFixtureValidationReport {
  readonly fixturesDir: string;
  readonly files: ReadonlyArray<ValidatedGoldenFixtureFile>;
}

export interface SyncPikeGoldenFixturesOptions {
  readonly mode: "sync" | "check";
  readonly pikeBin: string;
  readonly pikeRepo?: string | undefined;
  readonly goldenTestBin?: string | undefined;
  readonly targetFixturesDir?: string | undefined;
  readonly rebuild?: boolean | undefined;
  readonly runTests?: boolean | undefined;
}

export interface SyncPikeGoldenFixturesResult {
  readonly mode: "sync" | "check";
  readonly pikeBin: string;
  readonly pikeRepo: string;
  readonly sourceFixturesDir: string;
  readonly targetFixturesDir: string;
  readonly generatorCommand: string;
  readonly files: ReadonlyArray<ValidatedGoldenFixtureFile>;
  readonly testsExecuted: boolean;
}

function validateJsonlTranscript(file: PikeGoldenFixtureFile, raw: string): number {
  const lines = raw
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => line.length > 0);
  if (lines.length === 0) {
    throw new Error(`Golden transcript ${file} is empty.`);
  }

  let c2sCount = 0;
  let s2cCount = 0;
  let lastRevision: number | undefined;
  let sawToolApproval = false;
  let sawMcpElicitation = false;
  let sawMcpAuthRefresh = false;
  let sawStructuredQuestion = false;
  let sawResumeRun = false;
  let sawDaemonProbe = false;
  let sawWorkspaceSnapshotCount = 0;
  let sawPlanModeChanged = false;
  let sawTodoListUpdated = false;
  let sawProposedPlanDelta = false;
  let sawProposedPlanCommitted = false;
  let sawValidationError = false;
  let sawBranchSwitched = false;
  let sawInjectHistory = false;
  let sawForkSession = false;
  let sawDaemonForkSession = false;
  let sawCompactionCompleted = false;
  let sawGetHistory = false;

  for (let index = 0; index < lines.length; index++) {
    const line = lines[index]!;
    let parsed: { readonly dir: "c2s" | "s2c"; readonly frame: Record<string, unknown> };
    try {
      parsed = decodeGoldenTranscriptLine(line);
    } catch (error) {
      throw new Error(
        `Golden transcript ${file} line ${index + 1} is not a valid {dir, frame} envelope: ${String(error)}`,
        { cause: error },
      );
    }

    if (parsed.dir === "c2s") {
      c2sCount++;
      continue;
    }

    s2cCount++;
    try {
      const decoded = decodePikeInboundFrame(parsed.frame);
      if (decoded.type === "event" && decoded.event === "snapshot") {
        lastRevision = decoded.revision;
      } else if (decoded.type === "event" && decoded.event === "patch") {
        if (lastRevision === undefined) {
          throw new Error("Received patch event before initial snapshot.");
        }
        if (decoded.revision !== lastRevision + 1) {
          throw new Error(
            `Non-monotonic ReadModelPatch revision: expected ${lastRevision + 1}, got ${decoded.revision}.`,
          );
        }
        lastRevision = decoded.revision;
        if (decoded.patch.kind === "plan_mode_changed") sawPlanModeChanged = true;
        if (decoded.patch.kind === "todo_list_updated") sawTodoListUpdated = true;
        if (decoded.patch.kind === "proposed_plan_delta") sawProposedPlanDelta = true;
        if (decoded.patch.kind === "proposed_plan_committed") sawProposedPlanCommitted = true;
        if (decoded.patch.kind === "branch_switched") sawBranchSwitched = true;
        if (decoded.patch.kind === "compaction_completed") sawCompactionCompleted = true;
      } else if (decoded.type === "host_request") {
        if (decoded.kind === "tool_approval") sawToolApproval = true;
        if (decoded.kind === "mcp_elicitation") sawMcpElicitation = true;
        if (decoded.kind === "mcp_auth_refresh") sawMcpAuthRefresh = true;
        if (decoded.kind === "structured_question") sawStructuredQuestion = true;
      } else if (decoded.type === "response" && decoded.success) {
        if (decoded.command === "initialize") {
          decodePikeInitializeData(decoded.data);
        } else if (decoded.command === "daemon_attach") {
          decodePikeDaemonAttachData(decoded.data);
        } else if (decoded.command === "daemon_ping") {
          decodePikeDaemonPingData(decoded.data);
        } else if (decoded.command === "submit_prompt") {
          decodePikeSubmitPromptData(decoded.data);
        } else if (decoded.command === "resume_run") {
          decodePikeResumeRunData(decoded.data);
          sawResumeRun = true;
        } else if (decoded.command === "daemon_probe") {
          decodePikeDaemonProbeResponse(parsed.frame);
          sawDaemonProbe = true;
        } else if (decoded.command === "daemon_workspace_snapshot") {
          decodePikeDaemonWorkspaceResponse(parsed.frame);
          sawWorkspaceSnapshotCount++;
        } else if (decoded.command === "set_plan_mode") {
          decodePikeSetPlanModeData(decoded.data);
        } else if (decoded.command === "switch_branch") {
          decodePikeSwitchBranchData(decoded.data);
        } else if (decoded.command === "fork_session") {
          decodePikeForkSessionData(decoded.data);
          sawForkSession = true;
        } else if (decoded.command === "daemon_fork_session") {
          decodePikeForkSessionData(decoded.data);
          sawDaemonForkSession = true;
        } else if (decoded.command === "inject_history") {
          decodePikeInjectHistoryData(decoded.data);
          sawInjectHistory = true;
        } else if (decoded.command === "compact_session") {
          decodePikeCompactSessionData(decoded.data);
        } else if (decoded.command === "get_snapshot") {
          decodePikeGetSnapshotData(decoded.data);
        } else if (decoded.command === "get_history") {
          decodePikeGetSnapshotData(decoded.data);
          sawGetHistory = true;
        }
      } else if (decoded.type === "response" && !decoded.success) {
        if (decoded.error_code === "validation_error") {
          sawValidationError = true;
        }
      }
    } catch (error) {
      throw new Error(
        `Golden transcript ${file} line ${index + 1} failed Effect Schema validation: ${String(error)}`,
        { cause: error },
      );
    }
  }

  if (c2sCount === 0 || s2cCount === 0) {
    throw new Error(
      `Golden transcript ${file} must contain both c2s (${c2sCount}) and s2c (${s2cCount}) frames.`,
    );
  }
  if (file === "02_approvals_and_elicitation.jsonl" && (!sawToolApproval || !sawMcpElicitation)) {
    throw new Error(
      `Golden transcript ${file} must include both tool_approval and mcp_elicitation host_request frames.`,
    );
  }
  if (file === "03_steering_interrupt_and_resume.jsonl" && !sawResumeRun) {
    throw new Error(`Golden transcript ${file} must include a resume_run response frame.`);
  }
  if (file === "04_mcp_auth_refresh.jsonl" && !sawMcpAuthRefresh) {
    throw new Error(
      `Golden transcript ${file} must include an mcp_auth_refresh host_request frame.`,
    );
  }
  if (
    file === "07_daemon_workspace_snapshot_undecided_and_trusted.jsonl" &&
    (!sawDaemonProbe || sawWorkspaceSnapshotCount < 2)
  ) {
    throw new Error(
      `Golden transcript ${file} must include daemon_probe and both undecided/trusted daemon_workspace_snapshot responses.`,
    );
  }
  if (file === "08_plan_mode_and_read_only_ceiling.jsonl" && !sawPlanModeChanged) {
    throw new Error(`Golden transcript ${file} must include plan_mode_changed patches.`);
  }
  if (
    file === "09_planning_tools_and_structured_questions.jsonl" &&
    (!sawTodoListUpdated ||
      !sawProposedPlanDelta ||
      !sawProposedPlanCommitted ||
      !sawStructuredQuestion ||
      !sawValidationError)
  ) {
    throw new Error(
      `Golden transcript ${file} must include todo_list_updated, proposed_plan_delta/committed, structured_question host_request, and validation_error response.`,
    );
  }
  if (file === "10_branch_rollback_and_restart_durability.jsonl" && !sawBranchSwitched) {
    throw new Error(`Golden transcript ${file} must include branch_switched patches.`);
  }
  if (
    file === "11_concurrent_fork_and_context_handoff.jsonl" &&
    (!sawInjectHistory || !sawForkSession || !sawDaemonForkSession)
  ) {
    throw new Error(
      `Golden transcript ${file} must include inject_history, fork_session, and daemon_fork_session responses.`,
    );
  }
  if (
    file === "12_compaction_and_full_history_hydration.jsonl" &&
    (!sawCompactionCompleted || !sawGetHistory)
  ) {
    throw new Error(
      `Golden transcript ${file} must include compaction_completed patches and get_history response.`,
    );
  }

  return lines.length;
}

function validateFixtureContent(file: PikeGoldenFixtureFile, raw: string): number {
  if (file.endsWith(".json")) {
    try {
      decodePikeProbeResultJson(raw);
    } catch (error) {
      throw new Error(
        `Golden probe fixture ${file} failed PikeProbeResultWire Effect Schema validation: ${String(error)}`,
        { cause: error },
      );
    }
    return 1;
  }
  return validateJsonlTranscript(file, raw);
}

export const validatePikeGoldenFixturesDir = Effect.fn("validatePikeGoldenFixturesDir")(function* (
  fixturesDir: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const results: Array<ValidatedGoldenFixtureFile> = [];

  for (const file of PIKE_GOLDEN_FIXTURE_FILES) {
    const filePath = path.join(fixturesDir, file);
    const exists = yield* fs.exists(filePath).pipe(
      Effect.mapError(
        (cause) =>
          new PikeGoldenFixtureError({
            detail: `Failed checking fixture ${file}.`,
            cause,
          }),
      ),
    );
    if (!exists) {
      return yield* new PikeGoldenFixtureError({
        detail: `Missing required Pike golden fixture: ${filePath}`,
      });
    }

    const bytes = yield* fs.readFile(filePath).pipe(
      Effect.mapError(
        (cause) =>
          new PikeGoldenFixtureError({
            detail: `Failed reading fixture ${file}.`,
            cause,
          }),
      ),
    );
    const raw = new TextDecoder().decode(bytes);
    const frameCount = yield* Effect.try({
      try: () => validateFixtureContent(file, raw),
      catch: (cause) =>
        new PikeGoldenFixtureError({
          detail: `Golden fixture ${file} failed schema validation.`,
          cause,
        }),
    });

    results.push({
      file,
      byteLength: bytes.byteLength,
      frameCount,
    });
  }

  return {
    fixturesDir,
    files: results,
  } satisfies GoldenFixtureValidationReport;
});

const inferPikeRepoFromBinary = Effect.fn("inferPikeRepoFromBinary")(function* (
  pikeBinPath: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  let current = path.dirname(path.resolve(pikeBinPath));

  for (let depth = 0; depth < 6; depth++) {
    const goldenDir = path.join(current, "tests", "fixtures", "host_protocol");
    const updateScript = path.join(current, "scripts", "update_host_golden.sh");
    const [hasGoldenDir, hasUpdateScript] = yield* Effect.all([
      fs.exists(goldenDir),
      fs.exists(updateScript),
    ]).pipe(Effect.orElseSucceed(() => [false, false] as const));
    if (hasGoldenDir && hasUpdateScript) {
      return current;
    }
    const parent = path.dirname(current);
    if (parent === current) break;
    current = parent;
  }

  return yield* new PikeGoldenFixtureError({
    detail:
      `Could not infer PIKE_REPO from PIKE_BIN (${pikeBinPath}). ` +
      `Set PIKE_REPO or pass --pike-repo <path-to-pike-repo>.`,
  });
});

const runCommandCaptured = Effect.fn("runCommandCaptured")(function* (input: {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly cwd: string;
  readonly env?: Readonly<Record<string, string | undefined>> | undefined;
  readonly extendEnv?: boolean | undefined;
  readonly label: string;
}) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const [stdout, stderr, exitCode] = yield* Effect.scoped(
    Effect.gen(function* () {
      const handle = yield* spawner.spawn(
        ChildProcess.make(input.command, [...input.args], {
          cwd: input.cwd,
          ...(input.env ? { env: input.env } : {}),
          extendEnv: input.extendEnv ?? true,
        }),
      );
      return yield* Effect.all(
        [
          Stream.mkString(Stream.decodeText(handle.stdout)),
          Stream.mkString(Stream.decodeText(handle.stderr)),
          handle.exitCode,
        ],
        { concurrency: 3 },
      );
    }),
  ).pipe(
    Effect.mapError(
      (cause) =>
        new PikeGoldenFixtureError({
          detail: `Failed executing ${input.label}.`,
          cause,
        }),
    ),
  );

  if (exitCode !== 0) {
    return yield* new PikeGoldenFixtureError({
      detail: `${input.label} failed with exit code ${exitCode}.`,
    });
  }

  return { stdout, stderr };
});

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.byteLength !== b.byteLength) return false;
  for (let i = 0; i < a.byteLength; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

export const syncPikeGoldenFixtures = Effect.fn("syncPikeGoldenFixtures")(function* (
  options: SyncPikeGoldenFixturesOptions,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;

  const trimmedPikeBin = options.pikeBin.trim();
  if (trimmedPikeBin.length === 0) {
    return yield* new PikeGoldenFixtureError({
      detail: "PIKE_BIN is required. Pass --pike-bin <path-to-pike> or set PIKE_BIN=/path/to/pike.",
    });
  }
  const pikeBin = path.resolve(trimmedPikeBin);
  const pikeBinExists = yield* fs.exists(pikeBin).pipe(Effect.orElseSucceed(() => false));
  if (!pikeBinExists) {
    return yield* new PikeGoldenFixtureError({
      detail: `PIKE_BIN does not exist: ${pikeBin}`,
    });
  }

  const pikeRepo =
    options.pikeRepo && options.pikeRepo.trim().length > 0
      ? path.resolve(options.pikeRepo.trim())
      : yield* inferPikeRepoFromBinary(pikeBin);

  const sourceFixturesDir = path.join(pikeRepo, "tests", "fixtures", "host_protocol");
  const packageRoot = path.resolve(yield* path.fromFileUrl(new URL("../..", import.meta.url)));
  const targetFixturesDir =
    options.targetFixturesDir && options.targetFixturesDir.trim().length > 0
      ? path.resolve(options.targetFixturesDir.trim())
      : path.join(packageRoot, "src", "server", "__fixtures__");

  const explicitTestBin =
    options.goldenTestBin && options.goldenTestBin.trim().length > 0
      ? path.resolve(options.goldenTestBin.trim())
      : undefined;
  const siblingTestBin = path.join(path.dirname(pikeBin), "pike_tests");
  const hasSiblingTestBin =
    !options.rebuild && (yield* fs.exists(siblingTestBin).pipe(Effect.orElseSucceed(() => false)));
  const resolvedTestBin = explicitTestBin ?? (hasSiblingTestBin ? siblingTestBin : undefined);

  const baseEnvOverrides: Record<string, string | undefined> = {
    PIKE_BIN: pikeBin,
    PIKE_BUILD_DIR: path.dirname(pikeBin),
    PIKE_UPDATE_GOLDEN: undefined,
  };

  let generatorCommand: string;
  if (resolvedTestBin) {
    const testBinExists = yield* fs.exists(resolvedTestBin).pipe(Effect.orElseSucceed(() => false));
    if (!testBinExists) {
      return yield* new PikeGoldenFixtureError({
        detail: `PIKE_GOLDEN_TEST_BIN does not exist: ${resolvedTestBin}`,
      });
    }
    const env =
      options.mode === "sync" ? { ...baseEnvOverrides, PIKE_UPDATE_GOLDEN: "1" } : baseEnvOverrides;
    generatorCommand = `${resolvedTestBin} ${GOLDEN_TEST_FILTER}`;
    yield* runCommandCaptured({
      command: resolvedTestBin,
      args: [GOLDEN_TEST_FILTER],
      cwd: pikeRepo,
      env,
      extendEnv: true,
      label:
        options.mode === "sync"
          ? "Pike golden generator (PIKE_UPDATE_GOLDEN=1)"
          : "Pike golden verification (live PIKE_BIN)",
    });
  } else {
    const updateScript = path.join(pikeRepo, "scripts", "update_host_golden.sh");
    const hasUpdateScript = yield* fs.exists(updateScript).pipe(Effect.orElseSucceed(() => false));
    if (!hasUpdateScript) {
      return yield* new PikeGoldenFixtureError({
        detail:
          `Neither pike_tests (${siblingTestBin}) nor ${updateScript} was found. ` +
          `Build Pike or pass --golden-test-bin / PIKE_GOLDEN_TEST_BIN.`,
      });
    }
    if (options.mode === "check") {
      return yield* new PikeGoldenFixtureError({
        detail:
          `Cannot run --check without a compiled pike_tests binary (${siblingTestBin}). ` +
          `Build Pike first or pass --golden-test-bin / PIKE_GOLDEN_TEST_BIN.`,
      });
    }
    generatorCommand = `bash ${updateScript}`;
    yield* runCommandCaptured({
      command: "bash",
      args: [updateScript],
      cwd: pikeRepo,
      env: { ...baseEnvOverrides, PIKE_UPDATE_GOLDEN: "1" },
      extendEnv: true,
      label: "Pike scripts/update_host_golden.sh",
    });
  }

  // Validate all 7 generated source fixtures against provider-pike Effect Schemas BEFORE copying.
  const sourceReport = yield* validatePikeGoldenFixturesDir(sourceFixturesDir);

  if (options.mode === "sync") {
    yield* fs.makeDirectory(targetFixturesDir, { recursive: true }).pipe(
      Effect.mapError(
        (cause) =>
          new PikeGoldenFixtureError({
            detail: `Failed creating target fixtures directory ${targetFixturesDir}.`,
            cause,
          }),
      ),
    );
    for (const file of PIKE_GOLDEN_FIXTURE_FILES) {
      const bytes = yield* fs.readFile(path.join(sourceFixturesDir, file)).pipe(
        Effect.mapError(
          (cause) =>
            new PikeGoldenFixtureError({
              detail: `Failed reading source fixture ${file}.`,
              cause,
            }),
        ),
      );
      yield* fs.writeFile(path.join(targetFixturesDir, file), bytes).pipe(
        Effect.mapError(
          (cause) =>
            new PikeGoldenFixtureError({
              detail: `Failed writing target fixture ${file}.`,
              cause,
            }),
        ),
      );
    }
  } else {
    // --check mode: verify byte-for-byte parity between Pike's generated fixtures and provider-pike's checked-in fixtures.
    const drifted: Array<string> = [];
    for (const file of PIKE_GOLDEN_FIXTURE_FILES) {
      const srcPath = path.join(sourceFixturesDir, file);
      const dstPath = path.join(targetFixturesDir, file);
      const dstExists = yield* fs.exists(dstPath).pipe(Effect.orElseSucceed(() => false));
      if (!dstExists) {
        drifted.push(`${file} (missing in ${targetFixturesDir})`);
        continue;
      }
      const [srcBytes, dstBytes] = yield* Effect.all([
        fs.readFile(srcPath),
        fs.readFile(dstPath),
      ]).pipe(
        Effect.mapError(
          (cause) =>
            new PikeGoldenFixtureError({
              detail: `Failed reading ${file} for parity comparison.`,
              cause,
            }),
        ),
      );
      if (!bytesEqual(srcBytes, dstBytes)) {
        drifted.push(
          `${file} (byte mismatch: pike=${srcBytes.byteLength}B vs provider-pike=${dstBytes.byteLength}B)`,
        );
      }
    }
    if (drifted.length > 0) {
      return yield* new PikeGoldenFixtureError({
        detail:
          `Golden fixture drift detected between ${sourceFixturesDir} and ${targetFixturesDir}:\n` +
          drifted.map((entry) => `  - ${entry}`).join("\n") +
          `\nRun fixtures:sync with PIKE_BIN=${pikeBin} to re-sync verbatim from Pike.`,
      });
    }
  }

  // Final validation pass on targetFixturesDir to guarantee checked-in copies pass all Effect Schemas.
  const targetReport = yield* validatePikeGoldenFixturesDir(targetFixturesDir);

  let testsExecuted = false;
  if (options.runTests) {
    yield* runCommandCaptured({
      command: "vp",
      args: ["test", "run", "--config", "../../vite.config.ts", "--dir", "."],
      cwd: packageRoot,
      extendEnv: true,
      label: "@t3tools/provider-pike test suite",
    });
    testsExecuted = true;
  }

  return {
    mode: options.mode,
    pikeBin,
    pikeRepo,
    sourceFixturesDir,
    targetFixturesDir,
    generatorCommand,
    files: sourceReport.files.length === targetReport.files.length ? targetReport.files : [],
    testsExecuted,
  } satisfies SyncPikeGoldenFixturesResult;
});
