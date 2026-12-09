import {
  ProviderCommandNotFoundError,
  ProviderProbeOutputLimitError,
  providerProbeEnvironment,
  resolveProviderProbeTimeoutMs,
  spawnAndCollect,
} from "@t3tools/provider-core/server/snapshotProbe";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import type * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { PikeSettings } from "../settings.ts";
import {
  decodePikeDaemonProbeResponse,
  decodePikeDaemonWorkspaceResponse,
  decodePikeProbeResultJson,
  type PikeProbeResultWire,
  type PikeProbeWorkspaceWire,
} from "./probeSchema.ts";
import { resolveProjectTrustOverride } from "./safety.ts";
import { sendPikeUnixControlRpc } from "./unixRpc.ts";

const DEFAULT_PROBE_TIMEOUT_MS = 10_000;
const REFRESH_PROBE_TIMEOUT_MS = 25_000;

export class PikeProbeError extends Schema.TaggedError<
  PikeProbeError,
  { readonly brand: unique symbol }
>()("PikeProbeError", {
  operation: Schema.String,
  detail: Schema.String,
  exitCode: Schema.optional(Schema.Number),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `Pike ${this.operation} failed: ${this.detail}`;
  }
}

export type PikeProbeFailure =
  | PikeProbeError
  | PlatformError.PlatformError
  | ProviderCommandNotFoundError
  | ProviderProbeOutputLimitError;

/** Clamps a workspace payload when CLI fallback runs under `projectTrustPolicy === "never"`. */
function clampWorkspaceForNeverTrust(workspace: PikeProbeWorkspaceWire): PikeProbeWorkspaceWire {
  const { workspace_models: _omittedModels, ...rest } = workspace;
  return {
    ...rest,
    project_trust: {
      ...workspace.project_trust,
      trusted: false,
    },
    project_config_loaded: false,
    skills: workspace.skills.filter((skill) => skill.scope !== "project"),
    slash_commands: workspace.slash_commands.filter((cmd) => cmd.scope !== "project"),
  };
}

export const runPikeProbe = Effect.fn("PikeProbeClient.runPikeProbe")(function* (input: {
  readonly settings: PikeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly probeCwd: string;
  readonly refresh?: boolean;
  readonly cwd?: string;
  readonly daemonSocketPathOverride?: string;
}): Effect.fn.Return<
  PikeProbeResultWire,
  PikeProbeFailure,
  ChildProcessSpawner.ChildProcessSpawner
> {
  const timeoutMs = resolveProviderProbeTimeoutMs(
    "pike",
    input.refresh ? REFRESH_PROBE_TIMEOUT_MS : DEFAULT_PROBE_TIMEOUT_MS,
    input.environment,
  );
  const socketPath =
    input.daemonSocketPathOverride?.trim() || input.settings.daemonSocketPath.trim();
  if (socketPath.length > 0) {
    const params: Record<string, unknown> = {};
    if (input.refresh) params.refresh = true;
    if (input.cwd !== undefined) params.cwd = input.cwd;
    const trustOverride = resolveProjectTrustOverride(input.settings.projectTrustPolicy);
    if (input.cwd !== undefined && trustOverride !== undefined) {
      params.project_trust_override = trustOverride;
    }
    const frame = yield* sendPikeUnixControlRpc({
      socketPath,
      command: "daemon_probe",
      idPrefix: "t3-probe",
      ...(Object.keys(params).length > 0 ? { params } : {}),
      timeoutMs,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new PikeProbeError({
            operation: "daemon_probe",
            detail: `Daemon probe RPC failed (${cause.reason}).`,
            cause,
          }),
      ),
    );
    return yield* Effect.try({
      try: () => decodePikeDaemonProbeResponse(frame),
      catch: (cause) =>
        new PikeProbeError({
          operation: "daemon_probe",
          detail: "Failed to decode Pike daemon_probe response.",
          cause,
        }),
    });
  }

  const binaryPath = input.settings.binaryPath.trim() || "pike";
  const args = ["probe", "--json"];
  if (input.refresh) args.push("--refresh");
  if (input.cwd !== undefined) args.push("--cwd", input.cwd);

  const probeEnv = providerProbeEnvironment(input.environment);
  const spawnCommand = yield* resolveSpawnCommand(binaryPath, args, { env: probeEnv });
  const command = ChildProcess.make(spawnCommand.command, spawnCommand.args, {
    cwd: input.probeCwd,
    env: probeEnv,
  });
  const result = yield* spawnAndCollect(binaryPath, command).pipe(
    Effect.timeoutOrElse({
      duration: timeoutMs,
      orElse: () =>
        Effect.fail(
          new PikeProbeError({
            operation: "probe",
            detail: `Timed out running Pike probe after ${timeoutMs} ms.`,
          }),
        ),
    }),
  );

  if (result.code !== 0) {
    return yield* new PikeProbeError({
      operation: "probe",
      detail: `Pike probe exited with status ${result.code}.`,
      exitCode: result.code,
    });
  }

  const decoded = yield* Effect.try({
    try: () => decodePikeProbeResultJson(result.stdout),
    catch: (cause) =>
      new PikeProbeError({
        operation: "probe",
        detail: "Failed to decode Pike probe JSON output.",
        cause,
      }),
  });

  if (input.settings.projectTrustPolicy === "never" && decoded.workspace !== undefined) {
    return {
      ...decoded,
      workspace: clampWorkspaceForNeverTrust(decoded.workspace),
    };
  }
  return decoded;
});

export const runPikeWorkspaceSnapshot = Effect.fn("PikeProbeClient.runPikeWorkspaceSnapshot")(
  function* (input: {
    readonly settings: PikeSettings;
    readonly environment: NodeJS.ProcessEnv;
    readonly probeCwd: string;
    readonly cwd: string;
    readonly refresh?: boolean;
    readonly daemonSocketPathOverride?: string;
  }): Effect.fn.Return<
    PikeProbeWorkspaceWire,
    PikeProbeFailure,
    ChildProcessSpawner.ChildProcessSpawner
  > {
    const timeoutMs = resolveProviderProbeTimeoutMs(
      "pike",
      input.refresh ? REFRESH_PROBE_TIMEOUT_MS : DEFAULT_PROBE_TIMEOUT_MS,
      input.environment,
    );
    const socketPath =
      input.daemonSocketPathOverride?.trim() || input.settings.daemonSocketPath.trim();
    if (socketPath.length > 0) {
      const trustOverride = resolveProjectTrustOverride(input.settings.projectTrustPolicy);
      const params: Record<string, unknown> = { cwd: input.cwd };
      if (input.refresh) params.refresh = true;
      if (trustOverride !== undefined) params.project_trust_override = trustOverride;
      const frame = yield* sendPikeUnixControlRpc({
        socketPath,
        command: "daemon_workspace_snapshot",
        idPrefix: "t3-probe",
        params,
        timeoutMs,
      }).pipe(
        Effect.mapError(
          (cause) =>
            new PikeProbeError({
              operation: "daemon_workspace_snapshot",
              detail: `Daemon workspace snapshot RPC failed (${cause.reason}).`,
              cause,
            }),
        ),
      );
      return yield* Effect.try({
        try: () => decodePikeDaemonWorkspaceResponse(frame),
        catch: (cause) =>
          new PikeProbeError({
            operation: "daemon_workspace_snapshot",
            detail: "Failed to decode Pike daemon_workspace_snapshot response.",
            cause,
          }),
      });
    }

    const probe = yield* runPikeProbe({
      settings: input.settings,
      environment: input.environment,
      probeCwd: input.probeCwd,
      cwd: input.cwd,
      ...(input.refresh !== undefined ? { refresh: input.refresh } : {}),
    });
    if (probe.workspace === undefined) {
      return yield* new PikeProbeError({
        operation: "workspace_snapshot",
        detail: "Pike probe omitted the workspace payload.",
      });
    }
    return input.settings.projectTrustPolicy === "never"
      ? clampWorkspaceForNeverTrust(probe.workspace)
      : probe.workspace;
  },
);
