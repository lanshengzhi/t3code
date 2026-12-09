// @effect-diagnostics nodeBuiltinImport:off - Unix domain socket RPC for external Pike daemon probing.
import * as NodeNet from "node:net";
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

import type { PikeProjectTrustPolicySetting, PikeSettings } from "../settings.ts";
import {
  decodePikeDaemonProbeResponse,
  decodePikeDaemonWorkspaceResponse,
  decodePikeProbeResultJson,
  type PikeProbeResultWire,
  type PikeProbeWorkspaceWire,
} from "./probeSchema.ts";

const DEFAULT_PROBE_TIMEOUT_MS = 10_000;
const REFRESH_PROBE_TIMEOUT_MS = 25_000;

let nextDaemonRpcSeq = 0;

export class PikeProbeError extends Schema.TaggedError<
  PikeProbeError,
  { readonly brand: unique symbol }
>()("PikeProbeError", {
  operation: Schema.String,
  detail: Schema.String,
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

function resolveProjectTrustOverride(policy: PikeProjectTrustPolicySetting): boolean | undefined {
  if (policy === "always") return true;
  if (policy === "never") return false;
  return undefined;
}

function sendDaemonRpc(input: {
  readonly socketPath: string;
  readonly command: string;
  readonly params?: Readonly<Record<string, unknown>>;
  readonly timeoutMs: number;
}): Effect.Effect<unknown, PikeProbeError> {
  return Effect.callback<unknown, PikeProbeError>((resume) => {
    let settled = false;
    let buffer = "";
    const socket = NodeNet.createConnection({ path: input.socketPath });
    nextDaemonRpcSeq += 1;
    const id = `t3-probe-${nextDaemonRpcSeq}`;

    const finish = (effect: Effect.Effect<unknown, PikeProbeError>) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resume(effect);
    };

    socket.on("connect", () => {
      const frame =
        input.params !== undefined
          ? { type: "request", id, command: input.command, params: input.params }
          : { type: "request", id, command: input.command };
      socket.write(`${JSON.stringify(frame)}\n`);
    });

    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      const newlineIndex = buffer.indexOf("\n");
      if (newlineIndex === -1) return;
      const line = buffer.slice(0, newlineIndex).trim();
      if (line.length === 0) return;
      try {
        const parsed: unknown = JSON.parse(line);
        finish(Effect.succeed(parsed));
      } catch (cause) {
        finish(
          Effect.fail(
            new PikeProbeError({
              operation: input.command,
              detail: "Pike daemon returned invalid JSON.",
              cause,
            }),
          ),
        );
      }
    });

    socket.on("error", (cause) => {
      finish(
        Effect.fail(
          new PikeProbeError({
            operation: input.command,
            detail: `Could not connect to Pike daemon socket '${input.socketPath}': ${cause.message}`,
            cause,
          }),
        ),
      );
    });

    socket.on("close", () => {
      finish(
        Effect.fail(
          new PikeProbeError({
            operation: input.command,
            detail: `Pike daemon socket '${input.socketPath}' closed before responding.`,
          }),
        ),
      );
    });

    return Effect.sync(() => {
      if (!settled) {
        settled = true;
        socket.destroy();
      }
    });
  }).pipe(
    Effect.timeoutOrElse({
      duration: input.timeoutMs,
      orElse: () =>
        Effect.fail(
          new PikeProbeError({
            operation: input.command,
            detail: `Timed out waiting for Pike daemon at '${input.socketPath}' after ${input.timeoutMs} ms.`,
          }),
        ),
    }),
  );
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
    const frame = yield* sendDaemonRpc({
      socketPath,
      command: "daemon_probe",
      ...(Object.keys(params).length > 0 ? { params } : {}),
      timeoutMs,
    });
    return yield* Effect.try({
      try: () => decodePikeDaemonProbeResponse(frame),
      catch: (cause) =>
        new PikeProbeError({
          operation: "daemon_probe",
          detail: cause instanceof Error ? cause.message : String(cause),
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
            detail: `Timed out running '${binaryPath} ${args.join(" ")}' after ${timeoutMs} ms.`,
          }),
        ),
    }),
  );

  if (result.code !== 0) {
    const stderr = result.stderr.trim();
    return yield* new PikeProbeError({
      operation: "probe",
      detail:
        stderr.length > 0
          ? stderr
          : `'${binaryPath} ${args.join(" ")}' exited with status ${result.code}.`,
    });
  }

  return yield* Effect.try({
    try: () => decodePikeProbeResultJson(result.stdout),
    catch: (cause) =>
      new PikeProbeError({
        operation: "probe",
        detail: `Failed to decode Pike probe JSON output: ${cause instanceof Error ? cause.message : String(cause)}`,
        cause,
      }),
  });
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
      const frame = yield* sendDaemonRpc({
        socketPath,
        command: "daemon_workspace_snapshot",
        params,
        timeoutMs,
      });
      return yield* Effect.try({
        try: () => decodePikeDaemonWorkspaceResponse(frame),
        catch: (cause) =>
          new PikeProbeError({
            operation: "daemon_workspace_snapshot",
            detail: cause instanceof Error ? cause.message : String(cause),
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
        detail: `Pike probe for '${input.cwd}' omitted the workspace payload.`,
      });
    }
    return probe.workspace;
  },
);
