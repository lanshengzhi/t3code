// @effect-diagnostics nodeBuiltinImport:off - supervises the instance-scoped Pike Resident Daemon process and private AF_UNIX socket.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import type { ProviderInstanceId } from "@t3tools/contracts";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import {
  PIKE_HOST_PROTOCOL_VERSION,
  decodePikeDaemonPingData,
  type PikeDaemonPingDataWire,
} from "./hostProtocolSchema.ts";
import {
  connectPikeUnixClient,
  type PikeHostProtocolClient,
  type PikeHostProtocolError,
} from "./hostProtocolClient.ts";

const MAX_UNIX_SOCKET_PATH_BYTES = 96;
const DEFAULT_MAX_SESSIONS = 32;
const DEFAULT_IDLE_TTL = "30m";
const DEFAULT_STARTUP_TIMEOUT_MS = 10_000;
const DEFAULT_RPC_TIMEOUT_MS = 5_000;
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 2_000;
const PING_POLL_INTERVAL_MS = 25;

const decodeJsonLine = Schema.decodeSync(Schema.fromJsonString(Schema.Unknown));
const encodeJsonLine = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

let nextControlRpcSeq = 0;

export class PikeDaemonSupervisorError extends Schema.TaggedError<
  PikeDaemonSupervisorError,
  { readonly brand: unique symbol }
>()("PikeDaemonSupervisorError", {
  operation: Schema.String,
  detail: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `Pike Resident Daemon ${this.operation} failed: ${this.detail}`;
  }
}

export interface PikeDaemonEndpoint {
  readonly socketPath: string;
  readonly managed: boolean;
}

export interface PikeDaemonSupervisor {
  readonly runningSocketPath: Effect.Effect<string | undefined>;
  readonly ensureRunning: () => Effect.Effect<PikeDaemonEndpoint, PikeDaemonSupervisorError>;
  readonly connectThread: () => Effect.Effect<
    PikeHostProtocolClient,
    PikeDaemonSupervisorError | PikeHostProtocolError,
    Scope.Scope
  >;
  readonly ping: () => Effect.Effect<PikeDaemonPingDataWire, PikeDaemonSupervisorError>;
  readonly closeSession: (
    key: string,
    options?: { readonly force?: boolean },
  ) => Effect.Effect<void, PikeDaemonSupervisorError>;
}

interface ManagedDaemonState {
  readonly child: NodeChildProcess.ChildProcess;
  readonly socketPath: string;
  readonly socketDir: string;
  readonly stderrTail: Array<string>;
}

function endChildStdinQuietly(child: NodeChildProcess.ChildProcess): void {
  try {
    child.stdin?.end();
  } catch {
    // Ignore already-closed stdin.
  }
}

function killChildQuietly(child: NodeChildProcess.ChildProcess, signal: NodeJS.Signals): void {
  try {
    child.kill(signal);
  } catch {
    // Ignore ESRCH.
  }
}

function computePrivateSocketLocation(
  stateDir: string,
  instanceId: ProviderInstanceId,
): { readonly socketDir: string; readonly socketPath: string } {
  const hash = NodeCrypto.createHash("sha256")
    .update(`${stateDir}\0${instanceId}\0${process.pid}`)
    .digest("hex")
    .slice(0, 12);
  const candidateDir = NodePath.join(stateDir, "pike-daemon", hash);
  const candidatePath = NodePath.join(candidateDir, "d.sock");
  if (Buffer.byteLength(candidatePath, "utf8") <= MAX_UNIX_SOCKET_PATH_BYTES) {
    return { socketDir: candidateDir, socketPath: candidatePath };
  }
  const fallbackDir = NodePath.join(NodeOS.tmpdir(), `t3p-${hash}`);
  return {
    socketDir: fallbackDir,
    socketPath: NodePath.join(fallbackDir, "d.sock"),
  };
}

function sendControlRpc(input: {
  readonly socketPath: string;
  readonly command: string;
  readonly params?: Readonly<Record<string, unknown>>;
  readonly timeoutMs: number;
}): Effect.Effect<Record<string, unknown>, PikeDaemonSupervisorError> {
  return Effect.callback<Record<string, unknown>, PikeDaemonSupervisorError>((resume) => {
    let settled = false;
    let buffer = "";
    const socket = NodeNet.createConnection({ path: input.socketPath });
    nextControlRpcSeq += 1;
    const id = `t3-ctrl-${nextControlRpcSeq}`;

    const finish = (effect: Effect.Effect<Record<string, unknown>, PikeDaemonSupervisorError>) => {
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
      socket.write(`${encodeJsonLine(frame)}\n`);
    });

    socket.on("data", (chunk: Buffer) => {
      buffer += chunk.toString("utf8");
      const nl = buffer.indexOf("\n");
      if (nl === -1) return;
      const line = buffer.slice(0, nl).trim();
      if (line.length === 0) return;
      try {
        const parsed = decodeJsonLine(line);
        if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
          finish(
            Effect.fail(
              new PikeDaemonSupervisorError({
                operation: input.command,
                detail: "Pike daemon returned non-object JSON response.",
              }),
            ),
          );
          return;
        }
        finish(Effect.succeed(parsed as Record<string, unknown>));
      } catch (cause) {
        finish(
          Effect.fail(
            new PikeDaemonSupervisorError({
              operation: input.command,
              detail: "Pike daemon returned invalid JSON.",
              cause,
            }),
          ),
        );
      }
    });

    socket.on("error", (cause: Error) => {
      finish(
        Effect.fail(
          new PikeDaemonSupervisorError({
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
          new PikeDaemonSupervisorError({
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
          new PikeDaemonSupervisorError({
            operation: input.command,
            detail: `Timed out waiting for Pike daemon response at '${input.socketPath}' after ${input.timeoutMs} ms.`,
          }),
        ),
    }),
  );
}

const pingSocket = Effect.fn("PikeDaemonSupervisor.pingSocket")(function* (
  socketPath: string,
  timeoutMs = DEFAULT_RPC_TIMEOUT_MS,
) {
  const frame = yield* sendControlRpc({
    socketPath,
    command: "daemon_ping",
    timeoutMs,
  });
  if (frame["success"] !== true) {
    return yield* new PikeDaemonSupervisorError({
      operation: "daemon_ping",
      detail:
        typeof frame["error"] === "string" ? frame["error"] : "Pike daemon_ping returned error.",
    });
  }
  const ping = yield* Effect.try({
    try: () => decodePikeDaemonPingData(frame["data"]),
    catch: (cause) =>
      new PikeDaemonSupervisorError({
        operation: "daemon_ping",
        detail: `Invalid daemon_ping payload: ${cause instanceof Error ? cause.message : String(cause)}`,
        cause,
      }),
  });
  if (ping.protocol_version !== PIKE_HOST_PROTOCOL_VERSION) {
    return yield* new PikeDaemonSupervisorError({
      operation: "daemon_ping",
      detail: `Pike daemon ${ping.pike_version} reported unsupported protocol version ${ping.protocol_version} (expected ${PIKE_HOST_PROTOCOL_VERSION}).`,
    });
  }
  return ping;
});

function waitForChildExit(
  child: NodeChildProcess.ChildProcess,
  timeoutMs: number,
): Effect.Effect<boolean> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return Effect.succeed(true);
  }
  return Effect.callback<boolean>((resume) => {
    let settled = false;
    const onExit = () => {
      if (settled) return;
      settled = true;
      resume(Effect.succeed(true));
    };
    child.once("exit", onExit);
    return Effect.sync(() => {
      if (!settled) {
        settled = true;
        child.off("exit", onExit);
      }
    });
  }).pipe(
    Effect.timeoutOrElse({
      duration: timeoutMs,
      orElse: () => Effect.succeed(false),
    }),
  );
}

function cleanupPrivateSocket(socketDir: string, socketPath: string): void {
  try {
    if (NodeFS.existsSync(socketPath)) {
      NodeFS.unlinkSync(socketPath);
    }
  } catch {
    // Ignore best-effort cleanup errors.
  }
  try {
    NodeFS.rmSync(socketDir, { recursive: true, force: true });
  } catch {
    // Ignore best-effort cleanup errors.
  }
}

export interface MakePikeDaemonSupervisorInput {
  readonly instanceId: ProviderInstanceId;
  readonly binaryPath: string;
  readonly externalSocketPath: string;
  readonly stateDir: string;
  readonly environment: NodeJS.ProcessEnv;
  readonly maxSessions?: number;
  readonly idleTtl?: string;
  readonly startupTimeoutMs?: number;
  readonly onManagedExit?: () => void;
}

export const makePikeDaemonSupervisor = Effect.fn("PikeDaemonSupervisor.make")(function* (
  input: MakePikeDaemonSupervisorInput,
): Effect.fn.Return<PikeDaemonSupervisor, never, Scope.Scope> {
  const externalSocket = input.externalSocketPath.trim();
  const isExternal = externalSocket.length > 0;
  let managedState: ManagedDaemonState | undefined;
  const startMutex = Semaphore.makeUnsafe(1);
  let disposed = false;

  const stopManagedDaemon = Effect.fn("PikeDaemonSupervisor.stopManagedDaemon")(function* () {
    const current = managedState;
    managedState = undefined;
    if (current === undefined) return;

    const { child, socketDir, socketPath } = current;
    if (child.exitCode === null && child.signalCode === null) {
      yield* sendControlRpc({
        socketPath,
        command: "daemon_shutdown",
        timeoutMs: DEFAULT_SHUTDOWN_TIMEOUT_MS,
      }).pipe(Effect.ignore);

      endChildStdinQuietly(child);

      const exitedGracefully = yield* waitForChildExit(child, DEFAULT_SHUTDOWN_TIMEOUT_MS);
      if (!exitedGracefully) {
        killChildQuietly(child, "SIGTERM");
        const exitedTerm = yield* waitForChildExit(child, 500);
        if (!exitedTerm) {
          killChildQuietly(child, "SIGKILL");
        }
      }
    }
    cleanupPrivateSocket(socketDir, socketPath);
  });

  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      disposed = true;
      if (!isExternal) {
        yield* stopManagedDaemon();
      }
    }),
  );

  const runningSocketPath: Effect.Effect<string | undefined> = isExternal
    ? Effect.succeed(externalSocket)
    : Effect.sync(() => {
        if (managedState === undefined) return undefined;
        if (managedState.child.exitCode !== null || managedState.child.signalCode !== null) {
          managedState = undefined;
          return undefined;
        }
        return managedState.socketPath;
      });

  const startManagedDaemon = Effect.fn("PikeDaemonSupervisor.startManagedDaemon")(function* () {
    if (disposed) {
      return yield* new PikeDaemonSupervisorError({
        operation: "start",
        detail: "Pike daemon supervisor has been disposed.",
      });
    }
    const existing = managedState;
    if (
      existing !== undefined &&
      existing.child.exitCode === null &&
      existing.child.signalCode === null
    ) {
      return { socketPath: existing.socketPath, managed: true } satisfies PikeDaemonEndpoint;
    }

    const { socketDir, socketPath } = computePrivateSocketLocation(
      input.stateDir,
      input.instanceId,
    );

    yield* Effect.try({
      try: () => {
        NodeFS.mkdirSync(socketDir, { recursive: true, mode: 0o700 });
        NodeFS.chmodSync(socketDir, 0o700);
        if (NodeFS.existsSync(socketPath)) {
          NodeFS.unlinkSync(socketPath);
        }
      },
      catch: (cause) =>
        new PikeDaemonSupervisorError({
          operation: "start",
          detail: `Failed to prepare private socket directory '${socketDir}': ${cause instanceof Error ? cause.message : String(cause)}`,
          cause,
        }),
    });

    const binaryPath = input.binaryPath.trim() || "pike";
    const args = [
      "daemon",
      "start",
      "--socket",
      socketPath,
      "--parent-death-exit",
      "--parent-pid",
      String(process.pid),
      "--parent-eof-stdin",
      "--max-sessions",
      String(input.maxSessions ?? DEFAULT_MAX_SESSIONS),
      "--idle-ttl",
      input.idleTtl ?? DEFAULT_IDLE_TTL,
    ];

    const resolved = yield* resolveSpawnCommand(binaryPath, args, {
      env: input.environment,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new PikeDaemonSupervisorError({
            operation: "start",
            detail: `Failed to resolve Pike binary '${binaryPath}': ${String(cause)}`,
            cause,
          }),
      ),
    );

    const stderrTail: Array<string> = [];
    const child = yield* Effect.try({
      try: () =>
        NodeChildProcess.spawn(resolved.command, resolved.args, {
          cwd: input.stateDir,
          env: input.environment,
          stdio: ["pipe", "pipe", "pipe"],
        }),
      catch: (cause) =>
        new PikeDaemonSupervisorError({
          operation: "start",
          detail: `Failed to spawn '${binaryPath}': ${cause instanceof Error ? cause.message : String(cause)}`,
          cause,
        }),
    });

    let spawnError: Error | undefined;
    child.on("error", (err) => {
      spawnError = err;
    });
    child.stdout?.resume();
    child.stderr?.on("data", (chunk: Buffer) => {
      stderrTail.push(chunk.toString("utf8"));
      if (stderrTail.length > 32) {
        stderrTail.shift();
      }
    });

    const state: ManagedDaemonState = {
      child,
      socketPath,
      socketDir,
      stderrTail,
    };

    child.once("exit", () => {
      if (managedState === state) {
        managedState = undefined;
      }
      input.onManagedExit?.();
    });

    const startedAt = yield* Clock.currentTimeMillis;
    const deadline = startedAt + (input.startupTimeoutMs ?? DEFAULT_STARTUP_TIMEOUT_MS);
    let lastError: PikeDaemonSupervisorError | undefined;
    let ready = false;

    while ((yield* Clock.currentTimeMillis) < deadline) {
      if (spawnError !== undefined) {
        cleanupPrivateSocket(socketDir, socketPath);
        return yield* new PikeDaemonSupervisorError({
          operation: "start",
          detail: `Failed to start Pike Resident Daemon '${binaryPath}': ${spawnError.message}`,
          cause: spawnError,
        });
      }
      if (child.exitCode !== null || child.signalCode !== null) {
        const stderr = stderrTail.join("").trim();
        cleanupPrivateSocket(socketDir, socketPath);
        return yield* new PikeDaemonSupervisorError({
          operation: "start",
          detail:
            stderr.length > 0
              ? `Pike Resident Daemon exited during startup (code=${child.exitCode}, signal=${child.signalCode}): ${stderr}`
              : `Pike Resident Daemon exited during startup (code=${child.exitCode}, signal=${child.signalCode}).`,
        });
      }

      const pingExit = yield* Effect.exit(pingSocket(socketPath, 500));
      if (pingExit._tag === "Success") {
        ready = true;
        break;
      }
      const err = pingExit.cause.reasons
        .map((reason) => ("error" in reason ? reason.error : undefined))
        .find((value): value is PikeDaemonSupervisorError => value !== undefined);
      if (err !== undefined && err.detail.includes("unsupported protocol version")) {
        killChildQuietly(child, "SIGTERM");
        cleanupPrivateSocket(socketDir, socketPath);
        return yield* err;
      }
      lastError = err;
      yield* Effect.sleep(PING_POLL_INTERVAL_MS);
    }

    if (!ready) {
      killChildQuietly(child, "SIGTERM");
      const stderr = stderrTail.join("").trim();
      cleanupPrivateSocket(socketDir, socketPath);
      return yield* new PikeDaemonSupervisorError({
        operation: "start",
        detail:
          stderr.length > 0
            ? `Timed out waiting for Pike Resident Daemon at '${socketPath}': ${stderr}`
            : `Timed out waiting for Pike Resident Daemon at '${socketPath}'${lastError ? ` (${lastError.detail})` : ""}.`,
      });
    }

    managedState = state;
    return { socketPath, managed: true } satisfies PikeDaemonEndpoint;
  });

  const ensureRunning = Effect.fn("PikeDaemonSupervisor.ensureRunning")(function* () {
    if (isExternal) {
      return { socketPath: externalSocket, managed: false } satisfies PikeDaemonEndpoint;
    }
    return yield* startMutex.withPermits(1)(startManagedDaemon());
  });

  return {
    runningSocketPath,
    ensureRunning,
    connectThread: Effect.fn("PikeDaemonSupervisor.connectThread")(function* () {
      const endpoint = yield* ensureRunning();
      return yield* connectPikeUnixClient({ socketPath: endpoint.socketPath });
    }),
    ping: Effect.fn("PikeDaemonSupervisor.ping")(function* () {
      const endpoint = yield* ensureRunning();
      return yield* pingSocket(endpoint.socketPath);
    }),
    closeSession: Effect.fn("PikeDaemonSupervisor.closeSession")(function* (
      key: string,
      options?: { readonly force?: boolean },
    ) {
      const socketPath = yield* runningSocketPath;
      if (socketPath === undefined) return;
      const frame = yield* sendControlRpc({
        socketPath,
        command: "daemon_close_session",
        params: { key, ...(options?.force ? { force: true } : {}) },
        timeoutMs: DEFAULT_RPC_TIMEOUT_MS,
      }).pipe(Effect.orElseSucceed(() => ({ success: true }) as Record<string, unknown>));
      if (frame["success"] !== true) {
        const message = typeof frame["error"] === "string" ? frame["error"] : "";
        if (message.includes("unknown daemon session key")) {
          return;
        }
        return yield* new PikeDaemonSupervisorError({
          operation: "daemon_close_session",
          detail: message || `Failed to close Pike session '${key}'.`,
        });
      }
    }),
  } satisfies PikeDaemonSupervisor;
});
