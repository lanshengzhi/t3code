// oxlint-disable effecttsgo/node-builtin-import -- tests spawn fake daemon CLIs and inspect Unix socket permissions.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ProviderSessionId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import { PikeSettings } from "../settings.ts";
import { makePikeDaemonSupervisor } from "./daemonSupervisor.ts";
import { PikeDriver } from "./driver.ts";

const decodePikeSettings = Schema.decodeSync(PikeSettings);

function readFixture(name: string): string {
  return NodeFS.readFileSync(
    NodeURL.fileURLToPath(new URL(`./__fixtures__/${name}`, import.meta.url)),
    "utf8",
  );
}

/**
 * Generates a self-contained Node fake `pike` binary implementing `probe --json`
 * and `daemon start --socket <path> ...` with real AF_UNIX listening (mode 0600),
 * `daemon_ping`, `daemon_probe`, `daemon_workspace_snapshot`, `daemon_close_session`,
 * and `daemon_shutdown`.
 */
function makeFakePikeDaemonSource(options: {
  readonly logFile: string;
  readonly pidFile: string;
  readonly probePayloadJson: string;
  readonly workspacePayloadJson?: string;
  readonly snapshotEventJson?: string;
}): string {
  return `
    import * as fs from "node:fs";
    import * as net from "node:net";

    const args = process.argv.slice(2);
    const log = (entry) => fs.appendFileSync(${JSON.stringify(options.logFile)}, JSON.stringify(entry) + "\\n");
    log({ kind: "spawn", pid: process.pid, args });

    if (args[0] === "probe") {
      process.stdout.write(${JSON.stringify(options.probePayloadJson)});
      process.exit(0);
    }

    if (args[0] === "daemon" && args[1] === "start") {
      const sockIdx = args.indexOf("--socket");
      const socketPath = sockIdx !== -1 ? args[sockIdx + 1] : "";
      if (!socketPath) {
        process.stderr.write("missing --socket\\n");
        process.exit(2);
      }
      fs.writeFileSync(${JSON.stringify(options.pidFile)}, String(process.pid), "utf8");
      try { fs.unlinkSync(socketPath); } catch {}
      const probeData = JSON.parse(${JSON.stringify(options.probePayloadJson)});
      const workspaceData = ${options.workspacePayloadJson ? `JSON.parse(${JSON.stringify(options.workspacePayloadJson)})` : "undefined"};
      const snapshotEvent = ${options.snapshotEventJson ? `JSON.parse(${JSON.stringify(options.snapshotEventJson)})` : "undefined"};

      const server = net.createServer((socket) => {
        let buf = "";
        socket.on("data", (chunk) => {
          buf += chunk.toString("utf8");
          const parts = buf.split("\\n");
          buf = parts.pop() ?? "";
          for (const raw of parts) {
            if (!raw.trim()) continue;
            const req = JSON.parse(raw);
            log({ kind: "rpc", command: req.command, params: req.params ?? null });
            if (req.command === "daemon_ping") {
              socket.write(JSON.stringify({
                id: req.id,
                type: "response",
                command: "daemon_ping",
                success: true,
                data: {
                  pid: process.pid,
                  uptime_ms: 1,
                  sessions: 0,
                  clients: 1,
                  requests_handled: 1,
                  socket: socketPath,
                  pike_version: "0.1.0",
                  protocol_version: 1,
                  capabilities: ["host_protocol_v1", "scoped_history_projection"],
                },
              }) + "\\n");
            } else if (req.command === "daemon_probe") {
              socket.write(JSON.stringify({
                id: req.id,
                type: "response",
                command: "daemon_probe",
                success: true,
                data: probeData,
              }) + "\\n");
            } else if (req.command === "daemon_workspace_snapshot" && workspaceData) {
              socket.write(JSON.stringify({
                id: req.id,
                type: "response",
                command: "daemon_workspace_snapshot",
                success: true,
                data: workspaceData,
              }) + "\\n");
            } else if (req.command === "daemon_attach" && snapshotEvent) {
              socket.write(JSON.stringify({
                id: req.id,
                type: "response",
                command: "daemon_attach",
                success: true,
                data: {
                  key: req.params?.key ?? "k",
                  session_id: "sid_sup",
                  session_locator: "",
                  cwd: req.params?.session_spec?.cwd ?? process.cwd(),
                  model: "anth/claude-sonnet-4",
                  reused: false,
                  pike_version: "0.1.0",
                  protocol_version: 1,
                  capabilities: ["host_protocol_v1", "scoped_history_projection"],
                  history_projection: "metadata_only",
                },
              }) + "\\n");
              socket.write(JSON.stringify({ ...snapshotEvent, history_projection: "metadata_only" }) + "\\n");
            } else if (req.command === "daemon_close_session") {
              socket.write(JSON.stringify({
                id: req.id,
                type: "response",
                command: "daemon_close_session",
                success: true,
                data: { key: req.params?.key ?? "" },
              }) + "\\n");
            } else if (req.command === "daemon_shutdown") {
              socket.write(JSON.stringify({
                id: req.id,
                type: "response",
                command: "daemon_shutdown",
                success: true,
                data: { stopping: true },
              }) + "\\n", () => {
                server.close(() => {
                  try { fs.unlinkSync(socketPath); } catch {}
                  process.exit(0);
                });
              });
            }
          }
        });
      });

      server.listen(socketPath, () => {
        fs.chmodSync(socketPath, 0o600);
      });

      if (args.includes("--parent-eof-stdin")) {
        process.stdin.resume();
        process.stdin.on("end", () => {
          server.close(() => {
            try { fs.unlinkSync(socketPath); } catch {}
            process.exit(0);
          });
        });
      }
      process.on("SIGTERM", () => {
        server.close(() => {
          try { fs.unlinkSync(socketPath); } catch {}
          process.exit(0);
        });
      });
    }
  `;
}

function readLogEntries(logFile: string): ReadonlyArray<Record<string, unknown>> {
  if (!NodeFS.existsSync(logFile)) return [];
  return NodeFS.readFileSync(logFile, "utf8")
    .trim()
    .split("\n")
    .filter((line) => line.trim().length > 0)
    .map((line) => JSON.parse(line) as Record<string, unknown>);
}

describe("PikeDaemonSupervisor", () => {
  it.live(
    "starts lazily on a 0700/0600 private socket with parent-death flags, closes sessions, and shuts down cleanly on disposal",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-sup-" });
        const logFile = NodePath.join(tempDir, "events.jsonl");
        const pidFile = NodePath.join(tempDir, "daemon.pid");
        const fixture05 = readFixture("05_probe_ready_catalog.json");

        const binaryPath = writeFakeCli({
          directory: tempDir,
          name: "pike",
          source: makeFakePikeDaemonSource({
            logFile,
            pidFile,
            probePayloadJson: fixture05,
          }),
        });

        const supervisorScope = yield* Scope.make();
        const supervisor = yield* makePikeDaemonSupervisor({
          instanceId: ProviderInstanceId.make("pike-managed"),
          binaryPath,
          externalSocketPath: "",
          stateDir: tempDir,
          environment: process.env,
        }).pipe(Scope.provide(supervisorScope));

        // Lazy startup: nothing spawned yet
        assert.strictEqual(yield* supervisor.runningSocketPath, undefined);
        assert.strictEqual(readLogEntries(logFile).length, 0);

        const endpoint = yield* supervisor.ensureRunning();
        assert.strictEqual(endpoint.managed, true);
        assert.strictEqual(yield* supervisor.runningSocketPath, endpoint.socketPath);

        // Verify 0700 parent directory and 0600 socket permissions
        const dirMode = NodeFS.statSync(NodePath.dirname(endpoint.socketPath)).mode & 0o777;
        const sockMode = NodeFS.statSync(endpoint.socketPath).mode & 0o777;
        assert.strictEqual(dirMode, 0o700);
        assert.strictEqual(sockMode, 0o600);

        // Verify Linux parent-death flags were passed
        const spawns = readLogEntries(logFile).filter((entry) => entry.kind === "spawn");
        assert.strictEqual(spawns.length, 1);
        const args = spawns[0]!.args as ReadonlyArray<string>;
        assert.include(args, "--parent-death-exit");
        assert.include(args, "--parent-pid");
        assert.include(args, String(process.pid));
        assert.include(args, "--parent-eof-stdin");

        // Close a session via daemon_close_session
        yield* supervisor.closeSession("t3:pike:thread-1", { force: true });

        // Dispose supervisor -> must send daemon_shutdown cleanly
        yield* Scope.close(supervisorScope, Exit.void);

        const rpcs = readLogEntries(logFile).filter((entry) => entry.kind === "rpc");
        assert.isTrue(
          rpcs.some(
            (r) =>
              r.command === "daemon_close_session" &&
              (r.params as { key?: string } | null)?.key === "t3:pike:thread-1",
          ),
        );
        assert.isTrue(rpcs.some((r) => r.command === "daemon_shutdown"));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.live("connects directly to external daemonSocketPath without spawning or shutting down", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-ext-" });
      const socketPath = NodePath.join(tempDir, "external.sock");
      const receivedCommands: Array<string> = [];

      yield* Effect.acquireRelease(
        Effect.callback<NodeNet.Server>((resume) => {
          const srv = NodeNet.createServer((socket) => {
            let buf = "";
            socket.on("data", (chunk) => {
              buf += chunk.toString("utf8");
              const parts = buf.split("\n");
              buf = parts.pop() ?? "";
              for (const raw of parts) {
                if (!raw.trim()) continue;
                const req = JSON.parse(raw) as { id?: string; command: string };
                receivedCommands.push(req.command);
                if (req.command === "daemon_close_session") {
                  socket.write(
                    JSON.stringify({
                      id: req.id,
                      type: "response",
                      command: "daemon_close_session",
                      success: true,
                      data: { key: "k1" },
                    }) + "\n",
                  );
                }
              }
            });
          });
          srv.listen(socketPath, () => resume(Effect.succeed(srv)));
        }),
        (srv) =>
          Effect.callback<void>((resume) => {
            srv.close(() => resume(Effect.void));
          }),
      );

      const supervisorScope = yield* Scope.make();
      const supervisor = yield* makePikeDaemonSupervisor({
        instanceId: ProviderInstanceId.make("pike-external"),
        binaryPath: "/nonexistent/pike-must-not-spawn",
        externalSocketPath: socketPath,
        stateDir: tempDir,
        environment: process.env,
      }).pipe(Scope.provide(supervisorScope));

      assert.strictEqual(yield* supervisor.runningSocketPath, socketPath);
      const endpoint = yield* supervisor.ensureRunning();
      assert.strictEqual(endpoint.managed, false);
      assert.strictEqual(endpoint.socketPath, socketPath);

      yield* supervisor.closeSession("k1");
      yield* Scope.close(supervisorScope, Exit.void);

      assert.include(receivedCommands, "daemon_close_session");
      assert.notInclude(receivedCommands, "daemon_shutdown");
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.live("recovers lazily after supervised daemon crashes unexpectedly", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-crash-" });
      const logFile = NodePath.join(tempDir, "events.jsonl");
      const pidFile = NodePath.join(tempDir, "daemon.pid");
      const fixture05 = readFixture("05_probe_ready_catalog.json");

      const binaryPath = writeFakeCli({
        directory: tempDir,
        name: "pike",
        source: makeFakePikeDaemonSource({
          logFile,
          pidFile,
          probePayloadJson: fixture05,
        }),
      });

      const managedExited = yield* Deferred.make<void>();
      const supervisor = yield* makePikeDaemonSupervisor({
        instanceId: ProviderInstanceId.make("pike-crash"),
        binaryPath,
        externalSocketPath: "",
        stateDir: tempDir,
        environment: process.env,
        onManagedExit: () => {
          Deferred.doneUnsafe(managedExited, Exit.void);
        },
      });

      const first = yield* supervisor.ensureRunning();
      const firstPid = Number(NodeFS.readFileSync(pidFile, "utf8").trim());
      assert.isAbove(firstPid, 0);

      // Kill the supervised daemon abruptly with SIGKILL and wait deterministically for exit
      process.kill(firstPid, "SIGKILL");
      yield* Deferred.await(managedExited);
      assert.strictEqual(yield* supervisor.runningSocketPath, undefined);

      // Re-acquiring lazily restarts a fresh daemon
      const second = yield* supervisor.ensureRunning();
      assert.strictEqual(second.socketPath, first.socketPath);
      const secondPid = Number(NodeFS.readFileSync(pidFile, "utf8").trim());
      assert.notStrictEqual(secondPid, firstPid);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.live(
    "PikeDriver probes via CLI before daemon starts and via supervised daemon socket once running",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-drv-sup-" });
        const logFile = NodePath.join(tempDir, "events.jsonl");
        const pidFile = NodePath.join(tempDir, "daemon.pid");
        const lines07 = readFixture("07_daemon_workspace_snapshot_undecided_and_trusted.jsonl")
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as { readonly frame: { readonly data: unknown } });
        const probePayloadJson = JSON.stringify(lines07[1]!.frame.data);
        const workspacePayloadJson = JSON.stringify(lines07[5]!.frame.data);
        const snapshotEventJson = JSON.stringify(
          readFixture("01_handshake_and_turn_streaming.jsonl")
            .trim()
            .split("\n")
            .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
            .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame,
        );

        const binaryPath = writeFakeCli({
          directory: tempDir,
          name: "pike",
          source: makeFakePikeDaemonSource({
            logFile,
            pidFile,
            probePayloadJson,
            workspacePayloadJson,
            snapshotEventJson,
          }),
        });

        const instance = yield* PikeDriver.create({
          instanceId: ProviderInstanceId.make("pike"),
          displayName: "Pike",
          accentColor: undefined,
          environment: [],
          enabled: true,
          config: decodePikeSettings({ enabled: true, binaryPath }),
        });

        // 1. Before daemon starts -> uses offline CLI `pike probe --json`
        const before = yield* instance.snapshot.refresh;
        assert.strictEqual(before.status, "ready");
        const entriesBefore = readLogEntries(logFile);
        assert.isTrue(
          entriesBefore.some(
            (e) => e.kind === "spawn" && (e.args as ReadonlyArray<string>)[0] === "probe",
          ),
        );
        assert.isFalse(entriesBefore.some((e) => e.kind === "rpc" && e.command === "daemon_probe"));

        // 2. Open a thread session -> lazily spawns supervised Resident Daemon
        yield* instance.orchestrationAdapter.openSession({
          threadId: ThreadId.make("thread-sup-probe"),
          providerSessionId: ProviderSessionId.make("ps-sup-probe"),
          modelSelection: {
            instanceId: ProviderInstanceId.make("pike"),
            model: "anth/claude-sonnet-4",
          },
          runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
            runtimeMode: "full-access",
            interactionMode: "default",
            cwd: tempDir,
          }),
        });

        // 3. Subsequent snapshot.refresh & snapshotForCwd route through supervised daemon RPCs!
        const after = yield* instance.snapshot.refresh;
        assert.strictEqual(after.status, "ready");
        const ws = yield* instance.snapshotForCwd!(tempDir);
        assert.strictEqual(ws.skills.length, 1);

        const entriesAfter = readLogEntries(logFile);
        assert.isTrue(entriesAfter.some((e) => e.kind === "rpc" && e.command === "daemon_probe"));
        assert.isTrue(
          entriesAfter.some((e) => e.kind === "rpc" && e.command === "daemon_workspace_snapshot"),
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            TestProviderHost.layer().pipe(Layer.provide(NodeServices.layer)),
          ),
        ),
      ),
  );
});
