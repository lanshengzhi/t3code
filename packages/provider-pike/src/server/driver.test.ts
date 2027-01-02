// oxlint-disable effecttsgo/node-builtin-import -- tests spawn fake CLIs, temp Unix sockets, and read checked-in golden fixtures.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { PikeSettings } from "../settings.ts";
import { PIKE_PROVIDER, PikeDriver } from "../server.ts";

const decodePikeSettings = Schema.decodeSync(PikeSettings);

function readFixture(name: string): string {
  return NodeFS.readFileSync(
    NodeURL.fileURLToPath(new URL(`./__fixtures__/${name}`, import.meta.url)),
    "utf8",
  );
}

const makeTestLayer = (options?: TestProviderHost.TestProviderHostOptions) =>
  Layer.mergeAll(
    NodeServices.layer,
    IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
    McpProviderSessions.layer,
    TestProviderHost.layer(options).pipe(Layer.provide(NodeServices.layer)),
  );

const createPikeInstance = (
  config: Partial<PikeSettings>,
  instanceId = ProviderInstanceId.make("pike"),
) =>
  PikeDriver.create({
    instanceId,
    displayName: "Pike",
    accentColor: undefined,
    environment: [],
    enabled: config.enabled ?? true,
    config: decodePikeSettings({ enabled: true, ...config }),
  });

describe("PikeDriver", () => {
  it.live(
    "probes ready catalog offline-first from verbatim fixture 05 with honest M2 capabilities",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-ready-" });
        const argsLog = NodePath.join(tempDir, "args.jsonl");
        const fixture05 = readFixture("05_probe_ready_catalog.json");

        const binaryPath = writeFakeCli({
          directory: tempDir,
          name: "pike",
          source: `
          import { appendFileSync } from "node:fs";
          appendFileSync(${JSON.stringify(argsLog)}, JSON.stringify(process.argv.slice(2)) + "\\n");
          process.stdout.write(${JSON.stringify(fixture05)});
        `,
        });

        const instance = yield* createPikeInstance({ binaryPath });
        const snapshot = yield* instance.snapshot.refresh;

        const recordedArgs = NodeFS.readFileSync(argsLog, "utf8")
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as ReadonlyArray<string>);
        assert.isAtLeast(recordedArgs.length, 1);
        assert.deepStrictEqual(recordedArgs[0], ["probe", "--json"]);

        assert.strictEqual(snapshot.driver, PIKE_PROVIDER);
        assert.strictEqual(snapshot.installed, true);
        assert.strictEqual(snapshot.version, "0.1.0");
        assert.strictEqual(snapshot.status, "ready");
        assert.strictEqual(snapshot.auth.status, "authenticated");
        assert.deepStrictEqual(snapshot.setup, { canAuthenticate: false, canInstall: false });
        assert.strictEqual(snapshot.showInteractionModeToggle, false);
        assert.strictEqual(snapshot.reportsContextWindow, true);
        assert.deepStrictEqual(snapshot.supportedRuntimeModes, [
          "approval-required",
          "auto-accept-edits",
          "full-access",
        ]);
        assert.strictEqual(snapshot.supportsConversationRollback, true);
        assert.strictEqual(snapshot.supportsTextGeneration, true);
        assert.deepStrictEqual(
          snapshot.models.map((m) => ({ slug: m.slug, isDefault: m.isDefault })),
          [
            { slug: "anth/claude-sonnet-4", isDefault: true },
            { slug: "oai_gw/gpt-5", isDefault: undefined },
          ],
        );
        assert.deepStrictEqual(snapshot.subProviders, [
          { name: "anth" },
          { name: "oai_gw" },
          {
            name: "unready_gw",
            unavailableReason:
              "Missing API key for provider 'unready_gw': set PIKE_GOLDEN_UNSET_KEY in the environment or store a credential with 'pike provider login unready_gw'",
          },
        ]);

        // Honest M2 adapter metadata & capabilities
        assert.strictEqual(instance.orchestrationAdapter.checksVersionAtHandshake, true);
        const capabilities = yield* instance.orchestrationAdapter.getCapabilities();
        assert.strictEqual(capabilities.runtimePolicy.enforcement, "native");
        assert.strictEqual(capabilities.sessions.supportsRuntimeModeSwitchInSession, true);
        assert.strictEqual(capabilities.turns.exposesNativeTurnId, true);
        assert.strictEqual(capabilities.turns.supportsNativeResume, true);
        assert.strictEqual(capabilities.turns.supportsActiveSteering, true);
        assert.strictEqual(capabilities.turns.activeSteeringInterruptsTools, false);
        assert.strictEqual(capabilities.turns.activeSteeringAcceptsAttachments, true);
        assert.strictEqual(capabilities.turns.activeSteeringDuringCompaction, true);
        assert.strictEqual(capabilities.identity.nativeTurnIds, "strong");
        assert.strictEqual(capabilities.subagents.supportsSubagents, false);
        assert.strictEqual(capabilities.streaming.streamsPlanText, false);
        assert.strictEqual(capabilities.planning.emitsPlanUpdated, false);
        assert.strictEqual(capabilities.planning.emitsTodoList, false);
        assert.strictEqual(capabilities.planning.emitsProposedPlan, false);
        assert.strictEqual(capabilities.planning.planDeltasHaveItemIds, false);
        assert.strictEqual(capabilities.planning.supportsStructuredQuestions, false);
        assert.strictEqual(capabilities.threads.canForkThread, true);
        assert.strictEqual(capabilities.threads.canForkFromTurn, true);
        assert.strictEqual(capabilities.threads.canForkWhileSourceRunning, true);
        assert.strictEqual(capabilities.threads.canForkFromSubagentThread, false);
        assert.strictEqual(capabilities.threads.canRollbackThread, true);
        assert.strictEqual(capabilities.threads.canReadThreadSnapshot, true);
        assert.strictEqual(capabilities.checkpointing.appCanCheckpointFilesystem, true);
        assert.strictEqual(capabilities.checkpointing.providerCanRollbackConversation, true);
        assert.strictEqual(capabilities.checkpointing.providerRollbackReturnsSnapshot, true);
        assert.strictEqual(capabilities.checkpointing.providerCanReadConversationSnapshot, true);

        // Fake binary only handles `probe --json` (not `generate --json`), so textGeneration fails cleanly with TextGenerationError.
        const textGenExit = yield* Effect.exit(
          instance.textGeneration.generateCommitMessage({
            cwd: tempDir,
            branch: "main",
            stagedSummary: "diff",
            stagedPatch: "",
            modelSelection: {
              instanceId: ProviderInstanceId.make("pike"),
              model: "anth/claude-sonnet-4",
            },
          }),
        );
        assert.isTrue(Exit.isFailure(textGenExit));
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "gates supportsConversationRollback and M2 lifecycle capabilities off on M1-only binaries",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-m1-caps-" });
        const fixture05 = JSON.parse(readFixture("05_probe_ready_catalog.json")) as {
          capabilities: Array<string>;
        };
        const m1Probe = {
          ...fixture05,
          capabilities: fixture05.capabilities.filter(
            (c) => !["branch_rollback", "fork_session", "context_handoff"].includes(c),
          ),
        };

        const binaryPath = writeFakeCli({
          directory: tempDir,
          name: "pike",
          source: `process.stdout.write(${JSON.stringify(JSON.stringify(m1Probe))});`,
        });

        const instance = yield* createPikeInstance({ binaryPath });
        const initial = yield* instance.snapshot.getSnapshot;
        assert.strictEqual(initial.supportsConversationRollback, false);
        assert.strictEqual(initial.showInteractionModeToggle, false);

        const refreshed = yield* instance.snapshot.refresh;
        assert.strictEqual(refreshed.supportsConversationRollback, false);
        assert.strictEqual(refreshed.showInteractionModeToggle, false);

        const capabilities = yield* instance.orchestrationAdapter.getCapabilities();
        assert.strictEqual(capabilities.threads.canRollbackThread, false);
        assert.strictEqual(capabilities.threads.canForkThread, false);
        assert.strictEqual(capabilities.threads.canForkFromTurn, false);
        assert.strictEqual(capabilities.threads.canForkWhileSourceRunning, false);
        assert.strictEqual(capabilities.threads.canForkFromSubagentThread, false);
        assert.strictEqual(capabilities.threads.canReadThreadSnapshot, false);
        assert.strictEqual(capabilities.checkpointing.appCanCheckpointFilesystem, false);
        assert.strictEqual(capabilities.checkpointing.providerCanRollbackConversation, false);
        assert.strictEqual(capabilities.checkpointing.providerRollbackReturnsSnapshot, false);
        assert.strictEqual(capabilities.checkpointing.providerCanReadConversationSnapshot, false);
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "reports warning + unauthenticated with CLI setup hints and 0600 diagnostic from fixture 06",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-unauth-" });
        const fixture06 = readFixture("06_probe_unauthenticated_and_0600_warning.json");

        const binaryPath = writeFakeCli({
          directory: tempDir,
          name: "pike",
          source: `process.stdout.write(${JSON.stringify(fixture06)});`,
        });

        const instance = yield* createPikeInstance({ binaryPath });
        const snapshot = yield* instance.snapshot.refresh;

        assert.strictEqual(snapshot.installed, true);
        assert.strictEqual(snapshot.version, "0.1.0");
        assert.strictEqual(snapshot.status, "warning");
        assert.strictEqual(snapshot.auth.status, "unauthenticated");
        assert.deepStrictEqual(snapshot.setup, { canAuthenticate: false, canInstall: false });
        assert.deepStrictEqual(snapshot.models, []);
        assert.isDefined(snapshot.message);
        assert.include(snapshot.message!, "pike provider login");
        assert.include(snapshot.message!, "chmod 600");
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live("degrades ready catalog to warning when 0600 credential diagnostic is present", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-0600-ready-" });
      const payload05 = JSON.parse(readFixture("05_probe_ready_catalog.json")) as Record<
        string,
        unknown
      >;
      const payload06 = JSON.parse(
        readFixture("06_probe_unauthenticated_and_0600_warning.json"),
      ) as { readonly diagnostics: ReadonlyArray<unknown> };
      const combined = JSON.stringify({
        ...payload05,
        diagnostics: payload06.diagnostics,
      });

      const binaryPath = writeFakeCli({
        directory: tempDir,
        name: "pike",
        source: `process.stdout.write(${JSON.stringify(combined)});`,
      });

      const instance = yield* createPikeInstance({ binaryPath });
      const snapshot = yield* instance.snapshot.refresh;

      assert.strictEqual(snapshot.status, "warning");
      assert.strictEqual(snapshot.auth.status, "authenticated");
      assert.strictEqual(snapshot.models.length, 2);
      assert.include(snapshot.message ?? "", "chmod 600");
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live("reports error when Pike binary is missing", () =>
    Effect.gen(function* () {
      const instance = yield* createPikeInstance({
        binaryPath: "/nonexistent/path/to/pike-binary",
      });
      const snapshot = yield* instance.snapshot.refresh;

      assert.strictEqual(snapshot.installed, false);
      assert.strictEqual(snapshot.version, null);
      assert.strictEqual(snapshot.status, "error");
      assert.strictEqual(snapshot.auth.status, "unknown");
      assert.deepStrictEqual(snapshot.setup, { canAuthenticate: false, canInstall: false });
      assert.deepStrictEqual(snapshot.models, []);
      assert.include(snapshot.message ?? "", "not found");
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live("reports error with broken compatibilityAdvisory on incompatible protocol_version", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-proto-" });
      const payload05 = JSON.parse(readFixture("05_probe_ready_catalog.json")) as Record<
        string,
        unknown
      >;
      const incompatible = JSON.stringify({
        ...payload05,
        protocol_version: 2,
      });

      const binaryPath = writeFakeCli({
        directory: tempDir,
        name: "pike",
        source: `process.stdout.write(${JSON.stringify(incompatible)});`,
      });

      const instance = yield* createPikeInstance({ binaryPath });
      const snapshot = yield* instance.snapshot.refresh;

      assert.strictEqual(snapshot.installed, true);
      assert.strictEqual(snapshot.status, "error");
      assert.deepStrictEqual(snapshot.models, []);
      assert.isDefined(snapshot.compatibilityAdvisory);
      assert.strictEqual(snapshot.compatibilityAdvisory!.status, "broken");
      assert.isNull(snapshot.compatibilityAdvisory!.recommendedRange);
      assert.include(snapshot.compatibilityAdvisory!.message ?? "", "protocol version 2");
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live("reports error when host compatibility policy rates binary version broken", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-compat-" });
      const fixture05 = readFixture("05_probe_ready_catalog.json");

      const binaryPath = writeFakeCli({
        directory: tempDir,
        name: "pike",
        source: `process.stdout.write(${JSON.stringify(fixture05)});`,
      });

      const instance = yield* createPikeInstance({ binaryPath });
      const snapshot = yield* instance.snapshot.refresh;

      assert.strictEqual(snapshot.installed, true);
      assert.strictEqual(snapshot.status, "error");
      assert.strictEqual(snapshot.compatibilityAdvisory?.status, "broken");
      assert.include(snapshot.message ?? "", "0.1.0");
    }).pipe(
      Effect.scoped,
      Effect.provide(
        makeTestLayer({
          compatibility: (_driver, _version) =>
            Effect.succeed({
              status: "broken",
              message: "Pike 0.1.0 is too old for this build.",
              recommendedVersion: "0.2.0",
              recommendedRange: ">=0.2.0",
            }),
        }),
      ),
    ),
  );

  it.live("passes --refresh on explicit refreshModels() and publishes updated models", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-refresh-" });
      const basePayload = JSON.parse(readFixture("05_probe_ready_catalog.json")) as {
        readonly models: ReadonlyArray<Record<string, unknown>>;
        readonly enabled_models: ReadonlyArray<string>;
      };
      const refreshedPayload = {
        ...basePayload,
        refreshed: true,
        enabled_models: [],
        models: [
          ...basePayload.models,
          {
            ...basePayload.models[0],
            key: "anth/claude-opus-4",
            id: "claude-opus-4",
            name: "Claude Opus 4",
          },
        ],
      };

      const binaryPath = writeFakeCli({
        directory: tempDir,
        name: "pike",
        source: `
          const hasRefresh = process.argv.includes("--refresh");
          process.stdout.write(JSON.stringify(hasRefresh ? ${JSON.stringify(refreshedPayload)} : ${JSON.stringify(basePayload)}));
        `,
      });

      const instance = yield* createPikeInstance({ binaryPath });
      const initial = yield* instance.snapshot.refresh;
      assert.strictEqual(initial.models.length, 2);

      assert.isDefined(instance.refreshModels);
      yield* instance.refreshModels!();
      const updated = yield* instance.snapshot.getSnapshot;
      assert.isTrue(updated.models.some((m) => m.slug === "anth/claude-opus-4"));
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "supports daemonSocketPath using verbatim fixture 07 daemon_probe and daemon_workspace_snapshot frames",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-sock-" });
        const socketPath = NodePath.join(tempDir, "pike.sock");
        const lines = readFixture("07_daemon_workspace_snapshot_undecided_and_trusted.jsonl")
          .trim()
          .split("\n")
          .map(
            (line) =>
              JSON.parse(line) as { readonly dir: string; readonly frame: Record<string, unknown> },
          );

        const probeFrame = lines[1]!.frame;
        const undecidedFrame = lines[3]!.frame;
        const trustedFrame = lines[5]!.frame;
        const seenRequests: Array<Record<string, unknown>> = [];
        let workspaceCallCount = 0;

        const server = yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              socket.on("error", () => {});
              let buffer = "";
              socket.on("data", (chunk) => {
                buffer += chunk.toString("utf8");
                const parts = buffer.split("\n");
                buffer = parts.pop() ?? "";
                for (const raw of parts) {
                  if (!raw.trim()) continue;
                  const req = JSON.parse(raw) as Record<string, unknown>;
                  seenRequests.push(req);
                  const id = req.id;
                  if (socket.destroyed) continue;
                  if (req.command === "daemon_probe") {
                    socket.write(JSON.stringify({ ...probeFrame, id }) + "\n");
                  } else if (req.command === "daemon_workspace_snapshot") {
                    workspaceCallCount += 1;
                    const responseFrame = workspaceCallCount === 1 ? undecidedFrame : trustedFrame;
                    socket.write(JSON.stringify({ ...responseFrame, id }) + "\n");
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
        void server;

        const instance = yield* createPikeInstance({
          daemonSocketPath: socketPath,
          projectTrustPolicy: "always",
        });

        const machine = yield* instance.snapshot.refresh;
        assert.strictEqual(machine.status, "ready");
        assert.strictEqual(machine.models.length, 1);
        assert.strictEqual(machine.models[0]?.slug, "anth/claude-sonnet-4");

        // First call -> undecided workspace (no workspaceModels, builtin slashCommands only)
        const undecided = yield* instance.snapshotForCwd!("/tmp/golden-project");
        assert.strictEqual(undecided.workspaceModels, undefined);
        assert.deepStrictEqual(undecided.skills, []);
        assert.deepStrictEqual(
          undecided.slashCommands.map((cmd) => cmd.name),
          ["compact", "trust", "reload"],
        );

        // Second call -> trusted workspace (skills, builtin + project slashCommands, workspaceModels)
        const trusted = yield* instance.snapshotForCwd!("/tmp/golden-project");
        assert.strictEqual(trusted.skills.length, 1);
        assert.deepStrictEqual(
          trusted.slashCommands.map((cmd) => cmd.name),
          ["compact", "trust", "reload", "audit"],
        );
        assert.isDefined(trusted.workspaceModels);
        assert.deepStrictEqual(
          trusted.workspaceModels!.map((m) => m.slug),
          ["anth/claude-sonnet-4", "local_ws/ws-coder"],
        );

        // Verify projectTrustPolicy: "always" sent project_trust_override: true
        const wsReqs = seenRequests.filter((r) => r.command === "daemon_workspace_snapshot");
        assert.strictEqual(wsReqs.length, 2);
        assert.deepStrictEqual(wsReqs[0]?.params, {
          cwd: "/tmp/golden-project",
          project_trust_override: true,
        });
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live("watches config/credential/trust directories and emits workspaceRescans on change", () =>
    Effect.gen(function* () {
      const realFs = yield* FileSystem.FileSystem;
      const tempDir = yield* realFs.makeTempDirectoryScoped({ prefix: "pike-watch-" });
      const configDir = NodePath.join(tempDir, "config");
      const dataDir = NodePath.join(tempDir, "data");
      const stateDir = NodePath.join(tempDir, "state");
      const workspaceDir = NodePath.join(tempDir, "project");
      NodeFS.mkdirSync(configDir, { recursive: true });
      NodeFS.mkdirSync(dataDir, { recursive: true });
      NodeFS.mkdirSync(stateDir, { recursive: true });
      NodeFS.mkdirSync(workspaceDir, { recursive: true });
      NodeFS.writeFileSync(NodePath.join(configDir, "config.json"), "{}", "utf8");

      const configWatchReady = yield* Deferred.make<void>();
      const observedFs = FileSystem.FileSystem.of({
        ...realFs,
        watch: (targetPath, options) =>
          realFs.watch(targetPath, {
            ...options,
            onReady: () => {
              options?.onReady?.();
              if (targetPath === configDir) {
                Deferred.doneUnsafe(configWatchReady, Exit.void);
              }
            },
          }),
      });

      const basePayload = JSON.parse(readFixture("05_probe_ready_catalog.json")) as Record<
        string,
        unknown
      >;
      const withLocalDirs = {
        ...basePayload,
        config_dir: configDir,
        data_dir: dataDir,
        state_dir: stateDir,
      };
      const lines = readFixture("07_daemon_workspace_snapshot_undecided_and_trusted.jsonl")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line) as { readonly frame: { readonly data: unknown } });
      const undecidedWorkspace = lines[3]!.frame.data;

      const binaryPath = writeFakeCli({
        directory: tempDir,
        name: "pike",
        source: `
          const hasCwd = process.argv.includes("--cwd");
          const payload = ${JSON.stringify(withLocalDirs)};
          if (hasCwd) {
            payload.workspace = ${JSON.stringify(undecidedWorkspace)};
          }
          process.stdout.write(JSON.stringify(payload));
        `,
      });

      const instance = yield* createPikeInstance({ binaryPath }).pipe(
        Effect.provideService(FileSystem.FileSystem, observedFs),
      );
      yield* instance.snapshot.refresh;
      yield* instance.snapshotForCwd!(workspaceDir);

      // Wait deterministically for the configDir watcher to attach before writing trust.json
      yield* Deferred.await(configWatchReady).pipe(Effect.timeout("5 seconds"));

      // Start collecting the first workspaceRescans emission
      const rescanned = yield* Deferred.make<string>();
      const rescanFiber = yield* instance.workspaceRescans!.pipe(
        Stream.take(1),
        Stream.runCollect,
        Effect.tap((items) => {
          const first = items[0];
          return first !== undefined ? Deferred.succeed(rescanned, first) : Effect.void;
        }),
        Effect.forkChild,
      );

      NodeFS.writeFileSync(NodePath.join(configDir, "trust.json"), '{"trusted":[]}', "utf8");

      const emittedCwd = yield* Deferred.await(rescanned).pipe(Effect.timeout("5 seconds"));
      assert.strictEqual(emittedCwd, workspaceDir);
      yield* Fiber.join(rescanFiber);
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live("passes --cwd on CLI snapshotForCwd and exposes trusted-only workspaceModels", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-cli-cwd-" });
      const lines = readFixture("07_daemon_workspace_snapshot_undecided_and_trusted.jsonl")
        .trim()
        .split("\n")
        .map(
          (line) =>
            JSON.parse(line) as { readonly frame: { readonly data: Record<string, unknown> } },
        );

      const machinePayload = lines[1]!.frame.data;
      const trustedWorkspace = lines[5]!.frame.data;

      const binaryPath = writeFakeCli({
        directory: tempDir,
        name: "pike",
        source: `
          const cwdIdx = process.argv.indexOf("--cwd");
          const payload = ${JSON.stringify(machinePayload)};
          if (cwdIdx !== -1 && process.argv[cwdIdx + 1]) {
            payload.workspace = { ...${JSON.stringify(trustedWorkspace)}, cwd: process.argv[cwdIdx + 1] };
          }
          process.stdout.write(JSON.stringify(payload));
        `,
      });

      const instance = yield* createPikeInstance({ binaryPath });
      yield* instance.snapshot.refresh;
      const ws = yield* instance.snapshotForCwd!("/tmp/trusted-cli-project");
      assert.strictEqual(ws.slashCommandsPending, false);
      assert.deepStrictEqual(
        ws.workspaceModels?.map((m) => m.slug),
        ["anth/claude-sonnet-4", "local_ws/ws-coder"],
      );
      assert.deepStrictEqual(
        ws.skills.map((s) => s.name),
        ["repo-skill"],
      );

      // projectTrustPolicy: "never" clamps trusted CLI fallback payloads so workspace
      // models and project-scoped skills/commands never leak.
      const neverInstance = yield* createPikeInstance({
        binaryPath,
        projectTrustPolicy: "never",
      });
      yield* neverInstance.snapshot.refresh;
      const clampedWs = yield* neverInstance.snapshotForCwd!("/tmp/trusted-cli-project");
      assert.isUndefined(clampedWs.workspaceModels);
      assert.isFalse(clampedWs.skills.some((s) => s.name === "repo-skill"));
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live("plans selection transitions cleanly for model/thinking/cacheRetention vs codemode", () =>
    Effect.gen(function* () {
      const instance = yield* createPikeInstance({
        binaryPath: "/nonexistent/pike-unused",
      });
      const capabilities = yield* instance.orchestrationAdapter.getCapabilities();
      const base = {
        instanceId: ProviderInstanceId.make("pike"),
        model: "anth/claude-sonnet-4",
        options: [
          { id: "thinking", value: "low" },
          { id: "codemode", value: "off" },
          { id: "cacheRetention", value: "short" },
        ],
      };

      const nextTurnPlan = yield* instance.orchestrationAdapter.planSelectionTransition({
        current: base,
        target: {
          ...base,
          model: "oai_gw/gpt-5",
          options: [
            { id: "thinking", value: "high" },
            { id: "codemode", value: "off" },
            { id: "cacheRetention", value: "long" },
          ],
        },
        sessionCapabilities: capabilities,
      });
      assert.deepStrictEqual(nextTurnPlan, { type: "apply_on_next_turn" });

      const codemodePlan = yield* instance.orchestrationAdapter.planSelectionTransition({
        current: base,
        target: {
          ...base,
          options: [
            { id: "thinking", value: "low" },
            { id: "codemode", value: "on" },
            { id: "cacheRetention", value: "short" },
          ],
        },
        sessionCapabilities: capabilities,
      });
      assert.deepStrictEqual(codemodePlan, { type: "restart_session" });
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );
});
