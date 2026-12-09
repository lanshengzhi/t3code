import { ProviderDriverKind, TextGenerationError } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import {
  defaultProviderContinuationIdentity,
  type ProviderDriver,
  type ProviderInstance,
  type ProviderWorkspaceSnapshot,
} from "@t3tools/provider-core/server/driver";
import { ProviderDriverError } from "@t3tools/provider-core/server/errors";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import { withInstanceIdentity } from "@t3tools/provider-core/server/instanceIdentity";
import { makeManualOnlyProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
import { makeManagedServerProvider } from "@t3tools/provider-core/server/managedProvider";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  haveProviderSnapshotSettingsChanged,
  makeProviderSnapshotSettingsSource,
  type ProviderSnapshotSettings,
} from "@t3tools/provider-core/server/snapshotSettings";
import type { ProviderTextGeneration } from "@t3tools/provider-core/server/textGeneration";

import { PikeSettings } from "../settings.ts";
import { makePikeAdapterV2, type PikeAdapterV2DriverEnv } from "./adapter.ts";
import { buildPikeWorkspaceOverlay } from "./catalog.ts";
import { makePikeDaemonSupervisor } from "./daemonSupervisor.ts";
import { runPikeWorkspaceSnapshot } from "./probeClient.ts";
import type { PikeProbeResultWire } from "./probeSchema.ts";
import { buildInitialPikeProviderSnapshot, checkPikeProviderStatus } from "./status.ts";

const DRIVER_KIND = ProviderDriverKind.make("pike");
const decodePikeSettings = Schema.decodeSync(PikeSettings);

const MAINTENANCE = makeManualOnlyProviderMaintenanceCapabilities({
  provider: DRIVER_KIND,
  packageName: null,
});

const WATCHED_FILES_BY_KIND = {
  config: new Set(["config.json", "trust.json"]),
  data: new Set(["provider-credentials.json"]),
  state: new Set(["model-catalog-cache.json"]),
} as const;

const unsupportedTextGeneration: ProviderTextGeneration = (() => {
  const unsupported = (operation: string) =>
    Effect.fail(
      new TextGenerationError({
        operation,
        detail: "Pike does not provide application text generation in Milestone 1.",
      }),
    );
  return {
    generateCommitMessage: () => unsupported("generateCommitMessage"),
    generatePrContent: () => unsupported("generatePrContent"),
    generateBranchName: () => unsupported("generateBranchName"),
    generateThreadTitle: () => unsupported("generateThreadTitle"),
    generateReviewGuide: () => unsupported("generateReviewGuide"),
    generateTranscriptionPostProcessing: () => unsupported("generateTranscriptionPostProcessing"),
  };
})();

export type PikeDriverEnv =
  | PikeAdapterV2DriverEnv
  | ProviderHost.ProviderHost
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | Path.Path;

export const PikeDriver: ProviderDriver<PikeSettings, PikeDriverEnv> = {
  driverKind: DRIVER_KIND,
  metadata: {
    displayName: "Pike",
    supportsMultipleInstances: true,
  },
  configSchema: PikeSettings,
  defaultConfig: (): PikeSettings => decodePikeSettings({}),
  create: Effect.fn("PikeDriver.create")(function* ({
    instanceId,
    displayName,
    accentColor,
    environment,
    enabled,
    config,
  }) {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const fileSystem = yield* FileSystem.FileSystem;
    const pathService = yield* Path.Path;
    const host = yield* ProviderHost.ProviderHost;
    const scope = yield* Effect.scope;

    const homeDir = yield* HostProcess.HomeDirectory;
    const processEnv = yield* mergeProviderInstanceEnvironment(
      environment,
      yield* HostProcess.Environment,
    );
    const probeCwd = pathService.join(host.paths.providerStatusCacheDir, "pike-status-probe");
    const continuationIdentity = defaultProviderContinuationIdentity({
      driverKind: DRIVER_KIND,
      instanceId,
    });
    const stampIdentity = withInstanceIdentity({
      instanceId,
      driverKind: DRIVER_KIND,
      displayName,
      accentColor,
      continuationGroupKey: continuationIdentity.continuationKey,
    });
    const effectiveConfig: PikeSettings = {
      ...config,
      enabled,
      binaryPath: expandHomePath(config.binaryPath, homeDir),
      daemonSocketPath:
        config.daemonSocketPath.trim().length > 0
          ? expandHomePath(config.daemonSocketPath, homeDir)
          : "",
    };

    const daemonSupervisor = yield* makePikeDaemonSupervisor({
      instanceId,
      binaryPath: effectiveConfig.binaryPath,
      externalSocketPath: effectiveConfig.daemonSocketPath,
      stateDir: host.paths.stateDir,
      environment: processEnv,
    });

    const lastProbeRef = yield* Ref.make<PikeProbeResultWire | undefined>(undefined);
    const activeRefreshRequestsRef = yield* Ref.make(0);
    const trackedCwdsRef = yield* Ref.make<ReadonlySet<string>>(new Set());
    const workspaceRescansQueue = yield* Queue.unbounded<string, Cause.Done>();
    yield* Effect.addFinalizer(() => Queue.end(workspaceRescansQueue));

    const watcherFibersRef = yield* Ref.make<ReadonlyMap<string, Fiber.Fiber<void, never>>>(
      new Map(),
    );
    const watchTriggersQueue = yield* Queue.sliding<void>(1);
    yield* Effect.addFinalizer(() =>
      Ref.get(watcherFibersRef).pipe(
        Effect.flatMap((fibers) =>
          Effect.forEach(fibers.values(), (fiber) => Fiber.interrupt(fiber).pipe(Effect.ignore), {
            concurrency: "unbounded",
            discard: true,
          }),
        ),
        Effect.andThen(Queue.shutdown(watchTriggersQueue).pipe(Effect.ignore)),
      ),
    );

    const ensureDirectoryWatched = (
      directory: string,
      allowedBasenames: ReadonlySet<string>,
    ): Effect.Effect<void> => {
      const normalized = directory.trim();
      if (normalized.length === 0) return Effect.void;
      return Effect.gen(function* () {
        const alreadyWatched = (yield* Ref.get(watcherFibersRef)).has(normalized);
        if (alreadyWatched) return;
        const exists = yield* fileSystem.exists(normalized).pipe(Effect.orElseSucceed(() => false));
        if (!exists) return;
        const fiber = yield* fileSystem.watch(normalized).pipe(
          Stream.filter((event) => allowedBasenames.has(pathService.basename(event.path))),
          Stream.runForEach(() => Queue.offer(watchTriggersQueue, undefined).pipe(Effect.asVoid)),
          Effect.ignoreCause({ log: true }),
          Effect.forkIn(scope),
        );
        yield* Ref.update(watcherFibersRef, (current) => {
          const next = new Map(current);
          next.set(normalized, fiber);
          return next;
        });
      });
    };

    const syncWatchersFromProbe = (probe: PikeProbeResultWire | undefined): Effect.Effect<void> => {
      if (!effectiveConfig.enabled || probe === undefined) return Effect.void;
      return Effect.all(
        [
          ensureDirectoryWatched(probe.config_dir, WATCHED_FILES_BY_KIND.config),
          ensureDirectoryWatched(probe.data_dir, WATCHED_FILES_BY_KIND.data),
          ensureDirectoryWatched(probe.state_dir, WATCHED_FILES_BY_KIND.state),
        ],
        { concurrency: "unbounded", discard: true },
      );
    };

    const checkProvider = Effect.gen(function* () {
      const shouldRefresh = (yield* Ref.get(activeRefreshRequestsRef)) > 0;
      const activeDaemonSocketPath = yield* daemonSupervisor.runningSocketPath;
      yield* fileSystem.makeDirectory(probeCwd, { recursive: true }).pipe(Effect.ignore);
      const outcome = yield* checkPikeProviderStatus(
        effectiveConfig,
        processEnv,
        probeCwd,
        host.compatibility,
        {
          ...(shouldRefresh ? { refresh: true } : {}),
          ...(activeDaemonSocketPath !== undefined
            ? { daemonSocketPathOverride: activeDaemonSocketPath }
            : {}),
        },
      ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
      if (outcome.probe !== undefined) {
        yield* Ref.set(lastProbeRef, outcome.probe);
        yield* syncWatchersFromProbe(outcome.probe);
      }
      return stampIdentity(outcome.snapshot);
    });

    const snapshotSettings = yield* makeProviderSnapshotSettingsSource(effectiveConfig);
    const snapshot = yield* makeManagedServerProvider<ProviderSnapshotSettings<PikeSettings>>({
      resolveMaintenance: () => Effect.succeed(MAINTENANCE),
      getSettings: snapshotSettings.getSettings,
      streamSettings: snapshotSettings.streamSettings,
      haveSettingsChanged: haveProviderSnapshotSettingsChanged,
      initialSnapshot: (settings) =>
        buildInitialPikeProviderSnapshot(settings.provider).pipe(Effect.map(stampIdentity)),
      checkProvider,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderDriverError({
            driver: DRIVER_KIND,
            instanceId,
            detail: "Failed to build Pike snapshot.",
            cause,
          }),
      ),
    );

    if (effectiveConfig.enabled) {
      yield* Stream.fromQueue(watchTriggersQueue).pipe(
        Stream.debounce(Duration.millis(150)),
        Stream.runForEach(() =>
          snapshot.refresh.pipe(
            Effect.ignoreCause({ log: true }),
            Effect.andThen(Ref.get(trackedCwdsRef)),
            Effect.flatMap((cwds) =>
              Effect.forEach(
                cwds,
                (cwd) => Queue.offer(workspaceRescansQueue, cwd).pipe(Effect.ignore),
                { discard: true },
              ),
            ),
          ),
        ),
        Effect.ignoreCause({ log: true }),
        Effect.forkScoped,
      );
    }

    const orchestrationAdapter = yield* makePikeAdapterV2({
      instanceId,
      settings: effectiveConfig,
      environment: processEnv,
      daemonSupervisor,
    });

    const refreshModels = Effect.fn("PikeDriver.refreshModels")(function* () {
      if (!effectiveConfig.enabled) return;
      yield* Ref.update(activeRefreshRequestsRef, (count) => count + 1);
      yield* snapshot.refresh.pipe(
        Effect.ensuring(Ref.update(activeRefreshRequestsRef, (count) => Math.max(0, count - 1))),
      );
    });

    const snapshotForCwd = (
      workspaceCwd: string,
    ): Effect.Effect<ProviderWorkspaceSnapshot, ProviderDriverError> =>
      !effectiveConfig.enabled
        ? snapshot.getSnapshot
        : Effect.gen(function* () {
            yield* Ref.update(trackedCwdsRef, (current) => {
              if (current.has(workspaceCwd)) return current;
              const next = new Set(current);
              next.add(workspaceCwd);
              return next;
            });
            yield* fileSystem.makeDirectory(probeCwd, { recursive: true }).pipe(Effect.ignore);
            const activeDaemonSocketPath = yield* daemonSupervisor.runningSocketPath;
            const [machineSnapshot, workspace] = yield* Effect.all([
              snapshot.getSnapshot,
              runPikeWorkspaceSnapshot({
                settings: effectiveConfig,
                environment: processEnv,
                probeCwd,
                cwd: workspaceCwd,
                ...(activeDaemonSocketPath !== undefined
                  ? { daemonSocketPathOverride: activeDaemonSocketPath }
                  : {}),
              }).pipe(
                Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
                Effect.mapError(
                  (cause) =>
                    new ProviderDriverError({
                      driver: DRIVER_KIND,
                      instanceId,
                      detail: `Failed to inspect Pike workspace '${workspaceCwd}'.`,
                      cause,
                    }),
                ),
              ),
            ]);
            const machineProbe = yield* Ref.get(lastProbeRef);
            const fallbackMachineProbe = machineProbe ?? {
              default_codemode: workspace.default_codemode,
              default_thinking: undefined,
              cache_retention: "short",
              default_model: workspace.default_model,
              enabled_models: workspace.enabled_models,
            };
            const overlay = buildPikeWorkspaceOverlay(
              fallbackMachineProbe,
              machineSnapshot.models,
              workspace,
              effectiveConfig,
            );
            return {
              ...machineSnapshot,
              skills: overlay.skills,
              slashCommands: overlay.slashCommands,
              slashCommandsPending: false,
              ...(overlay.workspaceModels !== undefined
                ? { workspaceModels: overlay.workspaceModels }
                : {}),
            } satisfies ProviderWorkspaceSnapshot;
          });

    return {
      instanceId,
      driverKind: DRIVER_KIND,
      continuationIdentity,
      displayName,
      accentColor,
      enabled,
      snapshot,
      snapshotForCwd,
      refreshModels,
      workspaceRescans: Stream.fromQueue(workspaceRescansQueue),
      invalidateCaches: Ref.set(lastProbeRef, undefined),
      orchestrationAdapter,
      textGeneration: unsupportedTextGeneration,
    } satisfies ProviderInstance;
  }),
};
