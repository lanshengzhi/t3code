import {
  ProviderDriverKind,
  type ModelSelection,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type ProviderInstanceId,
  type ProviderSessionId,
  type ThreadId,
} from "@t3tools/contracts";
import {
  ProviderAdapterDriverCreateError,
  type ProviderAdapterDriver,
  type ProviderAdapterDriverCreateInput,
} from "@t3tools/provider-core/server/adapterDriver";
import { brokenVersionDetail } from "@t3tools/provider-core/server/compatibility";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import type {
  ProviderSelectionTransitionInput,
  ProviderSelectionTransitionPlan,
} from "@t3tools/provider-core/server/selectionTransition";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { PikeSettings, type PikeProjectTrustPolicySetting } from "../settings.ts";
import { makePikeDaemonSupervisor, type PikeDaemonSupervisor } from "./daemonSupervisor.ts";
import {
  type PikeHandshakeResult,
  type PikeHostProtocolClient,
  type PikeHostProtocolError,
} from "./hostProtocolClient.ts";
import type {
  PikeHistoryProjection,
  PikeInboundEventFrame,
  PikeSessionSpecWire,
} from "./hostProtocolSchema.ts";
import { PikeTurnProjector } from "./projection.ts";

export const PIKE_PROVIDER = ProviderDriverKind.make("pike");
const DEFAULT_PIKE_SETTINGS = Schema.decodeSync(PikeSettings)({});
const DEFAULT_HISTORY_PROJECTION: PikeHistoryProjection = "metadata_only";

const POST_GENESIS_CODEMODE_REJECT_REASON =
  "Codemode cannot change after turn 1 because Pike freezes tool declarations at Session Genesis to preserve prompt KV caching. Start a new thread to change codemode.";

const PIKE_CAPABILITIES_M1 = {
  runtimePolicy: {
    enforcement: "native",
  },
  sessions: {
    supportsMultipleProviderThreadsPerSession: false,
    supportsModelSwitchInSession: true,
    supportsProviderSwitchingViaHandoff: true,
    supportsRuntimeModeSwitchInSession: true,
    pendingRequestsSurviveRestart: false,
  },
  threads: {
    canCreateEmptyThread: true,
    canReadThreadSnapshot: false,
    canRollbackThread: false,
    canForkThread: false,
    canForkFromTurn: false,
    canForkFromSubagentThread: false,
    exposesNativeThreadId: true,
  },
  turns: {
    exposesNativeTurnId: true,
    emitsTurnStarted: true,
    emitsTurnCompleted: true,
    supportsInterrupt: true,
    supportsNativeResume: true,
    supportsActiveSteering: true,
    activeSteeringInterruptsTools: false,
    supportsSteeringByInterruptRestart: false,
    supportsQueuedMessages: true,
    terminalStatusQuality: "strong",
  },
  streaming: {
    streamsAssistantText: true,
    streamsReasoning: true,
    streamsToolOutput: true,
    streamsPlanText: false,
    emitsMessageCompleted: true,
  },
  tools: {
    exposesToolItemIds: true,
    emitsToolStarted: true,
    emitsToolCompleted: true,
    emitsToolOutput: true,
    supportsMcpTools: true,
    supportsDynamicToolCallbacks: false,
  },
  approvals: {
    supportsCommandApproval: true,
    supportsFileReadApproval: true,
    supportsFileChangeApproval: true,
    supportsApplyPatchApproval: false,
    approvalsHaveNativeRequestIds: true,
    approvalCallbacksAreLiveOnly: true,
    approvalsCanOriginateFromSubagents: false,
  },
  planning: {
    emitsPlanUpdated: false,
    emitsTodoList: false,
    emitsProposedPlan: false,
    supportsStructuredQuestions: false,
    planDeltasHaveItemIds: false,
  },
  subagents: {
    supportsSubagents: false,
    exposesSubagentThreadIds: false,
    emitsSubagentLifecycle: false,
    canWaitForSubagents: false,
    canCloseSubagents: false,
    canForkSubagentThread: false,
  },
  context: {
    acceptsSystemContext: true,
    acceptsDeveloperContext: true,
    acceptsSyntheticUserContext: true,
    canGenerateSummaries: false,
    canConsumeHandoffSummaries: true,
    supportsDeltaHandoff: true,
    supportsFullThreadHandoff: true,
    maxRecommendedHandoffChars: null,
  },
  checkpointing: {
    appCanCheckpointFilesystem: false,
    supportsNestedCheckpointScopes: false,
    providerCanRollbackConversation: false,
    providerRollbackReturnsSnapshot: false,
    providerCanReadConversationSnapshot: false,
  },
  identity: {
    nativeThreadIds: "strong",
    nativeTurnIds: "strong",
    nativeItemIds: "strong",
    nativeRequestIds: "strong",
  },
} satisfies OrchestrationV2ProviderCapabilities;

interface LiveSessionGenesisEntry {
  readonly threadId: ThreadId;
  hasCommittedGenesis: boolean;
  modelSelection: ModelSelection;
}

function normalizeModelForPike(model: string): string | undefined {
  const trimmed = model.trim();
  if (trimmed.length === 0 || trimmed === "default") return undefined;
  return trimmed;
}

function resolveProjectTrustOverride(policy: PikeProjectTrustPolicySetting): boolean | undefined {
  if (policy === "always") return true;
  if (policy === "never") return false;
  return undefined;
}

function resolveCodemodeFromSelection(
  selection: ModelSelection,
  settings: PikeSettings,
): string | undefined {
  const explicit = getModelSelectionStringOptionValue(selection, "codemode")?.trim();
  if (explicit === "off" || explicit === "on" || explicit === "only") {
    return explicit;
  }
  if (settings.defaultCodemode !== "config") {
    return settings.defaultCodemode;
  }
  return undefined;
}

function buildDaemonSessionKey(instanceId: ProviderInstanceId, threadId: ThreadId): string {
  return `t3:${instanceId}:${threadId}`;
}

function isReusableSpecDriftError(error: PikeHostProtocolError): boolean {
  if (error.errorCode !== "invalid_argument") return false;
  const detail = error.detail.toLowerCase();
  return (
    detail.includes("mismatch") || detail.includes("different cwd") || detail.includes("codemode")
  );
}

function buildPikeSessionSpec(input: {
  readonly settings: PikeSettings;
  readonly modelSelection: ModelSelection;
  readonly cwd: string;
  readonly historyProjection: PikeHistoryProjection;
  readonly resumeLocator?: string;
}): PikeSessionSpecWire {
  const model = normalizeModelForPike(input.modelSelection.model);
  const thinking = getModelSelectionStringOptionValue(input.modelSelection, "thinking")?.trim();
  const cacheRetention = getModelSelectionStringOptionValue(
    input.modelSelection,
    "cacheRetention",
  )?.trim();
  const codemode = resolveCodemodeFromSelection(input.modelSelection, input.settings);
  const trustOverride = resolveProjectTrustOverride(input.settings.projectTrustPolicy);
  const promptCacheScope =
    input.settings.promptCacheScope !== "config" ? input.settings.promptCacheScope : undefined;
  const resumeLocator = input.resumeLocator?.trim();

  return {
    session_mode: resumeLocator && resumeLocator.length > 0 ? "open" : "new",
    ...(resumeLocator && resumeLocator.length > 0 ? { session_arg: resumeLocator } : {}),
    cwd: input.cwd,
    ...(model !== undefined ? { model } : {}),
    ...(thinking && thinking.length > 0 ? { thinking } : {}),
    ...(cacheRetention && cacheRetention.length > 0 ? { cache_retention: cacheRetention } : {}),
    ...(promptCacheScope !== undefined ? { prompt_cache_scope: promptCacheScope } : {}),
    ...(codemode !== undefined ? { codemode } : {}),
    ...(trustOverride !== undefined ? { project_trust_override: trustOverride } : {}),
    allow_interactions: true,
    async_mcp_startup: true,
    history_projection: input.historyProjection,
  };
}

function planPikeSelectionTransition(
  input: ProviderSelectionTransitionInput,
  liveSessions: ReadonlyMap<ProviderSessionId, LiveSessionGenesisEntry>,
): ProviderSelectionTransitionPlan {
  const currentCodemode = getModelSelectionStringOptionValue(input.current, "codemode");
  const targetCodemode = getModelSelectionStringOptionValue(input.target, "codemode");
  if (currentCodemode !== targetCodemode) {
    let hasCommittedGenesis = false;
    // Prefer an exact modelSelection match when multiple threads share this adapter instance.
    for (const entry of liveSessions.values()) {
      if (
        entry.modelSelection.model === input.current.model &&
        getModelSelectionStringOptionValue(entry.modelSelection, "codemode") === currentCodemode &&
        entry.hasCommittedGenesis
      ) {
        hasCommittedGenesis = true;
        break;
      }
    }
    if (!hasCommittedGenesis && liveSessions.size === 1) {
      const only = liveSessions.values().next().value;
      if (only?.hasCommittedGenesis) {
        hasCommittedGenesis = true;
      }
    }
    if (!hasCommittedGenesis) {
      return { type: "restart_session" };
    }
    return {
      type: "reject",
      reason: POST_GENESIS_CODEMODE_REJECT_REASON,
    };
  }
  return { type: "apply_on_next_turn" };
}

export interface MakePikeAdapterV2Options {
  readonly instanceId: ProviderInstanceId;
  readonly settings: PikeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly daemonSupervisor?: PikeDaemonSupervisor;
  readonly historyProjection?: PikeHistoryProjection;
}

export type PikeAdapterV2DriverEnv = IdAllocator.IdAllocatorV2 | ProviderHost.ProviderHost;

export const makePikeAdapterV2 = Effect.fn("PikeAdapterV2.make")(function* (
  options: MakePikeAdapterV2Options,
): Effect.fn.Return<
  ProviderAdapter.ProviderAdapterV2["Service"],
  never,
  PikeAdapterV2DriverEnv | Scope.Scope
> {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const host = yield* ProviderHost.ProviderHost;
  const homeDir = yield* HostProcess.HomeDirectory;

  const effectiveSettings: PikeSettings = {
    ...options.settings,
    binaryPath: expandHomePath(options.settings.binaryPath, homeDir),
    daemonSocketPath:
      options.settings.daemonSocketPath.trim().length > 0
        ? expandHomePath(options.settings.daemonSocketPath, homeDir)
        : "",
  };

  const supervisor =
    options.daemonSupervisor ??
    (yield* makePikeDaemonSupervisor({
      instanceId: options.instanceId,
      binaryPath: effectiveSettings.binaryPath,
      externalSocketPath: effectiveSettings.daemonSocketPath,
      stateDir: host.paths.stateDir,
      environment: options.environment,
    }));

  const liveSessions = new Map<ProviderSessionId, LiveSessionGenesisEntry>();
  const defaultProjection = options.historyProjection ?? DEFAULT_HISTORY_PROJECTION;

  const attachWithCompatibilityCheck = Effect.fn("PikeAdapterV2.attachWithCompatibilityCheck")(
    function* (input: {
      readonly providerSessionId: ProviderSessionId;
      readonly daemonKey: string;
      readonly sessionSpec: PikeSessionSpecWire;
      readonly historyProjection: PikeHistoryProjection;
    }): Effect.fn.Return<
      { readonly client: PikeHostProtocolClient; readonly handshake: PikeHandshakeResult },
      ProviderAdapter.ProviderAdapterOpenSessionError,
      Scope.Scope
    > {
      const openError = (cause: unknown) =>
        new ProviderAdapter.ProviderAdapterOpenSessionError({
          driver: PIKE_PROVIDER,
          providerSessionId: input.providerSessionId,
          cause,
        });

      const attemptAttach = Effect.fn("PikeAdapterV2.attemptAttach")(function* () {
        const client = yield* supervisor.connectThread();
        const handshake = yield* client
          .daemonAttach({
            key: input.daemonKey,
            historyProjection: input.historyProjection,
            sessionSpec: input.sessionSpec,
          })
          .pipe(Effect.tapError(() => client.close.pipe(Effect.ignore)));
        return { client, handshake };
      });

      const firstExit = yield* Effect.exit(attemptAttach());
      let attached: {
        readonly client: PikeHostProtocolClient;
        readonly handshake: PikeHandshakeResult;
      };
      if (firstExit._tag === "Failure") {
        const err = firstExit.cause.reasons
          .map((reason) => ("error" in reason ? reason.error : undefined))
          .find((value) => value !== undefined);
        if (
          err !== undefined &&
          err._tag === "PikeHostProtocolError" &&
          isReusableSpecDriftError(err)
        ) {
          yield* supervisor.closeSession(input.daemonKey, { force: true }).pipe(Effect.ignore);
          attached = yield* attemptAttach().pipe(Effect.mapError(openError));
        } else {
          return yield* openError(err ?? firstExit.cause);
        }
      } else {
        attached = firstExit.value;
      }

      const version = attached.handshake.pikeVersion.trim();
      if (version.length > 0) {
        const advisory = yield* host.compatibility(PIKE_PROVIDER, version);
        if (advisory?.status === "broken") {
          yield* attached.client.close.pipe(Effect.ignore);
          const detail =
            brokenVersionDetail({
              name: "Pike",
              version,
              advisory,
              action: "Update Pike",
            }) ??
            advisory.message ??
            `Pike ${version} is incompatible with this T3 Code release.`;
          return yield* openError(new Error(detail));
        }
      }

      return attached;
    },
  );

  return {
    instanceId: options.instanceId,
    driver: PIKE_PROVIDER,
    checksVersionAtHandshake: true,
    getCapabilities: () => Effect.succeed(PIKE_CAPABILITIES_M1),
    planSelectionTransition: (input) =>
      Effect.succeed(planPikeSelectionTransition(input, liveSessions)),
    openSession: Effect.fn("PikeAdapterV2.openSession")(function* (sessionInput) {
      const cwd = sessionInput.runtimePolicy.cwd ?? host.paths.cwd;
      const daemonKey = buildDaemonSessionKey(options.instanceId, sessionInput.threadId);
      const initialSpec = buildPikeSessionSpec({
        settings: effectiveSettings,
        modelSelection: sessionInput.modelSelection,
        cwd,
        historyProjection: defaultProjection,
        ...(sessionInput.initialNativeThreadId !== undefined
          ? { resumeLocator: sessionInput.initialNativeThreadId }
          : {}),
      });

      let { client, handshake } = yield* attachWithCompatibilityCheck({
        providerSessionId: sessionInput.providerSessionId,
        daemonKey,
        sessionSpec: initialSpec,
        historyProjection: defaultProjection,
      });

      const eventsQueue = yield* Queue.unbounded<
        ProviderAdapter.ProviderAdapterV2Event,
        Cause.Done | ProviderAdapter.ProviderAdapterV2Error
      >();

      const genesisEntry: LiveSessionGenesisEntry = {
        threadId: sessionInput.threadId,
        hasCommittedGenesis: handshake.snapshot.has_committed_genesis,
        modelSelection: sessionInput.modelSelection,
      };
      liveSessions.set(sessionInput.providerSessionId, genesisEntry);

      let currentSelection = sessionInput.modelSelection;
      let currentCwd = handshake.cwd || cwd;
      let appliedThinking = handshake.snapshot.thinking_level;
      let appliedCacheRetention = handshake.snapshot.cache_retention;
      let appliedPromptCacheScope = handshake.snapshot.prompt_cache_scope;
      let pendingModelSwitch: string | undefined;
      let sessionClosed = false;

      const emitEvent = (event: ProviderAdapter.ProviderAdapterV2Event): Effect.Effect<void> =>
        Queue.offer(eventsQueue, event).pipe(Effect.asVoid, Effect.ignore);

      const emitEvents = (
        events: ReadonlyArray<ProviderAdapter.ProviderAdapterV2Event>,
      ): Effect.Effect<void> => Effect.forEach(events, emitEvent, { discard: true });

      const executeDeferredModelSwitch = Effect.fn("PikeAdapterV2.executeDeferredModelSwitch")(
        function* () {
          if (pendingModelSwitch === undefined || sessionClosed) return;
          const targetModel = pendingModelSwitch;
          pendingModelSwitch = undefined;
          yield* client.switchModel(targetModel).pipe(
            Effect.tap((switched) =>
              Effect.sync(() => {
                if (switched.model.trim().length > 0) {
                  projector.state.activeModel = switched.model.trim();
                }
              }),
            ),
            Effect.ignoreCause({ log: true }),
          );
        },
      );

      let deferredSwitchPending = false;
      const projector = new PikeTurnProjector({
        driver: PIKE_PROVIDER,
        idAllocator,
        initialSnapshot: handshake.snapshot,
        hooks: {
          onGenesisCommitted: () => {
            genesisEntry.hasCommittedGenesis = true;
          },
          onTurnSettled: () => {
            if (pendingModelSwitch !== undefined) {
              deferredSwitchPending = true;
            }
          },
        },
      });

      const handleInboundEvent = Effect.fn("PikeAdapterV2.handleInboundEvent")(function* (
        frame: PikeInboundEventFrame,
      ) {
        const now = yield* DateTime.now;
        if (frame.type === "event" && frame.event === "snapshot") {
          const projected = projector.applySnapshot(frame.snapshot, now);
          yield* emitEvents(projected);
          return;
        }
        if (frame.type === "event" && frame.event === "patch") {
          if (frame.patch.kind === "session_settings_changed") {
            if (frame.patch.thinking_level !== undefined) {
              appliedThinking = frame.patch.thinking_level;
            }
            if (frame.patch.cache_retention !== undefined) {
              appliedCacheRetention = frame.patch.cache_retention;
            }
            if (frame.patch.prompt_cache_scope !== undefined) {
              appliedPromptCacheScope = frame.patch.prompt_cache_scope;
            }
          }
          const projected = projector.applyPatch(frame.patch, now);
          yield* emitEvents(projected);
          if (deferredSwitchPending) {
            deferredSwitchPending = false;
            yield* executeDeferredModelSwitch();
          }
          return;
        }
        // Bidirectional `host_request` (tool_approval, mcp_elicitation, mcp_auth_refresh)
        // and `event: "interaction_cancelled"` arrive here in order for safety handlers.
      });

      const onPumpFailure = Effect.fn("PikeAdapterV2.onPumpFailure")(function* (
        cause: Cause.Cause<PikeHostProtocolError>,
      ) {
        if (sessionClosed) return;
        const now = yield* DateTime.now;
        const err = cause.reasons
          .map((reason) => ("error" in reason ? reason.error : undefined))
          .find((value) => value !== undefined);
        const detail = err instanceof Error ? err.message : "Pike daemon connection failed.";
        yield* emitEvents(projector.settleOnTransportFailure(detail, now));
      });

      const onPumpSuccess = Effect.fn("PikeAdapterV2.onPumpSuccess")(function* () {
        if (sessionClosed) return;
        const now = yield* DateTime.now;
        yield* emitEvents(
          projector.settleOnTransportFailure("Pike daemon connection closed unexpectedly.", now),
        );
      });

      const startEventPump = (
        activeClient: PikeHostProtocolClient,
      ): Effect.Effect<Fiber.Fiber<void, never>, never, Scope.Scope> =>
        Stream.fromQueue(activeClient.events).pipe(
          Stream.runForEach(handleInboundEvent),
          Effect.matchCauseEffect({
            onFailure: onPumpFailure,
            onSuccess: onPumpSuccess,
          }),
          Effect.forkScoped,
        );

      let pumpFiber = yield* startEventPump(client);

      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          sessionClosed = true;
          liveSessions.delete(sessionInput.providerSessionId);
          yield* client.close.pipe(Effect.ignore);
          yield* Fiber.interrupt(pumpFiber).pipe(Effect.ignore);
          yield* Queue.end(eventsQueue).pipe(Effect.ignore);
        }),
      );

      const now = yield* DateTime.now;
      const providerSession: OrchestrationV2ProviderSession = {
        id: sessionInput.providerSessionId,
        driver: PIKE_PROVIDER,
        providerInstanceId: options.instanceId,
        status: "ready",
        cwd: currentCwd,
        model: handshake.model || sessionInput.modelSelection.model,
        capabilities: PIKE_CAPABILITIES_M1,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      };

      const applyLiveSelectionOptions = Effect.fn("PikeAdapterV2.applyLiveSelectionOptions")(
        function* (previous: ModelSelection, next: ModelSelection, allowIdleModelSwitch: boolean) {
          const prevCodemode = resolveCodemodeFromSelection(previous, effectiveSettings);
          const nextCodemode = resolveCodemodeFromSelection(next, effectiveSettings);
          if (prevCodemode !== nextCodemode && projector.state.hasCommittedGenesis) {
            return yield* new ProviderAdapter.ProviderAdapterProtocolError({
              driver: PIKE_PROVIDER,
              detail: POST_GENESIS_CODEMODE_REJECT_REASON,
            });
          }

          const nextThinking = getModelSelectionStringOptionValue(next, "thinking")?.trim();
          if (
            nextThinking !== undefined &&
            nextThinking.length > 0 &&
            nextThinking !== appliedThinking
          ) {
            const updatedThinking = yield* client.setThinkingLevel(nextThinking).pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterProtocolError({
                    driver: PIKE_PROVIDER,
                    detail: cause.message,
                    cause,
                  }),
              ),
            );
            appliedThinking = updatedThinking.thinkingLevel;
          }

          const nextCacheRetention = getModelSelectionStringOptionValue(
            next,
            "cacheRetention",
          )?.trim();
          const promptCacheScope =
            effectiveSettings.promptCacheScope !== "config"
              ? effectiveSettings.promptCacheScope
              : undefined;
          const retentionChanged =
            nextCacheRetention !== undefined &&
            nextCacheRetention.length > 0 &&
            nextCacheRetention !== appliedCacheRetention;
          const scopeChanged =
            promptCacheScope !== undefined && promptCacheScope !== appliedPromptCacheScope;

          if (retentionChanged || scopeChanged) {
            const updatedPolicy = yield* client
              .setCachePolicy({
                ...(nextCacheRetention && nextCacheRetention.length > 0
                  ? { cacheRetention: nextCacheRetention }
                  : {}),
                ...(promptCacheScope !== undefined ? { promptCacheScope } : {}),
              })
              .pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterProtocolError({
                      driver: PIKE_PROVIDER,
                      detail: cause.message,
                      cause,
                    }),
                ),
              );
            appliedCacheRetention = updatedPolicy.cacheRetention;
            appliedPromptCacheScope = updatedPolicy.promptCacheScope;
          }

          const nextModel = normalizeModelForPike(next.model);
          const prevModel = normalizeModelForPike(previous.model);
          if (nextModel !== undefined && nextModel !== prevModel) {
            if (projector.state.activeTurn !== null || !allowIdleModelSwitch) {
              // Defer SwitchModel until active turn settles so a single turn never mixes models.
              pendingModelSwitch = nextModel;
            } else {
              pendingModelSwitch = undefined;
              const switched = yield* client.switchModel(nextModel).pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterProtocolError({
                      driver: PIKE_PROVIDER,
                      detail: cause.message,
                      cause,
                    }),
                ),
              );
              if (switched.model.trim().length > 0) {
                projector.state.activeModel = switched.model.trim();
              }
            }
          }

          currentSelection = next;
          genesisEntry.modelSelection = next;
        },
      );

      const makeProviderThreadRecord = (input: {
        readonly threadId: ThreadId;
        readonly existing?: OrchestrationV2ProviderThread;
        readonly now: DateTime.Utc;
      }): OrchestrationV2ProviderThread => {
        const nativeThreadId =
          projector.state.sessionLocator || projector.state.sessionId || daemonKey;
        const id =
          input.existing?.id ??
          idAllocator.derive.providerThread({
            driver: PIKE_PROVIDER,
            nativeThreadId,
            providerInstanceId: options.instanceId,
          });
        return {
          id,
          driver: PIKE_PROVIDER,
          providerInstanceId: options.instanceId,
          providerSessionId: sessionInput.providerSessionId,
          appThreadId: input.threadId,
          ownerNodeId: input.existing?.ownerNodeId ?? null,
          nativeThreadRef: {
            driver: PIKE_PROVIDER,
            nativeId: nativeThreadId,
            strength: "strong",
          },
          nativeConversationHeadRef: input.existing?.nativeConversationHeadRef ?? null,
          status: "idle",
          firstRunOrdinal: input.existing?.firstRunOrdinal ?? null,
          lastRunOrdinal: input.existing?.lastRunOrdinal ?? null,
          handoffIds: input.existing?.handoffIds ?? [],
          forkedFrom: input.existing?.forkedFrom ?? null,
          pendingBackgroundTasks: [],
          contextUsage: input.existing?.contextUsage ?? null,
          nativeMetadata: input.existing?.nativeMetadata ?? null,
          goal: input.existing?.goal ?? null,
          createdAt: input.existing?.createdAt ?? input.now,
          updatedAt: input.now,
        };
      };

      const runtimeScope = yield* Effect.scope;

      const reattachForWorkspaceChange = Effect.fn("PikeAdapterV2.reattachForWorkspaceChange")(
        function* (targetCwd: string, selection: ModelSelection) {
          yield* client.close.pipe(Effect.ignore);
          yield* Fiber.interrupt(pumpFiber).pipe(Effect.ignore);
          yield* supervisor.closeSession(daemonKey, { force: true }).pipe(Effect.ignore);

          const spec = buildPikeSessionSpec({
            settings: effectiveSettings,
            modelSelection: selection,
            cwd: targetCwd,
            historyProjection: defaultProjection,
            ...(projector.state.sessionLocator.length > 0
              ? { resumeLocator: projector.state.sessionLocator }
              : {}),
          });
          const reattached = yield* attachWithCompatibilityCheck({
            providerSessionId: sessionInput.providerSessionId,
            daemonKey,
            sessionSpec: spec,
            historyProjection: defaultProjection,
          }).pipe(Scope.provide(runtimeScope));
          client = reattached.client;
          handshake = reattached.handshake;
          currentCwd = handshake.cwd || targetCwd;
          projector.state.cwd = currentCwd;
          projector.state.hasCommittedGenesis = handshake.snapshot.has_committed_genesis;
          genesisEntry.hasCommittedGenesis = handshake.snapshot.has_committed_genesis;
          pumpFiber = yield* startEventPump(client).pipe(Scope.provide(runtimeScope));
        },
      );

      return {
        instanceId: options.instanceId,
        driver: PIKE_PROVIDER,
        providerSessionId: sessionInput.providerSessionId,
        providerSession,
        canResumeAfterRestart: true,
        events: Stream.fromQueue(eventsQueue),
        getModelContextWindow: (modelSelection) => {
          const normalized = normalizeModelForPike(modelSelection.model);
          if (normalized !== undefined) {
            return projector.state.contextWindowByModel.get(normalized);
          }
          return projector.state.contextWindowByModel.get(projector.state.activeModel);
        },
        nativeTurnKept: Effect.fn("PikeAdapterV2.nativeTurnKept")(function* ({ nativeTurnId }) {
          return yield* client.hasTurnOnActiveBranch(nativeTurnId).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: PIKE_PROVIDER,
                  detail: cause.message,
                  cause,
                }),
            ),
          );
        }),
        ensureThread: Effect.fn("PikeAdapterV2.ensureThread")(function* (input) {
          const targetCwd = input.runtimePolicy.cwd ?? currentCwd;
          if (targetCwd !== currentCwd) {
            yield* reattachForWorkspaceChange(targetCwd, input.modelSelection);
          }
          const ensureNow = yield* DateTime.now;
          const thread = makeProviderThreadRecord({
            threadId: input.threadId,
            ...(input.existingProviderThread !== undefined
              ? { existing: input.existingProviderThread }
              : {}),
            now: ensureNow,
          });
          projector.setProviderThread(thread);
          return thread;
        }),
        resumeThread: Effect.fn("PikeAdapterV2.resumeThread")(function* (input) {
          const targetCwd = input.runtimePolicy?.cwd ?? currentCwd;
          const targetSelection = input.modelSelection ?? currentSelection;
          if (targetCwd !== currentCwd) {
            yield* reattachForWorkspaceChange(targetCwd, targetSelection);
          } else if (input.modelSelection !== undefined) {
            yield* applyLiveSelectionOptions(currentSelection, input.modelSelection, true);
          }
          const resumeNow = yield* DateTime.now;
          const thread = makeProviderThreadRecord({
            threadId: input.threadId ?? sessionInput.threadId,
            existing: input.providerThread,
            now: resumeNow,
          });
          projector.setProviderThread(thread);
          return thread;
        }),
        startTurn: Effect.fn("PikeAdapterV2.startTurn")(function* (input) {
          if (pendingModelSwitch !== undefined && projector.state.activeTurn === null) {
            yield* executeDeferredModelSwitch();
          }
          yield* applyLiveSelectionOptions(currentSelection, input.modelSelection, true).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: PIKE_PROVIDER,
                  threadId: input.threadId,
                  providerThreadId: input.providerThread.id,
                  runId: input.runId,
                  refusedBeforePrompt: true,
                  cause,
                }),
            ),
          );
          const turnNow = yield* DateTime.now;
          const result = yield* client
            .submitPrompt({
              prompt: input.message.text,
              rejectIfBusy: true,
            })
            .pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterTurnStartError({
                    driver: PIKE_PROVIDER,
                    threadId: input.threadId,
                    providerThreadId: input.providerThread.id,
                    runId: input.runId,
                    refusedBeforePrompt: true,
                    cause,
                  }),
              ),
            );
          const startEvents = projector.beginTurn({
            turnInput: input,
            nativeTurnId: result.turnId,
            now: turnNow,
          });
          yield* emitEvents(startEvents);
        }),
        resumeTurn: Effect.fn("PikeAdapterV2.resumeTurn")(function* (input) {
          if (pendingModelSwitch !== undefined && projector.state.activeTurn === null) {
            yield* executeDeferredModelSwitch();
          }
          const turnNow = yield* DateTime.now;
          const result = yield* client.resumeRun().pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: PIKE_PROVIDER,
                  threadId: input.threadId,
                  providerThreadId: input.providerThread.id,
                  runId: input.runId,
                  refusedBeforePrompt: true,
                  cause,
                }),
            ),
          );
          const startEvents = projector.beginTurn({
            turnInput: input,
            nativeTurnId: result.turnId,
            now: turnNow,
          });
          yield* emitEvents(startEvents);
        }),
        steerTurn: Effect.fn("PikeAdapterV2.steerTurn")(function* (input) {
          if (input.modelSelection !== undefined) {
            yield* applyLiveSelectionOptions(currentSelection, input.modelSelection, false);
          }
          yield* client.steerPrompt({ prompt: input.message.text }).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterSteerRunError({
                  driver: PIKE_PROVIDER,
                  providerThreadId: input.providerThread.id,
                  providerTurnId: input.providerTurnId,
                  cause,
                }),
            ),
          );
          const pendingEvent = projector.registerPendingSteer({
            messageId: input.message.messageId,
            text: input.message.text,
            runId: input.runId,
          });
          if (pendingEvent !== undefined) {
            yield* emitEvent(pendingEvent);
          }
        }),
        applyModelSelection: Effect.fn("PikeAdapterV2.applyModelSelection")(function* ({
          modelSelection,
        }) {
          yield* applyLiveSelectionOptions(currentSelection, modelSelection, true);
        }),
        applyThreadTitle: Effect.fn("PikeAdapterV2.applyThreadTitle")(function* ({ title }) {
          yield* client.setSessionName(title).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: PIKE_PROVIDER,
                  detail: cause.message,
                  cause,
                }),
            ),
          );
        }),
        interruptTurn: Effect.fn("PikeAdapterV2.interruptTurn")(function* (input) {
          yield* client.interruptRun({ clearUserQueue: true }).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterInterruptError({
                  driver: PIKE_PROVIDER,
                  providerThreadId: input.providerThread.id,
                  providerTurnId: input.providerTurnId,
                  cause,
                }),
            ),
          );
        }),
        unloadThread: Effect.fn("PikeAdapterV2.unloadThread")(function* (input) {
          sessionClosed = true;
          liveSessions.delete(sessionInput.providerSessionId);
          yield* client.close.pipe(Effect.ignore);
          yield* Fiber.interrupt(pumpFiber).pipe(Effect.ignore);
          if (input.archive === true || input.awaitClosed === true) {
            yield* supervisor.closeSession(daemonKey, { force: true }).pipe(Effect.ignore);
          }
        }),
        respondToRuntimeRequest: ({ requestId }) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
              driver: PIKE_PROVIDER,
              requestId,
              cause: new Error(
                "Pike interactive approval and elicitation responses are not wired in this adapter build.",
              ),
            }),
          ),
        readThreadSnapshot: ({ providerThread }) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
              driver: PIKE_PROVIDER,
              providerThreadId: providerThread.id,
              cause: new Error(
                "Pike external thread snapshot import is not enabled in Milestone 1.",
              ),
            }),
          ),
        rollbackThread: ({ providerThread }) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterRollbackThreadError({
              driver: PIKE_PROVIDER,
              providerThreadId: providerThread.id,
              cause: new Error("Pike conversation rollback is not enabled in Milestone 1."),
            }),
          ),
        forkThread: ({ sourceProviderThread }) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterForkThreadError({
              driver: PIKE_PROVIDER,
              providerThreadId: sourceProviderThread.id,
              cause: new Error("Pike thread forking is not enabled in Milestone 1."),
            }),
          ),
      } satisfies ProviderAdapter.ProviderAdapterV2SessionRuntime;
    }),
  } satisfies ProviderAdapter.ProviderAdapterV2["Service"];
});

export const PikeAdapterV2Driver: ProviderAdapterDriver<PikeSettings, PikeAdapterV2DriverEnv> = {
  driverKind: PIKE_PROVIDER,
  configSchema: PikeSettings,
  defaultConfig: () => DEFAULT_PIKE_SETTINGS,
  create: Effect.fn("PikeAdapterV2Driver.create")(
    function* (input: ProviderAdapterDriverCreateInput<PikeSettings>) {
      const hostEnvironment = yield* HostProcess.Environment;
      const environment = yield* mergeProviderInstanceEnvironment(
        input.environment,
        hostEnvironment,
      );
      return yield* makePikeAdapterV2({
        instanceId: input.instanceId,
        settings: { ...input.config, enabled: input.enabled },
        environment,
      });
    },
    (effect, input) =>
      effect.pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapterDriverCreateError({
              driver: PIKE_PROVIDER,
              instanceId: input.instanceId,
              detail: "Failed to create Pike adapter.",
              cause,
            }),
        ),
      ),
  ),
};
