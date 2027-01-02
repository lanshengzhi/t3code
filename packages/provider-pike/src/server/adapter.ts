// oxlint-disable-next-line effecttsgo/node-builtin-import -- deterministic SHA-256 handoff idempotency key for inject_history.
import * as NodeCrypto from "node:crypto";
import type { ProviderSessionId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ProviderCapabilities,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { providerMessageTextWithAttachmentPaths } from "@t3tools/provider-core/server/attachmentPrompt";
import { brokenVersionDetail } from "@t3tools/provider-core/server/compatibility";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import type {
  ProviderSelectionTransitionInput,
  ProviderSelectionTransitionPlan,
} from "@t3tools/provider-core/server/selectionTransition";
import { SKILL_MENTION_PATTERN } from "@t3tools/shared/composerInlineTokens";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import type { PikeSettings } from "../settings.ts";
import { makePikeDaemonSupervisor, type PikeDaemonSupervisor } from "./daemonSupervisor.ts";
import {
  type PikeHandshakeResult,
  type PikeHostProtocolClient,
  type PikeHostProtocolError,
} from "./hostProtocolClient.ts";
import type {
  PikeContextHandoffMessageWire,
  PikeExecutionPolicySpecWire,
  PikeHistoryProjection,
  PikeInboundEventFrame,
  PikeSessionSpecWire,
} from "./hostProtocolSchema.ts";
import {
  buildPikeExplicitMcpServers,
  buildPikeMcpSessionBundle,
  diffPikeMcpServerSpecs,
  extractMcpHeadersForServer,
  indexPikeMcpServers,
  type PikeMcpSessionBundle,
} from "./mcpInjection.ts";
import { PikeTurnProjector, projectPikeThreadSnapshot } from "./projection.ts";
import type { PikeProbeSkillWire } from "./probeSchema.ts";
import {
  PIKE_T3_MCP_SERVER_NAME,
  buildMcpElicitationHostResult,
  buildPikeExecutionPolicySpec,
  buildToolApprovalHostResult,
  decodePikeMcpAuthRefreshPayload,
  decodePikeMcpElicitationPayload,
  decodePikeToolApprovalPayload,
  describeMcpElicitationOptions,
  describeToolApproval,
  resolvePikeNativeAttachments,
  resolveProjectTrustOverride,
  serializeExecutionPolicyKey,
} from "./safety.ts";

export const PIKE_PROVIDER = ProviderDriverKind.make("pike");
const DEFAULT_HISTORY_PROJECTION: PikeHistoryProjection = "metadata_only";
const DEFAULT_MCP_AUTH_REFRESH_TIMEOUT_MS = 5_000;

const POST_GENESIS_CODEMODE_REJECT_REASON =
  "Codemode cannot change after turn 1 because Pike freezes tool declarations at Session Genesis to preserve prompt KV caching. Start a new thread to change codemode.";
const encodeHandoffPayload = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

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

function buildPikeCapabilities(
  negotiatedCapabilities?: ReadonlyArray<string>,
): OrchestrationV2ProviderCapabilities {
  const capSet = new Set(negotiatedCapabilities ?? []);
  const hasBranchRollback = capSet.has("branch_rollback");
  const hasForkSession = capSet.has("fork_session");
  const hasReadThreadSnapshot =
    hasBranchRollback || hasForkSession || capSet.has("context_handoff");

  return {
    ...PIKE_CAPABILITIES_M1,
    threads: {
      ...PIKE_CAPABILITIES_M1.threads,
      canReadThreadSnapshot: hasReadThreadSnapshot,
      canRollbackThread: hasBranchRollback,
      canForkThread: hasForkSession,
      canForkFromTurn: hasForkSession,
      canForkWhileSourceRunning: hasForkSession,
      canForkFromSubagentThread: false,
    },
    turns: {
      ...PIKE_CAPABILITIES_M1.turns,
      activeSteeringAcceptsAttachments: true,
      activeSteeringDuringCompaction: true,
    },
    checkpointing: {
      ...PIKE_CAPABILITIES_M1.checkpointing,
      appCanCheckpointFilesystem: hasBranchRollback,
      providerCanRollbackConversation: hasBranchRollback,
      providerRollbackReturnsSnapshot: hasBranchRollback,
      providerCanReadConversationSnapshot: hasReadThreadSnapshot,
    },
  };
}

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

function canonicalizePikeModel(
  model: string | undefined,
  provider?: string | undefined,
  requestedQualified?: string | undefined,
): string | undefined {
  const trimmed = model !== undefined ? normalizeModelForPike(model) : undefined;
  if (trimmed === undefined) return requestedQualified;
  if (trimmed.includes("/")) return trimmed;
  const trimmedProvider = provider?.trim();
  if (trimmedProvider && trimmedProvider.length > 0) {
    return `${trimmedProvider}/${trimmed}`;
  }
  if (requestedQualified !== undefined && requestedQualified.endsWith(`/${trimmed}`)) {
    return requestedQualified;
  }
  return trimmed;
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

function resolveEffectiveCodemode(selection: ModelSelection, settings: PikeSettings): string {
  return resolveCodemodeFromSelection(selection, settings) ?? "on";
}

function normalizeDisabledSkills(skills: ReadonlyArray<string> | undefined): ReadonlyArray<string> {
  if (!skills || skills.length === 0) return [];
  return [...new Set(skills.map((s) => s.trim()).filter((s) => s.length > 0))].sort((a, b) =>
    a.localeCompare(b),
  );
}

function serializeDisabledSkillsKey(skills: ReadonlyArray<string> | undefined): string {
  return JSON.stringify(normalizeDisabledSkills(skills));
}

function extractInvokedSkills(
  text: string,
  skillsByName: ReadonlyMap<string, PikeProbeSkillWire>,
  disabledSkills: ReadonlySet<string>,
  mentionsFrom = 0,
): ReadonlyArray<string> {
  if (skillsByName.size === 0 || text.length === 0) return [];
  const seen = new Set<string>();
  const invoked: Array<string> = [];
  for (const match of text.matchAll(SKILL_MENTION_PATTERN)) {
    const start = (match.index ?? 0) + (match[1]?.length ?? 0);
    if (start < mentionsFrom) continue;
    const name = match[2]?.trim() ?? "";
    if (name.length === 0 || seen.has(name) || disabledSkills.has(name)) continue;
    const skill = skillsByName.get(name);
    if (skill === undefined || skill.user_invocable === false) continue;
    seen.add(name);
    invoked.push(name);
  }
  return invoked;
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
  readonly executionPolicy: PikeExecutionPolicySpecWire;
  readonly mcpBundle: PikeMcpSessionBundle;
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
    execution_policy: input.executionPolicy,
    ...(trustOverride !== undefined ? { project_trust_override: trustOverride } : {}),
    ...(input.mcpBundle.disabledSkills.length > 0
      ? { disabled_skills: input.mcpBundle.disabledSkills }
      : {}),
    mcp_mode: "discover_config",
    ...(input.mcpBundle.explicitMcpServers.length > 0
      ? { explicit_mcp_servers: input.mcpBundle.explicitMcpServers }
      : {}),
    ...(input.mcpBundle.hostInstructions !== undefined
      ? { host_instructions: input.mcpBundle.hostInstructions }
      : {}),
    host_system_suffix: input.mcpBundle.hostSystemSuffix,
    shell_env: input.mcpBundle.shellEnv,
    allow_interactions: true,
    history_projection: input.historyProjection,
  };
}

function planPikeSelectionTransition(
  input: ProviderSelectionTransitionInput,
  liveSessions: ReadonlyMap<ProviderSessionId, LiveSessionGenesisEntry>,
  committedGenesisThreads: ReadonlySet<ThreadId>,
  settings: PikeSettings,
): ProviderSelectionTransitionPlan {
  const currentCodemode = resolveEffectiveCodemode(input.current, settings);
  const targetCodemode = resolveEffectiveCodemode(input.target, settings);
  if (currentCodemode !== targetCodemode) {
    let hasCommittedGenesis = false;
    if (input.threadId !== undefined) {
      let matchedLive: LiveSessionGenesisEntry | undefined;
      for (const entry of liveSessions.values()) {
        if (entry.threadId === input.threadId) {
          matchedLive = entry;
          break;
        }
      }
      hasCommittedGenesis =
        matchedLive !== undefined
          ? matchedLive.hasCommittedGenesis
          : committedGenesisThreads.has(input.threadId) || input.hasPriorTurns === true;
    } else if (input.hasPriorTurns === true) {
      hasCommittedGenesis = true;
    } else {
      const matchingEntries: Array<LiveSessionGenesisEntry> = [];
      for (const entry of liveSessions.values()) {
        if (
          normalizeModelForPike(entry.modelSelection.model) ===
            normalizeModelForPike(input.current.model) &&
          resolveEffectiveCodemode(entry.modelSelection, settings) === currentCodemode
        ) {
          matchingEntries.push(entry);
        }
      }
      if (matchingEntries.length === 1) {
        hasCommittedGenesis = matchingEntries[0]!.hasCommittedGenesis;
      } else if (matchingEntries.length > 1) {
        // Avoid cross-thread false rejection if an ambiguous caller omits threadId.
        hasCommittedGenesis = matchingEntries.every((entry) => entry.hasCommittedGenesis);
      } else if (liveSessions.size === 1) {
        const only = liveSessions.values().next().value;
        if (
          only !== undefined &&
          resolveEffectiveCodemode(only.modelSelection, settings) === currentCodemode &&
          only.hasCommittedGenesis
        ) {
          hasCommittedGenesis = true;
        }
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

export class PikeMcpAuthRefreshError extends Schema.TaggedError<
  PikeMcpAuthRefreshError,
  { readonly brand: unique symbol }
>()("PikeMcpAuthRefreshError", {
  detail: Schema.String,
}) {
  override get message(): string {
    return this.detail;
  }
}

export interface PikeMcpAuthRefreshInput {
  readonly threadId: ThreadId;
  readonly serverName: string;
  readonly httpStatus: number;
}

export interface MakePikeAdapterV2Options {
  readonly instanceId: ProviderInstanceId;
  readonly settings: PikeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly daemonSupervisor?: PikeDaemonSupervisor;
  readonly historyProjection?: PikeHistoryProjection;
  readonly mcpAuthRefreshTimeoutMs?: number;
  readonly refreshMcpAuthHeaders?: (
    input: PikeMcpAuthRefreshInput,
  ) => Effect.Effect<Readonly<Record<string, string>> | undefined, PikeMcpAuthRefreshError>;
  readonly getNegotiatedCapabilities?: () => Effect.Effect<ReadonlyArray<string> | undefined>;
}

export type PikeAdapterV2DriverEnv =
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | ProviderHost.ProviderHost;

export const makePikeAdapterV2 = Effect.fn("PikeAdapterV2.make")(function* (
  options: MakePikeAdapterV2Options,
): Effect.fn.Return<
  ProviderAdapter.ProviderAdapter["Service"],
  never,
  PikeAdapterV2DriverEnv | Scope.Scope
> {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const host = yield* ProviderHost.ProviderHost;
  const homeDir = yield* HostProcess.HomeDirectory;

  // Register that Pike displays T3 Code's own MCP approval elicitations natively.
  yield* mcpSessions.showsApprovalRequests(options.instanceId);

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
  const committedGenesisThreads = new Set<ThreadId>();
  const defaultProjection = options.historyProjection ?? DEFAULT_HISTORY_PROJECTION;
  let lastNegotiatedCapabilities: ReadonlyArray<string> | undefined;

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
    getCapabilities: Effect.fn("PikeAdapterV2.getCapabilities")(function* () {
      if (lastNegotiatedCapabilities !== undefined) {
        return buildPikeCapabilities(lastNegotiatedCapabilities);
      }
      const fromProbe =
        options.getNegotiatedCapabilities !== undefined
          ? yield* options.getNegotiatedCapabilities()
          : undefined;
      return buildPikeCapabilities(fromProbe);
    }),
    planSelectionTransition: (input) =>
      Effect.succeed(
        planPikeSelectionTransition(
          input,
          liveSessions,
          committedGenesisThreads,
          effectiveSettings,
        ),
      ),
    openSession: Effect.fn("PikeAdapterV2.openSession")(function* (sessionInput) {
      const cwd = sessionInput.runtimePolicy.cwd ?? host.paths.cwd;
      const daemonKey = buildDaemonSessionKey(options.instanceId, sessionInput.threadId);
      const attachmentsReadRoots =
        host.paths.attachmentsDir.trim().length > 0 ? [host.paths.attachmentsDir] : undefined;
      const executionPolicyOptions =
        attachmentsReadRoots !== undefined ? { extraReadRoots: attachmentsReadRoots } : undefined;
      const initialExecutionPolicy = buildPikeExecutionPolicySpec(
        sessionInput.runtimePolicy,
        cwd,
        executionPolicyOptions,
      );
      const initialMcpConfig = yield* mcpSessions.read(sessionInput.threadId);
      const initialMcpBundle = buildPikeMcpSessionBundle({
        threadId: sessionInput.threadId,
        runtimePolicy: sessionInput.runtimePolicy,
        mcpConfig: initialMcpConfig,
      });
      const initialSpec = buildPikeSessionSpec({
        settings: effectiveSettings,
        modelSelection: sessionInput.modelSelection,
        cwd,
        executionPolicy: initialExecutionPolicy,
        mcpBundle: initialMcpBundle,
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
      lastNegotiatedCapabilities = handshake.capabilities;
      let negotiatedCapabilities = new Set<string>(handshake.capabilities);

      const eventsQueue = yield* Queue.unbounded<
        ProviderAdapter.ProviderAdapterEvent,
        Cause.Done | ProviderAdapter.ProviderAdapterError
      >();

      const genesisEntry: LiveSessionGenesisEntry = {
        threadId: sessionInput.threadId,
        hasCommittedGenesis: handshake.snapshot.has_committed_genesis,
        modelSelection: sessionInput.modelSelection,
      };
      if (handshake.snapshot.has_committed_genesis) {
        committedGenesisThreads.add(sessionInput.threadId);
      }
      liveSessions.set(sessionInput.providerSessionId, genesisEntry);

      let currentSelection = sessionInput.modelSelection;
      let appliedModel = handshake.reused
        ? (canonicalizePikeModel(
            handshake.model || handshake.snapshot.model,
            handshake.snapshot.provider,
            normalizeModelForPike(sessionInput.modelSelection.model),
          ) ?? normalizeModelForPike(sessionInput.modelSelection.model))
        : (normalizeModelForPike(sessionInput.modelSelection.model) ??
          canonicalizePikeModel(
            handshake.model || handshake.snapshot.model,
            handshake.snapshot.provider,
          ));
      let currentRuntimePolicy = sessionInput.runtimePolicy;
      let currentCwd = handshake.cwd || cwd;
      let appliedExecutionPolicyKey = serializeExecutionPolicyKey(initialExecutionPolicy);
      let appliedMcpServers = indexPikeMcpServers(initialMcpBundle.explicitMcpServers);
      let appliedDisabledSkillsKey = serializeDisabledSkillsKey(
        handshake.snapshot.resources.disabled_skills ?? initialMcpBundle.disabledSkills,
      );
      let appliedThinking = handshake.snapshot.thinking_level;
      let appliedCacheRetention = handshake.snapshot.cache_retention;
      let appliedPromptCacheScope = handshake.snapshot.prompt_cache_scope;
      let pendingModelSwitch: string | undefined;
      let sessionClosed = false;
      const activeAuthRefreshFibers = new Map<string, Fiber.Fiber<void, never>>();
      const pendingAuthRefreshIds = new Set<string>();
      const authRefreshTimeoutMs =
        options.mcpAuthRefreshTimeoutMs ?? DEFAULT_MCP_AUTH_REFRESH_TIMEOUT_MS;
      const runtimeScope = yield* Effect.scope;

      const emitEvent = (event: ProviderAdapter.ProviderAdapterEvent): Effect.Effect<void> =>
        Queue.offer(eventsQueue, event).pipe(Effect.asVoid, Effect.ignore);

      const emitEvents = (
        events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
      ): Effect.Effect<void> => Effect.forEach(events, emitEvent, { discard: true });

      const executeDeferredModelSwitch = Effect.fn("PikeAdapterV2.executeDeferredModelSwitch")(
        function* () {
          if (pendingModelSwitch === undefined || sessionClosed) return;
          const targetModel = pendingModelSwitch;
          const switched = yield* client.switchModel(targetModel).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: PIKE_PROVIDER,
                  detail: "Failed to switch Pike model.",
                  cause,
                }),
            ),
          );
          const resolvedModel =
            canonicalizePikeModel(switched.model, switched.provider, targetModel) ?? targetModel;
          appliedModel = resolvedModel;
          projector.state.activeModel = resolvedModel;
          currentSelection = { ...currentSelection, model: resolvedModel };
          genesisEntry.modelSelection = currentSelection;
          if (pendingModelSwitch === targetModel) {
            pendingModelSwitch = undefined;
          }
        },
      );

      let deferredSwitchPending = false;
      const projector = new PikeTurnProjector({
        driver: PIKE_PROVIDER,
        idAllocator,
        threadId: sessionInput.threadId,
        initialSnapshot: handshake.snapshot,
        hooks: {
          onGenesisCommitted: () => {
            genesisEntry.hasCommittedGenesis = true;
            committedGenesisThreads.add(sessionInput.threadId);
          },
          onTurnSettled: () => {
            if (pendingModelSwitch !== undefined) {
              deferredSwitchPending = true;
            }
          },
        },
      });
      const initialNoticeNow = yield* DateTime.now;
      yield* emitEvents(projector.emitInitialNotices(initialNoticeNow));

      // Per-event hot path covered by the session's event pump fiber.
      const handleInboundEvent = Effect.fnUntraced(function* (frame: PikeInboundEventFrame) {
        const now = yield* DateTime.now;
        if (frame.type === "event" && frame.event === "snapshot") {
          const projected = projector.applySnapshot(frame.snapshot, now);
          yield* emitEvents(projected);
          return;
        }
        if (frame.type === "event" && frame.event === "patch") {
          if (frame.patch.kind === "session_settings_changed") {
            if (frame.patch.model !== undefined && frame.patch.model.trim().length > 0) {
              appliedModel = canonicalizePikeModel(
                frame.patch.model,
                frame.patch.provider,
                appliedModel,
              );
            }
            if (frame.patch.thinking_level !== undefined) {
              appliedThinking = frame.patch.thinking_level;
            }
            if (frame.patch.cache_retention !== undefined) {
              appliedCacheRetention = frame.patch.cache_retention;
            }
            if (frame.patch.prompt_cache_scope !== undefined) {
              appliedPromptCacheScope = frame.patch.prompt_cache_scope;
            }
          } else if (frame.patch.kind === "branch_switched") {
            if (frame.patch.model !== undefined && frame.patch.model.trim().length > 0) {
              appliedModel = canonicalizePikeModel(
                frame.patch.model,
                frame.patch.provider,
                appliedModel,
              );
            }
            if (frame.patch.thinking_level !== undefined) {
              appliedThinking = frame.patch.thinking_level;
            }
          } else if (frame.patch.kind === "session_replaced") {
            if (frame.patch.model.trim().length > 0) {
              appliedModel = canonicalizePikeModel(
                frame.patch.model,
                frame.patch.provider,
                appliedModel,
              );
            }
            appliedThinking = frame.patch.thinking_level;
          } else if (frame.patch.kind === "resources_reloaded") {
            appliedDisabledSkillsKey = serializeDisabledSkillsKey(
              frame.patch.resources.disabled_skills,
            );
          }
          const projected = projector.applyPatch(frame.patch, now);
          yield* emitEvents(projected);
          if (deferredSwitchPending) {
            deferredSwitchPending = false;
            yield* executeDeferredModelSwitch().pipe(Effect.ignoreCause({ log: true }));
          }
          return;
        }
        if (frame.type === "event" && frame.event === "interaction_cancelled") {
          pendingAuthRefreshIds.delete(frame.request_id);
          const authFiber = activeAuthRefreshFibers.get(frame.request_id);
          if (authFiber !== undefined) {
            activeAuthRefreshFibers.delete(frame.request_id);
            yield* Fiber.interrupt(authFiber).pipe(Effect.ignore);
          }
          const cancelled = projector.cancelInteraction({
            hostRequestId: frame.request_id,
            ...(frame.interaction_id !== undefined ? { interactionId: frame.interaction_id } : {}),
            status: "cancelled",
            now,
          });
          yield* emitEvents(cancelled);
          return;
        }
        if (frame.type === "host_request") {
          if (frame.kind === "mcp_auth_refresh") {
            const parsed = decodePikeMcpAuthRefreshPayload(frame.payload);
            if (parsed._tag === "None") {
              yield* client
                .sendHostResponse({
                  id: frame.id,
                  ok: true,
                  result: {
                    refreshed: false,
                    error_message: "Malformed mcp_auth_refresh host_request payload.",
                  },
                })
                .pipe(Effect.ignore);
              return;
            }
            const { server_name: serverName, http_status: httpStatus } = parsed.value;
            const hostRequestId = frame.id;
            pendingAuthRefreshIds.add(hostRequestId);
            const refreshTask = Effect.gen(function* () {
              const lookupHeaders: Effect.Effect<
                Readonly<Record<string, string>> | undefined,
                PikeMcpAuthRefreshError
              > =
                options.refreshMcpAuthHeaders !== undefined
                  ? options.refreshMcpAuthHeaders({
                      threadId: sessionInput.threadId,
                      serverName,
                      httpStatus,
                    })
                  : mcpSessions
                      .read(sessionInput.threadId)
                      .pipe(Effect.map((cfg) => extractMcpHeadersForServer(cfg, serverName)));

              const timedOutcome = yield* lookupHeaders.pipe(
                Effect.timeoutOption(Duration.millis(authRefreshTimeoutMs)),
                Effect.match({
                  onFailure: (error) => ({
                    ok: false as const,
                    errorMessage:
                      error.message.trim().length > 0
                        ? error.message.trim()
                        : `MCP auth refresh failed for '${serverName}'.`,
                  }),
                  onSuccess: (opt) =>
                    opt._tag === "None"
                      ? {
                          ok: false as const,
                          errorMessage: `MCP auth refresh timed out for '${serverName}' after ${authRefreshTimeoutMs} ms.`,
                        }
                      : { ok: true as const, headers: opt.value },
                }),
              );

              if (sessionClosed || !pendingAuthRefreshIds.has(hostRequestId)) {
                return;
              }

              if (
                timedOutcome.ok &&
                timedOutcome.headers !== undefined &&
                Object.keys(timedOutcome.headers).length > 0
              ) {
                const existingSpec = appliedMcpServers.get(serverName);
                if (existingSpec !== undefined && existingSpec.transport === "http") {
                  appliedMcpServers.set(serverName, {
                    ...existingSpec,
                    headers: { ...timedOutcome.headers },
                  });
                }
                yield* client
                  .sendHostResponse({
                    id: hostRequestId,
                    ok: true,
                    result: {
                      refreshed: true,
                      headers: timedOutcome.headers,
                    },
                  })
                  .pipe(Effect.ignore);
              } else {
                yield* client
                  .sendHostResponse({
                    id: hostRequestId,
                    ok: true,
                    result: {
                      refreshed: false,
                      error_message: timedOutcome.ok
                        ? `No refreshed credentials available for MCP server '${serverName}'.`
                        : timedOutcome.errorMessage,
                    },
                  })
                  .pipe(Effect.ignore);
              }
            }).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  pendingAuthRefreshIds.delete(hostRequestId);
                  activeAuthRefreshFibers.delete(hostRequestId);
                }),
              ),
              Effect.ignoreCause,
            );

            const fiber = yield* Effect.forkIn(refreshTask, runtimeScope);
            if (pendingAuthRefreshIds.has(hostRequestId)) {
              activeAuthRefreshFibers.set(hostRequestId, fiber);
            }
            return;
          }
          if (frame.kind === "tool_approval") {
            const parsed = decodePikeToolApprovalPayload(frame.payload);
            if (parsed._tag === "None") {
              yield* client
                .sendHostResponse({
                  id: frame.id,
                  ok: false,
                  error: "Malformed tool_approval host_request payload.",
                })
                .pipe(Effect.ignore);
              return;
            }
            const payload = parsed.value;
            const interactionId = frame.interaction_id ?? frame.id;
            const described = describeToolApproval(payload);
            const activeTurn = projector.state.activeTurn;
            const allocatedId = yield* idAllocator.allocate
              .runtimeRequest({
                driver: PIKE_PROVIDER,
                ...(activeTurn !== null ? { providerTurnId: activeTurn.providerTurn.id } : {}),
                nativeRequestId: interactionId,
              })
              .pipe(Effect.option);
            if (allocatedId._tag === "None") {
              yield* client
                .sendHostResponse({
                  id: frame.id,
                  ok: false,
                  error: "Failed to allocate runtime request id.",
                })
                .pipe(Effect.ignore);
              return;
            }
            const opened = projector.openInteraction({
              requestId: allocatedId.value,
              providerSessionId: sessionInput.providerSessionId,
              fallbackThreadId: sessionInput.threadId,
              hostRequestId: frame.id,
              interactionId,
              kind: "tool_approval",
              requestKind: described.requestKind,
              title: described.title,
              prompt: described.prompt,
              ...(described.reason !== undefined ? { reason: described.reason } : {}),
              options: described.options,
              supportsFeedback: true,
              toolApprovalPayload: payload,
              now,
            });
            yield* emitEvents(opened);
            return;
          }
          if (frame.kind === "mcp_elicitation") {
            const parsed = decodePikeMcpElicitationPayload(frame.payload);
            if (parsed._tag === "None") {
              yield* client
                .sendHostResponse({
                  id: frame.id,
                  ok: true,
                  result: { action: "cancel" },
                })
                .pipe(Effect.ignore);
              return;
            }
            const payload = parsed.value;
            const interactionId = frame.interaction_id ?? frame.id;
            const ownRequest =
              payload.server_name === PIKE_T3_MCP_SERVER_NAME
                ? yield* mcpSessions.findApprovalRequest(sessionInput.threadId, payload.message)
                : undefined;
            const activeTurn = projector.state.activeTurn;
            const allocatedId = yield* idAllocator.allocate
              .runtimeRequest({
                driver: PIKE_PROVIDER,
                ...(activeTurn !== null ? { providerTurnId: activeTurn.providerTurn.id } : {}),
                nativeRequestId: interactionId,
              })
              .pipe(Effect.option);
            if (allocatedId._tag === "None") {
              yield* client
                .sendHostResponse({
                  id: frame.id,
                  ok: true,
                  result: { action: "cancel" },
                })
                .pipe(Effect.ignore);
              return;
            }
            const opened = projector.openInteraction({
              requestId: allocatedId.value,
              providerSessionId: sessionInput.providerSessionId,
              fallbackThreadId: sessionInput.threadId,
              hostRequestId: frame.id,
              interactionId,
              kind: "mcp_elicitation",
              requestKind: "mcp-elicitation",
              title: ownRequest !== undefined ? "Approval required" : payload.server_name,
              prompt: payload.message,
              ...(ownRequest === undefined
                ? { appName: payload.server_name }
                : ownRequest.pushHooks !== undefined
                  ? { pushHooks: ownRequest.pushHooks }
                  : {}),
              options: describeMcpElicitationOptions(),
              supportsFeedback: false,
              mcpElicitationPayload: payload,
              ...(ownRequest !== undefined ? { ownT3ApprovalMessage: payload.message } : {}),
              now,
            });
            yield* emitEvents(opened);
            return;
          }
        }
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

      const cancelAllAuthRefreshes = Effect.gen(function* () {
        pendingAuthRefreshIds.clear();
        const fibers = Array.from(activeAuthRefreshFibers.values());
        activeAuthRefreshFibers.clear();
        yield* Effect.forEach(fibers, (fiber) => Fiber.interrupt(fiber).pipe(Effect.ignore), {
          concurrency: "unbounded",
          discard: true,
        });
      });

      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          sessionClosed = true;
          liveSessions.delete(sessionInput.providerSessionId);
          yield* cancelAllAuthRefreshes;
          const closeNow = yield* DateTime.now;
          yield* emitEvents(projector.settleAllPendingInteractions("cancelled", closeNow));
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
        capabilities: buildPikeCapabilities(handshake.capabilities),
        createdAt: now,
        updatedAt: now,
        lastError: null,
      };

      const applyLiveSelectionOptions = Effect.fn("PikeAdapterV2.applyLiveSelectionOptions")(
        function* (previous: ModelSelection, next: ModelSelection, allowIdleModelSwitch: boolean) {
          const prevCodemode = resolveEffectiveCodemode(previous, effectiveSettings);
          const nextCodemode = resolveEffectiveCodemode(next, effectiveSettings);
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
                    detail: "Failed to update Pike thinking level.",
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
                      detail: "Failed to update Pike prompt cache policy.",
                      cause,
                    }),
                ),
              );
            appliedCacheRetention = updatedPolicy.cacheRetention;
            appliedPromptCacheScope = updatedPolicy.promptCacheScope;
          }

          const nextModel = normalizeModelForPike(next.model);
          let committedSelection = next;
          if (nextModel !== undefined && nextModel !== appliedModel) {
            if (projector.state.activeTurn !== null || !allowIdleModelSwitch) {
              // Defer SwitchModel until active turn settles; keep committed model unchanged until RPC succeeds.
              pendingModelSwitch = nextModel;
              committedSelection = { ...next, model: currentSelection.model };
            } else {
              const switched = yield* client.switchModel(nextModel).pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterProtocolError({
                      driver: PIKE_PROVIDER,
                      detail: "Failed to switch Pike model.",
                      cause,
                    }),
                ),
              );
              const resolvedModel =
                canonicalizePikeModel(switched.model, switched.provider, nextModel) ?? nextModel;
              appliedModel = resolvedModel;
              projector.state.activeModel = resolvedModel;
              pendingModelSwitch = undefined;
            }
          } else if (nextModel !== undefined && nextModel === appliedModel) {
            pendingModelSwitch = undefined;
          }

          currentSelection = committedSelection;
          genesisEntry.modelSelection = committedSelection;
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

      const syncExecutionPolicy = Effect.fn("PikeAdapterV2.syncExecutionPolicy")(function* (
        runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
      ) {
        currentRuntimePolicy = runtimePolicy;
        const targetPolicy = buildPikeExecutionPolicySpec(
          runtimePolicy,
          currentCwd,
          executionPolicyOptions,
        );
        const nextKey = serializeExecutionPolicyKey(targetPolicy);
        if (nextKey === appliedExecutionPolicyKey) {
          return;
        }
        yield* client.setExecutionPolicy(targetPolicy).pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapter.ProviderAdapterProtocolError({
                driver: PIKE_PROVIDER,
                detail: "Failed to update Pike execution policy.",
                cause,
              }),
          ),
        );
        appliedExecutionPolicyKey = nextKey;
      });

      const syncMcpServers = Effect.fn("PikeAdapterV2.syncMcpServers")(function* () {
        const latestConfig = yield* mcpSessions.read(sessionInput.threadId);
        const nextServers = indexPikeMcpServers(buildPikeExplicitMcpServers(latestConfig));
        const operations = diffPikeMcpServerSpecs(appliedMcpServers, nextServers);
        if (operations.length > 0) {
          yield* client.reconcileMcpServers(operations).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: PIKE_PROVIDER,
                  detail: "Failed to reconcile Pike MCP servers.",
                  cause,
                }),
            ),
          );
          appliedMcpServers = nextServers;
        }

        const nextDisabledSkills = normalizeDisabledSkills(latestConfig?.tools?.disabledSkills);
        const nextDisabledKey = serializeDisabledSkillsKey(nextDisabledSkills);
        if (nextDisabledKey !== appliedDisabledSkillsKey) {
          const updated = yield* client.setDisabledSkills(nextDisabledSkills).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: PIKE_PROVIDER,
                  detail: "Failed to update Pike disabled skills.",
                  cause,
                }),
            ),
          );
          appliedDisabledSkillsKey = serializeDisabledSkillsKey(updated);
        }
      });

      const reattachForWorkspaceChange = Effect.fn("PikeAdapterV2.reattachForWorkspaceChange")(
        function* (
          targetCwd: string,
          selection: ModelSelection,
          runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
          overrideResumeLocator?: string,
        ) {
          yield* cancelAllAuthRefreshes;
          yield* client.close.pipe(Effect.ignore);
          yield* Fiber.interrupt(pumpFiber).pipe(Effect.ignore);
          yield* supervisor.closeSession(daemonKey, { force: true }).pipe(Effect.ignore);

          const executionPolicy = buildPikeExecutionPolicySpec(
            runtimePolicy,
            targetCwd,
            executionPolicyOptions,
          );
          const mcpConfig = yield* mcpSessions.read(sessionInput.threadId);
          const mcpBundle = buildPikeMcpSessionBundle({
            threadId: sessionInput.threadId,
            runtimePolicy,
            mcpConfig,
          });
          const resumeLocator = overrideResumeLocator?.trim() || projector.state.sessionLocator;
          const spec = buildPikeSessionSpec({
            settings: effectiveSettings,
            modelSelection: selection,
            cwd: targetCwd,
            executionPolicy,
            mcpBundle,
            historyProjection: defaultProjection,
            ...(resumeLocator.length > 0 ? { resumeLocator } : {}),
          });
          const reattached = yield* attachWithCompatibilityCheck({
            providerSessionId: sessionInput.providerSessionId,
            daemonKey,
            sessionSpec: spec,
            historyProjection: defaultProjection,
          }).pipe(Scope.provide(runtimeScope));
          client = reattached.client;
          handshake = reattached.handshake;
          lastNegotiatedCapabilities = handshake.capabilities;
          negotiatedCapabilities = new Set<string>(handshake.capabilities);
          currentCwd = handshake.cwd || targetCwd;
          currentRuntimePolicy = runtimePolicy;
          appliedExecutionPolicyKey = serializeExecutionPolicyKey(executionPolicy);
          appliedMcpServers = indexPikeMcpServers(mcpBundle.explicitMcpServers);
          appliedDisabledSkillsKey = serializeDisabledSkillsKey(
            handshake.snapshot.resources.disabled_skills ?? mcpBundle.disabledSkills,
          );
          projector.state.cwd = currentCwd;
          projector.state.hasCommittedGenesis = handshake.snapshot.has_committed_genesis;
          genesisEntry.hasCommittedGenesis = handshake.snapshot.has_committed_genesis;
          if (handshake.snapshot.has_committed_genesis) {
            committedGenesisThreads.add(sessionInput.threadId);
          }
          appliedModel = normalizeModelForPike(handshake.model || currentSelection.model);
          appliedThinking = handshake.snapshot.thinking_level;
          const reattachNow = yield* DateTime.now;
          yield* emitEvents(projector.applySnapshot(handshake.snapshot, reattachNow));
          pumpFiber = yield* startEventPump(client).pipe(Scope.provide(runtimeScope));
        },
      );

      const resolveTurnPromptPayload = Effect.fn("PikeAdapterV2.resolveTurnPromptPayload")(
        function* (
          message: ProviderAdapter.ProviderAdapterTurnInput["message"],
          inlineContextLength?: number,
        ) {
          const prompt =
            message.attachments.length > 0
              ? yield* providerMessageTextWithAttachmentPaths({
                  text: message.text,
                  attachments: message.attachments,
                  resolveAttachmentPath: host.resolveAttachmentPath,
                  ...(host.resolveExtractedTextPath !== undefined
                    ? { resolveExtractedTextPath: host.resolveExtractedTextPath }
                    : {}),
                })
              : message.text;
          const attachments = resolvePikeNativeAttachments(
            message.attachments,
            host.resolveAttachmentPath,
          );
          const invokedSkills = extractInvokedSkills(
            message.text,
            projector.state.skillsByName,
            projector.state.disabledSkills,
            inlineContextLength ?? 0,
          );
          return { prompt, attachments, invokedSkills };
        },
      );

      const makeTurnStartError = (
        input: Pick<
          ProviderAdapter.ProviderAdapterTurnInput,
          "threadId" | "providerThread" | "runId"
        >,
        cause: unknown,
      ) =>
        new ProviderAdapter.ProviderAdapterTurnStartError({
          driver: PIKE_PROVIDER,
          threadId: input.threadId,
          providerThreadId: input.providerThread.id,
          runId: input.runId,
          refusedBeforePrompt: true,
          cause,
        });

      const syncPreTurnState = Effect.fn("PikeAdapterV2.syncPreTurnState")(function* (
        input: Pick<
          ProviderAdapter.ProviderAdapterTurnInput,
          "threadId" | "providerThread" | "runId" | "runtimePolicy"
        > & { readonly modelSelection?: ModelSelection },
      ) {
        if (pendingModelSwitch !== undefined && projector.state.activeTurn === null) {
          yield* executeDeferredModelSwitch().pipe(
            Effect.mapError((cause) => makeTurnStartError(input, cause)),
          );
        }
        yield* syncExecutionPolicy(input.runtimePolicy).pipe(
          Effect.andThen(syncMcpServers()),
          Effect.andThen(
            input.modelSelection !== undefined
              ? applyLiveSelectionOptions(currentSelection, input.modelSelection, true)
              : Effect.void,
          ),
          Effect.mapError((cause) => makeTurnStartError(input, cause)),
        );
      });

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
                  detail: "Failed to query Pike native turn retention.",
                  cause,
                }),
            ),
          );
        }),
        ensureThread: Effect.fn("PikeAdapterV2.ensureThread")(function* (input) {
          const targetCwd = input.runtimePolicy.cwd ?? currentCwd;
          const requestedLocator =
            input.existingProviderThread?.nativeThreadRef?.nativeId?.trim() || undefined;
          const currentNativeId = projector.state.sessionLocator || projector.state.sessionId;
          const needsLocatorReattach =
            requestedLocator !== undefined &&
            requestedLocator !== projector.state.sessionLocator &&
            requestedLocator !== currentNativeId;
          if (targetCwd !== currentCwd || needsLocatorReattach) {
            yield* reattachForWorkspaceChange(
              targetCwd,
              input.modelSelection,
              input.runtimePolicy,
              requestedLocator,
            );
          } else {
            yield* syncExecutionPolicy(input.runtimePolicy);
            yield* syncMcpServers();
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
          const targetPolicy = input.runtimePolicy ?? currentRuntimePolicy;
          const targetCwd = targetPolicy.cwd ?? currentCwd;
          const targetSelection = input.modelSelection ?? currentSelection;
          const requestedLocator =
            input.providerThread.nativeThreadRef?.nativeId?.trim() || undefined;
          const currentNativeId = projector.state.sessionLocator || projector.state.sessionId;
          const needsLocatorReattach =
            requestedLocator !== undefined &&
            requestedLocator !== projector.state.sessionLocator &&
            requestedLocator !== currentNativeId;
          if (targetCwd !== currentCwd || needsLocatorReattach) {
            yield* reattachForWorkspaceChange(
              targetCwd,
              targetSelection,
              targetPolicy,
              requestedLocator,
            );
          } else {
            if (input.runtimePolicy !== undefined) {
              yield* syncExecutionPolicy(input.runtimePolicy);
            }
            yield* syncMcpServers();
            if (input.modelSelection !== undefined) {
              yield* applyLiveSelectionOptions(currentSelection, input.modelSelection, true);
            }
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
        injectHistory: Effect.fn("PikeAdapterV2.injectHistory")(function* (input) {
          if (!negotiatedCapabilities.has("context_handoff")) {
            return false;
          }
          const messages: Array<PikeContextHandoffMessageWire> = input.messages
            .filter((msg) => msg.text.trim().length > 0)
            .map((msg) => ({
              role: msg.role,
              text: msg.text,
            }));
          const trimmedContext = input.context.trim();
          const digest = NodeCrypto.createHash("sha256")
            .update(
              encodeHandoffPayload({
                providerThreadId: input.providerThread.id,
                context: trimmedContext,
                messages,
              }),
            )
            .digest("hex");
          const handoffId = `t3-handoff-${digest.slice(0, 32)}`;
          yield* client
            .injectHistory({
              handoffId,
              ...(trimmedContext.length > 0 ? { context: trimmedContext } : {}),
              messages,
            })
            .pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterProtocolError({
                    driver: PIKE_PROVIDER,
                    detail: "Failed to inject Pike conversation handoff history.",
                    cause,
                  }),
              ),
            );
          return true;
        }),
        startTurn: Effect.fn("PikeAdapterV2.startTurn")(function* (input) {
          yield* syncPreTurnState(input);
          const payload = yield* resolveTurnPromptPayload(input.message, input.inlineContextLength);
          const turnNow = yield* DateTime.now;
          const preStartEvents = projector.beginTurn({
            turnInput: input,
            nativeTurnId: undefined,
            now: turnNow,
          });
          const result = yield* client
            .submitPrompt({
              prompt: payload.prompt,
              ...(payload.attachments.length > 0 ? { attachments: payload.attachments } : {}),
              ...(payload.invokedSkills.length > 0 ? { invokedSkills: payload.invokedSkills } : {}),
              rejectIfBusy: true,
            })
            .pipe(
              Effect.tapError(() => Effect.sync(() => projector.rollbackTurn(input.runId))),
              Effect.mapError((cause) => makeTurnStartError(input, cause)),
            );
          const confirmEvents = projector.confirmTurnNativeId(result.turnId);
          yield* emitEvents([...preStartEvents, ...confirmEvents]);
        }),
        resumeTurn: Effect.fn("PikeAdapterV2.resumeTurn")(function* (input) {
          yield* syncPreTurnState(input);
          const turnNow = yield* DateTime.now;
          const preStartEvents = projector.beginTurn({
            turnInput: input,
            nativeTurnId: undefined,
            now: turnNow,
          });
          const result = yield* client.resumeRun().pipe(
            Effect.tapError(() => Effect.sync(() => projector.rollbackTurn(input.runId))),
            Effect.mapError((cause) => makeTurnStartError(input, cause)),
          );
          const confirmEvents = projector.confirmTurnNativeId(result.turnId);
          yield* emitEvents([...preStartEvents, ...confirmEvents]);
        }),
        compactThread: Effect.fn("PikeAdapterV2.compactThread")(function* (input) {
          yield* syncPreTurnState(input);
          const turnNow = yield* DateTime.now;
          const preStartEvents = projector.beginTurn({
            turnInput: input,
            nativeTurnId: undefined,
            now: turnNow,
            manualCompaction: true,
          });
          yield* emitEvents(preStartEvents);

          const rawText = input.message.text.trim();
          const instructions = rawText.toLowerCase().startsWith("/compact")
            ? rawText.slice("/compact".length).trim()
            : rawText;

          const compactExit = yield* Effect.exit(
            client.compactSession(instructions.length > 0 ? { instructions } : undefined),
          );

          // Allow the event pump to drain any compaction_completed patch enqueued
          // immediately before Pike's compact_session response frame.
          for (let i = 0; i < 4 && projector.state.activeTurn?.runId === input.runId; i += 1) {
            yield* Effect.yieldNow;
          }

          if (Exit.isFailure(compactExit)) {
            if (projector.state.activeTurn?.runId !== input.runId) {
              // Compaction already settled via compaction_completed(status: "failed");
              // avoid double-settling the turn by throwing TurnStartError.
              return;
            }
            projector.rollbackTurn(input.runId);
            return yield* makeTurnStartError(input, Cause.squash(compactExit.cause));
          }

          if (projector.state.activeTurn?.runId === input.runId) {
            // Legacy M1 binaries do not emit compaction_completed patches; synthesize one
            // from the compact_session response payload so the turn settles cleanly.
            const data = compactExit.value;
            const settleNow = yield* DateTime.now;
            const synthesizedStatus =
              data.status ?? (data.compacted_record_count === 0 ? "noop" : "completed");
            const settleEvents = projector.applyPatch(
              {
                kind: "compaction_completed",
                status: synthesizedStatus,
                trigger: data.trigger ?? "manual",
                before_tokens: data.before_tokens ?? data.tokens_before ?? 0,
                after_tokens: data.after_tokens ?? data.estimated_tokens_after ?? 0,
                summary: data.summary ?? "",
                compacted_record_count: data.compacted_record_count ?? 0,
                kept_record_count: data.kept_record_count ?? 0,
                ...(data.first_kept_record_id !== undefined
                  ? { first_kept_record_id: data.first_kept_record_id }
                  : {}),
                ...(data.error !== undefined ? { error: data.error } : {}),
              },
              settleNow,
            );
            yield* emitEvents(settleEvents);
          }
        }),
        steerTurn: Effect.fn("PikeAdapterV2.steerTurn")(function* (input) {
          if (input.modelSelection !== undefined) {
            yield* applyLiveSelectionOptions(currentSelection, input.modelSelection, false);
          }
          const payload = yield* resolveTurnPromptPayload(input.message);
          const pendingEvent = projector.registerPendingSteer({
            messageId: input.message.messageId,
            text: payload.prompt,
            runId: input.runId,
          });
          yield* client
            .steerPrompt({
              prompt: payload.prompt,
              ...(payload.attachments.length > 0 ? { attachments: payload.attachments } : {}),
              ...(payload.invokedSkills.length > 0 ? { invokedSkills: payload.invokedSkills } : {}),
            })
            .pipe(
              Effect.tapError(() =>
                Effect.sync(() => projector.rollbackPendingSteer(input.message.messageId)),
              ),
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
          if (
            pendingEvent !== undefined &&
            projector.isPendingSteerActive(input.message.messageId)
          ) {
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
                  detail: "Failed to update Pike session title.",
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
          yield* cancelAllAuthRefreshes;
          const unloadNow = yield* DateTime.now;
          yield* emitEvents(projector.settleAllPendingInteractions("cancelled", unloadNow));
          yield* client.close.pipe(Effect.ignore);
          yield* Fiber.interrupt(pumpFiber).pipe(Effect.ignore);
          if (input.archive === true || input.awaitClosed === true) {
            yield* supervisor.closeSession(daemonKey, { force: true }).pipe(Effect.ignore);
          }
        }),
        respondToRuntimeRequest: Effect.fn("PikeAdapterV2.respondToRuntimeRequest")(
          function* (input) {
            const pending = projector.getPendingInteraction(input.requestId);
            if (pending === undefined) {
              return yield* new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                driver: PIKE_PROVIDER,
                requestId: input.requestId,
                cause: new Error(`No pending Pike runtime request for id '${input.requestId}'.`),
              });
            }

            const sendError = (cause: unknown) =>
              new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                driver: PIKE_PROVIDER,
                requestId: input.requestId,
                cause,
              });

            if (pending.kind === "tool_approval" && pending.toolApprovalPayload !== undefined) {
              const result = buildToolApprovalHostResult(pending.toolApprovalPayload, input);
              if (pending.hostRequestId !== undefined) {
                yield* client
                  .sendHostResponse({
                    id: pending.hostRequestId,
                    ok: true,
                    result,
                  })
                  .pipe(Effect.mapError(sendError));
              } else {
                yield* client
                  .resolveInteraction({
                    interaction_id: pending.interactionId,
                    kind: "tool_approval",
                    ...result,
                  })
                  .pipe(Effect.mapError(sendError));
              }
            } else if (
              pending.kind === "mcp_elicitation" &&
              pending.mcpElicitationPayload !== undefined
            ) {
              const result = buildMcpElicitationHostResult(pending.mcpElicitationPayload, input);
              if (pending.ownT3ApprovalMessage !== undefined) {
                yield* mcpSessions.answerApprovalRequests(
                  pending.threadId,
                  pending.ownT3ApprovalMessage,
                  result["action"] === "accept",
                );
              }
              if (pending.hostRequestId !== undefined) {
                yield* client
                  .sendHostResponse({
                    id: pending.hostRequestId,
                    ok: true,
                    result,
                  })
                  .pipe(Effect.mapError(sendError));
              } else {
                yield* client
                  .resolveInteraction({
                    interaction_id: pending.interactionId,
                    kind: "mcp_elicitation",
                    ...result,
                  })
                  .pipe(Effect.mapError(sendError));
              }
            } else {
              return yield* sendError(
                new Error(`Unsupported pending Pike interaction kind '${pending.kind}'.`),
              );
            }

            const resolvedNow = yield* DateTime.now;
            yield* emitEvents(
              projector.resolveInteractionLocally(input.requestId, input, resolvedNow),
            );
          },
        ),
        readThreadSnapshot: Effect.fn("PikeAdapterV2.readThreadSnapshot")(function* ({
          providerThread,
        }) {
          const history = yield* client.getHistory().pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
                  driver: PIKE_PROVIDER,
                  providerThreadId: providerThread.id,
                  cause,
                }),
            ),
          );
          const snapNow = yield* DateTime.now;
          return projectPikeThreadSnapshot({
            snapshot: history.snapshot,
            providerThread,
            fallbackThreadId: sessionInput.threadId,
            providerSessionId: sessionInput.providerSessionId,
            idAllocator,
            driver: PIKE_PROVIDER,
            existingRequestIdByInteractionId: projector.state.requestIdByInteractionId,
            now: snapNow,
          });
        }),
        rollbackThread: Effect.fn("PikeAdapterV2.rollbackThread")(function* (input) {
          const rollbackError = (cause: unknown) =>
            new ProviderAdapter.ProviderAdapterRollbackThreadError({
              driver: PIKE_PROVIDER,
              providerThreadId: input.providerThread.id,
              cause,
            });

          if (!negotiatedCapabilities.has("branch_rollback")) {
            return yield* rollbackError(
              new Error(
                "Pike binary does not advertise 'branch_rollback' capability (Milestone 1 binary).",
              ),
            );
          }

          if (input.target.type === "provider_turn") {
            const turnId = input.target.providerTurn.nativeTurnRef?.nativeId?.trim();
            if (!turnId || turnId.length === 0) {
              return yield* rollbackError(
                new Error(
                  `Cannot roll back Pike thread without a native turn id on providerTurn '${input.target.providerTurn.id}'.`,
                ),
              );
            }
            yield* client.switchBranch({ turnId }).pipe(Effect.mapError(rollbackError));
          } else {
            yield* client.switchBranch({ recordId: null }).pipe(Effect.mapError(rollbackError));
            projector.state.hasCommittedGenesis = false;
            genesisEntry.hasCommittedGenesis = false;
            committedGenesisThreads.delete(sessionInput.threadId);
            projector.state.retainedTurnIds.clear();
          }

          const history = yield* client.getHistory().pipe(Effect.mapError(rollbackError));
          projector.state.hasCommittedGenesis = history.snapshot.has_committed_genesis;
          genesisEntry.hasCommittedGenesis = history.snapshot.has_committed_genesis;
          if (history.snapshot.has_committed_genesis) {
            committedGenesisThreads.add(sessionInput.threadId);
          } else {
            committedGenesisThreads.delete(sessionInput.threadId);
          }
          projector.state.retainedTurnIds.clear();
          for (const tid of history.snapshot.retained_turn_ids ?? []) {
            if (tid.trim().length > 0) {
              projector.state.retainedTurnIds.add(tid.trim());
            }
          }

          const rollbackNow = yield* DateTime.now;
          return projectPikeThreadSnapshot({
            snapshot: history.snapshot,
            providerThread: input.providerThread,
            fallbackThreadId: sessionInput.threadId,
            providerSessionId: sessionInput.providerSessionId,
            idAllocator,
            driver: PIKE_PROVIDER,
            existingRequestIdByInteractionId: projector.state.requestIdByInteractionId,
            now: rollbackNow,
          });
        }),
        forkThread: Effect.fn("PikeAdapterV2.forkThread")(function* (input) {
          const forkError = (cause: unknown) =>
            new ProviderAdapter.ProviderAdapterForkThreadError({
              driver: PIKE_PROVIDER,
              providerThreadId: input.sourceProviderThread.id,
              cause,
            });

          if (!negotiatedCapabilities.has("fork_session")) {
            return yield* forkError(
              new Error(
                "Pike binary does not advertise 'fork_session' capability (Milestone 1 binary).",
              ),
            );
          }

          let upToTurnId: string | undefined;
          if (input.providerTurnId !== undefined) {
            const matchedTurn = (input.sourceProviderTurns ?? []).find(
              (turn) => turn.id === input.providerTurnId,
            );
            const nativeTurnId = matchedTurn?.nativeTurnRef?.nativeId?.trim();
            if (!nativeTurnId || nativeTurnId.length === 0) {
              return yield* forkError(
                new Error(
                  `Cannot fork Pike thread at turn '${input.providerTurnId}' without a native turn id.`,
                ),
              );
            }
            upToTurnId = nativeTurnId;
          }

          const sourceKey =
            input.sourceProviderThread.appThreadId !== null
              ? buildDaemonSessionKey(
                  input.sourceProviderThread.providerInstanceId ?? options.instanceId,
                  input.sourceProviderThread.appThreadId,
                )
              : undefined;
          const sourceLocator =
            input.sourceProviderThread.nativeThreadRef?.nativeId?.trim() || undefined;
          const targetCwd = input.runtimePolicy?.cwd?.trim() || undefined;
          const daemonSocket = yield* supervisor.runningSocketPath;
          const forked =
            daemonSocket !== undefined
              ? yield* supervisor
                  .forkSession({
                    ...(sourceKey !== undefined ? { sourceKey } : {}),
                    ...(sourceLocator !== undefined ? { sourceLocator } : {}),
                    ...(upToTurnId !== undefined ? { upToTurnId } : {}),
                    ...(targetCwd !== undefined ? { targetCwd } : {}),
                  })
                  .pipe(Effect.mapError(forkError))
              : yield* client
                  .forkSession({
                    ...(sourceLocator !== undefined ? { sourceLocator } : {}),
                    ...(upToTurnId !== undefined ? { upToTurnId } : {}),
                    ...(targetCwd !== undefined ? { targetCwd } : {}),
                  })
                  .pipe(Effect.mapError(forkError));

          const nativeThreadId = forked.sessionLocator || forked.sessionId;
          const forkedThreadId = idAllocator.derive.providerThread({
            driver: PIKE_PROVIDER,
            nativeThreadId,
            providerInstanceId: options.instanceId,
          });
          const attachesTargetSession = input.targetThreadId === sessionInput.threadId;
          const forkNow = yield* DateTime.now;
          const forkedThread = {
            id: forkedThreadId,
            driver: PIKE_PROVIDER,
            providerInstanceId: options.instanceId,
            providerSessionId: attachesTargetSession ? sessionInput.providerSessionId : null,
            appThreadId: input.targetThreadId,
            ownerNodeId: input.ownerNodeId ?? null,
            nativeThreadRef: {
              driver: PIKE_PROVIDER,
              nativeId: nativeThreadId,
              strength: "strong",
            },
            nativeConversationHeadRef:
              forked.activeCursor !== null && forked.activeCursor.trim().length > 0
                ? {
                    driver: PIKE_PROVIDER,
                    nativeId: forked.activeCursor.trim(),
                    strength: "strong",
                  }
                : null,
            status: "idle",
            firstRunOrdinal: null,
            lastRunOrdinal: null,
            handoffIds: [],
            forkedFrom: {
              providerThreadId: input.sourceProviderThread.id,
              ...(input.providerTurnId !== undefined
                ? { providerTurnId: input.providerTurnId }
                : {}),
            },
            pendingBackgroundTasks: [],
            contextUsage: null,
            nativeMetadata: null,
            goal: null,
            createdAt: forkNow,
            updatedAt: forkNow,
          } satisfies OrchestrationV2ProviderThread;
          if (attachesTargetSession) {
            yield* reattachForWorkspaceChange(
              targetCwd ?? currentCwd,
              input.modelSelection ?? currentSelection,
              input.runtimePolicy ?? currentRuntimePolicy,
              nativeThreadId,
            ).pipe(Effect.mapError(forkError));
            projector.setProviderThread(forkedThread);
          }
          return forkedThread;
        }),
      } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
    }),
  } satisfies ProviderAdapter.ProviderAdapter["Service"];
});
