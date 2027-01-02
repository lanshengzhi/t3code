import {
  type MessageId,
  type NodeId,
  NonNegativeInt,
  PositiveInt,
  type ProviderSessionId,
  type RunId,
  RuntimeRequestId,
  type ThreadId,
  type TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2ExecutionNode,
  OrchestrationV2FileChangeDetail,
  OrchestrationV2ProviderFailure,
  OrchestrationV2ProviderFailureClass,
  OrchestrationV2ProviderRef,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2ProviderTurnTokenUsage,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type {
  ProviderApprovalDecision,
  ProviderApprovalOption,
  ProviderApprovalPushHooks,
  ProviderRequestKind,
} from "@t3tools/contracts/providerPolicy";
import type { ThreadTokenUsageSnapshot, TurnTokenUsage } from "@t3tools/contracts/providerRuntime";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import {
  PikeConversationRecordWire,
  type PikeContextOccupancyWire,
  type PikeReadModelPatchWire,
  type PikeReadModelSnapshotWire,
  type PikeReadResourcesWire,
  type PikeTurnBilledUsageWire,
  type PikeTurnTelemetryWire,
} from "./hostProtocolSchema.ts";
import type { PikeProbeSkillWire } from "./probeSchema.ts";
import {
  decodePikeMcpElicitationPayload,
  decodePikeToolApprovalPayload,
  describeToolApproval,
  formatUndecidedProjectTrustNotice,
  tryParseJsonObject,
  type PikeMcpElicitationPayloadWire,
  type PikeToolApprovalPayloadWire,
} from "./safety.ts";

function nonNegativeInt(value: number | undefined): number {
  if (value === undefined || !Number.isFinite(value)) return 0;
  return Math.max(0, Math.trunc(value));
}

function positiveIntOrUndefined(value: number | undefined): typeof PositiveInt.Type | undefined {
  if (value === undefined || !Number.isFinite(value)) return undefined;
  const truncated = Math.trunc(value);
  return truncated > 0 ? PositiveInt.make(truncated) : undefined;
}

function classifyPikeErrorCode(
  errorCode: string | undefined,
  message: string,
): OrchestrationV2ProviderFailure {
  const normalized = (errorCode ?? "").trim().toLowerCase();
  const safeMessage = (message.trim() || "Pike turn failed.").slice(0, 4000);
  let failureClass: OrchestrationV2ProviderFailureClass = "provider_error";
  let retryable: boolean | null = null;

  if (
    normalized.includes("rate_limit") ||
    normalized.includes("quota") ||
    normalized.includes("usage_limit")
  ) {
    failureClass = "usage_limit";
    retryable = true;
  } else if (
    normalized.includes("permission") ||
    normalized.includes("denied") ||
    normalized.includes("unauthorized") ||
    normalized.includes("forbidden")
  ) {
    failureClass = "permission_error";
    retryable = false;
  } else if (
    normalized.includes("invalid") ||
    normalized.includes("validation") ||
    normalized.includes("bad_request")
  ) {
    failureClass = "validation_error";
    retryable = false;
  } else if (
    normalized.includes("io_error") ||
    normalized.includes("timeout") ||
    normalized.includes("network") ||
    normalized.includes("transport") ||
    normalized.includes("protocol")
  ) {
    failureClass = "transport_error";
    retryable = true;
  }

  return {
    class: failureClass,
    message: safeMessage,
    code: errorCode && errorCode.trim().length > 0 ? errorCode.trim().slice(0, 128) : null,
    retryable,
  };
}

function mapContextOccupancyToTurnTokenUsage(
  occ: PikeContextOccupancyWire,
  now: DateTime.Utc,
): OrchestrationV2ProviderTurnTokenUsage {
  const inputTokens =
    nonNegativeInt(occ.input_tokens) +
    nonNegativeInt(occ.cache_read_tokens) +
    nonNegativeInt(occ.cache_write_tokens);
  const maxTokens = occ.max_tokens !== undefined ? nonNegativeInt(occ.max_tokens) : undefined;
  const autoCompactThreshold = positiveIntOrUndefined(occ.auto_compact_threshold);
  const promptCacheTtlMs = positiveIntOrUndefined(occ.prompt_cache_ttl_ms);
  const promptCacheExpiresAt =
    occ.prompt_cache_expires_at && occ.prompt_cache_expires_at.trim().length > 0
      ? occ.prompt_cache_expires_at
      : undefined;
  const updatedAt =
    occ.updated_at && occ.updated_at.trim().length > 0 ? occ.updated_at : DateTime.formatIso(now);

  return {
    usedTokens: nonNegativeInt(occ.used_tokens),
    ...(maxTokens !== undefined ? { maxTokens } : {}),
    inputTokens,
    cachedInputTokens: nonNegativeInt(occ.cache_read_tokens),
    outputTokens: nonNegativeInt(occ.output_tokens),
    ...(occ.reasoning_tokens !== undefined
      ? { reasoningOutputTokens: nonNegativeInt(occ.reasoning_tokens) }
      : {}),
    ...(autoCompactThreshold !== undefined ? { autoCompactThreshold } : {}),
    ...(promptCacheTtlMs !== undefined ? { promptCacheTtlMs } : {}),
    ...(promptCacheExpiresAt !== undefined ? { promptCacheExpiresAt } : {}),
    updatedAt,
  };
}

function mapContextOccupancyToThreadUsage(
  occ: PikeContextOccupancyWire,
  billed: PikeTurnBilledUsageWire | undefined,
  autoCompactionEnabled: boolean,
): ThreadTokenUsageSnapshot {
  const inputTokens =
    nonNegativeInt(occ.input_tokens) +
    nonNegativeInt(occ.cache_read_tokens) +
    nonNegativeInt(occ.cache_write_tokens);
  const maxTokens = positiveIntOrUndefined(occ.max_tokens);
  const autoCompactThreshold = positiveIntOrUndefined(occ.auto_compact_threshold);
  return {
    usedTokens: nonNegativeInt(occ.used_tokens),
    ...(maxTokens !== undefined ? { maxTokens } : {}),
    inputTokens,
    cachedInputTokens: nonNegativeInt(occ.cache_read_tokens),
    outputTokens: nonNegativeInt(occ.output_tokens),
    ...(occ.reasoning_tokens !== undefined
      ? { reasoningOutputTokens: nonNegativeInt(occ.reasoning_tokens) }
      : {}),
    compactsAutomatically: autoCompactionEnabled,
    ...(autoCompactThreshold !== undefined ? { autoCompactThreshold } : {}),
    ...(billed !== undefined && billed.has_known_cost && Number.isFinite(billed.total_cost_usd)
      ? { cost: { amount: billed.total_cost_usd, currency: "USD" } }
      : {}),
  };
}

function mapBilledUsageToTurnTokenUsage(
  billed: PikeTurnBilledUsageWire,
  activeModel: string | undefined,
): TurnTokenUsage {
  // T3's TurnTokenUsage contract: inputTokens includes cache reads and cache writes
  // (and Pike's cache_write_tokens already includes cache_write_1h_tokens).
  const totalInputTokens =
    nonNegativeInt(billed.input_tokens) +
    nonNegativeInt(billed.cache_read_tokens) +
    nonNegativeInt(billed.cache_write_tokens);
  const outputTokens = nonNegativeInt(billed.output_tokens);
  const cachedInputTokens = nonNegativeInt(billed.cache_read_tokens);
  const cacheCreationTokens = nonNegativeInt(billed.cache_write_tokens);
  const reasoningTokens =
    billed.reasoning_tokens !== undefined ? nonNegativeInt(billed.reasoning_tokens) : undefined;
  const trimmedModel = activeModel?.trim();

  return {
    usageScope: "main_agent",
    usageStatus: "complete",
    inputTokens: totalInputTokens,
    outputTokens,
    ...(cachedInputTokens > 0 ? { cachedInputTokens } : {}),
    ...(cacheCreationTokens > 0 ? { cacheCreationTokens } : {}),
    ...(reasoningTokens !== undefined && reasoningTokens > 0 ? { reasoningTokens } : {}),
    hasSubagents: false,
    ...(trimmedModel && trimmedModel.length > 0 ? { models: [trimmedModel] } : {}),
  };
}

interface StreamingToolState {
  readonly toolCallId: string;
  toolName: string;
  argumentsJson: string;
  output: string;
  readonly itemId: TurnItemId;
  readonly nodeId: NodeId;
  readonly ordinal: number;
  readonly startedAt: DateTime.Utc;
  settled: boolean;
}

interface PendingSteerEntry {
  readonly messageId: MessageId;
  readonly text: string;
  readonly runId: RunId;
}

interface ActiveCompactionState {
  readonly nativeItemId: string;
  readonly itemId: TurnItemId;
  readonly nodeId: NodeId;
  readonly ordinal: number;
  readonly startedAt: DateTime.Utc;
  readonly trigger: "manual" | "proactive" | "reactive";
}

export interface ActivePikeTurnContext {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly runOrdinal: number;
  readonly providerTurnOrdinal: number;
  readonly attemptId: ProviderAdapter.ProviderAdapterTurnInput["attemptId"];
  readonly rootNodeId: NodeId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly startedAt: DateTime.Utc;
  providerTurn: OrchestrationV2ProviderTurn;
  nativeTurnId: string | null;
  stepIndex: number;
  nextOrdinal: number;
  compactionSeq: number;
  isManualCompactionTurn: boolean;
  activeCompaction: ActiveCompactionState | null;
  activeReasoning: {
    readonly nativeItemId: string;
    readonly itemId: TurnItemId;
    readonly nodeId: NodeId;
    readonly ordinal: number;
    readonly startedAt: DateTime.Utc;
    text: string;
  } | null;
  activeAssistant: {
    readonly nativeItemId: string;
    readonly messageId: MessageId;
    readonly itemId: TurnItemId;
    readonly nodeId: NodeId;
    readonly ordinal: number;
    readonly startedAt: DateTime.Utc;
    text: string;
  } | null;
  readonly tools: Map<string, StreamingToolState>;
  readonly toolCallIdByIndex: Map<number, string>;
  readonly pendingSteers: Array<PendingSteerEntry>;
  latestContextOccupancy: PikeContextOccupancyWire | undefined;
  latestBilledUsage: PikeTurnBilledUsageWire | undefined;
}

export interface PendingPikeInteraction {
  readonly requestId: RuntimeRequestId;
  readonly hostRequestId?: string;
  readonly interactionId: string;
  readonly kind: "tool_approval" | "mcp_elicitation";
  readonly threadId: ThreadId;
  readonly node: OrchestrationV2ExecutionNode;
  readonly turnItem: Extract<OrchestrationV2TurnItem, { type: "approval_request" }>;
  readonly runtimeRequest: OrchestrationV2RuntimeRequest;
  readonly toolApprovalPayload?: PikeToolApprovalPayloadWire;
  readonly mcpElicitationPayload?: PikeMcpElicitationPayloadWire;
  readonly ownT3ApprovalMessage?: string;
}

export interface PikeProjectionState {
  hasCommittedGenesis: boolean;
  activeModel: string;
  autoCompactionEnabled: boolean;
  sessionLocator: string;
  sessionId: string;
  cwd: string;
  retainedTurnIds: Set<string>;
  contextWindowByModel: Map<string, number>;
  skillsByName: Map<string, PikeProbeSkillWire>;
  disabledSkills: Set<string>;
  providerThread: OrchestrationV2ProviderThread | null;
  activeTurn: ActivePikeTurnContext | null;
  readonly pendingInteractionsByRequestId: Map<string, PendingPikeInteraction>;
  readonly requestIdByInteractionId: Map<string, string>;
  readonly requestIdByHostRequestId: Map<string, string>;
  readonly emittedTrustNoticeKeys: Set<string>;
}

export interface PikeProjectorHooks {
  readonly onGenesisCommitted?: () => void;
  readonly onTurnSettled?: () => void;
}

export class PikeTurnProjector {
  readonly state: PikeProjectionState;
  private readonly driver: ProviderAdapter.ProviderAdapter["Service"]["driver"];
  private readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  private readonly threadId: ThreadId;
  private readonly initialResources: PikeReadResourcesWire;
  private readonly hooks: PikeProjectorHooks;

  constructor(input: {
    readonly driver: ProviderAdapter.ProviderAdapter["Service"]["driver"];
    readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
    readonly threadId: ThreadId;
    readonly initialSnapshot: PikeReadModelSnapshotWire;
    readonly hooks?: PikeProjectorHooks;
  }) {
    this.driver = input.driver;
    this.idAllocator = input.idAllocator;
    this.threadId = input.threadId;
    this.initialResources = input.initialSnapshot.resources;
    this.hooks = input.hooks ?? {};
    const retained = new Set<string>(input.initialSnapshot.retained_turn_ids ?? []);
    const contextWindows = new Map<string, number>();
    if (
      input.initialSnapshot.model.trim().length > 0 &&
      input.initialSnapshot.context_occupancy?.max_tokens !== undefined &&
      input.initialSnapshot.context_occupancy.max_tokens > 0
    ) {
      contextWindows.set(
        input.initialSnapshot.model.trim(),
        Math.trunc(input.initialSnapshot.context_occupancy.max_tokens),
      );
    }
    this.state = {
      hasCommittedGenesis: input.initialSnapshot.has_committed_genesis,
      activeModel: input.initialSnapshot.model,
      autoCompactionEnabled: input.initialSnapshot.auto_compaction_enabled,
      sessionLocator: input.initialSnapshot.session_locator,
      sessionId: input.initialSnapshot.session_id,
      cwd: input.initialSnapshot.cwd,
      retainedTurnIds: retained,
      contextWindowByModel: contextWindows,
      skillsByName: new Map(),
      disabledSkills: new Set(),
      providerThread: null,
      activeTurn: null,
      pendingInteractionsByRequestId: new Map(),
      requestIdByInteractionId: new Map(),
      requestIdByHostRequestId: new Map(),
      emittedTrustNoticeKeys: new Set(),
    };
    this.syncResourcesState(input.initialSnapshot.resources);
  }

  private syncResourcesState(resources: PikeReadResourcesWire): void {
    this.state.skillsByName.clear();
    for (const skill of resources.skills) {
      const name = skill.name.trim();
      if (name.length > 0) {
        this.state.skillsByName.set(name, skill);
      }
    }
    this.state.disabledSkills.clear();
    for (const name of resources.disabled_skills ?? []) {
      const trimmed = name.trim();
      if (trimmed.length > 0) {
        this.state.disabledSkills.add(trimmed);
      }
    }
  }

  emitInitialNotices(now: DateTime.Utc): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    return this.emitTrustNoticeIfNeeded(this.state.cwd, this.initialResources, now);
  }

  private emitTrustNoticeIfNeeded(
    cwd: string,
    resources: PikeReadResourcesWire,
    now: DateTime.Utc,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const notice = formatUndecidedProjectTrustNotice(cwd, resources);
    if (notice === undefined || this.state.emittedTrustNoticeKeys.has(notice.key)) {
      return [];
    }
    this.state.emittedTrustNoticeKeys.add(notice.key);

    const turn = this.state.activeTurn;
    if (turn !== null) {
      const nativeItemId = `project-trust-notice:${turn.providerTurn.id}:${this.state.emittedTrustNoticeKeys.size}`;
      const itemId = this.idAllocator.derive.turnItemFromProviderItem({
        driver: this.driver,
        nativeItemId,
      });
      const nodeId = this.idAllocator.derive.nodeFromProviderItem({
        driver: this.driver,
        nativeItemId,
      });
      const ordinal = turn.nextOrdinal;
      turn.nextOrdinal += 1;

      return [
        this.makeNodeEvent(turn, nodeId, "system", "completed", nativeItemId, now, now),
        {
          type: "turn_item.updated",
          driver: this.driver,
          turnItem: {
            id: itemId,
            threadId: turn.threadId,
            runId: turn.runId,
            nodeId,
            providerThreadId: turn.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            nativeItemRef: this.strongRef(nativeItemId),
            parentItemId: null,
            ordinal,
            status: "completed",
            title: notice.title,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "system_notice",
            level: "warning",
            message: notice.message,
          },
        },
      ];
    }

    const nativeItemId = `project-trust-notice:session:${this.state.sessionId || this.threadId}:${this.state.emittedTrustNoticeKeys.size}`;
    const itemId = this.idAllocator.derive.turnItemFromProviderItem({
      driver: this.driver,
      nativeItemId,
    });
    return [
      {
        type: "turn_item.updated",
        driver: this.driver,
        sessionScoped: true,
        turnItem: {
          id: itemId,
          threadId: this.threadId,
          runId: null,
          nodeId: null,
          providerThreadId: this.state.providerThread?.id ?? null,
          providerTurnId: null,
          nativeItemRef: this.strongRef(nativeItemId),
          parentItemId: null,
          ordinal: NonNegativeInt.make(0),
          status: "completed",
          title: notice.title,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          type: "system_notice",
          level: "warning",
          message: notice.message,
        },
      },
    ];
  }

  private strongRef(nativeId: string): OrchestrationV2ProviderRef {
    return { driver: this.driver, nativeId, strength: "strong" };
  }

  setProviderThread(providerThread: OrchestrationV2ProviderThread): void {
    this.state.providerThread = providerThread;
  }

  getPendingInteraction(requestId: RuntimeRequestId): PendingPikeInteraction | undefined {
    return this.state.pendingInteractionsByRequestId.get(String(requestId));
  }

  private deletePendingInteraction(pending: PendingPikeInteraction): void {
    this.state.pendingInteractionsByRequestId.delete(String(pending.requestId));
    this.state.requestIdByInteractionId.delete(pending.interactionId);
    if (pending.hostRequestId !== undefined) {
      this.state.requestIdByHostRequestId.delete(pending.hostRequestId);
    }
  }

  private registerOpenedInteraction(input: {
    readonly requestId: RuntimeRequestId;
    readonly providerSessionId: ProviderSessionId;
    readonly fallbackThreadId: ThreadId;
    readonly hostRequestId?: string;
    readonly interactionId: string;
    readonly kind: PendingPikeInteraction["kind"];
    readonly nodeKind: "approval_request";
    readonly requestKind: OrchestrationV2RuntimeRequest["kind"];
    readonly supportsFeedback?: boolean;
    readonly deriveIds: (nativeId: string) => {
      readonly nodeId: NodeId;
      readonly itemId: TurnItemId;
    };
    readonly buildTurnItem: (ctx: {
      readonly itemId: TurnItemId;
      readonly threadId: ThreadId;
      readonly runId: RunId | null;
      readonly nodeId: NodeId;
      readonly providerThreadId: OrchestrationV2ProviderThread["id"] | null;
      readonly providerTurnId: OrchestrationV2ProviderTurn["id"] | null;
      readonly nativeItemRef: OrchestrationV2ProviderRef;
      readonly ordinal: number;
    }) => PendingPikeInteraction["turnItem"];
    readonly payloadFields?: Pick<
      PendingPikeInteraction,
      "toolApprovalPayload" | "mcpElicitationPayload" | "ownT3ApprovalMessage"
    >;
    readonly now: DateTime.Utc;
  }): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const existingRequestId = this.state.requestIdByInteractionId.get(input.interactionId);
    if (existingRequestId !== undefined) {
      const existing = this.state.pendingInteractionsByRequestId.get(existingRequestId);
      if (
        existing !== undefined &&
        input.hostRequestId !== undefined &&
        existing.hostRequestId === undefined
      ) {
        const updated: PendingPikeInteraction = {
          ...existing,
          hostRequestId: input.hostRequestId,
        };
        this.state.pendingInteractionsByRequestId.set(existingRequestId, updated);
        this.state.requestIdByHostRequestId.set(input.hostRequestId, existingRequestId);
      }
      return [];
    }

    const turn = this.state.activeTurn;
    const threadId =
      turn?.threadId ?? this.state.providerThread?.appThreadId ?? input.fallbackThreadId;
    const providerThreadId = turn?.providerThread.id ?? this.state.providerThread?.id ?? null;
    const providerTurnId = turn?.providerTurn.id ?? null;
    const runId = turn?.runId ?? null;
    const nativeId = input.interactionId || input.hostRequestId || String(input.requestId);
    const { nodeId, itemId } = input.deriveIds(nativeId);
    const ordinal = turn !== null ? turn.nextOrdinal : 0;
    if (turn !== null) {
      turn.nextOrdinal += 1;
    }

    const nativeRef = this.strongRef(nativeId);
    const node: OrchestrationV2ExecutionNode = {
      id: nodeId,
      threadId,
      runId,
      parentNodeId: turn?.rootNodeId ?? null,
      rootNodeId: turn?.rootNodeId ?? nodeId,
      kind: input.nodeKind,
      status: "waiting",
      countsForRun: false,
      providerThreadId,
      providerTurnId,
      nativeItemRef: nativeRef,
      runtimeRequestId: input.requestId,
      checkpointScopeId: null,
      startedAt: input.now,
      completedAt: null,
    };

    const runtimeRequest: OrchestrationV2RuntimeRequest = {
      id: input.requestId,
      nodeId,
      providerTurnId,
      nativeRequestRef: nativeRef,
      kind: input.requestKind,
      status: "pending",
      responseCapability: {
        type: "live",
        providerSessionId: input.providerSessionId,
        ...(input.supportsFeedback ? { supportsFeedback: true } : {}),
      },
      createdAt: input.now,
      resolvedAt: null,
    };

    const turnItem = input.buildTurnItem({
      itemId,
      threadId,
      runId,
      nodeId,
      providerThreadId,
      providerTurnId,
      nativeItemRef: nativeRef,
      ordinal,
    });

    const pending: PendingPikeInteraction = {
      requestId: input.requestId,
      ...(input.hostRequestId !== undefined ? { hostRequestId: input.hostRequestId } : {}),
      interactionId: input.interactionId,
      kind: input.kind,
      threadId,
      node,
      turnItem,
      runtimeRequest,
      ...input.payloadFields,
    };

    const key = String(input.requestId);
    this.state.pendingInteractionsByRequestId.set(key, pending);
    this.state.requestIdByInteractionId.set(input.interactionId, key);
    if (input.hostRequestId !== undefined) {
      this.state.requestIdByHostRequestId.set(input.hostRequestId, key);
    }

    return [
      { type: "node.updated", driver: this.driver, node },
      {
        type: "runtime_request.updated",
        driver: this.driver,
        threadId,
        runtimeRequest,
      },
      { type: "turn_item.updated", driver: this.driver, turnItem },
    ];
  }

  openInteraction(input: {
    readonly requestId: RuntimeRequestId;
    readonly providerSessionId: ProviderSessionId;
    readonly fallbackThreadId: ThreadId;
    readonly hostRequestId?: string;
    readonly interactionId: string;
    readonly kind: "tool_approval" | "mcp_elicitation";
    readonly requestKind: ProviderRequestKind;
    readonly title: string;
    readonly prompt: string;
    readonly reason?: string;
    readonly appName?: string;
    readonly pushHooks?: ProviderApprovalPushHooks;
    readonly options: ReadonlyArray<ProviderApprovalOption>;
    readonly supportsFeedback: boolean;
    readonly toolApprovalPayload?: PikeToolApprovalPayloadWire;
    readonly mcpElicitationPayload?: PikeMcpElicitationPayloadWire;
    readonly ownT3ApprovalMessage?: string;
    readonly now: DateTime.Utc;
  }): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    return this.registerOpenedInteraction({
      requestId: input.requestId,
      providerSessionId: input.providerSessionId,
      fallbackThreadId: input.fallbackThreadId,
      ...(input.hostRequestId !== undefined ? { hostRequestId: input.hostRequestId } : {}),
      interactionId: input.interactionId,
      kind: input.kind,
      nodeKind: "approval_request",
      requestKind: input.requestKind,
      supportsFeedback: input.supportsFeedback,
      deriveIds: () => ({
        nodeId: this.idAllocator.derive.approvalNode({ requestId: input.requestId }),
        itemId: this.idAllocator.derive.approvalTurnItem({ requestId: input.requestId }),
      }),
      buildTurnItem: (ctx) => ({
        id: ctx.itemId,
        threadId: ctx.threadId,
        runId: ctx.runId,
        nodeId: ctx.nodeId,
        providerThreadId: ctx.providerThreadId,
        providerTurnId: ctx.providerTurnId,
        nativeItemRef: ctx.nativeItemRef,
        parentItemId: null,
        ordinal: ctx.ordinal,
        status: "waiting",
        title: input.title,
        startedAt: input.now,
        completedAt: null,
        updatedAt: input.now,
        type: "approval_request",
        requestId: input.requestId,
        requestKind: input.requestKind,
        prompt: input.prompt,
        ...(input.reason !== undefined ? { reason: input.reason } : {}),
        ...(input.appName !== undefined ? { appName: input.appName } : {}),
        ...(input.pushHooks !== undefined ? { pushHooks: input.pushHooks } : {}),
        options: [...input.options],
      }),
      payloadFields: {
        ...(input.toolApprovalPayload !== undefined
          ? { toolApprovalPayload: input.toolApprovalPayload }
          : {}),
        ...(input.mcpElicitationPayload !== undefined
          ? { mcpElicitationPayload: input.mcpElicitationPayload }
          : {}),
        ...(input.ownT3ApprovalMessage !== undefined
          ? { ownT3ApprovalMessage: input.ownT3ApprovalMessage }
          : {}),
      },
      now: input.now,
    });
  }

  resolveInteractionLocally(
    requestId: RuntimeRequestId,
    input: Pick<
      ProviderAdapter.ProviderAdapterRuntimeRequestResponseInput,
      "decision" | "feedback" | "answers"
    >,
    now: DateTime.Utc,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const pending = this.state.pendingInteractionsByRequestId.get(String(requestId));
    if (pending === undefined) return [];
    this.deletePendingInteraction(pending);

    const decision: ProviderApprovalDecision = input.decision ?? "cancel";
    const itemStatus = decision === "cancel" ? ("cancelled" as const) : ("completed" as const);
    const feedback = input.feedback?.trim();

    return [
      {
        type: "node.updated",
        driver: this.driver,
        node: { ...pending.node, status: itemStatus, completedAt: now },
      },
      {
        type: "turn_item.updated",
        driver: this.driver,
        turnItem: {
          ...pending.turnItem,
          status: itemStatus,
          completedAt: now,
          updatedAt: now,
        },
      },
      {
        type: "runtime_request.updated",
        driver: this.driver,
        threadId: pending.threadId,
        runtimeRequest: {
          ...pending.runtimeRequest,
          status: "resolved",
          resolvedAt: now,
          decision,
          ...(feedback && feedback.length > 0 ? { feedback } : {}),
          ...(input.answers !== undefined ? { answers: input.answers } : {}),
        },
      },
    ];
  }

  cancelInteraction(input: {
    readonly hostRequestId?: string;
    readonly interactionId?: string;
    readonly status: "cancelled" | "expired";
    readonly now: DateTime.Utc;
  }): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const requestKey =
      (input.interactionId !== undefined
        ? this.state.requestIdByInteractionId.get(input.interactionId)
        : undefined) ??
      (input.hostRequestId !== undefined
        ? this.state.requestIdByHostRequestId.get(input.hostRequestId)
        : undefined);
    if (requestKey === undefined) return [];
    const pending = this.state.pendingInteractionsByRequestId.get(requestKey);
    if (pending === undefined) return [];
    this.deletePendingInteraction(pending);
    return this.buildSettledInteractionEvents(pending, input.status, input.now);
  }

  settleAllPendingInteractions(
    status: "cancelled" | "expired",
    now: DateTime.Utc,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    if (this.state.pendingInteractionsByRequestId.size === 0) return [];
    const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
    for (const pending of Array.from(this.state.pendingInteractionsByRequestId.values())) {
      this.deletePendingInteraction(pending);
      events.push(...this.buildSettledInteractionEvents(pending, status, now));
    }
    return events;
  }

  private buildSettledInteractionEvents(
    pending: PendingPikeInteraction,
    status: "resolved" | "cancelled" | "expired",
    now: DateTime.Utc,
    answers?: Readonly<Record<string, unknown>>,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const itemStatus = status === "resolved" ? ("completed" as const) : ("cancelled" as const);
    return [
      {
        type: "node.updated",
        driver: this.driver,
        node: { ...pending.node, status: itemStatus, completedAt: now },
      },
      {
        type: "turn_item.updated",
        driver: this.driver,
        turnItem: {
          ...pending.turnItem,
          status: itemStatus,
          completedAt: now,
          updatedAt: now,
        },
      },
      {
        type: "runtime_request.updated",
        driver: this.driver,
        threadId: pending.threadId,
        runtimeRequest: {
          ...pending.runtimeRequest,
          status,
          resolvedAt: now,
          ...(answers !== undefined ? { answers } : {}),
        },
      },
    ];
  }

  beginTurn(input: {
    readonly turnInput: Pick<
      ProviderAdapter.ProviderAdapterTurnInput,
      | "threadId"
      | "runId"
      | "runOrdinal"
      | "providerTurnOrdinal"
      | "attemptId"
      | "rootNodeId"
      | "providerThread"
    >;
    readonly nativeTurnId: string | undefined;
    readonly now: DateTime.Utc;
    readonly manualCompaction?: boolean;
  }): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const resolvedNativeId =
      input.nativeTurnId && input.nativeTurnId.trim().length > 0 ? input.nativeTurnId.trim() : null;
    const providerTurnId = this.idAllocator.derive.providerTurn({
      driver: this.driver,
      nativeTurnId:
        resolvedNativeId ??
        `${input.turnInput.providerThread.id}:turn:${input.turnInput.runOrdinal}`,
    });
    const providerTurn: OrchestrationV2ProviderTurn = {
      id: providerTurnId,
      providerThreadId: input.turnInput.providerThread.id,
      nodeId: input.turnInput.rootNodeId,
      runAttemptId: input.turnInput.attemptId,
      nativeTurnRef: resolvedNativeId !== null ? this.strongRef(resolvedNativeId) : null,
      ordinal: PositiveInt.make(Math.max(1, input.turnInput.providerTurnOrdinal)),
      status: "running",
      startedAt: input.now,
      completedAt: null,
      ...(this.state.activeModel.trim().length > 0 ? { model: this.state.activeModel.trim() } : {}),
    };

    this.state.providerThread = input.turnInput.providerThread;
    this.state.activeTurn = {
      threadId: input.turnInput.threadId,
      runId: input.turnInput.runId,
      runOrdinal: input.turnInput.runOrdinal,
      providerTurnOrdinal: input.turnInput.providerTurnOrdinal,
      attemptId: input.turnInput.attemptId,
      rootNodeId: input.turnInput.rootNodeId,
      providerThread: input.turnInput.providerThread,
      startedAt: input.now,
      providerTurn,
      nativeTurnId: resolvedNativeId,
      stepIndex: 0,
      nextOrdinal: 1,
      compactionSeq: 0,
      isManualCompactionTurn: input.manualCompaction === true,
      activeCompaction: null,
      activeReasoning: null,
      activeAssistant: null,
      tools: new Map(),
      toolCallIdByIndex: new Map(),
      pendingSteers: [],
      latestContextOccupancy: undefined,
      latestBilledUsage: undefined,
    };

    const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
    if (resolvedNativeId !== null) {
      events.push({
        type: "provider_turn.updated",
        driver: this.driver,
        threadId: input.turnInput.threadId,
        providerTurn,
      });
    }
    return events;
  }

  confirmTurnNativeId(
    nativeTurnId: string | undefined,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const turn = this.state.activeTurn;
    const trimmed = nativeTurnId?.trim();
    if (turn === null || !trimmed || turn.nativeTurnId === trimmed) {
      return [];
    }
    turn.nativeTurnId = trimmed;
    turn.providerTurn = {
      ...turn.providerTurn,
      nativeTurnRef: this.strongRef(trimmed),
    };
    return [
      {
        type: "provider_turn.updated",
        driver: this.driver,
        threadId: turn.threadId,
        providerTurn: turn.providerTurn,
      },
    ];
  }

  rollbackTurn(runId: RunId): void {
    if (this.state.activeTurn?.runId === runId) {
      this.state.activeTurn = null;
    }
  }

  registerPendingSteer(input: {
    readonly messageId: MessageId;
    readonly text: string;
    readonly runId: RunId;
  }): ProviderAdapter.ProviderAdapterEvent | undefined {
    const turn = this.state.activeTurn;
    if (turn === null) return undefined;
    turn.pendingSteers.push({
      messageId: input.messageId,
      text: input.text,
      runId: input.runId,
    });
    return {
      type: "steer.updated",
      driver: this.driver,
      threadId: turn.threadId,
      runId: input.runId,
      messageId: input.messageId,
      status: "pending",
    };
  }

  isPendingSteerActive(messageId: MessageId): boolean {
    const turn = this.state.activeTurn;
    if (turn === null) return false;
    return turn.pendingSteers.some((entry) => entry.messageId === messageId);
  }

  rollbackPendingSteer(messageId: MessageId): void {
    const turn = this.state.activeTurn;
    if (turn === null) return;
    const idx = turn.pendingSteers.findIndex((entry) => entry.messageId === messageId);
    if (idx >= 0) {
      turn.pendingSteers.splice(idx, 1);
    }
  }

  applySnapshot(
    snapshot: PikeReadModelSnapshotWire,
    now: DateTime.Utc,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    if (snapshot.has_committed_genesis && !this.state.hasCommittedGenesis) {
      this.state.hasCommittedGenesis = true;
      this.hooks.onGenesisCommitted?.();
    }
    if (snapshot.model.trim().length > 0) {
      this.state.activeModel = snapshot.model.trim();
    }
    if (snapshot.session_locator.trim().length > 0) {
      this.state.sessionLocator = snapshot.session_locator.trim();
    }
    this.state.autoCompactionEnabled = snapshot.auto_compaction_enabled;
    this.syncResourcesState(snapshot.resources);
    for (const tid of snapshot.retained_turn_ids ?? []) {
      if (tid.trim().length > 0) this.state.retainedTurnIds.add(tid.trim());
    }
    const events: Array<ProviderAdapter.ProviderAdapterEvent> = [
      ...this.emitTrustNoticeIfNeeded(snapshot.cwd || this.state.cwd, snapshot.resources, now),
    ];
    if (snapshot.context_occupancy !== undefined) {
      events.push(...this.applyTelemetry(snapshot.context_occupancy, snapshot.turn_telemetry, now));
    }
    return events;
  }

  applyPatch(
    patch: PikeReadModelPatchWire,
    now: DateTime.Utc,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    switch (patch.kind) {
      case "session_settings_changed": {
        if (patch.model !== undefined && patch.model.trim().length > 0) {
          this.state.activeModel = patch.model.trim();
        }
        if (patch.auto_compaction_enabled !== undefined) {
          this.state.autoCompactionEnabled = patch.auto_compaction_enabled;
        }
        if (patch.session_locator !== undefined && patch.session_locator.trim().length > 0) {
          this.state.sessionLocator = patch.session_locator.trim();
        }
        return [];
      }

      case "prompt_admitted": {
        const turn = this.state.activeTurn;
        if (turn === null) return [];
        const trimmedTurnId = patch.turn_id.trim();
        if (trimmedTurnId.length > 0 && turn.nativeTurnId !== trimmedTurnId) {
          turn.nativeTurnId = trimmedTurnId;
          turn.providerTurn = {
            ...turn.providerTurn,
            nativeTurnRef: this.strongRef(trimmedTurnId),
          };
          return [
            {
              type: "provider_turn.updated",
              driver: this.driver,
              threadId: turn.threadId,
              providerTurn: turn.providerTurn,
            },
          ];
        }
        return [];
      }

      case "assistant_reasoning_delta": {
        const turn = this.state.activeTurn;
        if (turn === null || patch.text.length === 0) return [];
        const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
        if (turn.activeReasoning === null) {
          const nativeItemId = `${turn.nativeTurnId ?? turn.providerTurn.id}:reasoning:${turn.stepIndex}`;
          const itemId = this.idAllocator.derive.turnItemFromProviderItem({
            driver: this.driver,
            nativeItemId,
          });
          const nodeId = this.idAllocator.derive.nodeFromProviderItem({
            driver: this.driver,
            nativeItemId,
          });
          const ordinal = turn.nextOrdinal;
          turn.nextOrdinal += 1;
          turn.activeReasoning = {
            nativeItemId,
            itemId,
            nodeId,
            ordinal,
            startedAt: now,
            text: patch.text,
          };
          events.push(
            this.makeNodeEvent(turn, nodeId, "reasoning", "running", nativeItemId, now, null),
          );
        } else {
          turn.activeReasoning.text += patch.text;
        }
        events.push(
          this.makeReasoningItemEvent(turn, turn.activeReasoning, "running", true, now, null),
        );
        return events;
      }

      case "assistant_text_delta": {
        const turn = this.state.activeTurn;
        if (turn === null || patch.text.length === 0) return [];
        const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
        if (turn.activeReasoning !== null) {
          events.push(
            this.makeNodeEvent(
              turn,
              turn.activeReasoning.nodeId,
              "reasoning",
              "completed",
              turn.activeReasoning.nativeItemId,
              turn.activeReasoning.startedAt,
              now,
            ),
            this.makeReasoningItemEvent(turn, turn.activeReasoning, "completed", false, now, now),
          );
          turn.activeReasoning = null;
        }
        if (turn.activeAssistant === null) {
          const nativeItemId = `${turn.nativeTurnId ?? turn.providerTurn.id}:assistant:${turn.stepIndex}`;
          const itemId = this.idAllocator.derive.turnItemFromProviderItem({
            driver: this.driver,
            nativeItemId,
          });
          const nodeId = this.idAllocator.derive.nodeFromProviderItem({
            driver: this.driver,
            nativeItemId,
          });
          const messageId = this.idAllocator.derive.messageFromProviderItem({
            driver: this.driver,
            nativeItemId,
          });
          const ordinal = turn.nextOrdinal;
          turn.nextOrdinal += 1;
          turn.activeAssistant = {
            nativeItemId,
            messageId,
            itemId,
            nodeId,
            ordinal,
            startedAt: now,
            text: patch.text,
          };
          events.push(
            this.makeNodeEvent(
              turn,
              nodeId,
              "assistant_message",
              "running",
              nativeItemId,
              now,
              null,
            ),
          );
        } else {
          turn.activeAssistant.text += patch.text;
        }
        events.push(
          this.makeAssistantMessageEvent(turn, turn.activeAssistant, true, now),
          this.makeAssistantItemEvent(turn, turn.activeAssistant, "running", true, now, null),
        );
        return events;
      }

      case "assistant_tool_call_delta": {
        const turn = this.state.activeTurn;
        if (turn === null) return [];
        const explicitId = patch.id?.trim() ?? "";
        const toolCallId =
          explicitId.length > 0 ? explicitId : (turn.toolCallIdByIndex.get(patch.index) ?? "");
        if (toolCallId.length === 0) return [];
        if (explicitId.length > 0) {
          turn.toolCallIdByIndex.set(patch.index, explicitId);
        }
        let state = turn.tools.get(toolCallId);
        const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
        if (state === undefined) {
          const itemId = this.idAllocator.derive.turnItemFromProviderItem({
            driver: this.driver,
            nativeItemId: toolCallId,
          });
          const nodeId = this.idAllocator.derive.nodeFromProviderItem({
            driver: this.driver,
            nativeItemId: toolCallId,
          });
          const ordinal = turn.nextOrdinal;
          turn.nextOrdinal += 1;
          state = {
            toolCallId,
            toolName: patch.name?.trim() || "tool",
            argumentsJson: patch.arguments_delta,
            output: "",
            itemId,
            nodeId,
            ordinal,
            startedAt: now,
            settled: false,
          };
          turn.tools.set(toolCallId, state);
          events.push(
            this.makeNodeEvent(turn, nodeId, "tool_call", "running", toolCallId, now, null),
          );
        } else {
          if (
            patch.name !== undefined &&
            patch.name.trim().length > 0 &&
            state.toolName === "tool"
          ) {
            state.toolName = patch.name.trim();
          }
          state.argumentsJson += patch.arguments_delta;
        }
        events.push(this.makeToolItemEvent(turn, state, "running", now, null));
        return events;
      }

      case "tool_started": {
        const turn = this.state.activeTurn;
        if (turn === null) return [];
        const toolCallId = patch.tool.tool_call_id.trim();
        let state = turn.tools.get(toolCallId);
        const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
        if (state === undefined) {
          const itemId = this.idAllocator.derive.turnItemFromProviderItem({
            driver: this.driver,
            nativeItemId: toolCallId,
          });
          const nodeId = this.idAllocator.derive.nodeFromProviderItem({
            driver: this.driver,
            nativeItemId: toolCallId,
          });
          const ordinal = turn.nextOrdinal;
          turn.nextOrdinal += 1;
          state = {
            toolCallId,
            toolName: patch.tool.tool_name.trim() || "tool",
            argumentsJson: patch.tool.arguments_json,
            output: patch.tool.stdout_tail ?? "",
            itemId,
            nodeId,
            ordinal,
            startedAt: now,
            settled: false,
          };
          turn.tools.set(toolCallId, state);
          events.push(
            this.makeNodeEvent(turn, nodeId, "tool_call", "running", toolCallId, now, null),
          );
        } else {
          const startedName = patch.tool.tool_name.trim();
          if (startedName.length > 0 && startedName !== state.toolName) {
            state.toolName = startedName;
          }
          if (patch.tool.arguments_json.length > 0) {
            state.argumentsJson = patch.tool.arguments_json;
          }
        }
        events.push(this.makeToolItemEvent(turn, state, "running", now, null));
        return events;
      }

      case "tool_output_delta": {
        const turn = this.state.activeTurn;
        if (turn === null || patch.text.length === 0) return [];
        const state = turn.tools.get(patch.tool_call_id.trim());
        if (state === undefined) return [];
        state.output += patch.text;
        if (state.toolName === "bash") {
          return [
            {
              type: "command_output.delta",
              driver: this.driver,
              threadId: turn.threadId,
              itemId: state.itemId,
              chunk: patch.text,
            },
          ];
        }
        return [];
      }

      case "tool_completed": {
        const turn = this.state.activeTurn;
        if (turn === null) return [];
        const toolCallId = patch.tool_call_id.trim();
        let state = turn.tools.get(toolCallId);
        if (state === undefined) {
          const itemId = this.idAllocator.derive.turnItemFromProviderItem({
            driver: this.driver,
            nativeItemId: toolCallId,
          });
          const nodeId = this.idAllocator.derive.nodeFromProviderItem({
            driver: this.driver,
            nativeItemId: toolCallId,
          });
          const ordinal = turn.nextOrdinal;
          turn.nextOrdinal += 1;
          state = {
            toolCallId,
            toolName: patch.record.tool_name?.trim() || "tool",
            argumentsJson: patch.record.arguments_json ?? "",
            output: "",
            itemId,
            nodeId,
            ordinal,
            startedAt: now,
            settled: false,
          };
          turn.tools.set(toolCallId, state);
        }
        const completedName = patch.record.tool_name?.trim();
        if (completedName && completedName.length > 0 && completedName !== state.toolName) {
          state.toolName = completedName;
        }
        if (patch.record.arguments_json && patch.record.arguments_json.length > 0) {
          state.argumentsJson = patch.record.arguments_json;
        }
        state.settled = true;
        if (patch.record.content !== undefined) {
          state.output = patch.record.content;
        }
        const status = patch.record.success === false ? "failed" : "completed";
        return [
          this.makeNodeEvent(
            turn,
            state.nodeId,
            "tool_call",
            status,
            toolCallId,
            state.startedAt,
            now,
          ),
          this.makeToolItemEvent(turn, state, status, now, now, patch.record),
        ];
      }

      case "record_appended": {
        const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
        const record = patch.record;
        if (record.type === "session_genesis") {
          if (!this.state.hasCommittedGenesis) {
            this.state.hasCommittedGenesis = true;
            this.hooks.onGenesisCommitted?.();
          }
          return events;
        }

        const turn = this.state.activeTurn;
        if (turn === null) return events;

        if (record.type === "user") {
          if (turn.pendingSteers.length > 0) {
            const text = record.text ?? "";
            const matchIndex = turn.pendingSteers.findIndex((steer) => steer.text === text);
            const resolved =
              matchIndex >= 0 ? turn.pendingSteers.splice(matchIndex, 1)[0] : undefined;
            if (resolved !== undefined) {
              events.push({
                type: "steer.updated",
                driver: this.driver,
                threadId: turn.threadId,
                runId: resolved.runId,
                messageId: resolved.messageId,
                status: "completed",
                atPromptStart: true,
              });
            }
          }
          return events;
        }

        if (record.type === "assistant") {
          if (record.model && record.model.trim().length > 0) {
            this.state.activeModel = record.model.trim();
            turn.providerTurn = { ...turn.providerTurn, model: this.state.activeModel };
          }
          if (turn.activeReasoning !== null) {
            if (record.reasoning && record.reasoning.length > turn.activeReasoning.text.length) {
              turn.activeReasoning.text = record.reasoning;
            }
            events.push(
              this.makeNodeEvent(
                turn,
                turn.activeReasoning.nodeId,
                "reasoning",
                "completed",
                turn.activeReasoning.nativeItemId,
                turn.activeReasoning.startedAt,
                now,
              ),
              this.makeReasoningItemEvent(turn, turn.activeReasoning, "completed", false, now, now),
            );
            turn.activeReasoning = null;
          }
          const finalText = record.text ?? "";
          if (turn.activeAssistant !== null) {
            if (finalText.length > turn.activeAssistant.text.length) {
              turn.activeAssistant.text = finalText;
            }
            events.push(
              this.makeNodeEvent(
                turn,
                turn.activeAssistant.nodeId,
                "assistant_message",
                "completed",
                turn.activeAssistant.nativeItemId,
                turn.activeAssistant.startedAt,
                now,
              ),
              this.makeAssistantMessageEvent(turn, turn.activeAssistant, false, now),
              this.makeAssistantItemEvent(turn, turn.activeAssistant, "completed", false, now, now),
            );
            turn.activeAssistant = null;
          } else if (finalText.length > 0) {
            const nativeItemId = `${turn.nativeTurnId ?? turn.providerTurn.id}:assistant:${turn.stepIndex}`;
            const itemId = this.idAllocator.derive.turnItemFromProviderItem({
              driver: this.driver,
              nativeItemId,
            });
            const nodeId = this.idAllocator.derive.nodeFromProviderItem({
              driver: this.driver,
              nativeItemId,
            });
            const messageId = this.idAllocator.derive.messageFromProviderItem({
              driver: this.driver,
              nativeItemId,
            });
            const ordinal = turn.nextOrdinal;
            turn.nextOrdinal += 1;
            const snapshotAssistant = {
              nativeItemId,
              messageId,
              itemId,
              nodeId,
              ordinal,
              startedAt: now,
              text: finalText,
            };
            events.push(
              this.makeNodeEvent(
                turn,
                nodeId,
                "assistant_message",
                "completed",
                nativeItemId,
                now,
                now,
              ),
              this.makeAssistantMessageEvent(turn, snapshotAssistant, false, now),
              this.makeAssistantItemEvent(turn, snapshotAssistant, "completed", false, now, now),
            );
          }
          turn.toolCallIdByIndex.clear();
          turn.stepIndex += 1;
        }
        return events;
      }

      case "turn_telemetry_updated": {
        return this.applyTelemetry(patch.context_occupancy, patch.turn_telemetry, now);
      }

      case "interaction_resolved": {
        const requestKey = this.state.requestIdByInteractionId.get(patch.interaction_id);
        if (requestKey === undefined) return [];
        const pending = this.state.pendingInteractionsByRequestId.get(requestKey);
        if (pending === undefined) return [];
        this.deletePendingInteraction(pending);
        const normalizedReason = patch.reason.trim().toLowerCase();
        const status =
          normalizedReason === "interrupted" ||
          normalizedReason === "cancelled" ||
          normalizedReason === "disconnected"
            ? ("cancelled" as const)
            : ("resolved" as const);
        return this.buildSettledInteractionEvents(pending, status, now);
      }

      case "resources_reloaded": {
        this.syncResourcesState(patch.resources);
        return this.emitTrustNoticeIfNeeded(this.state.cwd, patch.resources, now);
      }

      case "run_finished": {
        return this.finishTurn(patch, now);
      }

      case "compaction_started": {
        const turn = this.state.activeTurn;
        if (turn === null) return [];
        const trigger =
          patch.trigger ??
          (patch.reason === "manual"
            ? "manual"
            : patch.reason === "overflow"
              ? "reactive"
              : "proactive");
        if (trigger === "manual" && turn.nativeTurnId === null) {
          turn.isManualCompactionTurn = true;
        }
        const compaction = this.ensureActiveCompaction(turn, trigger, now);
        return [
          this.makeNodeEvent(
            turn,
            compaction.nodeId,
            "system",
            "running",
            compaction.nativeItemId,
            compaction.startedAt,
            null,
          ),
          {
            type: "turn_item.updated",
            driver: this.driver,
            turnItem: {
              id: compaction.itemId,
              threadId: turn.threadId,
              runId: turn.runId,
              nodeId: compaction.nodeId,
              providerThreadId: turn.providerThread.id,
              providerTurnId: turn.providerTurn.id,
              nativeItemRef: this.strongRef(compaction.nativeItemId),
              parentItemId: null,
              ordinal: compaction.ordinal,
              status: "running",
              title: "Compacting conversation",
              startedAt: compaction.startedAt,
              completedAt: null,
              updatedAt: now,
              type: "compaction",
              driver: this.driver,
            },
          },
        ];
      }

      case "compaction_completed": {
        const turn = this.state.activeTurn;
        if (turn === null) return [];
        const compaction = this.ensureActiveCompaction(turn, patch.trigger, now);
        turn.activeCompaction = null;

        const itemStatus = patch.status === "failed" ? ("failed" as const) : ("completed" as const);
        const title =
          patch.status === "failed"
            ? "Compaction failed"
            : patch.status === "noop"
              ? "Conversation already compact"
              : "Compacted conversation";
        const trimmedSummary = patch.summary.trim();
        const beforeTokenCount = NonNegativeInt.make(nonNegativeInt(patch.before_tokens));
        const afterTokenCount = NonNegativeInt.make(nonNegativeInt(patch.after_tokens));

        const events: Array<ProviderAdapter.ProviderAdapterEvent> = [
          this.makeNodeEvent(
            turn,
            compaction.nodeId,
            "system",
            itemStatus,
            compaction.nativeItemId,
            compaction.startedAt,
            now,
          ),
          {
            type: "turn_item.updated",
            driver: this.driver,
            turnItem: {
              id: compaction.itemId,
              threadId: turn.threadId,
              runId: turn.runId,
              nodeId: compaction.nodeId,
              providerThreadId: turn.providerThread.id,
              providerTurnId: turn.providerTurn.id,
              nativeItemRef: this.strongRef(compaction.nativeItemId),
              parentItemId: null,
              ordinal: compaction.ordinal,
              status: itemStatus,
              title,
              startedAt: compaction.startedAt,
              completedAt: now,
              updatedAt: now,
              type: "compaction",
              driver: this.driver,
              ...(trimmedSummary.length > 0 ? { summary: trimmedSummary } : {}),
              beforeTokenCount,
              afterTokenCount,
            },
          },
        ];

        if (turn.isManualCompactionTurn) {
          this.state.activeTurn = null;
          const terminalStatus =
            patch.status === "failed" ? ("failed" as const) : ("completed" as const);
          const finalTurn: OrchestrationV2ProviderTurn = {
            ...turn.providerTurn,
            status: terminalStatus,
            completedAt: now,
          };
          events.push({
            type: "provider_turn.updated",
            driver: this.driver,
            threadId: turn.threadId,
            providerTurn: finalTurn,
          });
          if (this.state.providerThread !== null) {
            const updatedThread: OrchestrationV2ProviderThread = {
              ...this.state.providerThread,
              status: "idle",
              updatedAt: now,
            };
            this.state.providerThread = updatedThread;
            events.push({
              type: "provider_thread.updated",
              driver: this.driver,
              providerThread: updatedThread,
              retainedNativeTurnIds: [...this.state.retainedTurnIds],
            });
          }
          const runOrdinal = PositiveInt.make(Math.max(1, turn.runOrdinal));
          if (terminalStatus === "failed") {
            events.push({
              type: "turn.terminal",
              driver: this.driver,
              providerThreadId: turn.providerThread.id,
              providerTurnId: finalTurn.id,
              runOrdinal,
              failureItemOrdinal: PositiveInt.make(turn.nextOrdinal),
              status: "failed",
              failure: classifyPikeErrorCode(
                "compaction_failed",
                patch.error ?? "Context compaction failed.",
              ),
              threadDisposition: "reusable",
            });
          } else {
            events.push({
              type: "turn.terminal",
              driver: this.driver,
              providerThreadId: turn.providerThread.id,
              providerTurnId: finalTurn.id,
              runOrdinal,
              status: "completed",
              failure: null,
              threadDisposition: "reusable",
            });
          }
          this.hooks.onTurnSettled?.();
        }

        return events;
      }

      case "branch_switched": {
        if (patch.model !== undefined && patch.model.trim().length > 0) {
          this.state.activeModel = patch.model.trim();
        }
        if (patch.active_cursor.trim().length === 0 && patch.lineage.length === 0) {
          this.state.hasCommittedGenesis = false;
          this.state.retainedTurnIds.clear();
        }
        return [];
      }

      case "session_replaced": {
        this.state.hasCommittedGenesis = false;
        this.state.sessionId = patch.session_id;
        this.state.sessionLocator = patch.session_locator;
        this.state.cwd = patch.cwd;
        this.state.activeModel = patch.model;
        this.state.retainedTurnIds.clear();
        return [];
      }

      default:
        return [];
    }
  }

  private applyTelemetry(
    occInput: PikeContextOccupancyWire | undefined,
    turnTelemetry: PikeTurnTelemetryWire | undefined,
    now: DateTime.Utc,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const occ = occInput ?? turnTelemetry?.context_occupancy;
    const billed = turnTelemetry?.billed_usage;
    if (occ === undefined && billed === undefined) return [];

    if (
      occ?.max_tokens !== undefined &&
      occ.max_tokens > 0 &&
      this.state.activeModel.trim().length > 0
    ) {
      this.state.contextWindowByModel.set(
        this.state.activeModel.trim(),
        Math.trunc(occ.max_tokens),
      );
    }

    const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
    const turn = this.state.activeTurn;
    if (turn !== null) {
      if (occ !== undefined) {
        turn.latestContextOccupancy = occ;
      }
      if (billed !== undefined) {
        turn.latestBilledUsage = billed;
      }
      const tokenUsage =
        occ !== undefined
          ? mapContextOccupancyToTurnTokenUsage(occ, now)
          : turn.providerTurn.tokenUsage;
      const turnTokenUsage =
        billed !== undefined
          ? mapBilledUsageToTurnTokenUsage(billed, this.state.activeModel)
          : turn.providerTurn.turnTokenUsage;
      turn.providerTurn = {
        ...turn.providerTurn,
        ...(tokenUsage !== undefined ? { tokenUsage } : {}),
        ...(turnTokenUsage !== undefined ? { turnTokenUsage } : {}),
      };
      events.push({
        type: "provider_turn.updated",
        driver: this.driver,
        threadId: turn.threadId,
        providerTurn: turn.providerTurn,
      });
    }

    if (occ !== undefined && this.state.providerThread !== null) {
      const updatedThread: OrchestrationV2ProviderThread = {
        ...this.state.providerThread,
        contextUsage: mapContextOccupancyToThreadUsage(
          occ,
          billed,
          this.state.autoCompactionEnabled,
        ),
        updatedAt: now,
      };
      this.state.providerThread = updatedThread;
      events.push({
        type: "provider_thread.updated",
        driver: this.driver,
        providerThread: updatedThread,
      });
    }

    return events;
  }

  private ensureActiveCompaction(
    turn: ActivePikeTurnContext,
    trigger: "manual" | "proactive" | "reactive",
    now: DateTime.Utc,
  ): ActiveCompactionState {
    if (turn.activeCompaction !== null) {
      return turn.activeCompaction;
    }
    const seq = turn.compactionSeq;
    turn.compactionSeq += 1;
    const nativeItemId = `${turn.nativeTurnId ?? turn.providerTurn.id}:compaction:${seq}`;
    const itemId = this.idAllocator.derive.turnItemFromProviderItem({
      driver: this.driver,
      nativeItemId,
    });
    const nodeId = this.idAllocator.derive.nodeFromProviderItem({
      driver: this.driver,
      nativeItemId,
    });
    const ordinal = turn.nextOrdinal;
    turn.nextOrdinal += 1;
    const compaction: ActiveCompactionState = {
      nativeItemId,
      itemId,
      nodeId,
      ordinal,
      startedAt: now,
      trigger,
    };
    turn.activeCompaction = compaction;
    return compaction;
  }

  private settleOpenItems(
    turn: ActivePikeTurnContext,
    itemStatus: "completed" | "interrupted" | "failed" | "cancelled",
    now: DateTime.Utc,
  ): Array<ProviderAdapter.ProviderAdapterEvent> {
    const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
    if (turn.activeCompaction !== null) {
      const compaction = turn.activeCompaction;
      turn.activeCompaction = null;
      events.push(
        this.makeNodeEvent(
          turn,
          compaction.nodeId,
          "system",
          itemStatus,
          compaction.nativeItemId,
          compaction.startedAt,
          now,
        ),
        {
          type: "turn_item.updated",
          driver: this.driver,
          turnItem: {
            id: compaction.itemId,
            threadId: turn.threadId,
            runId: turn.runId,
            nodeId: compaction.nodeId,
            providerThreadId: turn.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            nativeItemRef: this.strongRef(compaction.nativeItemId),
            parentItemId: null,
            ordinal: compaction.ordinal,
            status: itemStatus,
            title: itemStatus === "completed" ? "Compacted conversation" : "Compaction failed",
            startedAt: compaction.startedAt,
            completedAt: now,
            updatedAt: now,
            type: "compaction",
            driver: this.driver,
          },
        },
      );
    }
    if (turn.activeReasoning !== null) {
      events.push(
        this.makeNodeEvent(
          turn,
          turn.activeReasoning.nodeId,
          "reasoning",
          itemStatus,
          turn.activeReasoning.nativeItemId,
          turn.activeReasoning.startedAt,
          now,
        ),
        this.makeReasoningItemEvent(turn, turn.activeReasoning, itemStatus, false, now, now),
      );
      turn.activeReasoning = null;
    }
    if (turn.activeAssistant !== null) {
      events.push(
        this.makeNodeEvent(
          turn,
          turn.activeAssistant.nodeId,
          "assistant_message",
          itemStatus,
          turn.activeAssistant.nativeItemId,
          turn.activeAssistant.startedAt,
          now,
        ),
        this.makeAssistantMessageEvent(turn, turn.activeAssistant, false, now),
        this.makeAssistantItemEvent(turn, turn.activeAssistant, itemStatus, false, now, now),
      );
      turn.activeAssistant = null;
    }
    for (const tool of turn.tools.values()) {
      if (tool.settled) continue;
      tool.settled = true;
      events.push(
        this.makeNodeEvent(
          turn,
          tool.nodeId,
          "tool_call",
          itemStatus,
          tool.toolCallId,
          tool.startedAt,
          now,
        ),
        this.makeToolItemEvent(turn, tool, itemStatus, now, now),
      );
    }
    while (turn.pendingSteers.length > 0) {
      const steer = turn.pendingSteers.shift()!;
      events.push({
        type: "steer.updated",
        driver: this.driver,
        threadId: turn.threadId,
        runId: steer.runId,
        messageId: steer.messageId,
        status: "cancelled",
      });
    }
    const pendingStatus = itemStatus === "failed" ? ("expired" as const) : ("cancelled" as const);
    events.push(...this.settleAllPendingInteractions(pendingStatus, now));
    return events;
  }

  private finishTurn(
    patch: Extract<PikeReadModelPatchWire, { kind: "run_finished" }>,
    now: DateTime.Utc,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const turn = this.state.activeTurn;
    if (turn === null) return [];
    this.state.activeTurn = null;

    const trimmedTurnId = patch.turn_id.trim();
    if (trimmedTurnId.length > 0) {
      turn.nativeTurnId = trimmedTurnId;
      turn.providerTurn = {
        ...turn.providerTurn,
        nativeTurnRef: this.strongRef(trimmedTurnId),
      };
      if (!patch.prompt_dropped) {
        this.state.retainedTurnIds.add(trimmedTurnId);
      }
    }

    const terminalStatus =
      patch.outcome === "completed"
        ? ("completed" as const)
        : patch.outcome === "aborted"
          ? ("interrupted" as const)
          : ("failed" as const);

    const events = this.settleOpenItems(turn, terminalStatus, now);

    const finalTurn: OrchestrationV2ProviderTurn = {
      ...turn.providerTurn,
      status: terminalStatus,
      completedAt: now,
      ...(patch.prompt_dropped ? { promptDropped: true as const } : {}),
    };
    events.push({
      type: "provider_turn.updated",
      driver: this.driver,
      threadId: turn.threadId,
      providerTurn: finalTurn,
    });

    if (this.state.providerThread !== null) {
      const updatedThread: OrchestrationV2ProviderThread = {
        ...this.state.providerThread,
        status: "idle",
        updatedAt: now,
      };
      this.state.providerThread = updatedThread;
      events.push({
        type: "provider_thread.updated",
        driver: this.driver,
        providerThread: updatedThread,
        retainedNativeTurnIds: [...this.state.retainedTurnIds],
      });
    }

    const runOrdinal = PositiveInt.make(Math.max(1, turn.runOrdinal));
    if (terminalStatus === "failed") {
      const failure = classifyPikeErrorCode(
        patch.error_code,
        patch.error_message ?? "Pike turn failed.",
      );
      events.push({
        type: "turn.terminal",
        driver: this.driver,
        providerThreadId: turn.providerThread.id,
        providerTurnId: finalTurn.id,
        runOrdinal,
        failureItemOrdinal: PositiveInt.make(turn.nextOrdinal),
        status: "failed",
        failure,
        threadDisposition: "reusable",
        ...(patch.prompt_dropped ? { promptDropped: true as const } : {}),
      });
    } else {
      const reason = patch.error_message?.trim();
      events.push({
        type: "turn.terminal",
        driver: this.driver,
        providerThreadId: turn.providerThread.id,
        providerTurnId: finalTurn.id,
        runOrdinal,
        status: terminalStatus,
        failure: null,
        ...(reason && reason.length > 0 ? { reason } : {}),
        threadDisposition: "reusable",
        ...(patch.prompt_dropped ? { promptDropped: true as const } : {}),
      });
    }

    this.hooks.onTurnSettled?.();
    return events;
  }

  settleOnTransportFailure(
    detail: string,
    now: DateTime.Utc,
  ): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
    const turn = this.state.activeTurn;
    if (turn === null) return this.settleAllPendingInteractions("expired", now);
    this.state.activeTurn = null;

    const events = this.settleOpenItems(turn, "failed", now);
    const finalTurn: OrchestrationV2ProviderTurn = {
      ...turn.providerTurn,
      status: "failed",
      completedAt: now,
    };
    events.push({
      type: "provider_turn.updated",
      driver: this.driver,
      threadId: turn.threadId,
      providerTurn: finalTurn,
    });
    events.push({
      type: "turn.terminal",
      driver: this.driver,
      providerThreadId: turn.providerThread.id,
      providerTurnId: finalTurn.id,
      runOrdinal: PositiveInt.make(Math.max(1, turn.runOrdinal)),
      failureItemOrdinal: PositiveInt.make(turn.nextOrdinal),
      status: "failed",
      failure: {
        class: "transport_error",
        message: detail.trim() || "Pike daemon connection closed unexpectedly.",
        code: "transport_error",
        retryable: true,
      },
      threadDisposition: "broken",
    });
    return events;
  }

  private makeNodeEvent(
    turn: ActivePikeTurnContext,
    nodeId: NodeId,
    kind: OrchestrationV2ExecutionNode["kind"],
    status: OrchestrationV2ExecutionNode["status"],
    nativeItemId: string,
    startedAt: DateTime.Utc,
    completedAt: DateTime.Utc | null,
  ): ProviderAdapter.ProviderAdapterEvent {
    return {
      type: "node.updated",
      driver: this.driver,
      node: {
        id: nodeId,
        threadId: turn.threadId,
        runId: turn.runId,
        parentNodeId: turn.rootNodeId,
        rootNodeId: turn.rootNodeId,
        kind,
        status,
        countsForRun: true,
        providerThreadId: turn.providerThread.id,
        providerTurnId: turn.providerTurn.id,
        nativeItemRef: this.strongRef(nativeItemId),
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt,
        completedAt,
      },
    };
  }

  private makeReasoningItemEvent(
    turn: ActivePikeTurnContext,
    reasoning: NonNullable<ActivePikeTurnContext["activeReasoning"]>,
    status: OrchestrationV2TurnItem["status"],
    streaming: boolean,
    updatedAt: DateTime.Utc,
    completedAt: DateTime.Utc | null,
  ): ProviderAdapter.ProviderAdapterEvent {
    return {
      type: "turn_item.updated",
      driver: this.driver,
      turnItem: {
        id: reasoning.itemId,
        threadId: turn.threadId,
        runId: turn.runId,
        nodeId: reasoning.nodeId,
        providerThreadId: turn.providerThread.id,
        providerTurnId: turn.providerTurn.id,
        nativeItemRef: this.strongRef(reasoning.nativeItemId),
        parentItemId: null,
        ordinal: reasoning.ordinal,
        status,
        title: "Thinking",
        startedAt: reasoning.startedAt,
        completedAt,
        updatedAt,
        type: "reasoning",
        text: reasoning.text,
        streaming,
      },
    };
  }

  private makeAssistantMessageEvent(
    turn: ActivePikeTurnContext,
    assistant: NonNullable<ActivePikeTurnContext["activeAssistant"]>,
    streaming: boolean,
    updatedAt: DateTime.Utc,
  ): ProviderAdapter.ProviderAdapterEvent {
    const message: OrchestrationV2ConversationMessage = {
      id: assistant.messageId,
      threadId: turn.threadId,
      runId: turn.runId,
      nodeId: assistant.nodeId,
      role: "assistant",
      text: assistant.text,
      attachments: [],
      streaming,
      createdBy: "agent",
      creationSource: "provider",
      createdAt: assistant.startedAt,
      updatedAt,
    };
    return {
      type: "message.updated",
      driver: this.driver,
      message,
    };
  }

  private makeAssistantItemEvent(
    turn: ActivePikeTurnContext,
    assistant: NonNullable<ActivePikeTurnContext["activeAssistant"]>,
    status: OrchestrationV2TurnItem["status"],
    streaming: boolean,
    updatedAt: DateTime.Utc,
    completedAt: DateTime.Utc | null,
  ): ProviderAdapter.ProviderAdapterEvent {
    return {
      type: "turn_item.updated",
      driver: this.driver,
      turnItem: {
        id: assistant.itemId,
        threadId: turn.threadId,
        runId: turn.runId,
        nodeId: assistant.nodeId,
        providerThreadId: turn.providerThread.id,
        providerTurnId: turn.providerTurn.id,
        nativeItemRef: this.strongRef(assistant.nativeItemId),
        parentItemId: null,
        ordinal: assistant.ordinal,
        status,
        title: null,
        startedAt: assistant.startedAt,
        completedAt,
        updatedAt,
        type: "assistant_message",
        messageId: assistant.messageId,
        text: assistant.text,
        streaming,
      },
    };
  }

  private makeToolItemEvent(
    turn: ActivePikeTurnContext,
    tool: StreamingToolState,
    status: OrchestrationV2TurnItem["status"],
    updatedAt: DateTime.Utc,
    completedAt: DateTime.Utc | null,
    record?: PikeConversationRecordWire,
  ): ProviderAdapter.ProviderAdapterEvent {
    const base = {
      id: tool.itemId,
      threadId: turn.threadId,
      runId: turn.runId,
      nodeId: tool.nodeId,
      providerThreadId: turn.providerThread.id,
      providerTurnId: turn.providerTurn.id,
      nativeItemRef: this.strongRef(tool.toolCallId),
      parentItemId: null,
      ordinal: tool.ordinal,
      status,
      title: tool.toolName,
      startedAt: tool.startedAt,
      completedAt,
      updatedAt,
    } as const;

    const parsedArgs = tryParseJsonObject(tool.argumentsJson);
    const parsedDetails = record?.details_json
      ? tryParseJsonObject(record.details_json)
      : undefined;

    if (tool.toolName === "bash") {
      const command =
        typeof parsedArgs?.["command"] === "string" ? parsedArgs["command"] : tool.argumentsJson;
      const rawExitCode = parsedDetails?.["exit_code"];
      const exitCode =
        typeof rawExitCode === "number" && Number.isInteger(rawExitCode) ? rawExitCode : undefined;
      return {
        type: "turn_item.updated",
        driver: this.driver,
        turnItem: {
          ...base,
          type: "command_execution",
          input: command,
          ...(tool.output.length > 0 ? { output: tool.output } : {}),
          ...(exitCode !== undefined ? { exitCode } : {}),
        },
      };
    }

    if (tool.toolName === "edit" || tool.toolName === "write") {
      const filePath =
        typeof parsedArgs?.["path"] === "string" && parsedArgs["path"].trim().length > 0
          ? parsedArgs["path"].trim()
          : tool.toolName;
      let oldStr: string | undefined;
      let newStr: string | undefined;
      if (tool.toolName === "edit") {
        if (typeof parsedArgs?.["old_text"] === "string") {
          oldStr = parsedArgs["old_text"];
        } else if (typeof parsedArgs?.["oldText"] === "string") {
          oldStr = parsedArgs["oldText"];
        }
        if (typeof parsedArgs?.["new_text"] === "string") {
          newStr = parsedArgs["new_text"];
        } else if (typeof parsedArgs?.["newText"] === "string") {
          newStr = parsedArgs["newText"];
        }
        if (oldStr === undefined && newStr === undefined && Array.isArray(parsedArgs?.["edits"])) {
          const edits = parsedArgs["edits"];
          if (edits.length === 1 && typeof edits[0] === "object" && edits[0] !== null) {
            const firstEdit = edits[0] as Record<string, unknown>;
            if (typeof firstEdit["old_text"] === "string") {
              oldStr = firstEdit["old_text"];
            } else if (typeof firstEdit["oldText"] === "string") {
              oldStr = firstEdit["oldText"];
            }
            if (typeof firstEdit["new_text"] === "string") {
              newStr = firstEdit["new_text"];
            } else if (typeof firstEdit["newText"] === "string") {
              newStr = firstEdit["newText"];
            }
          }
        }
      } else if (typeof parsedArgs?.["content"] === "string") {
        newStr = parsedArgs["content"];
      }
      const diffStr =
        typeof parsedDetails?.["diff"] === "string" && parsedDetails["diff"].length > 0
          ? parsedDetails["diff"]
          : undefined;
      return {
        type: "turn_item.updated",
        driver: this.driver,
        turnItem: {
          ...base,
          type: "file_change",
          fileName: filePath,
          ...(tool.toolName === "edit" ? { operation: "edit" as const } : {}),
          ...(diffStr !== undefined ? { diffStr } : {}),
          ...(oldStr !== undefined ? { oldStr } : {}),
          ...(newStr !== undefined ? { newStr } : {}),
        },
      };
    }

    if (tool.toolName === "edit_many" && Array.isArray(parsedArgs?.["files"])) {
      const changes: Array<OrchestrationV2FileChangeDetail> = [];
      for (const rawEntry of parsedArgs["files"]) {
        if (typeof rawEntry !== "object" || rawEntry === null) continue;
        const entry = rawEntry as Record<string, unknown>;
        const pathValue = typeof entry["path"] === "string" ? entry["path"].trim() : "";
        if (pathValue.length === 0) continue;
        const hasContent = typeof entry["content"] === "string";
        changes.push({
          operation: hasContent ? "create" : "edit",
          path: pathValue,
        });
      }
      if (changes.length > 0) {
        return {
          type: "turn_item.updated",
          driver: this.driver,
          turnItem: {
            ...base,
            type: "file_change",
            fileName: changes[0]!.path,
            changes,
          },
        };
      }
    }

    if (tool.toolName === "find" || tool.toolName === "grep") {
      const pattern =
        typeof parsedArgs?.["pattern"] === "string" ? parsedArgs["pattern"] : undefined;
      return {
        type: "turn_item.updated",
        driver: this.driver,
        turnItem: {
          ...base,
          type: "file_search",
          ...(pattern !== undefined ? { pattern } : {}),
        },
      };
    }

    return {
      type: "turn_item.updated",
      driver: this.driver,
      turnItem: {
        ...base,
        type: "dynamic_tool",
        toolName: tool.toolName,
        input: parsedArgs ?? tool.argumentsJson,
        ...(tool.output.length > 0 ? { output: tool.output } : {}),
      },
    };
  }
}

const decodeConversationRecordOption = Schema.decodeUnknownOption(PikeConversationRecordWire);

function parseRecordTimestamp(
  record: PikeConversationRecordWire,
  fallback: DateTime.Utc,
): DateTime.Utc {
  const ts = record.timestamp?.trim();
  if (ts && ts.length > 0 && ts !== "<TIMESTAMP>") {
    const parsed = DateTime.make(ts);
    if (parsed._tag === "Some") {
      return parsed.value;
    }
  }
  if (
    record.timestamp_ms !== undefined &&
    Number.isFinite(record.timestamp_ms) &&
    record.timestamp_ms > 0
  ) {
    return DateTime.makeUnsafe(Math.trunc(record.timestamp_ms));
  }
  return fallback;
}

function extractAssistantBlockText(
  blocks: ReadonlyArray<unknown> | undefined,
  types: ReadonlySet<string>,
): string {
  if (!blocks || blocks.length === 0) return "";
  const parts: Array<string> = [];
  for (const block of blocks) {
    if (typeof block !== "object" || block === null) continue;
    const obj = block as Record<string, unknown>;
    const blockType = typeof obj["type"] === "string" ? obj["type"] : "";
    if (!types.has(blockType)) continue;
    const text =
      typeof obj["text"] === "string"
        ? obj["text"]
        : typeof obj["thinking"] === "string"
          ? obj["thinking"]
          : "";
    if (text.length > 0) parts.push(text);
  }
  return parts.join("\n");
}

function formatContextHandoffText(record: PikeConversationRecordWire): string {
  const sections: Array<string> = [];
  const context = record.context?.trim();
  if (context && context.length > 0) {
    sections.push(context);
  }
  const messages = record.messages ?? [];
  if (messages.length > 0) {
    const lines = messages
      .map((msg) => {
        const text = msg.text.trim();
        return text.length > 0 ? `${msg.role}: ${text}` : "";
      })
      .filter((line) => line.length > 0);
    if (lines.length > 0) {
      sections.push(lines.join("\n"));
    }
  }
  return sections.join("\n\n");
}

function mapSnapshotPendingInteractions(input: {
  readonly snapshot: PikeReadModelSnapshotWire;
  readonly providerSessionId: ProviderSessionId;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly driver: ProviderDriverKind;
  readonly existingRequestIdByInteractionId?: ReadonlyMap<string, string>;
  readonly now: DateTime.Utc;
}): ReadonlyArray<OrchestrationV2RuntimeRequest> {
  const requests: Array<OrchestrationV2RuntimeRequest> = [];
  for (let index = 0; index < input.snapshot.pending_interactions.length; index += 1) {
    const raw = input.snapshot.pending_interactions[index];
    if (typeof raw !== "object" || raw === null) continue;
    const obj = raw as Record<string, unknown>;
    const kind = typeof obj["kind"] === "string" ? obj["kind"] : "";
    const interactionId =
      typeof obj["interaction_id"] === "string" && obj["interaction_id"].trim().length > 0
        ? obj["interaction_id"].trim()
        : `pending-${index + 1}`;
    const payload =
      typeof obj["payload"] === "object" && obj["payload"] !== null
        ? (obj["payload"] as Record<string, unknown>)
        : {};
    const existingId = input.existingRequestIdByInteractionId?.get(interactionId);
    const requestId = RuntimeRequestId.make(existingId ?? `${input.driver}:req:${interactionId}`);

    if (kind === "tool_approval") {
      const parsed = decodePikeToolApprovalPayload(payload);
      if (parsed._tag === "None") continue;
      const described = describeToolApproval(parsed.value);
      const nodeId = input.idAllocator.derive.approvalNode({ requestId });
      requests.push({
        id: requestId,
        nodeId,
        providerTurnId: null,
        nativeRequestRef: {
          driver: input.driver,
          nativeId: interactionId,
          strength: "strong",
        },
        kind: described.requestKind,
        status: "pending",
        responseCapability: {
          type: "live",
          providerSessionId: input.providerSessionId,
          supportsFeedback: true,
        },
        createdAt: input.now,
        resolvedAt: null,
      });
    } else if (kind === "mcp_elicitation") {
      const parsed = decodePikeMcpElicitationPayload(payload);
      if (parsed._tag === "None") continue;
      const nodeId = input.idAllocator.derive.approvalNode({ requestId });
      requests.push({
        id: requestId,
        nodeId,
        providerTurnId: null,
        nativeRequestRef: {
          driver: input.driver,
          nativeId: interactionId,
          strength: "strong",
        },
        kind: "mcp-elicitation",
        status: "pending",
        responseCapability: {
          type: "live",
          providerSessionId: input.providerSessionId,
        },
        createdAt: input.now,
        resolvedAt: null,
      });
    }
  }
  return requests;
}

export function projectPikeThreadSnapshot(input: {
  readonly snapshot: PikeReadModelSnapshotWire;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly fallbackThreadId: ThreadId;
  readonly providerSessionId: ProviderSessionId;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly driver: ProviderDriverKind;
  readonly existingRequestIdByInteractionId?: ReadonlyMap<string, string>;
  readonly now: DateTime.Utc;
}): ProviderAdapter.ProviderAdapterThreadSnapshot {
  const threadId = input.providerThread.appThreadId ?? input.fallbackThreadId;
  const decodedRecords: Array<PikeConversationRecordWire> = [];
  for (const raw of input.snapshot.records) {
    const decoded = decodeConversationRecordOption(raw);
    if (decoded._tag === "Some") {
      decodedRecords.push(decoded.value);
    }
  }

  let activeBranchRecords: ReadonlyArray<PikeConversationRecordWire>;
  if (input.snapshot.lineage.length > 0) {
    const byId = new Map<string, PikeConversationRecordWire>();
    for (const rec of decodedRecords) {
      if (rec.id && rec.id.trim().length > 0) {
        byId.set(rec.id.trim(), rec);
      }
    }
    activeBranchRecords = input.snapshot.lineage
      .map((id) => byId.get(id.trim()))
      .filter((rec): rec is PikeConversationRecordWire => rec !== undefined);
  } else if (input.snapshot.active_cursor.trim().length === 0) {
    activeBranchRecords = [];
  } else {
    activeBranchRecords = decodedRecords;
  }

  const messages: Array<OrchestrationV2ConversationMessage> = [];
  const reasoningMessageIds: Array<MessageId> = [];
  const handoffRecordIds: Array<string> = [];
  const compactionRecordIds: Array<string> = [];

  for (let index = 0; index < activeBranchRecords.length; index += 1) {
    const record = activeBranchRecords[index]!;
    const recordId = record.id?.trim() || `${record.type}:${index}`;
    const createdAt = parseRecordTimestamp(record, input.now);

    if (record.type === "user") {
      const text = record.text ?? "";
      if (text.trim().length === 0) continue;
      const id = input.idAllocator.derive.messageFromProviderItem({
        driver: input.driver,
        nativeItemId: `${recordId}:user`,
      });
      messages.push({
        id,
        threadId,
        runId: null,
        nodeId: null,
        role: "user",
        text,
        attachments: [],
        streaming: false,
        createdBy: "user",
        creationSource: "provider",
        createdAt,
        updatedAt: createdAt,
      });
    } else if (record.type === "assistant") {
      const reasoning =
        record.reasoning?.trim() ||
        extractAssistantBlockText(
          record.blocks ?? record.content_blocks,
          new Set(["thinking", "reasoning"]),
        ).trim();
      if (reasoning.length > 0) {
        const reasoningId = input.idAllocator.derive.messageFromProviderItem({
          driver: input.driver,
          nativeItemId: `${recordId}:reasoning`,
        });
        reasoningMessageIds.push(reasoningId);
        messages.push({
          id: reasoningId,
          threadId,
          runId: null,
          nodeId: null,
          role: "assistant",
          text: reasoning,
          attachments: [],
          streaming: false,
          createdBy: "agent",
          creationSource: "provider",
          createdAt,
          updatedAt: createdAt,
        });
      }

      const text =
        (record.text && record.text.trim().length > 0 ? record.text : "") ||
        extractAssistantBlockText(record.blocks ?? record.content_blocks, new Set(["text"]));
      if (text.trim().length > 0) {
        const assistantId = input.idAllocator.derive.messageFromProviderItem({
          driver: input.driver,
          nativeItemId: `${recordId}:assistant`,
        });
        messages.push({
          id: assistantId,
          threadId,
          runId: null,
          nodeId: null,
          role: "assistant",
          text,
          attachments: [],
          streaming: false,
          createdBy: "agent",
          creationSource: "provider",
          createdAt,
          updatedAt: createdAt,
        });
      }
    } else if (record.type === "context_handoff") {
      handoffRecordIds.push(record.handoff_id?.trim() || recordId);
      const handoffText = formatContextHandoffText(record);
      if (handoffText.trim().length > 0) {
        const handoffMsgId = input.idAllocator.derive.messageFromProviderItem({
          driver: input.driver,
          nativeItemId: `${recordId}:context_handoff`,
        });
        messages.push({
          id: handoffMsgId,
          threadId,
          runId: null,
          nodeId: null,
          role: "system",
          text: handoffText,
          attachments: [],
          streaming: false,
          createdBy: "system",
          creationSource: "provider",
          createdAt,
          updatedAt: createdAt,
        });
      }
    } else if (record.type === "compaction" || record.type === "compaction_boundary") {
      compactionRecordIds.push(recordId);
      const summary = record.summary?.trim() ?? "";
      if (summary.length > 0) {
        const compactionMsgId = input.idAllocator.derive.messageFromProviderItem({
          driver: input.driver,
          nativeItemId: `${recordId}:compaction`,
        });
        messages.push({
          id: compactionMsgId,
          threadId,
          runId: null,
          nodeId: null,
          role: "system",
          text: summary,
          attachments: [],
          streaming: false,
          createdBy: "system",
          creationSource: "provider",
          createdAt,
          updatedAt: createdAt,
        });
      }
    }
  }

  const runtimeRequests = mapSnapshotPendingInteractions({
    snapshot: input.snapshot,
    providerSessionId: input.providerSessionId,
    idAllocator: input.idAllocator,
    driver: input.driver,
    ...(input.existingRequestIdByInteractionId !== undefined
      ? { existingRequestIdByInteractionId: input.existingRequestIdByInteractionId }
      : {}),
    now: input.now,
  });

  const activeCursor = input.snapshot.active_cursor.trim();
  const updatedProviderThread: OrchestrationV2ProviderThread = {
    ...input.providerThread,
    nativeConversationHeadRef:
      activeCursor.length > 0
        ? {
            driver: input.driver,
            nativeId: activeCursor,
            strength: "strong",
          }
        : null,
    updatedAt: input.now,
  };

  return {
    providerThread: updatedProviderThread,
    messages,
    reasoningMessageIds,
    runtimeRequests,
    providerPayload: {
      revision: input.snapshot.revision,
      activeCursor,
      hasCommittedGenesis: input.snapshot.has_committed_genesis,
      handoffRecordIds,
      compactionRecordIds,
    },
  };
}
