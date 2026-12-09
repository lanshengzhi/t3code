import { ProviderDriverKind, type OrchestrationV2ProviderCapabilities } from "@t3tools/contracts";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  type ProviderAdapterDriver,
  type ProviderAdapterDriverCreateInput,
} from "@t3tools/provider-core/server/adapterDriver";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type {
  ProviderSelectionTransitionInput,
  ProviderSelectionTransitionPlan,
} from "@t3tools/provider-core/server/selectionTransition";
import { PikeSettings } from "../settings.ts";

export const PIKE_PROVIDER = ProviderDriverKind.make("pike");
const DEFAULT_PIKE_SETTINGS = Schema.decodeSync(PikeSettings)({});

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

function planPikeSelectionTransition(
  input: ProviderSelectionTransitionInput,
  hasCommittedGenesis: boolean,
): ProviderSelectionTransitionPlan {
  const currentCodemode = getModelSelectionStringOptionValue(input.current, "codemode");
  const targetCodemode = getModelSelectionStringOptionValue(input.target, "codemode");
  if (currentCodemode !== targetCodemode) {
    if (!hasCommittedGenesis) {
      return { type: "restart_session" };
    }
    return {
      type: "reject",
      reason:
        "Codemode cannot change after turn 1 because Pike freezes tool declarations at Session Genesis to preserve prompt KV caching. Start a new thread to change codemode.",
    };
  }
  return { type: "apply_on_next_turn" };
}

export type PikeAdapterV2DriverEnv = never;

export const PikeAdapterV2Driver: ProviderAdapterDriver<PikeSettings, PikeAdapterV2DriverEnv> = {
  driverKind: PIKE_PROVIDER,
  configSchema: PikeSettings,
  defaultConfig: () => DEFAULT_PIKE_SETTINGS,
  create: ({ instanceId }: ProviderAdapterDriverCreateInput<PikeSettings>) =>
    Effect.succeed({
      instanceId,
      driver: PIKE_PROVIDER,
      checksVersionAtHandshake: true,
      getCapabilities: () => Effect.succeed(PIKE_CAPABILITIES_M1),
      planSelectionTransition: (input) => Effect.succeed(planPikeSelectionTransition(input, false)),
      openSession: (input) =>
        Effect.fail(
          new ProviderAdapter.ProviderAdapterOpenSessionError({
            driver: PIKE_PROVIDER,
            providerSessionId: input.providerSessionId,
            cause: new Error(
              "Pike session runtime is not available yet (implemented in Milestone 1 runtime ticket).",
            ),
          }),
        ),
    } satisfies ProviderAdapter.ProviderAdapterV2["Service"]),
};
