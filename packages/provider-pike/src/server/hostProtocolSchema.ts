import * as Schema from "effect/Schema";

import { PIKE_SUPPORTED_PROTOCOL_VERSION } from "./probeSchema.ts";

export const PIKE_HOST_PROTOCOL_VERSION = PIKE_SUPPORTED_PROTOCOL_VERSION;

export const PikeHistoryProjection = Schema.Literals(["full", "active_window", "metadata_only"]);
export type PikeHistoryProjection = typeof PikeHistoryProjection.Type;

export const PikeContextOccupancyWire = Schema.Struct({
  used_tokens: Schema.Number,
  max_tokens: Schema.optional(Schema.Number),
  auto_compact_threshold: Schema.optional(Schema.Number),
  input_tokens: Schema.Number,
  output_tokens: Schema.Number,
  cache_read_tokens: Schema.Number,
  cache_write_tokens: Schema.Number,
  cache_write_1h_tokens: Schema.optional(Schema.Number),
  reasoning_tokens: Schema.optional(Schema.Number),
  prompt_cache_ttl_ms: Schema.optional(Schema.Number),
  prompt_cache_expires_at: Schema.optional(Schema.String),
  updated_at: Schema.optional(Schema.String),
});
export type PikeContextOccupancyWire = typeof PikeContextOccupancyWire.Type;

export const PikeTurnBilledUsageWire = Schema.Struct({
  turn_id: Schema.String,
  input_tokens: Schema.Number,
  output_tokens: Schema.Number,
  cache_read_tokens: Schema.Number,
  cache_write_tokens: Schema.Number,
  cache_write_1h_tokens: Schema.optional(Schema.Number),
  reasoning_tokens: Schema.optional(Schema.Number),
  total_tokens: Schema.Number,
  total_cost_usd: Schema.Number,
  has_known_cost: Schema.Boolean,
  cost_source: Schema.String,
  list_cost_usd: Schema.optional(Schema.Number),
});
export type PikeTurnBilledUsageWire = typeof PikeTurnBilledUsageWire.Type;

export const PikeTurnTelemetryWire = Schema.Struct({
  turn_id: Schema.String,
  context_occupancy: Schema.optional(PikeContextOccupancyWire),
  billed_usage: PikeTurnBilledUsageWire,
});
export type PikeTurnTelemetryWire = typeof PikeTurnTelemetryWire.Type;

export const PikeStreamingToolCallWire = Schema.Struct({
  index: Schema.Number,
  id: Schema.String,
  name: Schema.String,
  arguments_json: Schema.String,
});
export type PikeStreamingToolCallWire = typeof PikeStreamingToolCallWire.Type;

export const PikeActiveToolWire = Schema.Struct({
  tool_call_id: Schema.String,
  tool_name: Schema.String,
  arguments_json: Schema.String,
  running: Schema.Boolean,
  stdout_tail: Schema.optional(Schema.String),
  stderr_tail: Schema.optional(Schema.String),
  progress_json: Schema.optional(Schema.String),
  awaiting_interaction_id: Schema.optional(Schema.String),
});
export type PikeActiveToolWire = typeof PikeActiveToolWire.Type;

export const PikeQueuedPromptWire = Schema.Struct({
  id: Schema.Number,
  delivery: Schema.Literals(["steer", "follow_up"]),
  text: Schema.String,
  synthetic: Schema.Boolean,
  synthetic_kind: Schema.optional(Schema.String),
  image_count: Schema.Number,
});
export type PikeQueuedPromptWire = typeof PikeQueuedPromptWire.Type;

export const PikeMcpServerSnapshotWire = Schema.Struct({
  name: Schema.String,
  scope: Schema.String,
  source_path: Schema.optional(Schema.String),
  override_path: Schema.optional(Schema.String),
  transport: Schema.String,
  enabled: Schema.Boolean,
  exposure: Schema.String,
  status: Schema.String,
  tool_count: Schema.Number,
  tool_names: Schema.Array(Schema.String),
  has_resources: Schema.Boolean,
  summary: Schema.optional(Schema.String),
  error_message: Schema.optional(Schema.String),
  authorization_url: Schema.optional(Schema.String),
});
export type PikeMcpServerSnapshotWire = typeof PikeMcpServerSnapshotWire.Type;

export const PikeTodoListItemWire = Schema.Struct({
  id: Schema.optional(Schema.String),
  text: Schema.String,
  status: Schema.Literals(["pending", "in_progress", "completed"]),
});
export type PikeTodoListItemWire = typeof PikeTodoListItemWire.Type;

export const PikeTodoListWire = Schema.Struct({
  explanation: Schema.optional(Schema.String),
  items: Schema.Array(PikeTodoListItemWire),
});
export type PikeTodoListWire = typeof PikeTodoListWire.Type;

export const PikeProposedPlanWire = Schema.Struct({
  plan_id: Schema.String,
  title: Schema.optional(Schema.String),
  plan_markdown: Schema.String,
  streaming: Schema.Boolean,
});
export type PikeProposedPlanWire = typeof PikeProposedPlanWire.Type;

export const PikeStructuredQuestionOptionWire = Schema.Struct({
  label: Schema.String,
  description: Schema.String,
  value: Schema.optional(Schema.String),
  preview: Schema.optional(Schema.String),
});
export type PikeStructuredQuestionOptionWire = typeof PikeStructuredQuestionOptionWire.Type;

export const PikeStructuredQuestionWire = Schema.Struct({
  id: Schema.String,
  header: Schema.String,
  question: Schema.String,
  options: Schema.optional(Schema.Array(PikeStructuredQuestionOptionWire)),
  multi_select: Schema.optional(Schema.Boolean),
  min_selections: Schema.optional(Schema.Number),
  allow_custom_answer: Schema.optional(Schema.Boolean),
  initial_answer: Schema.optional(Schema.Union([Schema.String, Schema.Array(Schema.String)])),
  required: Schema.optional(Schema.Boolean),
});
export type PikeStructuredQuestionWire = typeof PikeStructuredQuestionWire.Type;

export const PikeStructuredQuestionPayloadWire = Schema.Struct({
  tool_call_id: Schema.optional(Schema.String),
  questions: Schema.Array(PikeStructuredQuestionWire),
});
export type PikeStructuredQuestionPayloadWire = typeof PikeStructuredQuestionPayloadWire.Type;

export const PikeStructuredQuestionAnswerWire = Schema.Struct({
  question_id: Schema.String,
  selected_values: Schema.Array(Schema.String),
  custom_text: Schema.optional(Schema.String),
});
export type PikeStructuredQuestionAnswerWire = typeof PikeStructuredQuestionAnswerWire.Type;

export const PikeStructuredQuestionResolutionWire = Schema.Struct({
  kind: Schema.optional(Schema.Literal("structured_question")),
  outcome: Schema.Literals(["answered", "cancelled"]),
  answers: Schema.optional(Schema.Array(PikeStructuredQuestionAnswerWire)),
});
export type PikeStructuredQuestionResolutionWire = typeof PikeStructuredQuestionResolutionWire.Type;

export const PikeContextHandoffMessageWire = Schema.Struct({
  role: Schema.Literals(["user", "assistant"]),
  text: Schema.String,
});
export type PikeContextHandoffMessageWire = typeof PikeContextHandoffMessageWire.Type;

export const PikeReadResourcesWire = Schema.Struct({
  config_dir: Schema.String,
  project_trusted: Schema.Boolean,
  project_trust_state: Schema.String,
  has_trust_requiring_resources: Schema.Boolean,
  detected_local_resources: Schema.Array(Schema.String),
  enable_skill_commands: Schema.Boolean,
  reload_generation: Schema.Number,
  skills: Schema.Array(Schema.Unknown),
  prompt_templates: Schema.Array(Schema.Unknown),
  diagnostics: Schema.Array(Schema.Unknown),
});
export type PikeReadResourcesWire = typeof PikeReadResourcesWire.Type;

export const PikeReadModelSnapshotWire = Schema.Struct({
  revision: Schema.Number,
  session_id: Schema.String,
  session_timestamp: Schema.String,
  session_locator: Schema.String,
  session_dir: Schema.String,
  cwd: Schema.String,
  parent_session: Schema.optional(Schema.String),
  session_name: Schema.String,
  provider: Schema.String,
  model: Schema.String,
  thinking_level: Schema.String,
  cache_retention: Schema.String,
  prompt_cache_scope: Schema.String,
  steering_mode: Schema.String,
  follow_up_mode: Schema.String,
  auto_compaction_enabled: Schema.Boolean,
  auto_retry_enabled: Schema.Boolean,
  plan_mode: Schema.optional(Schema.Boolean),
  persisted: Schema.Boolean,
  status: Schema.Literals(["idle", "running", "closed"]),
  active_cursor: Schema.String,
  record_count: Schema.optional(Schema.Number),
  retained_turn_ids: Schema.optional(Schema.Array(Schema.String)),
  unsupported_record_count: Schema.Number,
  has_deferred_prefix: Schema.Boolean,
  has_committed_genesis: Schema.Boolean,
  lineage: Schema.Array(Schema.String),
  records: Schema.Array(Schema.Unknown),
  labels: Schema.Array(Schema.Unknown),
  prompt: Schema.String,
  active_turn_id: Schema.String,
  last_turn_id: Schema.String,
  last_prompt_dropped: Schema.Boolean,
  streaming_text: Schema.String,
  streaming_reasoning: Schema.String,
  streaming_tool_calls: Schema.Array(PikeStreamingToolCallWire),
  active_tools: Schema.Array(PikeActiveToolWire),
  active_background_jobs: Schema.Array(Schema.Unknown),
  execution_policy: Schema.Record(Schema.String, Schema.Unknown),
  pending_interactions: Schema.Array(Schema.Unknown),
  recovery: Schema.Record(Schema.String, Schema.Unknown),
  queued_prompts: Schema.Array(PikeQueuedPromptWire),
  prompt_runs: Schema.Number,
  interrupt_requested: Schema.Boolean,
  last_outcome: Schema.String,
  last_error_code: Schema.optional(Schema.String),
  last_error_message: Schema.optional(Schema.String),
  resources: PikeReadResourcesWire,
  mcp_servers: Schema.Array(PikeMcpServerSnapshotWire),
  last_mcp_status: Schema.optional(Schema.String),
  context_occupancy: Schema.optional(PikeContextOccupancyWire),
  turn_telemetry: Schema.optional(PikeTurnTelemetryWire),
  todo_list: Schema.optional(Schema.NullOr(PikeTodoListWire)),
  proposed_plan: Schema.optional(Schema.NullOr(PikeProposedPlanWire)),
  turn_settled: Schema.Boolean,
  quiescent: Schema.Boolean,
});
export type PikeReadModelSnapshotWire = typeof PikeReadModelSnapshotWire.Type;

export const PikeAssistantToolCallRecordWire = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  arguments: Schema.String,
});

export const PikeConversationRecordWire = Schema.Struct({
  type: Schema.String,
  id: Schema.optional(Schema.String),
  parent_id: Schema.optional(Schema.NullOr(Schema.String)),
  timestamp: Schema.optional(Schema.String),
  turn_id: Schema.optional(Schema.String),
  text: Schema.optional(Schema.String),
  reasoning: Schema.optional(Schema.String),
  tool_calls: Schema.optional(Schema.Array(PikeAssistantToolCallRecordWire)),
  provider: Schema.optional(Schema.String),
  model: Schema.optional(Schema.String),
  thinking_level: Schema.optional(Schema.String),
  stop_reason: Schema.optional(Schema.String),
  error_message: Schema.optional(Schema.String),
  tool_call_id: Schema.optional(Schema.String),
  tool_name: Schema.optional(Schema.String),
  arguments_json: Schema.optional(Schema.String),
  success: Schema.optional(Schema.Boolean),
  content: Schema.optional(Schema.String),
  error_code: Schema.optional(Schema.String),
  details_json: Schema.optional(Schema.String),
  raw_byte_size: Schema.optional(Schema.Number),
  usage: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
  blocks: Schema.optional(Schema.Array(Schema.Unknown)),
  content_blocks: Schema.optional(Schema.Array(Schema.Unknown)),
  kind: Schema.optional(Schema.String),
  name: Schema.optional(Schema.String),
  handoff_id: Schema.optional(Schema.String),
  context: Schema.optional(Schema.String),
  messages: Schema.optional(Schema.Array(PikeContextHandoffMessageWire)),
  target_id: Schema.optional(Schema.NullOr(Schema.String)),
  summary: Schema.optional(Schema.String),
  compacted_record_count: Schema.optional(Schema.Number),
  first_kept_record_id: Schema.optional(Schema.String),
  kept_record_count: Schema.optional(Schema.Number),
  tokens_before: Schema.optional(Schema.Number),
  spilled_output_path: Schema.optional(Schema.String),
  timestamp_ms: Schema.optional(Schema.Number),
});
export type PikeConversationRecordWire = typeof PikeConversationRecordWire.Type;

const PromptAdmittedPatch = Schema.Struct({
  kind: Schema.Literal("prompt_admitted"),
  prompt: Schema.String,
  synthetic: Schema.Boolean,
  turn_id: Schema.String,
});

const QueuedPromptsChangedPatch = Schema.Struct({
  kind: Schema.Literal("queued_prompts_changed"),
  prompts: Schema.Array(PikeQueuedPromptWire),
});

const AssistantTextDeltaPatch = Schema.Struct({
  kind: Schema.Literal("assistant_text_delta"),
  text: Schema.String,
});

const AssistantReasoningDeltaPatch = Schema.Struct({
  kind: Schema.Literal("assistant_reasoning_delta"),
  text: Schema.String,
});

const AssistantToolCallDeltaPatch = Schema.Struct({
  kind: Schema.Literal("assistant_tool_call_delta"),
  index: Schema.Number,
  id: Schema.optional(Schema.String),
  name: Schema.optional(Schema.String),
  arguments_delta: Schema.String,
});

const RecordAppendedPatch = Schema.Struct({
  kind: Schema.Literal("record_appended"),
  record_id: Schema.String,
  parent_id: Schema.String,
  timestamp: Schema.String,
  turn_id: Schema.optional(Schema.String),
  record: PikeConversationRecordWire,
});

const ToolStartedPatch = Schema.Struct({
  kind: Schema.Literal("tool_started"),
  tool: PikeActiveToolWire,
});

const ToolOutputDeltaPatch = Schema.Struct({
  kind: Schema.Literal("tool_output_delta"),
  tool_call_id: Schema.String,
  stream: Schema.Literals(["stdout", "stderr"]),
  text: Schema.String,
});

const ToolProgressUpdatedPatch = Schema.Struct({
  kind: Schema.Literal("tool_progress_updated"),
  tool_call_id: Schema.String,
  progress_json: Schema.String,
});

const ToolPhaseChangedPatch = Schema.Struct({
  kind: Schema.Literal("tool_phase_changed"),
  tool_call_id: Schema.String,
  running: Schema.Boolean,
});

const ToolCompletedPatch = Schema.Struct({
  kind: Schema.Literal("tool_completed"),
  tool_call_id: Schema.String,
  record_id: Schema.String,
  parent_id: Schema.String,
  timestamp: Schema.String,
  turn_id: Schema.optional(Schema.String),
  record: PikeConversationRecordWire,
});

const InterruptRequestedPatch = Schema.Struct({
  kind: Schema.Literal("interrupt_requested"),
});

const SessionSettingsChangedPatch = Schema.Struct({
  kind: Schema.Literal("session_settings_changed"),
  provider: Schema.optional(Schema.String),
  model: Schema.optional(Schema.String),
  thinking_level: Schema.optional(Schema.String),
  cache_retention: Schema.optional(Schema.String),
  prompt_cache_scope: Schema.optional(Schema.String),
  steering_mode: Schema.optional(Schema.String),
  follow_up_mode: Schema.optional(Schema.String),
  auto_compaction_enabled: Schema.optional(Schema.Boolean),
  auto_retry_enabled: Schema.optional(Schema.Boolean),
  session_locator: Schema.optional(Schema.String),
});

const RunFinishedPatch = Schema.Struct({
  kind: Schema.Literal("run_finished"),
  outcome: Schema.Literals(["completed", "aborted", "error"]),
  error_code: Schema.optional(Schema.String),
  error_message: Schema.optional(Schema.String),
  finish_reason: Schema.String,
  turn_id: Schema.String,
  prompt_dropped: Schema.Boolean,
});

const TurnTelemetryUpdatedPatch = Schema.Struct({
  kind: Schema.Literal("turn_telemetry_updated"),
  context_occupancy: Schema.optional(PikeContextOccupancyWire),
  turn_telemetry: Schema.optional(PikeTurnTelemetryWire),
});

const McpStateUpdatedPatch = Schema.Struct({
  kind: Schema.Literal("mcp_state_updated"),
  servers: Schema.Array(PikeMcpServerSnapshotWire),
  status_message: Schema.optional(Schema.String),
});

const ExecutionPolicyChangedPatch = Schema.Struct({
  kind: Schema.Literal("execution_policy_changed"),
  policy: Schema.Record(Schema.String, Schema.Unknown),
});

const InteractionOpenedPatch = Schema.Struct({
  kind: Schema.Literal("interaction_opened"),
  interaction: Schema.Record(Schema.String, Schema.Unknown),
});

const InteractionResolvedPatch = Schema.Struct({
  kind: Schema.Literal("interaction_resolved"),
  interaction_id: Schema.String,
  reason: Schema.String,
  resolution: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
});

const ResourcesReloadedPatch = Schema.Struct({
  kind: Schema.Literal("resources_reloaded"),
  resources: PikeReadResourcesWire,
  thinking_level: Schema.optional(Schema.String),
  cache_retention: Schema.optional(Schema.String),
  prompt_cache_scope: Schema.optional(Schema.String),
});

const SessionReplacedPatch = Schema.Struct({
  kind: Schema.Literal("session_replaced"),
  reason: Schema.String,
  session_id: Schema.String,
  session_locator: Schema.String,
  cwd: Schema.String,
  provider: Schema.String,
  model: Schema.String,
  thinking_level: Schema.String,
});

const SessionClosedPatch = Schema.Struct({
  kind: Schema.Literal("session_closed"),
});

const PlanModeChangedPatch = Schema.Struct({
  kind: Schema.Literal("plan_mode_changed"),
  plan_mode: Schema.Boolean,
});

const TodoListUpdatedPatch = Schema.Struct({
  kind: Schema.Literal("todo_list_updated"),
  explanation: Schema.optional(Schema.String),
  items: Schema.Array(PikeTodoListItemWire),
});

const ProposedPlanDeltaPatch = Schema.Struct({
  kind: Schema.Literal("proposed_plan_delta"),
  plan_id: Schema.String,
  title: Schema.optional(Schema.String),
  markdown_delta: Schema.String,
  plan_markdown: Schema.String,
  streaming: Schema.Literal(true),
});

const ProposedPlanCommittedPatch = Schema.Struct({
  kind: Schema.Literal("proposed_plan_committed"),
  plan_id: Schema.String,
  title: Schema.optional(Schema.String),
  plan_markdown: Schema.String,
  streaming: Schema.Literal(false),
});

const CompactionTriggerWire = Schema.Literals(["manual", "proactive", "reactive"]);

const CompactionStartedPatch = Schema.Struct({
  kind: Schema.Literal("compaction_started"),
  reason: Schema.String,
  trigger: Schema.optional(CompactionTriggerWire),
  compaction_attempt: Schema.optional(Schema.Number),
  error_code: Schema.optional(Schema.String),
});

const CompactionCompletedPatch = Schema.Struct({
  kind: Schema.Literal("compaction_completed"),
  status: Schema.Literals(["completed", "noop", "failed"]),
  trigger: CompactionTriggerWire,
  before_tokens: Schema.Number,
  after_tokens: Schema.Number,
  summary: Schema.String,
  compacted_record_count: Schema.Number,
  kept_record_count: Schema.Number,
  first_kept_record_id: Schema.optional(Schema.String),
  error: Schema.optional(Schema.String),
});

const BranchSwitchedPatch = Schema.Struct({
  kind: Schema.Literal("branch_switched"),
  active_cursor: Schema.String,
  lineage: Schema.Array(Schema.String),
  session_name: Schema.optional(Schema.String),
  provider: Schema.optional(Schema.String),
  model: Schema.optional(Schema.String),
  thinking_level: Schema.optional(Schema.String),
  plan_mode: Schema.optional(Schema.Boolean),
  todo_list: Schema.optional(Schema.NullOr(PikeTodoListWire)),
  proposed_plan: Schema.optional(Schema.NullOr(PikeProposedPlanWire)),
  compaction_count: Schema.optional(Schema.Number),
});

// Forward-compatible catch-all for M3–M4 and legacy patches (e.g. background jobs, retry countdown).
const OtherReadModelPatch = Schema.Struct({
  kind: Schema.Literals([
    "background_job_started",
    "background_job_finished",
    "user_bash_output_delta",
    "user_bash_finished",
    "recovery_retry_scheduled",
    "recovery_retry_countdown",
    "recovery_retry_started",
    "compaction_finished",
    "session_history_hydrated",
    "session_exported",
  ]),
});

export const PikeReadModelPatchWire = Schema.Union([
  PromptAdmittedPatch,
  QueuedPromptsChangedPatch,
  AssistantTextDeltaPatch,
  AssistantReasoningDeltaPatch,
  AssistantToolCallDeltaPatch,
  RecordAppendedPatch,
  ToolStartedPatch,
  ToolOutputDeltaPatch,
  ToolProgressUpdatedPatch,
  ToolPhaseChangedPatch,
  ToolCompletedPatch,
  InterruptRequestedPatch,
  SessionSettingsChangedPatch,
  RunFinishedPatch,
  TurnTelemetryUpdatedPatch,
  McpStateUpdatedPatch,
  ExecutionPolicyChangedPatch,
  InteractionOpenedPatch,
  InteractionResolvedPatch,
  ResourcesReloadedPatch,
  SessionReplacedPatch,
  SessionClosedPatch,
  PlanModeChangedPatch,
  TodoListUpdatedPatch,
  ProposedPlanDeltaPatch,
  ProposedPlanCommittedPatch,
  CompactionStartedPatch,
  CompactionCompletedPatch,
  BranchSwitchedPatch,
  OtherReadModelPatch,
]);
export type PikeReadModelPatchWire = typeof PikeReadModelPatchWire.Type;

export const PikeResponseOkFrame = Schema.Struct({
  type: Schema.Literal("response"),
  id: Schema.optional(Schema.String),
  command: Schema.String,
  success: Schema.Literal(true),
  data: Schema.optional(Schema.Unknown),
});
export type PikeResponseOkFrame = typeof PikeResponseOkFrame.Type;

export const PikeResponseErrorFrame = Schema.Struct({
  type: Schema.Literal("response"),
  id: Schema.optional(Schema.String),
  command: Schema.String,
  success: Schema.Literal(false),
  error_code: Schema.optional(Schema.String),
  error: Schema.String,
  data: Schema.optional(Schema.Unknown),
});
export type PikeResponseErrorFrame = typeof PikeResponseErrorFrame.Type;

export const PikeSnapshotEventFrame = Schema.Struct({
  type: Schema.Literal("event"),
  event: Schema.Literal("snapshot"),
  revision: Schema.Number,
  history_projection: PikeHistoryProjection,
  snapshot: PikeReadModelSnapshotWire,
});
export type PikeSnapshotEventFrame = typeof PikeSnapshotEventFrame.Type;

export const PikePatchEventFrame = Schema.Struct({
  type: Schema.Literal("event"),
  event: Schema.Literal("patch"),
  revision: Schema.Number,
  patch: PikeReadModelPatchWire,
});
export type PikePatchEventFrame = typeof PikePatchEventFrame.Type;

export const PikeInteractionCancelledEventFrame = Schema.Struct({
  type: Schema.Literal("event"),
  event: Schema.Literal("interaction_cancelled"),
  request_id: Schema.String,
  interaction_id: Schema.optional(Schema.String),
  kind: Schema.optional(Schema.String),
  reason: Schema.optional(Schema.String),
});
export type PikeInteractionCancelledEventFrame = typeof PikeInteractionCancelledEventFrame.Type;

export const PikeHostRequestFrame = Schema.Struct({
  type: Schema.Literal("host_request"),
  id: Schema.String,
  kind: Schema.String,
  interaction_id: Schema.optional(Schema.String),
  turn_id: Schema.optional(Schema.String),
  tool_call_id: Schema.optional(Schema.String),
  payload: Schema.Record(Schema.String, Schema.Unknown),
});
export type PikeHostRequestFrame = typeof PikeHostRequestFrame.Type;

export const PikeInboundEventFrame = Schema.Union([
  PikeSnapshotEventFrame,
  PikePatchEventFrame,
  PikeInteractionCancelledEventFrame,
  PikeHostRequestFrame,
]);
export type PikeInboundEventFrame = typeof PikeInboundEventFrame.Type;

export const PikeInboundFrame = Schema.Union([
  PikeResponseOkFrame,
  PikeResponseErrorFrame,
  PikeSnapshotEventFrame,
  PikePatchEventFrame,
  PikeInteractionCancelledEventFrame,
  PikeHostRequestFrame,
]);
export type PikeInboundFrame = typeof PikeInboundFrame.Type;

// Response payload schemas for commands
export const PikeInitializeDataWire = Schema.Struct({
  pike_version: Schema.String,
  protocol_version: Schema.Number,
  capabilities: Schema.Array(Schema.String),
});
export type PikeInitializeDataWire = typeof PikeInitializeDataWire.Type;

export const PikeDaemonAttachDataWire = Schema.Struct({
  key: Schema.String,
  session_id: Schema.String,
  session_locator: Schema.String,
  cwd: Schema.String,
  model: Schema.String,
  reused: Schema.Boolean,
  pike_version: Schema.String,
  protocol_version: Schema.Number,
  capabilities: Schema.Array(Schema.String),
  history_projection: PikeHistoryProjection,
  warnings: Schema.optional(Schema.Array(Schema.String)),
});
export type PikeDaemonAttachDataWire = typeof PikeDaemonAttachDataWire.Type;

export const PikeDaemonPingDataWire = Schema.Struct({
  pid: Schema.Number,
  uptime_ms: Schema.Number,
  sessions: Schema.Number,
  clients: Schema.Number,
  requests_handled: Schema.Number,
  socket: Schema.String,
  pike_version: Schema.String,
  protocol_version: Schema.Number,
  capabilities: Schema.Array(Schema.String),
});
export type PikeDaemonPingDataWire = typeof PikeDaemonPingDataWire.Type;

export const PikeSubmitPromptDataWire = Schema.Struct({
  queued: Schema.Boolean,
  turn_id: Schema.optional(Schema.String),
});
export type PikeSubmitPromptDataWire = typeof PikeSubmitPromptDataWire.Type;

export const PikeResumeRunDataWire = Schema.Struct({
  turn_id: Schema.optional(Schema.String),
});
export type PikeResumeRunDataWire = typeof PikeResumeRunDataWire.Type;

export const PikeHasTurnDataWire = Schema.Struct({
  turn_id: Schema.String,
  present: Schema.Boolean,
});
export type PikeHasTurnDataWire = typeof PikeHasTurnDataWire.Type;

export const PikeSwitchModelDataWire = Schema.Struct({
  provider: Schema.String,
  model: Schema.String,
  thinking_level: Schema.String,
});
export type PikeSwitchModelDataWire = typeof PikeSwitchModelDataWire.Type;

export const PikeSetThinkingLevelDataWire = Schema.Struct({
  thinking_level: Schema.String,
});
export type PikeSetThinkingLevelDataWire = typeof PikeSetThinkingLevelDataWire.Type;

export const PikeSetCachePolicyDataWire = Schema.Struct({
  cache_retention: Schema.String,
  prompt_cache_scope: Schema.String,
});
export type PikeSetCachePolicyDataWire = typeof PikeSetCachePolicyDataWire.Type;

export const PikeSetPlanModeDataWire = Schema.Struct({
  plan_mode: Schema.Boolean,
  changed: Schema.Boolean,
});
export type PikeSetPlanModeDataWire = typeof PikeSetPlanModeDataWire.Type;

export const PikeSwitchBranchDataWire = Schema.Struct({
  active_cursor: Schema.String,
});
export type PikeSwitchBranchDataWire = typeof PikeSwitchBranchDataWire.Type;

export const PikeForkSessionDataWire = Schema.Struct({
  session_id: Schema.String,
  session_locator: Schema.String,
  active_cursor: Schema.NullOr(Schema.String),
});
export type PikeForkSessionDataWire = typeof PikeForkSessionDataWire.Type;

export const PikeInjectHistoryDataWire = Schema.Struct({
  record_id: Schema.String,
  deduplicated: Schema.Boolean,
  active_cursor: Schema.String,
});
export type PikeInjectHistoryDataWire = typeof PikeInjectHistoryDataWire.Type;

export const PikeCompactSessionDataWire = Schema.Struct({
  status: Schema.optional(Schema.Literals(["completed", "noop", "failed"])),
  trigger: Schema.optional(CompactionTriggerWire),
  before_tokens: Schema.optional(Schema.Number),
  after_tokens: Schema.optional(Schema.Number),
  summary: Schema.optional(Schema.String),
  compacted_record_count: Schema.optional(Schema.Number),
  kept_record_count: Schema.optional(Schema.Number),
  first_kept_record_id: Schema.optional(Schema.String),
  tokens_before: Schema.optional(Schema.Number),
  estimated_tokens_after: Schema.optional(Schema.Number),
  error: Schema.optional(Schema.String),
});
export type PikeCompactSessionDataWire = typeof PikeCompactSessionDataWire.Type;

export const PikeGetSnapshotDataWire = Schema.Struct({
  revision: Schema.Number,
  history_projection: PikeHistoryProjection,
  snapshot: PikeReadModelSnapshotWire,
});
export type PikeGetSnapshotDataWire = typeof PikeGetSnapshotDataWire.Type;

// Outbound SessionSpec, execution policy, and ephemeral MCP wire interfaces (strictly snake_case)
export interface PikeMcpServerPolicyRuleWire {
  readonly read_only?: string;
  readonly mutating?: string;
  readonly allow_in_plan_mode?: boolean;
  readonly tool_rules?: Readonly<Record<string, PikeToolPolicyRuleWire>>;
}

export type PikeToolPolicyRuleWire =
  | string
  | {
      readonly disposition?: string;
      readonly allow_in_plan_mode?: boolean;
    };

export interface PikeExecutionPolicySpecWire {
  readonly preset?: "full_access" | "auto_accept_edits" | "approval_required";
  readonly read_workspace?: string;
  readonly read_outside_workspace?: string;
  readonly edit_workspace?: string;
  readonly edit_outside_workspace?: string;
  readonly bash?: string;
  readonly mcp_read_only?: string;
  readonly mcp_mutating?: string;
  readonly other_dynamic?: string;
  readonly extra_roots?: ReadonlyArray<string>;
  readonly mcp_server_rules?: Readonly<Record<string, PikeMcpServerPolicyRuleWire>>;
  readonly tool_rules?: Readonly<Record<string, PikeToolPolicyRuleWire>>;
}

export interface PikeMcpServerSpecWire {
  readonly name: string;
  readonly transport: "http" | "stdio";
  readonly url?: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly argv?: ReadonlyArray<string>;
  readonly env?: Readonly<Record<string, string>>;
  readonly cwd?: string;
  readonly enabled?: boolean;
  readonly exposure?: "deferred" | "direct" | "hidden";
  readonly tool_exposure?: Readonly<Record<string, "deferred" | "direct" | "hidden">>;
  readonly description?: string;
  readonly initialize_timeout_ms?: number;
  readonly request_timeout_ms?: number;
}

export interface PikeShellEnvSpecWire {
  readonly env_overrides?: Readonly<Record<string, string>>;
  readonly path_prepend?: ReadonlyArray<string>;
}

export interface PikeMcpReconcileOpWire {
  readonly op: "upsert" | "remove" | "reconnect";
  readonly server_name?: string;
  readonly server?: PikeMcpServerSpecWire;
}

export interface PikeSessionSpecWire {
  readonly session_mode?: "new" | "open" | "in_memory" | "continue";
  readonly session_arg?: string;
  readonly session_id?: string;
  readonly session_dir?: string;
  readonly session_name?: string;
  readonly cwd?: string;
  readonly config_dir?: string;
  readonly provider?: string;
  readonly model?: string;
  readonly thinking?: string;
  readonly cache_retention?: string;
  readonly prompt_cache_scope?: string;
  readonly codemode?: string;
  readonly plan_mode?: boolean;
  readonly background_tasks?: boolean;
  readonly offline?: boolean;
  readonly execution_policy?: PikeExecutionPolicySpecWire;
  readonly allow_interactions?: boolean;
  readonly project_trust_override?: boolean;
  readonly disabled_skills?: ReadonlyArray<string>;
  readonly mcp_mode?: string;
  readonly explicit_mcp_servers?: ReadonlyArray<PikeMcpServerSpecWire>;
  readonly host_instructions?: string;
  readonly host_system_suffix?: string;
  readonly shell_env?: PikeShellEnvSpecWire;
  readonly history_projection?: PikeHistoryProjection;
}

export const decodePikeInboundFrame = Schema.decodeUnknownSync(PikeInboundFrame);
export const decodePikeInitializeData = Schema.decodeUnknownSync(PikeInitializeDataWire);
export const decodePikeDaemonAttachData = Schema.decodeUnknownSync(PikeDaemonAttachDataWire);
export const decodePikeDaemonPingData = Schema.decodeUnknownSync(PikeDaemonPingDataWire);
export const decodePikeSubmitPromptData = Schema.decodeUnknownSync(PikeSubmitPromptDataWire);
export const decodePikeResumeRunData = Schema.decodeUnknownSync(PikeResumeRunDataWire);
export const decodePikeHasTurnData = Schema.decodeUnknownSync(PikeHasTurnDataWire);
export const decodePikeSwitchModelData = Schema.decodeUnknownSync(PikeSwitchModelDataWire);
export const decodePikeSetThinkingLevelData = Schema.decodeUnknownSync(
  PikeSetThinkingLevelDataWire,
);
export const decodePikeSetCachePolicyData = Schema.decodeUnknownSync(PikeSetCachePolicyDataWire);
export const decodePikeSetPlanModeData = Schema.decodeUnknownSync(PikeSetPlanModeDataWire);
export const decodePikeSwitchBranchData = Schema.decodeUnknownSync(PikeSwitchBranchDataWire);
export const decodePikeForkSessionData = Schema.decodeUnknownSync(PikeForkSessionDataWire);
export const decodePikeInjectHistoryData = Schema.decodeUnknownSync(PikeInjectHistoryDataWire);
export const decodePikeCompactSessionData = Schema.decodeUnknownSync(PikeCompactSessionDataWire);
export const decodePikeGetSnapshotData = Schema.decodeUnknownSync(PikeGetSnapshotDataWire);
export const decodePikeStructuredQuestionResolution = Schema.decodeUnknownOption(
  PikeStructuredQuestionResolutionWire,
);

export interface PikeForkSessionParamsInput {
  readonly sourceLocator?: string;
  readonly sourceKey?: string;
  readonly upToTurnId?: string;
  readonly upToEntryId?: string;
  readonly targetCwd?: string;
}

export interface PikeForkSessionResult {
  readonly sessionId: string;
  readonly sessionLocator: string;
  readonly activeCursor: string | null;
}

export function encodeForkSessionParams(
  input?: PikeForkSessionParamsInput,
): Record<string, unknown> {
  const params: Record<string, unknown> = {};
  if (input?.sourceLocator !== undefined) params.source_locator = input.sourceLocator;
  if (input?.sourceKey !== undefined) params.source_key = input.sourceKey;
  if (input?.upToTurnId !== undefined) params.up_to_turn_id = input.upToTurnId;
  if (input?.upToEntryId !== undefined) params.up_to_entry_id = input.upToEntryId;
  if (input?.targetCwd !== undefined) params.target_cwd = input.targetCwd;
  return params;
}

export function decodeForkSessionResult(raw: unknown): PikeForkSessionResult {
  const data = decodePikeForkSessionData(raw);
  return {
    sessionId: data.session_id,
    sessionLocator: data.session_locator,
    activeCursor: data.active_cursor,
  };
}
