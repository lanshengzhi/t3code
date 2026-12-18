import * as Schema from "effect/Schema";

export const PIKE_SUPPORTED_PROTOCOL_VERSION = 1;

export const PikeProbePromptCacheWire = Schema.Struct({
  short_ttl_seconds: Schema.optional(Schema.Number),
  long_ttl_seconds: Schema.optional(Schema.Number),
});
export type PikeProbePromptCacheWire = typeof PikeProbePromptCacheWire.Type;

export const PikeProbePricingWire = Schema.Struct({
  input_per_million: Schema.Number,
  output_per_million: Schema.Number,
  cache_read_per_million: Schema.Number,
  cache_write_per_million: Schema.Number,
  cache_write_1h_per_million: Schema.optional(Schema.Number),
});
export type PikeProbePricingWire = typeof PikeProbePricingWire.Type;

export const PikeProbeModelWire = Schema.Struct({
  key: Schema.String,
  id: Schema.String,
  name: Schema.String,
  provider: Schema.String,
  protocol: Schema.String,
  kind: Schema.String,
  context_window: Schema.Number,
  max_output_tokens: Schema.Number,
  supports_reasoning: Schema.Boolean,
  reasoning_levels: Schema.Array(Schema.String),
  input_modalities: Schema.Array(Schema.String),
  prompt_cache: Schema.optional(PikeProbePromptCacheWire),
  pricing: Schema.optional(PikeProbePricingWire),
  provenance: Schema.String,
  context_window_provenance: Schema.String,
  pricing_provenance: Schema.String,
  reasoning_provenance: Schema.String,
});
export type PikeProbeModelWire = typeof PikeProbeModelWire.Type;

export const PikeProbeProviderWire = Schema.Struct({
  name: Schema.String,
  protocol: Schema.String,
  base_url: Schema.String,
  endpoint_url: Schema.String,
  is_preset: Schema.Boolean,
  configured: Schema.Boolean,
  ready: Schema.Boolean,
  has_stored_key: Schema.Boolean,
  auth_source: Schema.String,
  missing_reason: Schema.optional(Schema.String),
  model_count: Schema.Number,
  has_cache: Schema.Boolean,
  cache_stale: Schema.Boolean,
  cache_fetched_at_unix_sec: Schema.Number,
});
export type PikeProbeProviderWire = typeof PikeProbeProviderWire.Type;

export const PikeProbeDiagnosticWire = Schema.Struct({
  severity: Schema.String,
  code: Schema.String,
  scope: Schema.String,
  path: Schema.optional(Schema.String),
  message: Schema.String,
});
export type PikeProbeDiagnosticWire = typeof PikeProbeDiagnosticWire.Type;

export const PikeProbeProjectTrustWire = Schema.Struct({
  state: Schema.String,
  trusted: Schema.Boolean,
  saved_decision: Schema.String,
  has_trust_requiring_resources: Schema.Boolean,
  detected_local_resources: Schema.Array(Schema.String),
  matched_trust_path: Schema.optional(Schema.String),
});
export type PikeProbeProjectTrustWire = typeof PikeProbeProjectTrustWire.Type;

export const PikeProbeSkillWire = Schema.Struct({
  name: Schema.String,
  description: Schema.String,
  display_name: Schema.optional(Schema.String),
  short_description: Schema.optional(Schema.String),
  file_path: Schema.String,
  scope: Schema.String,
  disable_model_invocation: Schema.Boolean,
  user_invocable: Schema.optional(Schema.Boolean),
});
export type PikeProbeSkillWire = typeof PikeProbeSkillWire.Type;

export const PikeProbeSlashCommandWire = Schema.Struct({
  name: Schema.String,
  description: Schema.String,
  input_hint: Schema.optional(Schema.String),
  source: Schema.String,
  scope: Schema.optional(Schema.String),
  file_path: Schema.optional(Schema.String),
});
export type PikeProbeSlashCommandWire = typeof PikeProbeSlashCommandWire.Type;

export const PikeProbeWorkspaceWire = Schema.Struct({
  cwd: Schema.String,
  project_trust: PikeProbeProjectTrustWire,
  project_config_loaded: Schema.Boolean,
  default_model: Schema.optional(Schema.String),
  enabled_models: Schema.Array(Schema.String),
  default_codemode: Schema.String,
  skills: Schema.Array(PikeProbeSkillWire),
  slash_commands: Schema.Array(PikeProbeSlashCommandWire),
  workspace_models: Schema.optional(Schema.Array(PikeProbeModelWire)),
  diagnostics: Schema.Array(PikeProbeDiagnosticWire),
});
export type PikeProbeWorkspaceWire = typeof PikeProbeWorkspaceWire.Type;

export const PikeProbeResultWire = Schema.Struct({
  pike_version: Schema.String,
  protocol_version: Schema.Number,
  capabilities: Schema.Array(Schema.String),
  config_dir: Schema.String,
  data_dir: Schema.String,
  state_dir: Schema.String,
  offline: Schema.Boolean,
  refreshed: Schema.Boolean,
  default_model: Schema.optional(Schema.String),
  enabled_models: Schema.Array(Schema.String),
  default_codemode: Schema.String,
  default_thinking: Schema.optional(Schema.String),
  cache_retention: Schema.String,
  prompt_cache_scope: Schema.String,
  default_project_trust: Schema.String,
  providers: Schema.Array(PikeProbeProviderWire),
  models: Schema.Array(PikeProbeModelWire),
  diagnostics: Schema.Array(PikeProbeDiagnosticWire),
  workspace: Schema.optional(PikeProbeWorkspaceWire),
});
export type PikeProbeResultWire = typeof PikeProbeResultWire.Type;

const PikeDaemonSuccessResponse = <Data extends Schema.Top>(command: string, data: Data) =>
  Schema.Struct({
    id: Schema.optional(Schema.String),
    type: Schema.Literal("response"),
    command: Schema.Literal(command),
    success: Schema.Literal(true),
    data,
  });

const PikeDaemonErrorResponse = Schema.Struct({
  id: Schema.optional(Schema.String),
  type: Schema.Literal("response"),
  command: Schema.String,
  success: Schema.Literal(false),
  error_code: Schema.optional(Schema.String),
  error: Schema.String,
});

const PikeDaemonProbeEnvelope = Schema.Union([
  PikeDaemonSuccessResponse("daemon_probe", PikeProbeResultWire),
  PikeDaemonErrorResponse,
]);

const PikeDaemonWorkspaceEnvelope = Schema.Union([
  PikeDaemonSuccessResponse("daemon_workspace_snapshot", PikeProbeWorkspaceWire),
  PikeDaemonErrorResponse,
]);

const decodeProbeResultFromJsonString = Schema.decodeSync(
  Schema.fromJsonString(PikeProbeResultWire),
);
const decodeDaemonProbeEnvelope = Schema.decodeUnknownSync(PikeDaemonProbeEnvelope);
const decodeDaemonWorkspaceEnvelope = Schema.decodeUnknownSync(PikeDaemonWorkspaceEnvelope);

export function decodePikeProbeResultJson(rawJson: string): PikeProbeResultWire {
  return decodeProbeResultFromJsonString(rawJson);
}

export function decodePikeDaemonProbeResponse(frame: unknown): PikeProbeResultWire {
  const decoded = decodeDaemonProbeEnvelope(frame);
  if (!decoded.success) {
    throw new Error(
      `Pike daemon_probe failed${decoded.error_code ? ` (${decoded.error_code})` : ""}: ${decoded.error}`,
    );
  }
  return decoded.data;
}

export function decodePikeDaemonWorkspaceResponse(frame: unknown): PikeProbeWorkspaceWire {
  const decoded = decodeDaemonWorkspaceEnvelope(frame);
  if (!decoded.success) {
    throw new Error(
      `Pike daemon_workspace_snapshot failed${decoded.error_code ? ` (${decoded.error_code})` : ""}: ${decoded.error}`,
    );
  }
  return decoded.data;
}
