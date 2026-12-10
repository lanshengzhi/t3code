import {
  PositiveInt,
  TrimmedNonEmptyString,
  isRuntimeModeAbove,
  type OrchestrationV2UserInputQuestion,
  type ProviderApprovalDecision,
  type ProviderApprovalOption,
  type ProviderRequestKind,
  type RuntimeMode,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Schema from "effect/Schema";

import type { PikeProjectTrustPolicySetting } from "../settings.ts";
import {
  PikeStructuredQuestionPayloadWire,
  type PikeExecutionPolicySpecWire,
  type PikeMcpServerPolicyRuleWire,
  type PikeReadResourcesWire,
  type PikeToolPolicyRuleWire,
} from "./hostProtocolSchema.ts";

export const PIKE_T3_MCP_SERVER_NAME = "t3-code";

/**
 * Plan-Mode-safe read-only / inspection tools exposed by the built-in `t3-code` MCP server.
 * Mutating `t3-code` tools (e.g. `delegate_task`, `create_threads`, `t3_thread_send`,
 * `t3_project_create`, `pull_request_merge`, `t3_mcp_server_update`) are intentionally omitted
 * so Pike denies them while Plan Mode is active.
 */
export const PIKE_T3_PLAN_MODE_ALLOWED_TOOLS: ReadonlyArray<string> = [
  "ci_logs",
  "device_list",
  "device_screenshot",
  "html_preview",
  "list_issues",
  "list_scheduled_tasks",
  "list_thread_issues",
  "list_thread_pull_requests",
  "orchestrator_capabilities",
  "preview_snapshot",
  "preview_status",
  "preview_wait_for",
  "pull_request_list",
  "pull_request_read",
  "read_issue",
  "read_pull_request_guide",
  "t3_background_wait",
  "t3_environment_links",
  "t3_environment_read",
  "t3_mcp_servers_read",
  "t3_preview_list",
  "t3_project_list",
  "t3_project_read",
  "t3_theme_read",
  "t3_thread_list",
  "t3_thread_read",
  "t3_thread_search",
  "t3_thread_wait",
  "t3_worktree_list",
  "t3_worktree_status",
  "task_status",
  "tool_search",
];

function buildT3PlanModeToolRules(): Readonly<Record<string, PikeToolPolicyRuleWire>> {
  const rules: Record<string, PikeToolPolicyRuleWire> = {};
  for (const toolName of PIKE_T3_PLAN_MODE_ALLOWED_TOOLS) {
    rules[toolName] = { allow_in_plan_mode: true };
  }
  return rules;
}

export function resolveProjectTrustOverride(
  policy: PikeProjectTrustPolicySetting,
): boolean | undefined {
  if (policy === "always") return true;
  if (policy === "never") return false;
  return undefined;
}

const decodeJsonUnknown = Schema.decodeSync(Schema.fromJsonString(Schema.Unknown));

function normalizeRootPath(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed.length <= 1) return trimmed;
  return trimmed.replace(/\/+$/, "");
}

function clampRuntimeMode(
  mode: RuntimeMode,
  ceiling: RuntimeMode | undefined,
): "approval-required" | "auto-accept-edits" | "full-access" {
  const effective = isRuntimeModeAbove(mode, ceiling) && ceiling !== undefined ? ceiling : mode;
  // Milestone 1 intentionally omits `"auto"` until Pike has a risk classifier; fail closed.
  if (effective === "auto") {
    return "approval-required";
  }
  return effective;
}

export function buildToolPolicyRule(
  disposition: string,
  allowInPlanMode = false,
): PikeToolPolicyRuleWire {
  if (!allowInPlanMode) {
    return disposition;
  }
  return {
    disposition,
    allow_in_plan_mode: true,
  };
}

export function buildPikeExecutionPolicySpec(
  runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy,
  cwdOverride?: string,
  options?: {
    readonly allowPlanModeExemptions?: boolean;
  },
): PikeExecutionPolicySpecWire {
  const effectiveMode = clampRuntimeMode(runtimePolicy.runtimeMode, runtimePolicy.maxRuntimeMode);
  const preset =
    effectiveMode === "full-access"
      ? ("full_access" as const)
      : effectiveMode === "auto-accept-edits"
        ? ("auto_accept_edits" as const)
        : ("approval_required" as const);

  const normalizedCwd = normalizeRootPath(cwdOverride ?? runtimePolicy.cwd ?? "");
  const extraRoots: Array<string> = [];
  const seenRoots = new Set<string>(normalizedCwd.length > 0 ? [normalizedCwd] : []);
  for (const rawRoot of runtimePolicy.workspace?.extraRoots ?? []) {
    const normalized = normalizeRootPath(rawRoot);
    if (normalized.length === 0 || seenRoots.has(normalized)) continue;
    seenRoots.add(normalized);
    extraRoots.push(normalized);
  }

  const allowPlanModeExemptions = options?.allowPlanModeExemptions !== false;
  const planModeToolRules = allowPlanModeExemptions ? buildT3PlanModeToolRules() : undefined;
  const t3Rule: PikeMcpServerPolicyRuleWire | undefined =
    preset === "approval_required"
      ? {
          read_only: "allow",
          ...(planModeToolRules !== undefined ? { tool_rules: planModeToolRules } : {}),
        }
      : preset === "auto_accept_edits"
        ? {
            read_only: "allow",
            mutating: "allow",
            ...(planModeToolRules !== undefined ? { tool_rules: planModeToolRules } : {}),
          }
        : planModeToolRules !== undefined
          ? { tool_rules: planModeToolRules }
          : undefined;
  const mcpServerRules = t3Rule !== undefined ? { [PIKE_T3_MCP_SERVER_NAME]: t3Rule } : undefined;

  return {
    preset,
    ...(extraRoots.length > 0 ? { extra_roots: extraRoots } : {}),
    ...(mcpServerRules !== undefined ? { mcp_server_rules: mcpServerRules } : {}),
  };
}

export function serializeExecutionPolicyKey(policy: PikeExecutionPolicySpecWire): string {
  return JSON.stringify({
    preset: policy.preset ?? null,
    extra_roots: policy.extra_roots ?? [],
    mcp_server_rules: policy.mcp_server_rules ?? null,
    tool_rules: policy.tool_rules ?? null,
  });
}

// ── Bidirectional Interaction Payload Schemas (ADR-0004 & ADR-0005) ──

export const PikeSessionGrantWire = Schema.Struct({
  kind: Schema.String,
  directory: Schema.optional(Schema.String),
  mcp_server: Schema.optional(Schema.String),
  tool_name: Schema.optional(Schema.String),
  label: Schema.optional(Schema.String),
});
export type PikeSessionGrantWire = typeof PikeSessionGrantWire.Type;

export const PikeToolApprovalPayloadWire = Schema.Struct({
  tool_call_id: Schema.String,
  parent_tool_call_id: Schema.optional(Schema.String),
  tool_name: Schema.String,
  arguments_json: Schema.String,
  category: Schema.String,
  nested_in_codemode: Schema.Boolean,
  unwrapped_tool_call: Schema.Boolean,
  target_paths: Schema.Array(Schema.String),
  outside_root_paths: Schema.Array(Schema.String),
  touches_workspace: Schema.Boolean,
  command: Schema.optional(Schema.String),
  mcp_server: Schema.optional(Schema.String),
  mcp_tool_name: Schema.optional(Schema.String),
  read_only: Schema.Boolean,
  proposed_session_grants: Schema.Array(PikeSessionGrantWire),
  reason: Schema.optional(Schema.String),
});
export type PikeToolApprovalPayloadWire = typeof PikeToolApprovalPayloadWire.Type;

export const PikeMcpElicitationPayloadWire = Schema.Struct({
  server_name: Schema.String,
  tool_call_id: Schema.optional(Schema.String),
  message: Schema.String,
  requested_schema_json: Schema.optional(Schema.String),
  params_json: Schema.optional(Schema.String),
});
export type PikeMcpElicitationPayloadWire = typeof PikeMcpElicitationPayloadWire.Type;

export const PikeMcpAuthRefreshPayloadWire = Schema.Struct({
  server_name: Schema.String,
  http_status: Schema.Number,
});
export type PikeMcpAuthRefreshPayloadWire = typeof PikeMcpAuthRefreshPayloadWire.Type;

export const decodePikeToolApprovalPayload = Schema.decodeUnknownOption(
  PikeToolApprovalPayloadWire,
);
export const decodePikeMcpElicitationPayload = Schema.decodeUnknownOption(
  PikeMcpElicitationPayloadWire,
);
export const decodePikeMcpAuthRefreshPayload = Schema.decodeUnknownOption(
  PikeMcpAuthRefreshPayloadWire,
);
export const decodePikeStructuredQuestionPayload = Schema.decodeUnknownOption(
  PikeStructuredQuestionPayloadWire,
);

export function mapPikeStructuredQuestionsToUserInput(
  payload: PikeStructuredQuestionPayloadWire,
): ReadonlyArray<OrchestrationV2UserInputQuestion> {
  return payload.questions.map((question, questionIndex) => {
    const id = TrimmedNonEmptyString.make(question.id.trim() || `question-${questionIndex + 1}`);
    const header = TrimmedNonEmptyString.make(
      question.header.trim() || question.id.trim() || `Question ${questionIndex + 1}`,
    );
    const prompt = TrimmedNonEmptyString.make(question.question.trim() || header);
    const options = (question.options ?? []).map((opt, optionIndex) => {
      const label = TrimmedNonEmptyString.make(
        opt.label.trim() || opt.value?.trim() || `Option ${optionIndex + 1}`,
      );
      const description = TrimmedNonEmptyString.make(
        opt.description.trim() || opt.label.trim() || `Option ${optionIndex + 1}`,
      );
      return {
        label,
        description,
        ...(opt.value !== undefined ? { value: opt.value } : {}),
        ...(opt.preview !== undefined ? { preview: opt.preview } : {}),
      };
    });
    const minSelections =
      question.min_selections !== undefined &&
      Number.isFinite(question.min_selections) &&
      Math.trunc(question.min_selections) > 0
        ? PositiveInt.make(Math.trunc(question.min_selections))
        : undefined;
    let initialAnswer: string | undefined;
    if (typeof question.initial_answer === "string") {
      initialAnswer = question.initial_answer;
    } else if (Array.isArray(question.initial_answer)) {
      const nonEmpty = question.initial_answer
        .map((entry) => entry.trim())
        .filter((entry) => entry.length > 0);
      if (nonEmpty.length > 0) {
        initialAnswer = nonEmpty.join(", ");
      }
    }
    return {
      id,
      header,
      question: prompt,
      options,
      ...(question.multi_select !== undefined ? { multiSelect: question.multi_select } : {}),
      ...(minSelections !== undefined ? { minSelections } : {}),
      ...(question.allow_custom_answer !== undefined
        ? { allowCustomAnswer: question.allow_custom_answer }
        : {}),
      ...(initialAnswer !== undefined ? { initialAnswer } : {}),
      ...(question.required !== undefined ? { required: question.required } : {}),
    };
  });
}

export function buildStructuredQuestionHostResult(
  payload: PikeStructuredQuestionPayloadWire,
  input: Pick<ProviderAdapter.ProviderAdapterV2RuntimeRequestResponseInput, "decision" | "answers">,
): Record<string, unknown> {
  if (input.decision === "cancel" || input.answers === undefined) {
    return { outcome: "cancelled" };
  }

  const questionById = new Map(payload.questions.map((q) => [q.id, q] as const));
  const answers: Array<Record<string, unknown>> = [];

  for (const [questionId, rawValue] of Object.entries(input.answers)) {
    const question = questionById.get(questionId);
    const options = question?.options ?? [];
    const matchOptionValue = (token: string): string | undefined => {
      const matched = options.find(
        (opt) => (opt.value !== undefined && opt.value === token) || opt.label === token,
      );
      return matched !== undefined ? (matched.value ?? matched.label) : undefined;
    };

    const selectedValues: Array<string> = [];
    let customText: string | undefined;

    if (Array.isArray(rawValue)) {
      for (const entry of rawValue) {
        if (typeof entry !== "string") continue;
        const trimmed = entry.trim();
        if (trimmed.length === 0) continue;
        const matched = matchOptionValue(trimmed);
        if (matched !== undefined) {
          selectedValues.push(matched);
        } else if (options.length === 0 || question?.allow_custom_answer === false) {
          selectedValues.push(trimmed);
        } else {
          customText = customText ? `${customText}, ${trimmed}` : trimmed;
        }
      }
    } else if (typeof rawValue === "string") {
      const trimmed = rawValue.trim();
      if (trimmed.length > 0) {
        const matched = matchOptionValue(trimmed);
        if (matched !== undefined) {
          selectedValues.push(matched);
        } else if (question?.multi_select === true && trimmed.includes(",")) {
          const parts = trimmed
            .split(",")
            .map((part) => part.trim())
            .filter((part) => part.length > 0);
          for (const part of parts) {
            selectedValues.push(matchOptionValue(part) ?? part);
          }
        } else if (options.length > 0 && question?.allow_custom_answer === false) {
          selectedValues.push(trimmed);
        } else {
          customText = trimmed;
        }
      }
    } else if (typeof rawValue === "object" && rawValue !== null) {
      const record = rawValue as Record<string, unknown>;
      const rawSelected = Array.isArray(record["selected_values"])
        ? record["selected_values"]
        : Array.isArray(record["selectedValues"])
          ? record["selectedValues"]
          : [];
      for (const entry of rawSelected) {
        if (typeof entry === "string" && entry.trim().length > 0) {
          selectedValues.push(matchOptionValue(entry.trim()) ?? entry.trim());
        }
      }
      const rawCustom =
        typeof record["custom_text"] === "string"
          ? record["custom_text"]
          : typeof record["customText"] === "string"
            ? record["customText"]
            : undefined;
      if (rawCustom !== undefined && rawCustom.trim().length > 0) {
        customText = rawCustom.trim();
      }
    }

    answers.push({
      question_id: questionId,
      selected_values: selectedValues,
      ...(customText !== undefined ? { custom_text: customText } : {}),
    });
  }

  return {
    outcome: "answered",
    answers,
  };
}

function mapToolApprovalCategoryToRequestKind(category: string): ProviderRequestKind {
  switch (category) {
    case "bash":
      return "command";
    case "read_workspace":
    case "read_outside_workspace":
      return "file-read";
    case "edit_workspace":
    case "edit_outside_workspace":
      return "file-change";
    default:
      return "permission";
  }
}

export function describeToolApproval(payload: PikeToolApprovalPayloadWire): {
  readonly requestKind: ProviderRequestKind;
  readonly title: string;
  readonly prompt: string;
  readonly reason?: string;
  readonly options: ReadonlyArray<ProviderApprovalOption>;
} {
  const requestKind = mapToolApprovalCategoryToRequestKind(payload.category);
  const displayTool =
    payload.mcp_server && payload.mcp_tool_name
      ? `${payload.mcp_server}/${payload.mcp_tool_name}`
      : payload.tool_name;
  const originPrefix = payload.nested_in_codemode
    ? "Codemode nested call: "
    : payload.unwrapped_tool_call
      ? "Deferred MCP call: "
      : "";

  let title: string;
  let detail: string;
  if (payload.command && payload.command.trim().length > 0) {
    title = `${originPrefix}${payload.command.trim()}`;
    detail = `${originPrefix}Run command: ${payload.command.trim()}`;
  } else if (payload.target_paths.length > 0) {
    const joinedPaths = payload.target_paths.join(", ");
    title = `${originPrefix}${displayTool} (${joinedPaths})`;
    detail = `${originPrefix}${displayTool} on ${joinedPaths}`;
  } else {
    title = `${originPrefix}${displayTool}`;
    detail = `${originPrefix}Allow ${displayTool}`;
  }

  const reasonParts: Array<string> = [];
  if (payload.reason && payload.reason.trim().length > 0) {
    reasonParts.push(payload.reason.trim());
  }
  if (payload.outside_root_paths.length > 0) {
    reasonParts.push(`Outside workspace roots: ${payload.outside_root_paths.join(", ")}`);
  }
  const reason = reasonParts.length > 0 ? reasonParts.join(". ") : undefined;

  const firstGrantLabel = payload.proposed_session_grants[0]?.label?.trim();
  const options: Array<ProviderApprovalOption> = [
    { decision: "accept", label: "Allow once" },
    ...(payload.proposed_session_grants.length > 0
      ? [
          {
            decision: "acceptForSession" as const,
            label:
              firstGrantLabel && firstGrantLabel.length > 0
                ? firstGrantLabel
                : "Allow for this session",
          },
        ]
      : []),
    { decision: "decline", label: "Decline" },
    { decision: "cancel", label: "Cancel" },
  ];

  return {
    requestKind,
    title: title.slice(0, 240),
    prompt: detail.slice(0, 2000),
    ...(reason !== undefined ? { reason: reason.slice(0, 1000) } : {}),
    options,
  };
}

export function describeMcpElicitationOptions(): ReadonlyArray<ProviderApprovalOption> {
  return [
    { decision: "accept", label: "Approve" },
    { decision: "decline", label: "Decline" },
    { decision: "cancel", label: "Cancel" },
  ];
}

export function buildToolApprovalHostResult(
  payload: PikeToolApprovalPayloadWire,
  input: Pick<
    ProviderAdapter.ProviderAdapterV2RuntimeRequestResponseInput,
    "decision" | "feedback"
  >,
): Record<string, unknown> {
  const decision: ProviderApprovalDecision = input.decision ?? "cancel";
  switch (decision) {
    case "accept":
      return { decision: "accept" };
    case "acceptForSession":
    case "acceptAlways":
      // Pike v1 intentionally omits accept_always (ADR-0004); downgrade safely to accept_for_session.
      return {
        decision: "accept_for_session",
        ...(payload.proposed_session_grants.length > 0
          ? { session_grants: payload.proposed_session_grants }
          : {}),
      };
    case "decline": {
      const feedback = input.feedback?.trim();
      return {
        decision: "decline",
        ...(feedback && feedback.length > 0 ? { feedback } : {}),
      };
    }
    case "cancel":
      return { decision: "cancel" };
  }
}

export function tryParseJsonObject(raw: string | undefined): Record<string, unknown> | undefined {
  if (!raw || raw.trim().length === 0) return undefined;
  try {
    const parsed = decodeJsonUnknown(raw);
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
    return undefined;
  } catch {
    return undefined;
  }
}

function coerceAnswerValue(
  rawValue: unknown,
  propertySchema: Record<string, unknown> | undefined,
): unknown {
  const schemaType =
    typeof propertySchema?.["type"] === "string" ? propertySchema["type"] : undefined;
  if (schemaType === "boolean") {
    if (typeof rawValue === "boolean") return rawValue;
    if (typeof rawValue === "string") {
      const normalized = rawValue.trim().toLowerCase();
      if (normalized === "true" || normalized === "yes" || normalized === "1") return true;
      if (normalized === "false" || normalized === "no" || normalized === "0") return false;
    }
  }
  if (schemaType === "number" || schemaType === "integer") {
    if (typeof rawValue === "number") return rawValue;
    if (typeof rawValue === "string" && rawValue.trim().length > 0) {
      const num = Number(rawValue);
      if (Number.isFinite(num)) return schemaType === "integer" ? Math.trunc(num) : num;
    }
  }
  return rawValue;
}

export function buildMcpElicitationHostResult(
  payload: PikeMcpElicitationPayloadWire,
  input: Pick<ProviderAdapter.ProviderAdapterV2RuntimeRequestResponseInput, "decision" | "answers">,
): Record<string, unknown> {
  const decision: ProviderApprovalDecision = input.decision ?? "cancel";
  if (decision === "decline") {
    return { action: "decline" };
  }
  if (decision === "cancel") {
    return { action: "cancel" };
  }

  const schema = tryParseJsonObject(payload.requested_schema_json);
  const properties =
    schema &&
    typeof schema["properties"] === "object" &&
    schema["properties"] !== null &&
    !Array.isArray(schema["properties"])
      ? (schema["properties"] as Record<string, Record<string, unknown>>)
      : undefined;
  const required = Array.isArray(schema?.["required"])
    ? (schema["required"].filter(
        (entry): entry is string => typeof entry === "string",
      ) as ReadonlyArray<string>)
    : [];

  const content: Record<string, unknown> = {};

  if (input.answers !== undefined) {
    for (const [key, value] of Object.entries(input.answers)) {
      content[key] = coerceAnswerValue(value, properties?.[key]);
    }
  }

  if (properties !== undefined) {
    for (const [key, propSchema] of Object.entries(properties)) {
      if (Object.hasOwn(content, key)) continue;
      const isRequired = required.includes(key);
      const propType = typeof propSchema?.["type"] === "string" ? propSchema["type"] : undefined;
      if (propType === "boolean" && isRequired) {
        content[key] = true;
        continue;
      }
      if (Array.isArray(propSchema?.["enum"])) {
        const enumValues = propSchema["enum"].filter(
          (entry): entry is string => typeof entry === "string",
        );
        const acceptOption = enumValues.find((val) =>
          /^(?:once|accept|approve|allow|yes)(?:[_\s-]*(?:once|this[_\s-]*time))?$/i.test(
            val.trim(),
          ),
        );
        if (acceptOption !== undefined) {
          content[key] = acceptOption;
          continue;
        }
      }
      if (isRequired && propSchema?.["default"] !== undefined && propSchema["default"] !== null) {
        content[key] = propSchema["default"];
      }
    }
  }

  if (Object.keys(content).length > 0) {
    return {
      action: "accept",
      content_json: JSON.stringify(content),
    };
  }
  return { action: "accept" };
}

export interface PikeProjectTrustNotice {
  readonly key: string;
  readonly title: string;
  readonly message: string;
}

export function formatUndecidedProjectTrustNotice(
  cwd: string,
  resources: PikeReadResourcesWire,
): PikeProjectTrustNotice | undefined {
  if (resources.project_trusted) return undefined;
  if (resources.project_trust_state.trim().toLowerCase() !== "undecided") return undefined;
  const detected = [...resources.detected_local_resources]
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0)
    .sort((a, b) => a.localeCompare(b));
  if (!resources.has_trust_requiring_resources && detected.length === 0) {
    return undefined;
  }
  const key = `${cwd}\u0000${detected.join(",")}`;
  const resourceList = detected.length > 0 ? detected.join(", ") : ".pike/ configuration";
  return {
    key,
    title: "Project trust undecided",
    message: `Workspace project trust is undecided; skipped local Pike resources: ${resourceList}. Adjust Project trust policy in Pike settings or trust this workspace in Pike to load them.`,
  };
}
