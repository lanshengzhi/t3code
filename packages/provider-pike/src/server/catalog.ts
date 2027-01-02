import type {
  ModelCapabilities,
  ProviderOptionChoice,
  ProviderOptionDescriptor,
} from "@t3tools/contracts/model";
import type {
  ServerProviderModel,
  ServerProviderSkill,
  ServerProviderSlashCommand,
  ServerProviderSubProvider,
} from "@t3tools/contracts/server";
import { providerModelsFromSettings } from "@t3tools/provider-core/server/snapshotProbe";
import { createModelCapabilities } from "@t3tools/shared/model";
import * as Equal from "effect/Equal";
import * as Predicate from "effect/Predicate";

import type { PikeSettings } from "../settings.ts";
import type {
  PikeProbeModelWire,
  PikeProbeResultWire,
  PikeProbeSkillWire,
  PikeProbeSlashCommandWire,
  PikeProbeWorkspaceWire,
} from "./probeSchema.ts";

const PIKE_THINKING_LEVELS = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] as const;
export type PikeThinkingLevel = (typeof PIKE_THINKING_LEVELS)[number];

const PIKE_THINKING_LABELS: Readonly<Record<PikeThinkingLevel, string>> = {
  off: "Off",
  minimal: "Minimal",
  low: "Low",
  medium: "Medium",
  high: "High",
  xhigh: "Extra High",
  max: "Max",
};

const PIKE_CODEMODE_VALUES = ["off", "on", "only"] as const;
type PikeCodemodeValue = (typeof PIKE_CODEMODE_VALUES)[number];

const PIKE_CODEMODE_LABELS: Readonly<Record<PikeCodemodeValue, string>> = {
  off: "Off",
  on: "On",
  only: "Only",
};

const PIKE_CACHE_RETENTION_VALUES = ["short", "long", "none"] as const;
type PikeCacheRetentionValue = (typeof PIKE_CACHE_RETENTION_VALUES)[number];

const PIKE_CACHE_RETENTION_LABELS: Readonly<Record<PikeCacheRetentionValue, string>> = {
  short: "Short",
  long: "Long",
  none: "None",
};

const EXPLICIT_CACHE_RETENTION_PROTOCOLS: ReadonlySet<string> = new Set([
  "anthropic_messages",
  "openai_responses",
]);

export const EMPTY_PIKE_MODEL_CAPABILITIES: ModelCapabilities = createModelCapabilities({
  optionDescriptors: [],
});

export interface PikeOptionDefaults {
  readonly defaultCodemode: PikeCodemodeValue;
  readonly defaultThinking: string | undefined;
  readonly defaultCacheRetention: PikeCacheRetentionValue;
}

export function isPikeThinkingLevel(value: string): value is PikeThinkingLevel {
  return PIKE_THINKING_LEVELS.some((level) => level === value);
}

function normalizeCodemode(value: string | undefined): PikeCodemodeValue {
  if (value === "on" || value === "only" || value === "off") {
    return value;
  }
  return "on";
}

function normalizeCacheRetention(value: string | undefined): PikeCacheRetentionValue {
  if (value === "short" || value === "long" || value === "none") {
    return value;
  }
  return "short";
}

function resolvePikeOptionDefaults(
  probe: Pick<PikeProbeResultWire, "default_codemode" | "default_thinking" | "cache_retention">,
  settings: PikeSettings,
  workspaceDefaultCodemode?: string,
): PikeOptionDefaults {
  const defaultCodemode =
    settings.defaultCodemode === "config"
      ? normalizeCodemode(workspaceDefaultCodemode ?? probe.default_codemode)
      : normalizeCodemode(settings.defaultCodemode);
  return {
    defaultCodemode,
    defaultThinking: probe.default_thinking,
    defaultCacheRetention: normalizeCacheRetention(probe.cache_retention),
  };
}

function buildThinkingDescriptor(
  model: PikeProbeModelWire,
  defaultThinking: string | undefined,
): ProviderOptionDescriptor | undefined {
  if (!model.supports_reasoning || model.reasoning_levels.length === 0) {
    return undefined;
  }
  const available = new Set<PikeThinkingLevel>(["off"]);
  for (const rawLevel of model.reasoning_levels) {
    const normalized = rawLevel.trim().toLowerCase();
    if (isPikeThinkingLevel(normalized)) {
      available.add(normalized);
    }
  }
  const ordered = PIKE_THINKING_LEVELS.filter((level) => available.has(level));
  if (ordered.length <= 1) {
    return undefined;
  }
  const normalizedDefault = defaultThinking?.trim().toLowerCase();
  const currentValue: PikeThinkingLevel =
    normalizedDefault && isPikeThinkingLevel(normalizedDefault) && available.has(normalizedDefault)
      ? normalizedDefault
      : "off";
  return {
    id: "thinking",
    label: "Thinking",
    type: "select",
    role: "reasoning",
    currentValue,
    options: ordered.map((level): ProviderOptionChoice => ({
      id: level,
      label: PIKE_THINKING_LABELS[level],
      ...(level === currentValue ? { isDefault: true } : {}),
    })),
  };
}

function buildCodemodeDescriptor(defaultCodemode: PikeCodemodeValue): ProviderOptionDescriptor {
  return {
    id: "codemode",
    label: "Codemode",
    type: "select",
    role: "mode",
    currentValue: defaultCodemode,
    options: PIKE_CODEMODE_VALUES.map((mode): ProviderOptionChoice => ({
      id: mode,
      label: PIKE_CODEMODE_LABELS[mode],
      ...(mode === defaultCodemode ? { isDefault: true } : {}),
    })),
  };
}

function supportsExplicitCacheRetention(model: PikeProbeModelWire): boolean {
  return (
    EXPLICIT_CACHE_RETENTION_PROTOCOLS.has(model.protocol) ||
    model.prompt_cache?.long_ttl_seconds !== undefined
  );
}

function formatTtlDescription(seconds: number | undefined): string | undefined {
  if (seconds === undefined || seconds <= 0) return undefined;
  if (seconds % 3600 === 0) return `${seconds / 3600}h TTL`;
  if (seconds % 60 === 0) return `${seconds / 60}m TTL`;
  return `${seconds}s TTL`;
}

function buildCacheRetentionDescriptor(
  model: PikeProbeModelWire,
  defaultRetention: PikeCacheRetentionValue,
): ProviderOptionDescriptor | undefined {
  if (!supportsExplicitCacheRetention(model)) {
    return undefined;
  }
  const shortDesc = formatTtlDescription(model.prompt_cache?.short_ttl_seconds);
  const longDesc = formatTtlDescription(model.prompt_cache?.long_ttl_seconds);
  return {
    id: "cacheRetention",
    label: "Cache retention",
    type: "select",
    currentValue: defaultRetention,
    options: PIKE_CACHE_RETENTION_VALUES.map((value): ProviderOptionChoice => {
      const description = value === "short" ? shortDesc : value === "long" ? longDesc : undefined;
      return {
        id: value,
        label: PIKE_CACHE_RETENTION_LABELS[value],
        ...(description !== undefined ? { description } : {}),
        ...(value === defaultRetention ? { isDefault: true } : {}),
      };
    }),
  };
}

export function pikeModelCapabilities(
  model: PikeProbeModelWire,
  defaults: PikeOptionDefaults,
): ModelCapabilities {
  const optionDescriptors = [
    buildThinkingDescriptor(model, defaults.defaultThinking),
    buildCodemodeDescriptor(defaults.defaultCodemode),
    buildCacheRetentionDescriptor(model, defaults.defaultCacheRetention),
  ].filter(Predicate.isNotUndefined);

  return optionDescriptors.length === 0
    ? EMPTY_PIKE_MODEL_CAPABILITIES
    : createModelCapabilities({ optionDescriptors });
}

function canonicalModelSlug(model: PikeProbeModelWire): string {
  const trimmedKey = model.key.trim();
  if (trimmedKey.includes("/")) {
    return trimmedKey;
  }
  return `${model.provider.trim()}/${model.id.trim()}`;
}

function mapPikeProbeModels(input: {
  readonly models: ReadonlyArray<PikeProbeModelWire>;
  readonly enabledModels: ReadonlyArray<string>;
  readonly defaultModel: string | undefined;
  readonly defaults: PikeOptionDefaults;
  readonly settings: PikeSettings;
}): ReadonlyArray<ServerProviderModel> {
  const enabledSet =
    input.enabledModels.length > 0
      ? new Set(
          input.enabledModels.map((entry) => entry.trim()).filter((entry) => entry.length > 0),
        )
      : undefined;
  const defaultSlug = input.defaultModel?.trim();
  const seen = new Set<string>();
  const discovered: Array<ServerProviderModel> = [];

  for (const model of input.models) {
    const provider = model.provider.trim();
    const id = model.id.trim();
    if (provider.length === 0 || id.length === 0) continue;
    const slug = canonicalModelSlug(model);
    if (seen.has(slug)) continue;
    if (enabledSet !== undefined && !enabledSet.has(slug)) continue;
    seen.add(slug);
    const name = model.name.trim() || slug;
    discovered.push({
      slug,
      name,
      subProvider: provider,
      isCustom: false,
      ...(defaultSlug !== undefined && slug === defaultSlug ? { isDefault: true } : {}),
      capabilities: pikeModelCapabilities(model, input.defaults),
    });
  }

  return providerModelsFromSettings(
    discovered,
    input.settings.customModels,
    EMPTY_PIKE_MODEL_CAPABILITIES,
  );
}

export function buildPikeModelsAndSubProviders(
  probe: PikeProbeResultWire,
  settings: PikeSettings,
): {
  readonly models: ReadonlyArray<ServerProviderModel>;
  readonly subProviders: ReadonlyArray<ServerProviderSubProvider>;
} {
  const defaults = resolvePikeOptionDefaults(probe, settings);
  const models = mapPikeProbeModels({
    models: probe.models,
    enabledModels: probe.enabled_models,
    defaultModel: probe.default_model,
    defaults,
    settings,
  });

  const subProviders: Array<ServerProviderSubProvider> = [];
  const seenSubProviders = new Set<string>();

  for (const provider of probe.providers) {
    const name = provider.name.trim();
    if (!provider.ready || name.length === 0 || seenSubProviders.has(name)) continue;
    seenSubProviders.add(name);
    subProviders.push({ name });
  }

  for (const model of models) {
    const subProvider = model.subProvider?.trim();
    if (!subProvider || seenSubProviders.has(subProvider)) continue;
    seenSubProviders.add(subProvider);
    subProviders.push({ name: subProvider });
  }

  for (const provider of probe.providers) {
    const name = provider.name.trim();
    if (provider.ready || !provider.configured || name.length === 0 || seenSubProviders.has(name)) {
      continue;
    }
    seenSubProviders.add(name);
    const reason = provider.missing_reason?.trim();
    subProviders.push({
      name,
      ...(reason ? { unavailableReason: reason } : {}),
    });
  }

  return { models, subProviders };
}

function mapPikeSkill(skill: PikeProbeSkillWire): ServerProviderSkill | undefined {
  const name = skill.name.trim();
  const path = skill.file_path.trim();
  if (name.length === 0 || path.length === 0) return undefined;
  const description = skill.description.trim();
  const displayName = skill.display_name?.trim();
  const shortDescription = skill.short_description?.trim();
  const scope = skill.scope.trim();
  return {
    name,
    path,
    enabled: true,
    ...(description.length > 0 ? { description } : {}),
    ...(displayName && displayName.length > 0 ? { displayName } : {}),
    ...(shortDescription && shortDescription.length > 0 ? { shortDescription } : {}),
    ...(scope.length > 0 ? { scope } : {}),
    ...(skill.disable_model_invocation ? { userInvocationOnly: true } : {}),
    ...(skill.user_invocable === false ? { userInvocable: false } : {}),
  };
}

function mapPikeSlashCommand(
  command: PikeProbeSlashCommandWire,
): ServerProviderSlashCommand | undefined {
  const name = command.name.trim();
  if (name.length === 0) return undefined;
  const description = command.description.trim();
  const hint = command.input_hint?.trim();
  return {
    name,
    ...(description.length > 0 ? { description } : {}),
    ...(hint && hint.length > 0 ? { input: { hint } } : {}),
  };
}

export function buildPikeWorkspaceOverlay(
  machineProbe: Pick<
    PikeProbeResultWire,
    "default_codemode" | "default_thinking" | "cache_retention" | "default_model" | "enabled_models"
  >,
  machineModels: ReadonlyArray<ServerProviderModel>,
  workspace: PikeProbeWorkspaceWire,
  settings: PikeSettings,
): {
  readonly skills: ReadonlyArray<ServerProviderSkill>;
  readonly slashCommands: ReadonlyArray<ServerProviderSlashCommand>;
  readonly workspaceModels: ReadonlyArray<ServerProviderModel> | undefined;
} {
  const trustClampedNever = settings.projectTrustPolicy === "never";
  const skills = workspace.skills
    .filter((skill) => !trustClampedNever || skill.scope !== "project")
    .map(mapPikeSkill)
    .filter(Predicate.isNotUndefined);
  const slashCommands = workspace.slash_commands
    .filter((cmd) => !trustClampedNever || cmd.scope !== "project")
    .map(mapPikeSlashCommand)
    .filter(Predicate.isNotUndefined);

  let workspaceModels: ReadonlyArray<ServerProviderModel> | undefined;
  if (
    !trustClampedNever &&
    workspace.project_trust.trusted &&
    workspace.workspace_models !== undefined
  ) {
    const defaults = resolvePikeOptionDefaults(machineProbe, settings, workspace.default_codemode);
    const mapped = mapPikeProbeModels({
      models: workspace.workspace_models,
      enabledModels:
        workspace.enabled_models.length > 0
          ? workspace.enabled_models
          : machineProbe.enabled_models,
      defaultModel: workspace.default_model ?? machineProbe.default_model,
      defaults,
      settings,
    });
    if (!Equal.equals(mapped, machineModels)) {
      workspaceModels = mapped;
    }
  }

  return {
    skills,
    slashCommands,
    workspaceModels,
  };
}
