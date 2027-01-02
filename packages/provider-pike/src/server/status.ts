import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ServerProviderCompatibilityAdvisory } from "@t3tools/contracts/server";
import {
  brokenVersionDetail,
  noCompatibilityPolicy,
  type ProviderCompatibilityLookup,
} from "@t3tools/provider-core/server/compatibility";
import {
  buildServerProvider,
  isCommandMissingCause,
  nonEmptyTrimmed,
  providerModelsFromSettings,
  type ServerProviderDraft,
} from "@t3tools/provider-core/server/snapshotProbe";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { PikeSettings } from "../settings.ts";
import { buildPikeModelsAndSubProviders, EMPTY_PIKE_MODEL_CAPABILITIES } from "./catalog.ts";
import { runPikeProbe } from "./probeClient.ts";
import {
  PIKE_SUPPORTED_PROTOCOL_VERSION,
  type PikeProbeDiagnosticWire,
  type PikeProbeResultWire,
} from "./probeSchema.ts";

const PIKE_DRIVER_KIND = ProviderDriverKind.make("pike");

const PIKE_PRESENTATION = {
  displayName: "Pike",
  showInteractionModeToggle: false,
  supportedRuntimeModes: ["approval-required", "auto-accept-edits", "full-access"],
  reportsContextWindow: true,
  supportsConversationRollback: false,
} as const;

function buildPikePresentation(capabilities?: ReadonlyArray<string>) {
  return {
    ...PIKE_PRESENTATION,
    supportsConversationRollback: capabilities?.includes("branch_rollback") === true,
  } as const;
}

const PIKE_SETUP = {
  canAuthenticate: false,
  canInstall: false,
} as const;

const UNAUTHENTICATED_CLI_HINT =
  "No upstream Pike providers are configured or authenticated. Run 'pike provider add' or 'pike provider login <provider>' in your terminal, or export a provider API key (e.g. ANTHROPIC_API_KEY, OPENAI_API_KEY).";

export interface PikeStatusProbeOutcome {
  readonly snapshot: ServerProviderDraft;
  readonly probe?: PikeProbeResultWire;
}

function withPikeDraftDefaults(
  draft: ServerProviderDraft,
  extra?: {
    readonly subProviders?: ServerProviderDraft["subProviders"];
    readonly compatibilityAdvisory?: ServerProviderCompatibilityAdvisory;
  },
): ServerProviderDraft {
  return {
    ...draft,
    supportsTextGeneration: true,
    setup: PIKE_SETUP,
    ...(extra?.subProviders && extra.subProviders.length > 0
      ? { subProviders: extra.subProviders }
      : {}),
    ...(extra?.compatibilityAdvisory ? { compatibilityAdvisory: extra.compatibilityAdvisory } : {}),
  };
}

function summarizeWarningDiagnostics(
  diagnostics: ReadonlyArray<PikeProbeDiagnosticWire>,
): string | undefined {
  const important = diagnostics.filter((d) => d.severity === "warning" || d.severity === "error");
  if (important.length === 0) return undefined;
  return important
    .map((d) => d.message.trim())
    .filter((m) => m.length > 0)
    .join(" ");
}

function formatErrorMessage(cause: unknown): string {
  if (cause instanceof Error && cause.message.trim().length > 0) {
    return cause.message.trim();
  }
  return String(cause);
}

export const buildInitialPikeProviderSnapshot = Effect.fn("PikeStatus.buildInitialSnapshot")(
  function* (settings: PikeSettings): Effect.fn.Return<ServerProviderDraft> {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    const models = providerModelsFromSettings(
      [],
      settings.customModels,
      EMPTY_PIKE_MODEL_CAPABILITIES,
    );
    return withPikeDraftDefaults(
      buildServerProvider({
        driver: PIKE_DRIVER_KIND,
        presentation: PIKE_PRESENTATION,
        enabled: settings.enabled,
        checkedAt,
        models,
        probe: {
          installed: false,
          version: null,
          status: "warning",
          auth: { status: "unknown" },
        },
      }),
    );
  },
);

export const checkPikeProviderStatus = Effect.fn("PikeStatus.checkProviderStatus")(function* (
  settings: PikeSettings,
  environment: NodeJS.ProcessEnv,
  probeCwd: string,
  compatibility: ProviderCompatibilityLookup = noCompatibilityPolicy,
  options?: { readonly refresh?: boolean; readonly daemonSocketPathOverride?: string },
): Effect.fn.Return<PikeStatusProbeOutcome, never, ChildProcessSpawner.ChildProcessSpawner> {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  const customOnlyModels = providerModelsFromSettings(
    [],
    settings.customModels,
    EMPTY_PIKE_MODEL_CAPABILITIES,
  );

  if (!settings.enabled) {
    return {
      snapshot: withPikeDraftDefaults(
        buildServerProvider({
          driver: PIKE_DRIVER_KIND,
          presentation: PIKE_PRESENTATION,
          enabled: false,
          checkedAt,
          models: customOnlyModels,
          probe: {
            installed: false,
            version: null,
            status: "warning",
            auth: { status: "unknown" },
          },
        }),
      ),
    };
  }

  const probeExit = yield* Effect.exit(
    runPikeProbe({
      settings,
      environment,
      probeCwd,
      ...(options?.refresh !== undefined ? { refresh: options.refresh } : {}),
      ...(options?.daemonSocketPathOverride !== undefined
        ? { daemonSocketPathOverride: options.daemonSocketPathOverride }
        : {}),
    }),
  );

  if (probeExit._tag === "Failure") {
    const error = probeExit.cause.reasons
      .map((reason) => ("error" in reason ? reason.error : undefined))
      .find((value) => value !== undefined);
    const binaryPath = settings.binaryPath.trim() || "pike";
    const missing = isCommandMissingCause(error);
    const message = missing
      ? `Pike binary '${binaryPath}' was not found. Install Pike or configure the binary path in provider settings.`
      : `Failed to probe Pike: ${formatErrorMessage(error ?? probeExit.cause)}`;
    return {
      snapshot: withPikeDraftDefaults(
        buildServerProvider({
          driver: PIKE_DRIVER_KIND,
          presentation: PIKE_PRESENTATION,
          enabled: true,
          checkedAt,
          models: customOnlyModels,
          probe: {
            installed: !missing && settings.daemonSocketPath.trim().length > 0,
            version: null,
            status: "error",
            auth: { status: "unknown" },
            message,
          },
        }),
      ),
    };
  }

  const probe = probeExit.value;
  const version = nonEmptyTrimmed(probe.pike_version) ?? null;
  const compatibilityAdvisory =
    version !== null ? yield* compatibility(PIKE_DRIVER_KIND, version) : undefined;

  if (probe.protocol_version !== PIKE_SUPPORTED_PROTOCOL_VERSION) {
    const message = `Pike ${version ?? "binary"} reported unsupported host protocol version ${probe.protocol_version} (expected ${PIKE_SUPPORTED_PROTOCOL_VERSION}). Update Pike or T3 Code.`;
    const advisory: ServerProviderCompatibilityAdvisory = {
      status: "broken",
      message,
      recommendedVersion: compatibilityAdvisory?.recommendedVersion ?? null,
      recommendedRange: compatibilityAdvisory?.recommendedRange ?? null,
    };
    return {
      probe,
      snapshot: withPikeDraftDefaults(
        buildServerProvider({
          driver: PIKE_DRIVER_KIND,
          presentation: PIKE_PRESENTATION,
          enabled: true,
          checkedAt,
          models: customOnlyModels,
          probe: {
            installed: true,
            version,
            status: "error",
            auth: { status: "unknown" },
            message,
          },
        }),
        { compatibilityAdvisory: advisory },
      ),
    };
  }

  if (compatibilityAdvisory?.status === "broken" && version !== null) {
    const detail =
      brokenVersionDetail({
        name: "Pike",
        version,
        advisory: compatibilityAdvisory,
        action: "Update Pike",
      }) ??
      compatibilityAdvisory.message ??
      `Pike ${version} is incompatible with this T3 Code release.`;
    return {
      probe,
      snapshot: withPikeDraftDefaults(
        buildServerProvider({
          driver: PIKE_DRIVER_KIND,
          presentation: PIKE_PRESENTATION,
          enabled: true,
          checkedAt,
          models: customOnlyModels,
          probe: {
            installed: true,
            version,
            status: "error",
            auth: { status: "unknown" },
            message: detail,
          },
        }),
        { compatibilityAdvisory },
      ),
    };
  }

  const { models, subProviders } = buildPikeModelsAndSubProviders(probe, settings);
  const readyProviders = probe.providers.filter((provider) => provider.ready);
  const diagnosticSummary = summarizeWarningDiagnostics(probe.diagnostics);

  const presentation = buildPikePresentation(probe.capabilities);

  if (readyProviders.length === 0) {
    const message = diagnosticSummary
      ? `${UNAUTHENTICATED_CLI_HINT} ${diagnosticSummary}`
      : UNAUTHENTICATED_CLI_HINT;
    return {
      probe,
      snapshot: withPikeDraftDefaults(
        buildServerProvider({
          driver: PIKE_DRIVER_KIND,
          presentation,
          enabled: true,
          checkedAt,
          models,
          probe: {
            installed: true,
            version,
            status: "warning",
            auth: { status: "unauthenticated" },
            message,
          },
        }),
        {
          subProviders,
          ...(compatibilityAdvisory ? { compatibilityAdvisory } : {}),
        },
      ),
    };
  }

  const readyLabel =
    readyProviders.length === 1 ? readyProviders[0]!.name : `${readyProviders.length} providers`;
  const hasDiagnostics = diagnosticSummary !== undefined;

  return {
    probe,
    snapshot: withPikeDraftDefaults(
      buildServerProvider({
        driver: PIKE_DRIVER_KIND,
        presentation,
        enabled: true,
        checkedAt,
        models,
        probe: {
          installed: true,
          version,
          status: hasDiagnostics ? "warning" : "ready",
          auth: { status: "authenticated", label: readyLabel },
          ...(hasDiagnostics ? { message: diagnosticSummary } : {}),
        },
      }),
      {
        subProviders,
        ...(compatibilityAdvisory ? { compatibilityAdvisory } : {}),
      },
    ),
  };
});
