// oxlint-disable effecttsgo/node-builtin-import -- reads checked-in golden fixtures synchronously in tests.
import * as NodeFS from "node:fs";
import * as NodeURL from "node:url";
import { assert, describe, it } from "@effect/vitest";
import * as Schema from "effect/Schema";

import { PikeSettings } from "../settings.ts";
import {
  buildPikeModelsAndSubProviders,
  buildPikeWorkspaceOverlay,
  pikeModelCapabilities,
} from "./catalog.ts";
import {
  decodePikeDaemonProbeResponse,
  decodePikeDaemonWorkspaceResponse,
  decodePikeProbeResultJson,
} from "./probeSchema.ts";

const decodePikeSettings = Schema.decodeSync(PikeSettings);

function readFixture(name: string): string {
  return NodeFS.readFileSync(
    NodeURL.fileURLToPath(new URL(`./__fixtures__/${name}`, import.meta.url)),
    "utf8",
  );
}

describe("Pike probe schema & catalog mapping (real golden fixtures)", () => {
  it("decodes 05_probe_ready_catalog.json and maps slugs, subProviders, and Composer options", () => {
    const probe = decodePikeProbeResultJson(readFixture("05_probe_ready_catalog.json"));
    assert.strictEqual(probe.pike_version, "0.1.0");
    assert.strictEqual(probe.protocol_version, 1);
    assert.strictEqual(probe.default_model, "anth/claude-sonnet-4");
    assert.deepStrictEqual(probe.enabled_models, ["anth/claude-sonnet-4", "oai_gw/gpt-5"]);
    assert.strictEqual(probe.default_codemode, "on");
    assert.strictEqual(probe.cache_retention, "long");

    const { models, subProviders } = buildPikeModelsAndSubProviders(probe, decodePikeSettings({}));

    assert.deepStrictEqual(
      models.map((m) => ({
        slug: m.slug,
        name: m.name,
        subProvider: m.subProvider,
        isDefault: m.isDefault,
        isCustom: m.isCustom,
      })),
      [
        {
          slug: "anth/claude-sonnet-4",
          name: "Claude Sonnet 4",
          subProvider: "anth",
          isDefault: true,
          isCustom: false,
        },
        {
          slug: "oai_gw/gpt-5",
          name: "GPT-5",
          subProvider: "oai_gw",
          isDefault: undefined,
          isCustom: false,
        },
      ],
    );

    assert.deepStrictEqual(subProviders, [
      { name: "anth" },
      { name: "oai_gw" },
      {
        name: "unready_gw",
        unavailableReason:
          "Missing API key for provider 'unready_gw': set PIKE_GOLDEN_UNSET_KEY in the environment or store a credential with 'pike provider login unready_gw'",
      },
    ]);

    const claudeDescriptors = models[0]?.capabilities?.optionDescriptors ?? [];
    assert.deepStrictEqual(
      claudeDescriptors.map((d) => ({
        id: d.id,
        type: d.type,
        role: d.role,
        currentValue: d.currentValue,
        options: d.type === "select" ? d.options.map((o) => o.id) : undefined,
      })),
      [
        {
          id: "thinking",
          type: "select",
          role: "reasoning",
          currentValue: "off",
          options: ["off", "low", "medium", "high"],
        },
        {
          id: "codemode",
          type: "select",
          role: "mode",
          currentValue: "on",
          options: ["off", "on", "only"],
        },
        {
          id: "cacheRetention",
          type: "select",
          role: undefined,
          currentValue: "long",
          options: ["short", "long", "none"],
        },
      ],
    );

    // Explicit PikeSettings.defaultCodemode overrides Pike config's default_codemode.
    const overridden = buildPikeModelsAndSubProviders(
      probe,
      decodePikeSettings({ defaultCodemode: "only" }),
    );
    const overriddenCodemode = overridden.models[0]?.capabilities?.optionDescriptors?.find(
      (d) => d.id === "codemode",
    );
    assert.isDefined(overriddenCodemode);
    assert.strictEqual(overriddenCodemode!.currentValue, "only");
  });

  it("honors enabled_models filtering when probe exposes additional models", () => {
    const probe = decodePikeProbeResultJson(readFixture("05_probe_ready_catalog.json"));
    const filteredProbe = {
      ...probe,
      enabled_models: ["oai_gw/gpt-5"],
      default_model: "oai_gw/gpt-5",
    };

    const { models } = buildPikeModelsAndSubProviders(filteredProbe, decodePikeSettings({}));
    assert.deepStrictEqual(
      models.map((m) => ({ slug: m.slug, isDefault: m.isDefault })),
      [{ slug: "oai_gw/gpt-5", isDefault: true }],
    );
  });

  it("decodes 06_probe_unauthenticated_and_0600_warning.json verbatim", () => {
    const probe = decodePikeProbeResultJson(
      readFixture("06_probe_unauthenticated_and_0600_warning.json"),
    );
    assert.strictEqual(probe.models.length, 0);
    assert.strictEqual(probe.providers.filter((p) => p.ready).length, 0);
    assert.strictEqual(probe.diagnostics.length, 1);
    assert.strictEqual(probe.diagnostics[0]?.code, "credential_store_permissions");
    assert.include(probe.diagnostics[0]?.message ?? "", "chmod 600");
  });

  it("decodes 07_daemon_workspace_snapshot_undecided_and_trusted.jsonl and exposes trusted-only workspaceModels", () => {
    const lines = readFixture("07_daemon_workspace_snapshot_undecided_and_trusted.jsonl")
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line) as { readonly dir: string; readonly frame: unknown });

    const machineProbe = decodePikeDaemonProbeResponse(lines[1]!.frame);
    const undecidedWs = decodePikeDaemonWorkspaceResponse(lines[3]!.frame);
    const trustedWs = decodePikeDaemonWorkspaceResponse(lines[5]!.frame);

    const settings = decodePikeSettings({});
    const { models: machineModels } = buildPikeModelsAndSubProviders(machineProbe, settings);

    // Undecided workspace: untrusted, no workspaceModels, no project skills, only builtin slashCommands (/compact, /trust, /reload).
    const undecidedOverlay = buildPikeWorkspaceOverlay(
      machineProbe,
      machineModels,
      undecidedWs,
      settings,
    );
    assert.strictEqual(undecidedOverlay.workspaceModels, undefined);
    assert.deepStrictEqual(undecidedOverlay.skills, []);
    assert.deepStrictEqual(
      undecidedOverlay.slashCommands.map((c) => c.name),
      ["compact", "trust", "reload"],
    );
    assert.deepStrictEqual(undecidedOverlay.slashCommands[0], {
      name: "compact",
      description: "Compact conversation history",
      input: { hint: "[instructions]" },
    });

    // projectTrustPolicy: "never" preserves builtin slash commands while filtering project-scoped commands.
    const neverTrustOverlay = buildPikeWorkspaceOverlay(
      machineProbe,
      machineModels,
      trustedWs,
      decodePikeSettings({ projectTrustPolicy: "never" }),
    );
    assert.deepStrictEqual(
      neverTrustOverlay.slashCommands.map((c) => c.name),
      ["compact", "trust", "reload"],
    );

    // Trusted workspace: exposes skills, builtin + project slashCommands, and workspaceModels including local_ws/ws-coder.
    const trustedOverlay = buildPikeWorkspaceOverlay(
      machineProbe,
      machineModels,
      trustedWs,
      settings,
    );
    assert.deepStrictEqual(
      trustedOverlay.skills.map((s) => ({
        name: s.name,
        scope: s.scope,
        enabled: s.enabled,
      })),
      [{ name: "repo-skill", scope: "project", enabled: true }],
    );
    assert.deepStrictEqual(
      trustedOverlay.slashCommands.map((c) => c.name),
      ["compact", "trust", "reload", "audit"],
    );
    assert.isDefined(trustedOverlay.workspaceModels);
    assert.deepStrictEqual(
      trustedOverlay.workspaceModels!.map((m) => ({
        slug: m.slug,
        subProvider: m.subProvider,
      })),
      [
        { slug: "anth/claude-sonnet-4", subProvider: "anth" },
        { slug: "local_ws/ws-coder", subProvider: "local_ws" },
      ],
    );

    // Protocol-gated cacheRetention: openai_chat_completions without long_ttl_seconds omits cacheRetention & thinking.
    const wsCoder = trustedOverlay.workspaceModels![1]!;
    assert.deepStrictEqual(
      (wsCoder.capabilities?.optionDescriptors ?? []).map((d) => d.id),
      ["codemode"],
    );

    // When trusted workspace catalog matches machine models, workspaceModels is omitted.
    const identicalTrustedWs = {
      ...trustedWs,
      workspace_models: machineProbe.models,
    };
    const identicalOverlay = buildPikeWorkspaceOverlay(
      machineProbe,
      machineModels,
      identicalTrustedWs,
      settings,
    );
    assert.strictEqual(identicalOverlay.workspaceModels, undefined);
  });

  it("includes cacheRetention for non-Anthropic/OpenAI protocols when prompt_cache.long_ttl_seconds is declared", () => {
    const caps = pikeModelCapabilities(
      {
        key: "custom/cached-model",
        id: "cached-model",
        name: "Cached Model",
        provider: "custom",
        protocol: "openai_chat_completions",
        kind: "chat",
        context_window: 128000,
        max_output_tokens: 16384,
        supports_reasoning: false,
        reasoning_levels: [],
        input_modalities: ["text"],
        prompt_cache: { short_ttl_seconds: 300, long_ttl_seconds: 3600 },
        provenance: "declared",
        context_window_provenance: "declared",
        pricing_provenance: "unknown",
        reasoning_provenance: "unknown",
      },
      {
        defaultCodemode: "off",
        defaultThinking: undefined,
        defaultCacheRetention: "short",
      },
    );
    assert.deepStrictEqual(
      (caps.optionDescriptors ?? []).map((d) => d.id),
      ["codemode", "cacheRetention"],
    );
  });

  it("maps display_name, short_description, and user_invocable: false on skills and defaults codemode to 'on'", () => {
    const probe = decodePikeProbeResultJson(readFixture("05_probe_ready_catalog.json"));
    const probeWithoutDefaultCodemode = { ...probe, default_codemode: "" };
    const { models } = buildPikeModelsAndSubProviders(
      probeWithoutDefaultCodemode,
      decodePikeSettings({}),
    );
    const codemodeOption = models[0]?.capabilities?.optionDescriptors?.find(
      (d) => d.id === "codemode",
    );
    assert.strictEqual(codemodeOption?.currentValue, "on");

    const lines = readFixture("07_daemon_workspace_snapshot_undecided_and_trusted.jsonl")
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line) as { readonly dir: string; readonly frame: unknown });
    const machineProbe = decodePikeDaemonProbeResponse(lines[1]!.frame);
    const trustedWs = decodePikeDaemonWorkspaceResponse(lines[5]!.frame);
    const augmentedWs = {
      ...trustedWs,
      skills: [
        {
          name: "internal-audit",
          description: "Full description",
          display_name: "Internal Audit",
          short_description: "Short audit summary",
          file_path: "/tmp/project/.pike/skills/internal-audit/SKILL.md",
          scope: "project",
          disable_model_invocation: false,
          user_invocable: false,
        },
      ],
    };
    const overlay = buildPikeWorkspaceOverlay(
      machineProbe,
      models,
      augmentedWs,
      decodePikeSettings({}),
    );
    assert.deepStrictEqual(overlay.skills, [
      {
        name: "internal-audit",
        path: "/tmp/project/.pike/skills/internal-audit/SKILL.md",
        enabled: true,
        scope: "project",
        displayName: "Internal Audit",
        shortDescription: "Short audit summary",
        description: "Full description",
        userInvocable: false,
      },
    ]);
  });
});
