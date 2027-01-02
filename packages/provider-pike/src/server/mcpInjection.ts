import { mcpServerVariableRecord, type ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { McpProviderSessionConfig } from "@t3tools/provider-core/server/mcpSession";
import {
  T3_CODE_BROWSER_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  t3CodeOrchestrationSections,
} from "@t3tools/provider-core/server/orchestrationInstructions";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  PULL_REQUEST_LINKING_INSTRUCTIONS,
  buildRuntimeInstructions,
} from "@t3tools/provider-core/server/runtimeInstructions";

import type {
  PikeMcpReconcileOpWire,
  PikeMcpServerSpecWire,
  PikeShellEnvSpecWire,
} from "./hostProtocolSchema.ts";
import { PIKE_T3_MCP_SERVER_NAME } from "./safety.ts";

const PIKE_T3_DIRECT_TOOL_EXPOSURE: Readonly<Record<string, "direct">> = {
  orchestrator_capabilities: "direct",
  delegate_task: "direct",
  task_status: "direct",
};

function convertUserMcpServer(server: ResolvedMcpServer): PikeMcpServerSpecWire | undefined {
  const name = server.name.trim();
  if (name.length === 0 || name === PIKE_T3_MCP_SERVER_NAME) {
    return undefined;
  }
  if (server.transport.type === "http") {
    const headers = mcpServerVariableRecord(server.transport.headers);
    return {
      name,
      transport: "http",
      url: server.transport.url,
      ...(Object.keys(headers).length > 0 ? { headers } : {}),
      enabled: true,
      exposure: "deferred",
    };
  }
  const env = mcpServerVariableRecord(server.transport.env);
  return {
    name,
    transport: "stdio",
    argv: [server.transport.command, ...server.transport.args],
    ...(Object.keys(env).length > 0 ? { env } : {}),
    enabled: true,
    exposure: "deferred",
  };
}

export function buildPikeExplicitMcpServers(
  mcpConfig: McpProviderSessionConfig | undefined,
): ReadonlyArray<PikeMcpServerSpecWire> {
  if (mcpConfig === undefined) return [];
  const servers: Array<PikeMcpServerSpecWire> = [];

  const endpoint = mcpConfig.endpoint.trim();
  const authHeader = mcpConfig.authorizationHeader.trim();
  if (endpoint.length > 0) {
    // Strictly omit `t3-tool-exposure` so Pike fetches full `tools/list` and handles native deferral.
    servers.push({
      name: PIKE_T3_MCP_SERVER_NAME,
      transport: "http",
      url: endpoint,
      ...(authHeader.length > 0 ? { headers: { Authorization: authHeader } } : {}),
      enabled: true,
      exposure: "deferred",
      tool_exposure: PIKE_T3_DIRECT_TOOL_EXPOSURE,
      description: "T3 Code orchestration and workspace tools",
    });
  }

  for (const userServer of mcpConfig.tools?.servers ?? []) {
    const converted = convertUserMcpServer(userServer);
    if (converted !== undefined) {
      servers.push(converted);
    }
  }

  return servers;
}

export function indexPikeMcpServers(
  servers: ReadonlyArray<PikeMcpServerSpecWire>,
): Map<string, PikeMcpServerSpecWire> {
  const map = new Map<string, PikeMcpServerSpecWire>();
  for (const server of servers) {
    map.set(server.name, server);
  }
  return map;
}

function stableRecordEntries(
  record: Readonly<Record<string, string>> | undefined,
): ReadonlyArray<readonly [string, string]> {
  if (record === undefined) return [];
  return Object.entries(record).sort(([a], [b]) => a.localeCompare(b));
}

function serializeMcpServerSpec(spec: PikeMcpServerSpecWire): string {
  return JSON.stringify({
    name: spec.name,
    transport: spec.transport,
    url: spec.url ?? null,
    headers: stableRecordEntries(spec.headers),
    argv: spec.argv ?? [],
    env: stableRecordEntries(spec.env),
    cwd: spec.cwd ?? null,
    enabled: spec.enabled ?? true,
    exposure: spec.exposure ?? "deferred",
    tool_exposure: stableRecordEntries(spec.tool_exposure),
    description: spec.description ?? null,
    initialize_timeout_ms: spec.initialize_timeout_ms ?? null,
    request_timeout_ms: spec.request_timeout_ms ?? null,
  });
}

export function diffPikeMcpServerSpecs(
  previous: ReadonlyMap<string, PikeMcpServerSpecWire>,
  next: ReadonlyMap<string, PikeMcpServerSpecWire>,
): ReadonlyArray<PikeMcpReconcileOpWire> {
  const operations: Array<PikeMcpReconcileOpWire> = [];
  for (const [name, nextSpec] of next) {
    const prevSpec = previous.get(name);
    if (
      prevSpec === undefined ||
      serializeMcpServerSpec(prevSpec) !== serializeMcpServerSpec(nextSpec)
    ) {
      operations.push({
        op: "upsert",
        server_name: name,
        server: nextSpec,
      });
    }
  }
  for (const name of previous.keys()) {
    if (!next.has(name)) {
      operations.push({
        op: "remove",
        server_name: name,
      });
    }
  }
  return operations;
}

export function extractMcpHeadersForServer(
  mcpConfig: McpProviderSessionConfig | undefined,
  serverName: string,
): Record<string, string> | undefined {
  if (mcpConfig === undefined) return undefined;
  if (serverName === PIKE_T3_MCP_SERVER_NAME) {
    const auth = mcpConfig.authorizationHeader.trim();
    return auth.length > 0 ? { Authorization: auth } : undefined;
  }
  const server = mcpConfig.tools?.servers.find((entry) => entry.name === serverName);
  if (server === undefined || server.transport.type !== "http") {
    return undefined;
  }
  const headers = mcpServerVariableRecord(server.transport.headers);
  return Object.keys(headers).length > 0 ? headers : undefined;
}

function buildPikeHostInstructions(
  mcpConfig: McpProviderSessionConfig | undefined,
): string | undefined {
  if (mcpConfig === undefined) return undefined;
  const sections: Array<string> = [
    // Milestone 1 advertises supportsSubagents: false, so delegate_task is always used.
    t3CodeOrchestrationSections(false).join("\n\n"),
    PULL_REQUEST_LINKING_INSTRUCTIONS,
  ];
  if (mcpConfig.browserToolsAvailable) {
    sections.push(T3_CODE_BROWSER_TOOL_INSTRUCTIONS.trim());
  }
  if (mcpConfig.capabilities?.has("device") === true) {
    sections.push(T3_CODE_DEVICE_TOOL_INSTRUCTIONS.trim());
  }
  return sections.join("\n\n");
}

function buildPikeHostSystemSuffix(
  runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
): string {
  // Keep session-static (omit dynamic model/effort) so in-session message KV caching stays monotonic.
  return buildRuntimeInstructions({
    harness: "Pike",
    pullRequestLinking: false,
    runtimePolicy,
  });
}

function buildPikeShellEnv(
  threadId: ThreadId,
  mcpConfig: McpProviderSessionConfig | undefined,
): PikeShellEnvSpecWire {
  const envOverrides: Record<string, string> = {
    T3CODE_THREAD_ID: String(threadId),
  };
  let pathPrepend: ReadonlyArray<string> | undefined;

  const extra = mcpConfig?.agentDeviceEnvironment;
  if (extra !== undefined) {
    const separator = extra["PATH_SEPARATOR"] ?? ":";
    for (const [key, value] of Object.entries(extra)) {
      if (key === "PATH_SEPARATOR") continue;
      if (key === "PATH") {
        const entries = value
          .split(separator)
          .map((segment) => segment.trim())
          .filter((segment) => segment.length > 0);
        if (entries.length > 0) {
          pathPrepend = entries;
        }
        continue;
      }
      envOverrides[key] = value;
    }
  }

  return {
    env_overrides: envOverrides,
    ...(pathPrepend !== undefined ? { path_prepend: pathPrepend } : {}),
  };
}

export interface PikeMcpSessionBundle {
  readonly explicitMcpServers: ReadonlyArray<PikeMcpServerSpecWire>;
  readonly disabledSkills: ReadonlyArray<string>;
  readonly hostInstructions?: string;
  readonly hostSystemSuffix: string;
  readonly shellEnv: PikeShellEnvSpecWire;
}

export function buildPikeMcpSessionBundle(input: {
  readonly threadId: ThreadId;
  readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
  readonly mcpConfig: McpProviderSessionConfig | undefined;
}): PikeMcpSessionBundle {
  const explicitMcpServers = buildPikeExplicitMcpServers(input.mcpConfig);
  const disabledSkills = input.mcpConfig?.tools?.disabledSkills ?? [];
  const hostInstructions = buildPikeHostInstructions(input.mcpConfig);
  const hostSystemSuffix = buildPikeHostSystemSuffix(input.runtimePolicy);
  const shellEnv = buildPikeShellEnv(input.threadId, input.mcpConfig);
  return {
    explicitMcpServers,
    disabledSkills,
    ...(hostInstructions !== undefined ? { hostInstructions } : {}),
    hostSystemSuffix,
    shellEnv,
  };
}
