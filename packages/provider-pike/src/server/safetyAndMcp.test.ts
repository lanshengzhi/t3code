// oxlint-disable effecttsgo/node-builtin-import -- tests replay checked-in golden transcripts over temp AF_UNIX sockets.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  EnvironmentId,
  McpServerName,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2RuntimeRequest,
  type ProviderReplayTranscript,
  type RuntimeMode,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { MCP_TOOL_EXPOSURE_HEADER } from "@t3tools/provider-core/server/mcpSession";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import {
  decodeProviderReplayNdjson,
  materializeReplayTranscriptWorkspace,
} from "@t3tools/provider-testing/replayTranscript";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { PikeSettings } from "../settings.ts";
import { PikeMcpAuthRefreshError, makePikeAdapterV2 } from "./adapter.ts";
import {
  PIKE_T3_PLAN_MODE_ALLOWED_TOOLS,
  buildPikeExecutionPolicySpec,
  buildToolPolicyRule,
} from "./safety.ts";

const decodePikeSettings = Schema.decodeSync(PikeSettings);
const PIKE_INSTANCE_ID = ProviderInstanceId.make("pike");
const THREAD_ID = ThreadId.make("thread-pike-safety-1");
const SESSION_ID = ProviderSessionId.make("provider-session-pike-safety-1");

const makeTestLayer = (options?: TestProviderHost.TestProviderHostOptions) =>
  Layer.mergeAll(
    NodeServices.layer,
    IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
    McpProviderSessions.layer,
    TestProviderHost.layer(options).pipe(Layer.provide(NodeServices.layer)),
  );

function makeBaseSnapshot(cwd: string, overrides?: Record<string, unknown>) {
  return {
    revision: 1,
    session_id: "sid_1",
    session_timestamp: "2026-12-09T12:00:00Z",
    session_locator: "",
    session_dir: "",
    cwd,
    session_name: "",
    provider: "mock",
    model: "mock-golden",
    thinking_level: "off",
    cache_retention: "short",
    prompt_cache_scope: "prefix",
    steering_mode: "one_at_a_time",
    follow_up_mode: "one_at_a_time",
    auto_compaction_enabled: true,
    auto_retry_enabled: true,
    persisted: false,
    status: "idle",
    active_cursor: "",
    record_count: 0,
    retained_turn_ids: [],
    unsupported_record_count: 0,
    has_deferred_prefix: false,
    has_committed_genesis: false,
    lineage: [],
    records: [],
    labels: [],
    prompt: "",
    active_turn_id: "",
    last_turn_id: "",
    last_prompt_dropped: false,
    streaming_text: "",
    streaming_reasoning: "",
    streaming_tool_calls: [],
    active_tools: [],
    active_background_jobs: [],
    execution_policy: { preset: "full_access" },
    pending_interactions: [],
    recovery: { phase: "idle" },
    queued_prompts: [],
    prompt_runs: 0,
    interrupt_requested: false,
    last_outcome: "completed",
    resources: {
      config_dir: `${cwd}/config`,
      project_trusted: true,
      project_trust_state: "trusted",
      has_trust_requiring_resources: false,
      detected_local_resources: [],
      enable_skill_commands: true,
      reload_generation: 0,
      skills: [],
      prompt_templates: [],
      diagnostics: [],
    },
    mcp_servers: [],
    turn_settled: true,
    quiescent: true,
    ...overrides,
  };
}

function makeAppThread(
  cwd: string,
  modelSelection: ModelSelection,
  runtimeMode: RuntimeMode = "full-access",
): OrchestrationV2AppThread {
  const now = DateTime.makeUnsafe(1_700_000_000_000);
  return {
    createdBy: "user",
    creationSource: "web",
    id: THREAD_ID,
    projectId: ProjectId.make("proj-1"),
    title: "Pike safety test thread",
    providerInstanceId: PIKE_INSTANCE_ID,
    modelSelection,
    runtimeMode,
    interactionMode: "default",
    branch: null,
    worktreePath: cwd,
    activeProviderThreadId: null,
    lineage: {
      rootThreadId: THREAD_ID,
      parentThreadId: null,
      relationshipToParent: null,
    },
    forkedFrom: null,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
    createdAt: now,
    updatedAt: now,
  };
}

function makeTurnInput(input: {
  readonly appThread: OrchestrationV2AppThread;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly runOrdinal: number;
  readonly prompt: string;
  readonly modelSelection: ModelSelection;
  readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
}): ProviderAdapter.ProviderAdapterTurnInput {
  return {
    appThread: input.appThread,
    threadId: THREAD_ID,
    runId: RunId.make(`run-${input.runOrdinal}`),
    runOrdinal: input.runOrdinal,
    providerTurnOrdinal: input.runOrdinal,
    attemptId: RunAttemptId.make(`attempt-${input.runOrdinal}`),
    rootNodeId: NodeId.make(`root-node-${input.runOrdinal}`),
    providerThread: input.providerThread,
    message: {
      messageId: MessageId.make(`msg-${input.runOrdinal}`),
      text: input.prompt,
      attachments: [],
      createdBy: "user",
      creationSource: "web",
    },
    modelSelection: input.modelSelection,
    runtimePolicy: input.runtimePolicy,
  };
}

function collectUntilTerminal(
  eventQueue: Queue.Dequeue<ProviderAdapter.ProviderAdapterEvent>,
): Effect.Effect<ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>> {
  return Effect.gen(function* () {
    const collected: Array<ProviderAdapter.ProviderAdapterEvent> = [];
    for (;;) {
      const event = yield* Queue.take(eventQueue);
      collected.push(event);
      if (event.type === "turn.terminal") {
        return collected;
      }
    }
  });
}

describe("PikeAdapterV2 safety, approvals, MCP, and trust", () => {
  it.live(
    "maps RuntimeModes + extraRoots onto Pike ExecutionPolicySpec and hot-switches via set_execution_policy without restarting",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-exec-policy-" });
        const socketPath = NodePath.join(tempDir, "pike.sock");
        const workspace = NodePath.join(tempDir, "workspace");
        const extraRoot = NodePath.join(tempDir, "extra-repo");

        const seenFrames: Array<Record<string, unknown>> = [];
        let revision = 1;
        let turnSeq = 0;

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              let buffer = "";
              socket.on("data", (chunk) => {
                buffer += chunk.toString("utf8");
                const parts = buffer.split("\n");
                buffer = parts.pop() ?? "";
                for (const raw of parts) {
                  if (!raw.trim()) continue;
                  const frame = JSON.parse(raw) as Record<string, unknown>;
                  seenFrames.push(frame);
                  const cmd = String(frame.command ?? "");
                  const id = String(frame.id ?? "");

                  if (cmd === "daemon_attach") {
                    const params = (frame.params ?? {}) as Record<string, unknown>;
                    const spec = (params.session_spec ?? {}) as Record<string, unknown>;
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: String(params.key ?? "k"),
                          session_id: "sid_1",
                          session_locator: "",
                          cwd: workspace,
                          model: "mock-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1", "execution_policy"],
                          history_projection: "metadata_only",
                        },
                      }) + "\n",
                    );
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "snapshot",
                        revision: 1,
                        history_projection: "metadata_only",
                        snapshot: makeBaseSnapshot(workspace, {
                          execution_policy: spec.execution_policy ?? { preset: "full_access" },
                        }),
                      }) + "\n",
                    );
                    continue;
                  }

                  if (cmd === "set_execution_policy") {
                    const params = (frame.params ?? {}) as Record<string, unknown>;
                    const policy = (params.policy ?? {}) as Record<string, unknown>;
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "set_execution_policy",
                        success: true,
                        data: { policy },
                      }) + "\n",
                    );
                    revision += 1;
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "patch",
                        revision,
                        patch: { kind: "execution_policy_changed", policy },
                      }) + "\n",
                    );
                    continue;
                  }

                  if (cmd === "submit_prompt") {
                    turnSeq += 1;
                    const turnId = `turn_${turnSeq}`;
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "submit_prompt",
                        success: true,
                        data: { queued: false, turn_id: turnId },
                      }) + "\n",
                    );
                    revision += 1;
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "patch",
                        revision,
                        patch: {
                          kind: "run_finished",
                          outcome: "completed",
                          finish_reason: "stop",
                          turn_id: turnId,
                          prompt_dropped: false,
                        },
                      }) + "\n",
                    );
                    continue;
                  }
                }
              });
            });
            srv.listen(socketPath, () => resume(Effect.succeed(srv)));
          }),
          (srv) =>
            Effect.callback<void>((resume) => {
              srv.close(() => resume(Effect.void));
            }),
        );

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });

        const capabilities = yield* adapter.getCapabilities();
        assert.strictEqual(capabilities.runtimePolicy.enforcement, "native");
        assert.strictEqual(capabilities.sessions.supportsRuntimeModeSwitchInSession, true);

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const initialPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "approval-required",
          interactionMode: "default",
          cwd: workspace,
          workspace: {
            folders: [
              { name: "workspace", path: workspace, isGitRepository: true },
              { name: "extra-repo", path: extraRoot, isGitRepository: true },
            ],
            extraRoots: [workspace, extraRoot, extraRoot],
          },
        });

        const runtime = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: initialPolicy,
        });

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const drainFiber = yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        const providerThread = yield* runtime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: initialPolicy,
        });

        // Verify initial daemon_attach carried approval_required + deduplicated extra_roots (excluding cwd) + t3-code read-only rule.
        const expectedT3PlanModeToolRules = Object.fromEntries(
          PIKE_T3_PLAN_MODE_ALLOWED_TOOLS.map((toolName) => [
            toolName,
            { allow_in_plan_mode: true },
          ]),
        );

        const attachFrame = seenFrames.find((f) => f.command === "daemon_attach");
        assert.isDefined(attachFrame);
        const attachSpec = (attachFrame!.params as Record<string, unknown>).session_spec as Record<
          string,
          unknown
        >;
        assert.deepStrictEqual(attachSpec.execution_policy, {
          preset: "approval_required",
          extra_roots: [extraRoot],
          mcp_server_rules: {
            "t3-code": { read_only: "allow", tool_rules: expectedT3PlanModeToolRules },
          },
        });

        // Turn 1: hot-switch mid-session to auto-accept-edits
        const autoAcceptPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "auto-accept-edits",
          interactionMode: "default",
          cwd: workspace,
          workspace: { folders: [], extraRoots: [extraRoot] },
        });
        const appThread = makeAppThread(workspace, selection, "auto-accept-edits");
        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "Edit inside workspace",
            modelSelection: selection,
            runtimePolicy: autoAcceptPolicy,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        // Turn 2: same policy again -> must NOT send redundant set_execution_policy
        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 2,
            prompt: "Same policy again",
            modelSelection: selection,
            runtimePolicy: autoAcceptPolicy,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        // Turn 3: hot-switch to full-access
        const fullAccessPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        });
        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 3,
            prompt: "Full access turn",
            modelSelection: selection,
            runtimePolicy: fullAccessPolicy,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        // Turn 4: unsupported "auto" mode -> must fail-closed to approval_required (never elevate!)
        const unsupportedAutoPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "auto",
          interactionMode: "default",
          cwd: workspace,
        });
        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 4,
            prompt: "Unsupported auto mode",
            modelSelection: selection,
            runtimePolicy: unsupportedAutoPolicy,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        // Turn 5: maxRuntimeMode ceiling clamps full-access -> auto-accept-edits
        const clampedPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          maxRuntimeMode: "auto-accept-edits",
          interactionMode: "default",
          cwd: workspace,
        });
        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 5,
            prompt: "Clamped by ceiling",
            modelSelection: selection,
            runtimePolicy: clampedPolicy,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        yield* Fiber.interrupt(drainFiber);

        // Only 1 daemon_attach (zero session restarts)
        assert.strictEqual(seenFrames.filter((f) => f.command === "daemon_attach").length, 1);

        const policyUpdates = seenFrames
          .filter((f) => f.command === "set_execution_policy")
          .map((f) => (f.params as { policy: Record<string, unknown> }).policy);

        assert.deepStrictEqual(policyUpdates, [
          {
            preset: "auto_accept_edits",
            extra_roots: [extraRoot],
            mcp_server_rules: {
              "t3-code": {
                read_only: "allow",
                mutating: "allow",
                tool_rules: expectedT3PlanModeToolRules,
              },
            },
          },
          {
            preset: "full_access",
            mcp_server_rules: {
              "t3-code": { tool_rules: expectedT3PlanModeToolRules },
            },
          },
          {
            preset: "approval_required",
            mcp_server_rules: {
              "t3-code": { read_only: "allow", tool_rules: expectedT3PlanModeToolRules },
            },
          },
          {
            preset: "auto_accept_edits",
            mcp_server_rules: {
              "t3-code": {
                read_only: "allow",
                mutating: "allow",
                tool_rules: expectedT3PlanModeToolRules,
              },
            },
          },
        ]);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.live(
    "replays verbatim golden fixture 02 (approvals, decline+feedback, MCP elicitation, and interaction_cancelled on interrupt)",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-golden-02-" });
        const socketPath = NodePath.join(tempDir, "pike.sock");
        const workspace = NodePath.join(tempDir, "workspace");

        const raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/02_approvals_and_elicitation.jsonl", import.meta.url),
          ),
          "utf8",
        );
        const header = JSON.stringify({
          type: "transcript_start",
          provider: "pike",
          protocol: "pike-host-protocol",
          version: "1",
          scenario: "02_approvals_and_elicitation",
        });
        const entries = raw
          .trim()
          .split("\n")
          .filter((line) => line.trim().length > 0)
          .map((line) => {
            const parsed = JSON.parse(line) as {
              readonly dir: "c2s" | "s2c";
              readonly frame: Record<string, unknown>;
            };
            return JSON.stringify(
              parsed.dir === "c2s"
                ? { type: "expect_outbound", frame: parsed.frame }
                : { type: "emit_inbound", frame: parsed.frame },
            );
          });
        const decoded = yield* decodeProviderReplayNdjson([header, ...entries].join("\n"));
        const transcript: ProviderReplayTranscript = materializeReplayTranscriptWorkspace(
          decoded,
          workspace,
        );

        let cursor = 0;
        const seenClientFrames: Array<Record<string, unknown>> = [];

        const flushInbound = (
          socket: NodeNet.Socket,
          matchRequestId?: string,
          overrideCommand?: string,
          attachBuilder?: (initData: Record<string, unknown>) => Record<string, unknown>,
        ) => {
          let rewroteResponse = false;
          while (cursor < transcript.entries.length) {
            const entry = transcript.entries[cursor]!;
            if (entry.type === "expect_outbound") break;
            cursor += 1;
            if (entry.type !== "emit_inbound") continue;
            const frame = { ...(entry.frame as Record<string, unknown>) };
            if (frame.type === "response" && !rewroteResponse && matchRequestId !== undefined) {
              rewroteResponse = true;
              frame.id = matchRequestId;
              if (overrideCommand !== undefined) frame.command = overrideCommand;
              if (attachBuilder !== undefined && typeof frame.data === "object" && frame.data) {
                frame.data = attachBuilder(frame.data as Record<string, unknown>);
              }
            }
            socket.write(`${JSON.stringify(frame)}\n`);
          }
        };

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              let buffer = "";
              socket.on("data", (chunk) => {
                buffer += chunk.toString("utf8");
                const parts = buffer.split("\n");
                buffer = parts.pop() ?? "";
                for (const line of parts) {
                  if (!line.trim()) continue;
                  const frame = JSON.parse(line) as Record<string, unknown>;
                  seenClientFrames.push(frame);
                  const expected = transcript.entries[cursor];
                  if (expected === undefined || expected.type !== "expect_outbound") {
                    assert.fail(`Unexpected outbound frame at cursor ${cursor}: ${line}`);
                    continue;
                  }
                  const expectedFrame = expected.frame as Record<string, unknown>;
                  cursor += 1;

                  if (frame.command === "daemon_attach" && expectedFrame.command === "initialize") {
                    const params = (frame.params ?? {}) as Record<string, unknown>;
                    flushInbound(socket, String(frame.id), "daemon_attach", (initData) => ({
                      key: String(params.key ?? "k"),
                      session_id: "sid_1",
                      session_locator: "",
                      cwd: workspace,
                      model: "mock-golden",
                      reused: false,
                      pike_version: initData.pike_version,
                      protocol_version: initData.protocol_version,
                      capabilities: initData.capabilities,
                      history_projection: String(params.history_projection ?? "full"),
                    }));
                    continue;
                  }

                  if (frame.type === "host_response") {
                    if (expectedFrame.type === "host_response") {
                      assert.strictEqual(frame.id, expectedFrame.id);
                      assert.strictEqual(frame.ok, expectedFrame.ok);
                      assert.deepStrictEqual(frame.result, expectedFrame.result);
                    } else if (expectedFrame.command === "resolve_interaction") {
                      // Fixture 02 line 31 exercises resolve_interaction on hr_2/int_2;
                      // adapter replies via bidirectional host_response with identical decision+feedback.
                      const expectedParams = expectedFrame.params as Record<string, unknown>;
                      const actualResult = frame.result as Record<string, unknown>;
                      assert.strictEqual(frame.id, "hr_2");
                      assert.strictEqual(frame.ok, true);
                      assert.strictEqual(actualResult.decision, expectedParams.decision);
                      assert.strictEqual(actualResult.feedback, expectedParams.feedback);
                      // Skip fixture's resolve_interaction response frame since client sent host_response.
                      const nextEntry = transcript.entries[cursor];
                      if (
                        nextEntry !== undefined &&
                        nextEntry.type === "emit_inbound" &&
                        (nextEntry.frame as Record<string, unknown>).command ===
                          "resolve_interaction"
                      ) {
                        cursor += 1;
                      }
                    } else {
                      assert.fail(
                        `Unexpected host_response against ${JSON.stringify(expectedFrame)}`,
                      );
                    }
                    flushInbound(socket);
                    continue;
                  }

                  assert.strictEqual(frame.command, expectedFrame.command);
                  flushInbound(socket, String(frame.id));
                }
              });
            });
            srv.listen(socketPath, () => resume(Effect.succeed(srv)));
          }),
          (srv) =>
            Effect.callback<void>((resume) => {
              srv.close(() => resume(Effect.void));
            }),
        );

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const fullAccessPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        });
        const approvalPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "approval-required",
          interactionMode: "default",
          cwd: workspace,
        });

        const runtime = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: fullAccessPolicy,
        });

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const drainFiber = yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        const providerThread = yield* runtime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: fullAccessPolicy,
        });
        const appThread = makeAppThread(workspace, selection, "approval-required");

        const waitForPendingRequest = (
          collected: Array<ProviderAdapter.ProviderAdapterEvent>,
        ): Effect.Effect<OrchestrationV2RuntimeRequest> =>
          Effect.gen(function* () {
            for (;;) {
              const ev = yield* Queue.take(eventQueue);
              collected.push(ev);
              if (ev.type === "runtime_request.updated" && ev.runtimeRequest.status === "pending") {
                return ev.runtimeRequest;
              }
            }
          });

        // Turn 1: switches policy to approval-required, runs 2 bash approvals + 1 MCP elicitation
        const turn1Events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "Run approved bash, declined bash, and elicitation.",
            modelSelection: selection,
            runtimePolicy: approvalPolicy,
          }),
        );

        // 1. Bash approval hr_1 -> accept
        const req1 = yield* waitForPendingRequest(turn1Events);
        assert.strictEqual(req1.kind, "command");
        assert.strictEqual(req1.responseCapability.type, "live");
        if (req1.responseCapability.type === "live") {
          assert.strictEqual(req1.responseCapability.supportsFeedback, true);
        }
        yield* runtime.respondToRuntimeRequest({ requestId: req1.id, decision: "accept" });

        // 2. Bash approval hr_2 -> decline with feedback
        const req2 = yield* waitForPendingRequest(turn1Events);
        assert.strictEqual(req2.kind, "command");
        yield* runtime.respondToRuntimeRequest({
          requestId: req2.id,
          decision: "decline",
          feedback: "skip destructive step",
        });

        // 3. MCP elicitation hr_3 -> accept (fills required confirm: true)
        const req3 = yield* waitForPendingRequest(turn1Events);
        assert.strictEqual(req3.kind, "mcp-elicitation");
        yield* runtime.respondToRuntimeRequest({ requestId: req3.id, decision: "accept" });

        // Drain rest of Turn 1 until turn.terminal
        for (;;) {
          const ev = yield* Queue.take(eventQueue);
          turn1Events.push(ev);
          if (ev.type === "turn.terminal") break;
        }

        const turn1Terminal = turn1Events.find((e) => e.type === "turn.terminal");
        assert.isDefined(turn1Terminal);
        assert.strictEqual(turn1Terminal!.status, "completed");

        // Ensure NO duplicate pending runtime_request events for int_1/int_2/int_3
        const pendingIds1 = turn1Events
          .filter(
            (e) => e.type === "runtime_request.updated" && e.runtimeRequest.status === "pending",
          )
          .map((e) => (e.type === "runtime_request.updated" ? e.runtimeRequest.id : ""));
        assert.strictEqual(pendingIds1.length, 3);
        assert.strictEqual(new Set(pendingIds1).size, 3);

        // Turn 2: bash approval hr_4 -> interruptTurn -> interaction_cancelled settles cleanly
        const turn2Events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 2,
            prompt: "Trigger approval then cancel.",
            modelSelection: selection,
            runtimePolicy: approvalPolicy,
          }),
        );

        const req4 = yield* waitForPendingRequest(turn2Events);
        assert.strictEqual(req4.kind, "command");
        assert.isNotNull(req4.providerTurnId);

        yield* runtime.interruptTurn({
          providerThread,
          providerTurnId: req4.providerTurnId!,
        });

        for (;;) {
          const ev = yield* Queue.take(eventQueue);
          turn2Events.push(ev);
          if (ev.type === "turn.terminal") break;
        }

        const cancelledReq4 = turn2Events.find(
          (e) =>
            e.type === "runtime_request.updated" &&
            e.runtimeRequest.id === req4.id &&
            e.runtimeRequest.status === "cancelled",
        );
        assert.isDefined(cancelledReq4);

        const turn2Terminal = turn2Events.find((e) => e.type === "turn.terminal");
        assert.isDefined(turn2Terminal);
        assert.strictEqual(turn2Terminal!.status, "interrupted");

        assert.strictEqual(cursor, transcript.entries.length);
        yield* Fiber.interrupt(drainFiber);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.live(
    "bridges deferred tool_call, nested codemode approvals, accept_for_session, cancel, T3 pushHooks elicitation, and disconnect settlement",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-approvals-rich-" });
        const socketPath = NodePath.join(tempDir, "pike.sock");
        const workspace = NodePath.join(tempDir, "workspace");
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;

        const hostResponses: Array<Record<string, unknown>> = [];
        let activeSocket: NodeNet.Socket | undefined;
        let revision = 1;

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              activeSocket = socket;
              let buffer = "";
              socket.on("data", (chunk) => {
                buffer += chunk.toString("utf8");
                const parts = buffer.split("\n");
                buffer = parts.pop() ?? "";
                for (const raw of parts) {
                  if (!raw.trim()) continue;
                  const frame = JSON.parse(raw) as Record<string, unknown>;
                  if (frame.type === "host_response") {
                    hostResponses.push(frame);
                    continue;
                  }
                  const cmd = String(frame.command ?? "");
                  const id = String(frame.id ?? "");
                  if (cmd === "daemon_attach") {
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: "k",
                          session_id: "sid_1",
                          session_locator: "",
                          cwd: workspace,
                          model: "mock-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1", "tool_approval", "mcp_elicitation"],
                          history_projection: "metadata_only",
                        },
                      }) + "\n",
                    );
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "snapshot",
                        revision: 1,
                        history_projection: "metadata_only",
                        snapshot: makeBaseSnapshot(workspace),
                      }) + "\n",
                    );
                  } else if (cmd === "submit_prompt") {
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "submit_prompt",
                        success: true,
                        data: { queued: false, turn_id: "turn_rich" },
                      }) + "\n",
                    );
                  }
                }
              });
            });
            srv.listen(socketPath, () => resume(Effect.succeed(srv)));
          }),
          (srv) =>
            Effect.callback<void>((resume) => {
              srv.close(() => resume(Effect.void));
            }),
        );

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });

        // Adapter must register showsApprovalRequests for its instanceId
        assert.isTrue(yield* mcpSessions.areApprovalRequestsShown(PIKE_INSTANCE_ID));

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "approval-required",
          interactionMode: "default",
          cwd: workspace,
        });

        const runtime = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const drainFiber = yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        const providerThread = yield* runtime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });
        yield* runtime.startTurn(
          makeTurnInput({
            appThread: makeAppThread(workspace, selection, "approval-required"),
            providerThread,
            runOrdinal: 1,
            prompt: "Test deferred, nested codemode, and push hooks",
            modelSelection: selection,
            runtimePolicy: policy,
          }),
        );

        const takeUntilApprovalItem = () =>
          Effect.gen(function* () {
            let request: OrchestrationV2RuntimeRequest | undefined;
            let approvalItem:
              | Extract<
                  Extract<
                    ProviderAdapter.ProviderAdapterEvent,
                    { type: "turn_item.updated" }
                  >["turnItem"],
                  { type: "approval_request" }
                >
              | undefined;
            while (request === undefined || approvalItem === undefined) {
              const ev = yield* Queue.take(eventQueue);
              if (ev.type === "runtime_request.updated" && ev.runtimeRequest.status === "pending") {
                request = ev.runtimeRequest;
              }
              if (
                ev.type === "turn_item.updated" &&
                ev.turnItem.type === "approval_request" &&
                ev.turnItem.status === "waiting"
              ) {
                approvalItem = ev.turnItem;
              }
            }
            return { request, approvalItem };
          });

        // 1. Deferred unwrapped tool_call for MCP tool -> acceptForSession carries proposed_session_grants
        const proposedGrants = [
          {
            kind: "mcp_tool",
            mcp_server: "github",
            tool_name: "mcp__github__create_issue",
            label: "Allow github.create_issue for this session",
          },
        ];
        activeSocket!.write(
          JSON.stringify({
            type: "host_request",
            id: "hr_deferred",
            kind: "tool_approval",
            interaction_id: "int_deferred",
            turn_id: "turn_rich",
            tool_call_id: "c_def1",
            payload: {
              tool_call_id: "c_def1",
              tool_name: "mcp__github__create_issue",
              arguments_json: '{"title":"Bug"}',
              category: "mcp_mutating",
              nested_in_codemode: false,
              unwrapped_tool_call: true,
              target_paths: [],
              outside_root_paths: [],
              touches_workspace: false,
              mcp_server: "github",
              mcp_tool_name: "create_issue",
              read_only: false,
              proposed_session_grants: proposedGrants,
              reason: "Mutating MCP tool call",
            },
          }) + "\n",
        );

        const deferred = yield* takeUntilApprovalItem();
        assert.strictEqual(deferred.request.kind, "permission");
        assert.strictEqual(deferred.approvalItem.requestKind, "permission");
        assert.include(deferred.approvalItem.prompt ?? "", "github");
        assert.include(deferred.approvalItem.prompt ?? "", "create_issue");
        assert.isFalse(
          deferred.approvalItem.options?.some((opt) => opt.decision === "acceptAlways") ?? false,
        );
        assert.isTrue(
          deferred.approvalItem.options?.some((opt) => opt.decision === "acceptForSession") ??
            false,
        );

        yield* runtime.respondToRuntimeRequest({
          requestId: deferred.request.id,
          decision: "acceptForSession",
        });

        // 2. Nested codemode file edit outside workspace -> cancel
        activeSocket!.write(
          JSON.stringify({
            type: "host_request",
            id: "hr_codemode",
            kind: "tool_approval",
            interaction_id: "int_codemode",
            turn_id: "turn_rich",
            tool_call_id: "c_nested_edit",
            payload: {
              tool_call_id: "c_nested_edit",
              parent_tool_call_id: "c_cm_root",
              tool_name: "edit",
              arguments_json: '{"path":"/etc/hosts"}',
              category: "edit_outside_workspace",
              nested_in_codemode: true,
              unwrapped_tool_call: false,
              target_paths: ["/etc/hosts"],
              outside_root_paths: ["/etc/hosts"],
              touches_workspace: false,
              read_only: false,
              proposed_session_grants: [],
              reason: "Edit outside workspace roots",
            },
          }) + "\n",
        );

        const nested = yield* takeUntilApprovalItem();
        assert.strictEqual(nested.request.kind, "file-change");
        assert.include((nested.approvalItem.prompt ?? "").toLowerCase(), "codemode");
        assert.include(nested.approvalItem.prompt ?? "", "/etc/hosts");

        yield* runtime.respondToRuntimeRequest({
          requestId: nested.request.id,
          decision: "cancel",
        });

        // 3. T3 own pushHooks elicitation on t3-code -> correlates with McpProviderSessions
        const pushMessage = "Push main and run .husky/pre-push?";
        const t3ReqId = yield* mcpSessions.recordApprovalRequest(THREAD_ID, {
          message: pushMessage,
          pushHooks: { branch: "main", files: [".husky/pre-push"], commands: [] },
        });
        activeSocket!.write(
          JSON.stringify({
            type: "host_request",
            id: "hr_push",
            kind: "mcp_elicitation",
            interaction_id: "int_push",
            turn_id: "turn_rich",
            tool_call_id: "c_push",
            payload: {
              server_name: "t3-code",
              tool_call_id: "c_push",
              message: pushMessage,
              requested_schema_json:
                '{"type":"object","properties":{"approved":{"type":"boolean"}},"required":["approved"]}',
            },
          }) + "\n",
        );

        const pushApproval = yield* takeUntilApprovalItem();
        assert.strictEqual(pushApproval.request.kind, "mcp-elicitation");
        assert.isUndefined(pushApproval.approvalItem.appName);
        assert.deepStrictEqual(pushApproval.approvalItem.pushHooks, {
          branch: "main",
          files: [".husky/pre-push"],
          commands: [],
        });
        assert.isFalse(
          pushApproval.approvalItem.options?.some((opt) => opt.decision === "acceptForSession") ??
            false,
        );

        yield* runtime.respondToRuntimeRequest({
          requestId: pushApproval.request.id,
          decision: "accept",
        });

        const answered = yield* mcpSessions.takeApprovalRequest(THREAD_ID, t3ReqId);
        assert.strictEqual(answered?.approved, true);

        // 4. Open another request, then sever socket -> must settle pending request cleanly!
        revision += 1;
        activeSocket!.write(
          JSON.stringify({
            type: "host_request",
            id: "hr_disconnect",
            kind: "tool_approval",
            interaction_id: "int_disconnect",
            turn_id: "turn_rich",
            tool_call_id: "c_disc",
            payload: {
              tool_call_id: "c_disc",
              tool_name: "read",
              arguments_json: '{"path":"/etc/passwd"}',
              category: "read_outside_workspace",
              nested_in_codemode: false,
              unwrapped_tool_call: false,
              target_paths: ["/etc/passwd"],
              outside_root_paths: ["/etc/passwd"],
              touches_workspace: false,
              read_only: true,
              proposed_session_grants: [],
            },
          }) + "\n",
        );

        const discReq = yield* takeUntilApprovalItem();
        assert.strictEqual(discReq.request.kind, "file-read");

        activeSocket!.destroy();

        const disconnectEvents = yield* collectUntilTerminal(eventQueue);
        const settledDisc = disconnectEvents.find(
          (e) =>
            e.type === "runtime_request.updated" &&
            e.runtimeRequest.id === discReq.request.id &&
            (e.runtimeRequest.status === "expired" || e.runtimeRequest.status === "cancelled"),
        );
        assert.isDefined(settledDisc);

        assert.deepStrictEqual(hostResponses, [
          {
            type: "host_response",
            id: "hr_deferred",
            ok: true,
            result: {
              decision: "accept_for_session",
              session_grants: proposedGrants,
            },
          },
          {
            type: "host_response",
            id: "hr_codemode",
            ok: true,
            result: {
              decision: "cancel",
            },
          },
          {
            type: "host_response",
            id: "hr_push",
            ok: true,
            result: {
              action: "accept",
              content_json: '{"approved":true}',
            },
          },
        ]);

        yield* Fiber.interrupt(drainFiber);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.live(
    "injects ephemeral t3-code + user HTTP/stdio MCP servers, host instructions, and shell_env strictly in memory and incrementally reconciles changes",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-mcp-inject-" });
        const socketPath = NodePath.join(tempDir, "pike.sock");
        const workspace = NodePath.join(tempDir, "workspace");
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;

        const envId = EnvironmentId.make("env-local");
        yield* mcpSessions.set({
          environmentId: envId,
          threadId: THREAD_ID,
          providerSessionId: String(SESSION_ID),
          providerInstanceId: PIKE_INSTANCE_ID,
          endpoint: "http://127.0.0.1:43210/mcp",
          authorizationHeader: "Bearer secret-t3-token-1",
          browserToolsAvailable: true,
          capabilities: new Set(["orchestration", "preview", "device"]),
          agentDeviceEnvironment: {
            PATH: "/opt/device/bin:/usr/local/shim",
            PATH_SEPARATOR: ":",
            AGENT_DEVICE_SOCK: "/tmp/device.sock",
          },
          tools: {
            servers: [
              {
                name: McpServerName.make("docs"),
                transport: {
                  type: "http",
                  url: "https://docs.example.com/mcp",
                  headers: [
                    { name: "Authorization", value: "Bearer docs-secret-1", sensitive: true },
                    { name: "X-Empty-Redacted", value: "", sensitive: true, valueRedacted: true },
                  ],
                },
              },
              {
                name: McpServerName.make("fs-helper"),
                transport: {
                  type: "stdio",
                  command: "node",
                  args: ["helper.mjs", "--ro"],
                  env: [{ name: "HELPER_KEY", value: "stdio-secret-1", sensitive: true }],
                },
              },
            ],
            disabledSkills: ["noisy-skill"],
            fingerprint: "fp-1",
          },
        });

        const seenFrames: Array<Record<string, unknown>> = [];
        let revision = 1;
        let turnSeq = 0;

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              let buffer = "";
              socket.on("data", (chunk) => {
                buffer += chunk.toString("utf8");
                const parts = buffer.split("\n");
                buffer = parts.pop() ?? "";
                for (const raw of parts) {
                  if (!raw.trim()) continue;
                  const frame = JSON.parse(raw) as Record<string, unknown>;
                  seenFrames.push(frame);
                  const cmd = String(frame.command ?? "");
                  const id = String(frame.id ?? "");

                  if (cmd === "daemon_attach") {
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: "k",
                          session_id: "sid_1",
                          session_locator: "",
                          cwd: workspace,
                          model: "mock-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: [
                            "host_protocol_v1",
                            "ephemeral_mcp",
                            "reconcile_mcp_servers",
                          ],
                          history_projection: "metadata_only",
                        },
                      }) + "\n",
                    );
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "snapshot",
                        revision: 1,
                        history_projection: "metadata_only",
                        snapshot: makeBaseSnapshot(workspace),
                      }) + "\n",
                    );
                  } else if (cmd === "reconcile_mcp_servers") {
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "reconcile_mcp_servers",
                        success: true,
                      }) + "\n",
                    );
                  } else if (cmd === "submit_prompt") {
                    turnSeq += 1;
                    const turnId = `turn_${turnSeq}`;
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "submit_prompt",
                        success: true,
                        data: { queued: false, turn_id: turnId },
                      }) + "\n",
                    );
                    revision += 1;
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "patch",
                        revision,
                        patch: {
                          kind: "run_finished",
                          outcome: "completed",
                          finish_reason: "stop",
                          turn_id: turnId,
                          prompt_dropped: false,
                        },
                      }) + "\n",
                    );
                  }
                }
              });
            });
            srv.listen(socketPath, () => resume(Effect.succeed(srv)));
          }),
          (srv) =>
            Effect.callback<void>((resume) => {
              srv.close(() => resume(Effect.void));
            }),
        );

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });

        // Honest M1 subagent advertisement
        const caps = yield* adapter.getCapabilities();
        assert.strictEqual(caps.subagents.supportsSubagents, false);

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        });

        const runtime = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const drainFiber = yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        const providerThread = yield* runtime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });

        // Verify SessionSpec on daemon_attach
        const attachFrame = seenFrames.find((f) => f.command === "daemon_attach");
        assert.isDefined(attachFrame);
        const spec = (attachFrame!.params as Record<string, unknown>).session_spec as Record<
          string,
          unknown
        >;

        assert.strictEqual(spec.mcp_mode, "discover_config");
        assert.deepStrictEqual(spec.disabled_skills, ["noisy-skill"]);
        assert.deepStrictEqual(spec.shell_env, {
          env_overrides: {
            T3CODE_THREAD_ID: String(THREAD_ID),
            AGENT_DEVICE_SOCK: "/tmp/device.sock",
          },
          path_prepend: ["/opt/device/bin", "/usr/local/shim"],
        });

        const hostInstructions = String(spec.host_instructions ?? "");
        assert.include(
          hostInstructions,
          "Use `delegate_task` for subagents, including when the child uses your provider and model.",
        );
        assert.include(hostInstructions, "<pull_request_linking>");
        assert.include(hostInstructions, "## T3 Code browser");
        assert.include(hostInstructions, "## T3 Code devices");

        const hostSuffix = String(spec.host_system_suffix ?? "");
        assert.include(hostSuffix, "through the Pike harness");
        assert.notInclude(hostSuffix, "mock-golden");

        const servers = spec.explicit_mcp_servers as ReadonlyArray<Record<string, unknown>>;
        assert.strictEqual(servers.length, 3);
        const t3Server = servers.find((s) => s.name === "t3-code");
        assert.isDefined(t3Server);
        assert.strictEqual(t3Server!.transport, "http");
        assert.strictEqual(t3Server!.url, "http://127.0.0.1:43210/mcp");
        assert.strictEqual(t3Server!.exposure, "deferred");
        assert.deepStrictEqual(t3Server!.tool_exposure, {
          orchestrator_capabilities: "direct",
          delegate_task: "direct",
          task_status: "direct",
        });
        assert.deepStrictEqual(t3Server!.headers, {
          Authorization: "Bearer secret-t3-token-1",
        });
        assert.isUndefined(
          (t3Server!.headers as Record<string, unknown>)[MCP_TOOL_EXPOSURE_HEADER],
        );

        const docsServer = servers.find((s) => s.name === "docs");
        assert.deepStrictEqual(docsServer, {
          name: "docs",
          transport: "http",
          url: "https://docs.example.com/mcp",
          headers: { Authorization: "Bearer docs-secret-1" },
          enabled: true,
          exposure: "deferred",
        });

        const stdioServer = servers.find((s) => s.name === "fs-helper");
        assert.deepStrictEqual(stdioServer, {
          name: "fs-helper",
          transport: "stdio",
          argv: ["node", "helper.mjs", "--ro"],
          env: { HELPER_KEY: "stdio-secret-1" },
          enabled: true,
          exposure: "deferred",
        });

        // Zero secret persistence to disk: only pike.sock exists in tempDir
        assert.deepStrictEqual(NodeFS.readdirSync(tempDir), ["pike.sock"]);

        // Turn 1 with unchanged MCP config -> no reconcile_mcp_servers call
        const appThread = makeAppThread(workspace, selection);
        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "Turn 1",
            modelSelection: selection,
            runtimePolicy: policy,
          }),
        );
        yield* collectUntilTerminal(eventQueue);
        assert.strictEqual(
          seenFrames.filter((f) => f.command === "reconcile_mcp_servers").length,
          0,
        );

        // Rotate t3-code token, remove fs-helper, add linear, keep docs identical
        yield* mcpSessions.set({
          environmentId: envId,
          threadId: THREAD_ID,
          providerSessionId: String(SESSION_ID),
          providerInstanceId: PIKE_INSTANCE_ID,
          endpoint: "http://127.0.0.1:43210/mcp",
          authorizationHeader: "Bearer secret-t3-token-2",
          browserToolsAvailable: true,
          capabilities: new Set(["orchestration", "preview", "device"]),
          tools: {
            servers: [
              {
                name: McpServerName.make("docs"),
                transport: {
                  type: "http",
                  url: "https://docs.example.com/mcp",
                  headers: [
                    { name: "Authorization", value: "Bearer docs-secret-1", sensitive: true },
                  ],
                },
              },
              {
                name: McpServerName.make("linear"),
                transport: {
                  type: "http",
                  url: "https://linear.example.com/mcp",
                  headers: [{ name: "Authorization", value: "Bearer lin-tok", sensitive: true }],
                },
              },
            ],
            disabledSkills: ["noisy-skill"],
            fingerprint: "fp-2",
          },
        });

        yield* runtime.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 2,
            prompt: "Turn 2 after MCP rotation",
            modelSelection: selection,
            runtimePolicy: policy,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        const reconcileFrames = seenFrames.filter((f) => f.command === "reconcile_mcp_servers");
        assert.strictEqual(reconcileFrames.length, 1);
        const ops = (
          reconcileFrames[0]!.params as { operations: ReadonlyArray<Record<string, unknown>> }
        ).operations;
        assert.strictEqual(ops.length, 3);
        assert.isTrue(
          ops.some(
            (op) =>
              op.op === "upsert" &&
              op.server_name === "t3-code" &&
              ((op.server as Record<string, unknown>).headers as Record<string, string>)
                .Authorization === "Bearer secret-t3-token-2",
          ),
        );
        assert.isTrue(ops.some((op) => op.op === "upsert" && op.server_name === "linear"));
        assert.isTrue(ops.some((op) => op.op === "remove" && op.server_name === "fs-helper"));
        // Unchanged "docs" must NOT be touched!
        assert.isFalse(ops.some((op) => op.server_name === "docs"));
        // Still only 1 daemon_attach (zero restarts)
        assert.strictEqual(seenFrames.filter((f) => f.command === "daemon_attach").length, 1);

        yield* Fiber.interrupt(drainFiber);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.live(
    "replays verbatim golden fixture 04 (401 mcp_auth_refresh retry + reconcile_mcp_servers) and handles refresh timeout/failure gracefully",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-golden-04-" });
        const socketPath = NodePath.join(tempDir, "pike.sock");
        const workspace = NodePath.join(tempDir, "workspace");
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const envId = EnvironmentId.make("env-local");

        // Pre-populate McpProviderSessions with the refreshed token for "ephem"
        yield* mcpSessions.set({
          environmentId: envId,
          threadId: THREAD_ID,
          providerSessionId: String(SESSION_ID),
          providerInstanceId: PIKE_INSTANCE_ID,
          endpoint: "http://127.0.0.1:43210/mcp",
          authorizationHeader: "Bearer t3-tok",
          browserToolsAvailable: false,
          tools: {
            servers: [
              {
                name: McpServerName.make("ephem"),
                transport: {
                  type: "http",
                  url: "http://127.0.0.1:12345/mcp",
                  headers: [
                    {
                      name: "Authorization",
                      value: "Bearer golden-refreshed-tok",
                      sensitive: true,
                    },
                  ],
                },
              },
            ],
            disabledSkills: [],
            fingerprint: "fp-ephem-1",
          },
        });

        const raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/04_mcp_auth_refresh.jsonl", import.meta.url),
          ),
          "utf8",
        ).replaceAll("<WORKSPACE>", workspace);
        const header = JSON.stringify({
          type: "transcript_start",
          provider: "pike",
          protocol: "pike-host-protocol",
          version: "1",
          scenario: "04_mcp_auth_refresh",
        });
        const entries = raw
          .trim()
          .split("\n")
          .filter((line) => line.trim().length > 0)
          .map((line) => {
            const parsed = JSON.parse(line) as {
              readonly dir: "c2s" | "s2c";
              readonly frame: Record<string, unknown>;
            };
            return JSON.stringify(
              parsed.dir === "c2s"
                ? { type: "expect_outbound", frame: parsed.frame }
                : { type: "emit_inbound", frame: parsed.frame },
            );
          });
        const decoded = yield* decodeProviderReplayNdjson([header, ...entries].join("\n"));
        const transcript: ProviderReplayTranscript = materializeReplayTranscriptWorkspace(
          decoded,
          workspace,
        );

        let cursor = 0;
        const refreshDone = yield* Deferred.make<void>();
        const reconcileDone = yield* Deferred.make<void>();

        const flushInbound = (socket: NodeNet.Socket, matchRequestId?: string) => {
          let rewroteResponse = false;
          while (cursor < transcript.entries.length) {
            const entry = transcript.entries[cursor]!;
            if (entry.type === "expect_outbound") break;
            cursor += 1;
            if (entry.type !== "emit_inbound") continue;
            const frame = { ...(entry.frame as Record<string, unknown>) };
            if (frame.type === "response" && !rewroteResponse && matchRequestId !== undefined) {
              rewroteResponse = true;
              frame.id = matchRequestId;
            }
            socket.write(`${JSON.stringify(frame)}\n`);
          }
        };

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              let buffer = "";
              socket.on("data", (chunk) => {
                buffer += chunk.toString("utf8");
                const parts = buffer.split("\n");
                buffer = parts.pop() ?? "";
                for (const line of parts) {
                  if (!line.trim()) continue;
                  const frame = JSON.parse(line) as Record<string, unknown>;
                  const expected = transcript.entries[cursor];
                  if (expected === undefined || expected.type !== "expect_outbound") {
                    assert.fail(`Unexpected outbound frame at cursor ${cursor}: ${line}`);
                    continue;
                  }
                  const expectedFrame = expected.frame as Record<string, unknown>;
                  cursor += 1;

                  if (frame.type === "host_response") {
                    assert.deepStrictEqual(frame, expectedFrame);
                    Deferred.doneUnsafe(refreshDone, Exit.void);
                    flushInbound(socket);
                    continue;
                  }

                  assert.strictEqual(frame.command, expectedFrame.command);
                  if (frame.command === "reconcile_mcp_servers") {
                    const ops = (
                      frame.params as { operations: ReadonlyArray<Record<string, unknown>> }
                    ).operations;
                    assert.isTrue(
                      ops.some(
                        (op) =>
                          op.op === "upsert" &&
                          op.server_name === "ephem" &&
                          ((op.server as Record<string, unknown>).headers as Record<string, string>)
                            .Authorization === "Bearer golden-rotated-tok",
                      ),
                    );
                    flushInbound(socket, String(frame.id));
                    Deferred.doneUnsafe(reconcileDone, Exit.void);
                    continue;
                  }
                  flushInbound(socket, String(frame.id));
                }
              });
            });
            srv.listen(socketPath, () => resume(Effect.succeed(srv)));
          }),
          (srv) =>
            Effect.callback<void>((resume) => {
              srv.close(() => resume(Effect.void));
            }),
        );

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        });

        const runtime = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const drainFiber = yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        const providerThread = yield* runtime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });

        // Wait for automatic 401 mcp_auth_refresh host_response round-trip!
        yield* Deferred.await(refreshDone);

        // Turn 1 invokes mcp__ephem__echo and completes
        yield* runtime.startTurn(
          makeTurnInput({
            appThread: makeAppThread(workspace, selection),
            providerThread,
            runOrdinal: 1,
            prompt: "Invoke ephem echo",
            modelSelection: selection,
            runtimePolicy: policy,
          }),
        );
        const turn1Events = yield* collectUntilTerminal(eventQueue);
        const mcpToolDone = turn1Events.find(
          (e) =>
            e.type === "turn_item.updated" &&
            e.turnItem.type === "dynamic_tool" &&
            e.turnItem.toolName === "mcp__ephem__echo" &&
            e.turnItem.status === "completed",
        );
        assert.isDefined(mcpToolDone);

        // Rotate ephem token in McpProviderSessions -> resumeThread triggers reconcile_mcp_servers
        yield* mcpSessions.set({
          environmentId: envId,
          threadId: THREAD_ID,
          providerSessionId: String(SESSION_ID),
          providerInstanceId: PIKE_INSTANCE_ID,
          endpoint: "http://127.0.0.1:43210/mcp",
          authorizationHeader: "Bearer t3-tok",
          browserToolsAvailable: false,
          tools: {
            servers: [
              {
                name: McpServerName.make("ephem"),
                transport: {
                  type: "http",
                  url: "http://127.0.0.1:12345/mcp",
                  headers: [
                    { name: "Authorization", value: "Bearer golden-rotated-tok", sensitive: true },
                  ],
                },
              },
            ],
            disabledSkills: [],
            fingerprint: "fp-ephem-2",
          },
        });
        yield* runtime.resumeThread({
          threadId: THREAD_ID,
          providerThread,
          modelSelection: selection,
          runtimePolicy: policy,
        });
        yield* Deferred.await(reconcileDone);
        assert.strictEqual(cursor, transcript.entries.length);
        yield* Fiber.interrupt(drainFiber);

        // Part B: Verify 403 mcp_auth_refresh timeout and failure degrade cleanly without crashing
        const socketPath2 = NodePath.join(tempDir, "pike-refresh-fail.sock");
        const failResponses: Array<Record<string, unknown>> = [];
        const twoResponsesDone = yield* Deferred.make<void>();
        let serverSocket2: NodeNet.Socket | undefined;

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              serverSocket2 = socket;
              let buffer = "";
              socket.on("data", (chunk) => {
                buffer += chunk.toString("utf8");
                const parts = buffer.split("\n");
                buffer = parts.pop() ?? "";
                for (const line of parts) {
                  if (!line.trim()) continue;
                  const frame = JSON.parse(line) as Record<string, unknown>;
                  if (frame.type === "host_response") {
                    failResponses.push(frame);
                    if (failResponses.length >= 2) {
                      Deferred.doneUnsafe(twoResponsesDone, Exit.void);
                    }
                    continue;
                  }
                  if (frame.command === "daemon_attach") {
                    socket.write(
                      JSON.stringify({
                        id: frame.id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: "k2",
                          session_id: "sid_2",
                          session_locator: "",
                          cwd: workspace,
                          model: "mock-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1", "mcp_auth_refresh"],
                          history_projection: "metadata_only",
                        },
                      }) + "\n",
                    );
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "snapshot",
                        revision: 1,
                        history_projection: "metadata_only",
                        snapshot: makeBaseSnapshot(workspace),
                      }) + "\n",
                    );
                  }
                }
              });
            });
            srv.listen(socketPath2, () => resume(Effect.succeed(srv)));
          }),
          (srv) =>
            Effect.callback<void>((resume) => {
              srv.close(() => resume(Effect.void));
            }),
        );

        const slowRefreshStarted = yield* Deferred.make<void>();
        const failAdapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath2 }),
          environment: {},
          mcpAuthRefreshTimeoutMs: 50,
          refreshMcpAuthHeaders: ({ serverName }) =>
            serverName === "slow-srv"
              ? Effect.sync(() => {
                  Deferred.doneUnsafe(slowRefreshStarted, Exit.void);
                }).pipe(Effect.andThen(Effect.never))
              : Effect.fail(new PikeMcpAuthRefreshError({ detail: "token broker unavailable" })),
        });

        yield* failAdapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-fail-refresh"),
          modelSelection: selection,
          runtimePolicy: policy,
        });

        serverSocket2!.write(
          JSON.stringify({
            type: "host_request",
            id: "hr_timeout",
            kind: "mcp_auth_refresh",
            payload: { server_name: "slow-srv", http_status: 403 },
          }) + "\n",
        );
        serverSocket2!.write(
          JSON.stringify({
            type: "host_request",
            id: "hr_error",
            kind: "mcp_auth_refresh",
            payload: { server_name: "broken-srv", http_status: 401 },
          }) + "\n",
        );

        yield* Deferred.await(slowRefreshStarted);
        yield* Deferred.await(twoResponsesDone);

        const timeoutResp = failResponses.find((r) => r.id === "hr_timeout");
        const errorResp = failResponses.find((r) => r.id === "hr_error");
        assert.isDefined(timeoutResp);
        assert.isDefined(errorResp);
        assert.strictEqual(timeoutResp!.ok, true);
        assert.strictEqual((timeoutResp!.result as Record<string, unknown>).refreshed, false);
        assert.include(
          String((timeoutResp!.result as Record<string, unknown>).error_message).toLowerCase(),
          "timed out",
        );
        assert.strictEqual(errorResp!.ok, true);
        assert.strictEqual((errorResp!.result as Record<string, unknown>).refreshed, false);
        assert.include(
          String((errorResp!.result as Record<string, unknown>).error_message),
          "token broker unavailable",
        );
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.live(
    "emits non-blocking warning system_notice once for undecided workspaces with .pike/ resources and honors projectTrustPolicy strictly in memory",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-project-trust-" });
        const socketPath = NodePath.join(tempDir, "pike.sock");
        const workspace = NodePath.join(tempDir, "workspace");
        const configDir = NodePath.join(tempDir, "pike-config");
        NodeFS.mkdirSync(configDir, { recursive: true });

        const attachSpecs: Array<Record<string, unknown>> = [];
        let revision = 1;
        let turnSeq = 0;

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              let buffer = "";
              socket.on("data", (chunk) => {
                buffer += chunk.toString("utf8");
                const parts = buffer.split("\n");
                buffer = parts.pop() ?? "";
                for (const raw of parts) {
                  if (!raw.trim()) continue;
                  const frame = JSON.parse(raw) as Record<string, unknown>;
                  const cmd = String(frame.command ?? "");
                  const id = String(frame.id ?? "");

                  if (cmd === "daemon_attach") {
                    const params = (frame.params ?? {}) as Record<string, unknown>;
                    const spec = (params.session_spec ?? {}) as Record<string, unknown>;
                    attachSpecs.push(spec);
                    const override = spec.project_trust_override;
                    const resources =
                      override === true
                        ? {
                            config_dir: configDir,
                            project_trusted: true,
                            project_trust_state: "trusted",
                            has_trust_requiring_resources: true,
                            detected_local_resources: [".pike/config.json", ".pike/mcp.json"],
                            enable_skill_commands: true,
                            reload_generation: 0,
                            skills: [],
                            prompt_templates: [],
                            diagnostics: [],
                          }
                        : override === false
                          ? {
                              config_dir: configDir,
                              project_trusted: false,
                              project_trust_state: "untrusted",
                              has_trust_requiring_resources: true,
                              detected_local_resources: [".pike/config.json", ".pike/mcp.json"],
                              enable_skill_commands: true,
                              reload_generation: 0,
                              skills: [],
                              prompt_templates: [],
                              diagnostics: [],
                            }
                          : {
                              config_dir: configDir,
                              project_trusted: false,
                              project_trust_state: "undecided",
                              has_trust_requiring_resources: true,
                              detected_local_resources: [
                                ".pike/config.json",
                                ".pike/mcp.json",
                                ".pike/SYSTEM.md",
                              ],
                              enable_skill_commands: true,
                              reload_generation: 0,
                              skills: [],
                              prompt_templates: [],
                              diagnostics: [],
                            };
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: String(params.key ?? "k"),
                          session_id: `sid_${attachSpecs.length}`,
                          session_locator: "",
                          cwd: workspace,
                          model: "mock-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1", "project_trust"],
                          history_projection: "metadata_only",
                        },
                      }) + "\n",
                    );
                    revision = 1;
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "snapshot",
                        revision: 1,
                        history_projection: "metadata_only",
                        snapshot: makeBaseSnapshot(workspace, { resources }),
                      }) + "\n",
                    );
                  } else if (cmd === "submit_prompt") {
                    turnSeq += 1;
                    const turnId = `turn_trust_${turnSeq}`;
                    socket.write(
                      JSON.stringify({
                        id,
                        type: "response",
                        command: "submit_prompt",
                        success: true,
                        data: { queued: false, turn_id: turnId },
                      }) + "\n",
                    );
                    revision += 1;
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "patch",
                        revision,
                        patch: {
                          kind: "run_finished",
                          outcome: "completed",
                          finish_reason: "stop",
                          turn_id: turnId,
                          prompt_dropped: false,
                        },
                      }) + "\n",
                    );
                  }
                }
              });
            });
            srv.listen(socketPath, () => resume(Effect.succeed(srv)));
          }),
          (srv) =>
            Effect.callback<void>((resume) => {
              srv.close(() => resume(Effect.void));
            }),
        );

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: workspace,
        });

        // 1. respect_pike on undecided workspace -> omits project_trust_override and emits warning notice immediately on attach (before any turn)
        const respectAdapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({
            enabled: true,
            daemonSocketPath: socketPath,
            projectTrustPolicy: "respect_pike",
          }),
          environment: {},
        });
        const respectRuntime = yield* respectAdapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });
        const eq1 = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const df1 = yield* respectRuntime.events.pipe(
          Stream.runForEach((event) => Queue.offer(eq1, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const noticeItem = yield* Queue.take(eq1);
        assert.strictEqual(noticeItem.type, "turn_item.updated");
        if (noticeItem.type === "turn_item.updated") {
          assert.strictEqual(noticeItem.sessionScoped, true);
          assert.strictEqual(noticeItem.turnItem.runId, null);
          assert.strictEqual(noticeItem.turnItem.nodeId, null);
          assert.strictEqual(noticeItem.turnItem.type, "system_notice");
          if (noticeItem.turnItem.type === "system_notice") {
            assert.strictEqual(noticeItem.turnItem.level, "warning");
            assert.include(noticeItem.turnItem.message, ".pike/config.json");
            assert.include(noticeItem.turnItem.message, ".pike/mcp.json");
            assert.include(noticeItem.turnItem.message, ".pike/SYSTEM.md");
          }
        }

        const pt1 = yield* respectRuntime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });

        // Turn 1 on same undecided workspace -> no duplicate warning notice
        yield* respectRuntime.startTurn(
          makeTurnInput({
            appThread: makeAppThread(workspace, selection),
            providerThread: pt1,
            runOrdinal: 1,
            prompt: "Turn 1 on undecided workspace",
            modelSelection: selection,
            runtimePolicy: policy,
          }),
        );
        const t1Events = yield* collectUntilTerminal(eq1);
        assert.strictEqual(
          t1Events.filter(
            (e) => e.type === "turn_item.updated" && e.turnItem.type === "system_notice",
          ).length,
          0,
        );

        // Turn 2 on same undecided workspace -> no duplicate warning notice
        yield* respectRuntime.startTurn(
          makeTurnInput({
            appThread: makeAppThread(workspace, selection),
            providerThread: pt1,
            runOrdinal: 2,
            prompt: "Turn 2",
            modelSelection: selection,
            runtimePolicy: policy,
          }),
        );
        const t2Events = yield* collectUntilTerminal(eq1);
        assert.strictEqual(
          t2Events.filter(
            (e) => e.type === "turn_item.updated" && e.turnItem.type === "system_notice",
          ).length,
          0,
        );
        yield* Fiber.interrupt(df1);

        // 2. always -> project_trust_override: true, no undecided warning notice
        const alwaysAdapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({
            enabled: true,
            daemonSocketPath: socketPath,
            projectTrustPolicy: "always",
          }),
          environment: {},
        });
        const alwaysRuntime = yield* alwaysAdapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-trust-always"),
          modelSelection: selection,
          runtimePolicy: policy,
        });
        const eq2 = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const df2 = yield* alwaysRuntime.events.pipe(
          Stream.runForEach((event) => Queue.offer(eq2, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const pt2 = yield* alwaysRuntime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });
        yield* alwaysRuntime.startTurn(
          makeTurnInput({
            appThread: makeAppThread(workspace, selection),
            providerThread: pt2,
            runOrdinal: 3,
            prompt: "Turn with always trust",
            modelSelection: selection,
            runtimePolicy: policy,
          }),
        );
        const alwaysEvents = yield* collectUntilTerminal(eq2);
        assert.strictEqual(
          alwaysEvents.filter(
            (e) => e.type === "turn_item.updated" && e.turnItem.type === "system_notice",
          ).length,
          0,
        );
        yield* Fiber.interrupt(df2);

        // 3. never -> project_trust_override: false, no undecided warning notice
        const neverAdapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({
            enabled: true,
            daemonSocketPath: socketPath,
            projectTrustPolicy: "never",
          }),
          environment: {},
        });
        const neverRuntime = yield* neverAdapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-trust-never"),
          modelSelection: selection,
          runtimePolicy: policy,
        });
        const eq3 = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const df3 = yield* neverRuntime.events.pipe(
          Stream.runForEach((event) => Queue.offer(eq3, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const pt3 = yield* neverRuntime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: policy,
        });
        yield* neverRuntime.startTurn(
          makeTurnInput({
            appThread: makeAppThread(workspace, selection),
            providerThread: pt3,
            runOrdinal: 4,
            prompt: "Turn with never trust",
            modelSelection: selection,
            runtimePolicy: policy,
          }),
        );
        const neverEvents = yield* collectUntilTerminal(eq3);
        assert.strictEqual(
          neverEvents.filter(
            (e) => e.type === "turn_item.updated" && e.turnItem.type === "system_notice",
          ).length,
          0,
        );
        yield* Fiber.interrupt(df3);

        // Verify strict in-memory project_trust_override mapping and zero trust.json mutation!
        assert.strictEqual(attachSpecs.length, 3);
        assert.isUndefined(attachSpecs[0]!.project_trust_override);
        assert.strictEqual(attachSpecs[1]!.project_trust_override, true);
        assert.strictEqual(attachSpecs[2]!.project_trust_override, false);
        assert.isFalse(NodeFS.existsSync(NodePath.join(configDir, "trust.json")));
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it("scopes allow_in_plan_mode per-tool on t3-code mcp_server_rules while denying mutating tools and preserving M1 wire JSON shape when unset/false", () => {
    const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
      runtimeMode: "full-access",
      interactionMode: "default",
      cwd: "/tmp/ws",
    });

    const built = buildPikeExecutionPolicySpec(policy);
    const t3Rule = built.mcp_server_rules?.["t3-code"];
    assert.isDefined(t3Rule);
    // Must NOT set blanket allow_in_plan_mode on the t3-code server rule.
    assert.isUndefined(t3Rule?.allow_in_plan_mode);
    // Read-only / inspection t3-code tools are explicitly allowed in Plan Mode.
    for (const safeTool of [
      "orchestrator_capabilities",
      "task_status",
      "tool_search",
      "t3_thread_read",
      "t3_project_list",
      "t3_project_read",
      "t3_worktree_status",
      "t3_worktree_list",
      "t3_environment_links",
    ]) {
      assert.deepStrictEqual(t3Rule?.tool_rules?.[safeTool], { allow_in_plan_mode: true });
    }
    // Mutating t3-code tools must NOT be exempted in Plan Mode.
    for (const mutatingTool of [
      "delegate_task",
      "create_threads",
      "t3_thread_send",
      "t3_project_create",
      "t3_project_delete",
      "pull_request_merge",
      "t3_mcp_server_update",
      "schedule_task",
    ]) {
      assert.isUndefined(t3Rule?.tool_rules?.[mutatingTool]);
    }

    // When allowPlanModeExemptions is false, preserve exact M1 wire JSON shape.
    assert.deepStrictEqual(
      buildPikeExecutionPolicySpec(policy, undefined, { allowPlanModeExemptions: false }),
      {
        preset: "full_access",
      },
    );

    const approvalPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
      runtimeMode: "approval-required",
      interactionMode: "default",
      cwd: "/tmp/ws",
    });
    assert.deepStrictEqual(
      buildPikeExecutionPolicySpec(approvalPolicy, undefined, { allowPlanModeExemptions: false }),
      {
        preset: "approval_required",
        mcp_server_rules: {
          "t3-code": { read_only: "allow" },
        },
      },
    );

    // Per-tool rule helper emits plain string for M1 when allowInPlanMode is unset/false.
    assert.strictEqual(buildToolPolicyRule("allow"), "allow");
    assert.strictEqual(buildToolPolicyRule("allow", false), "allow");
    assert.deepStrictEqual(buildToolPolicyRule("allow", true), {
      disposition: "allow",
      allow_in_plan_mode: true,
    });
  });
});
