// @effect-diagnostics nodeBuiltinImport:off - tests replay checked-in golden transcripts over temp AF_UNIX sockets.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CheckpointId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
  type ProviderReplayTranscript,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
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
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { PikeSettings } from "../settings.ts";
import { makePikeAdapterV2 } from "./adapter.ts";

const decodePikeSettings = Schema.decodeSync(PikeSettings);

const PIKE_INSTANCE_ID = ProviderInstanceId.make("pike");
const THREAD_ID = ThreadId.make("thread-pike-1");
const SESSION_ID = ProviderSessionId.make("provider-session-pike-1");

const makeTestLayer = (options?: TestProviderHost.TestProviderHostOptions) =>
  Layer.mergeAll(
    NodeServices.layer,
    IdAllocator.layer,
    McpProviderSessions.layer,
    TestProviderHost.layer(options).pipe(Layer.provide(NodeServices.layer)),
  );

/**
 * Converts a verbatim Pike golden fixture (`{"dir":"c2s"|"s2c","frame":...}`)
 * into T3 Code's `ProviderReplayTranscript` NDJSON format and decodes it through
 * `@t3tools/provider-testing/replayTranscript`.
 */
function loadVerbatimPikeReplayTranscript(
  fixtureName: string,
  scenario: string,
  workspace: string,
) {
  return Effect.gen(function* () {
    const raw = NodeFS.readFileSync(
      NodeURL.fileURLToPath(new URL(`./__fixtures__/${fixtureName}`, import.meta.url)),
      "utf8",
    ).replaceAll("<WORKSPACE>", workspace);
    const header = JSON.stringify({
      type: "transcript_start",
      provider: "pike",
      protocol: "pike-host-protocol",
      version: "1",
      scenario,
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
        if (parsed.dir === "c2s") {
          return JSON.stringify({ type: "expect_outbound", frame: parsed.frame });
        }
        return JSON.stringify({ type: "emit_inbound", frame: parsed.frame });
      });
    const ndjson = [header, ...entries].join("\n");
    const decoded = yield* decodeProviderReplayNdjson(ndjson);
    return materializeReplayTranscriptWorkspace(decoded, workspace);
  });
}

/**
 * Serves a `ProviderReplayTranscript` over a real `AF_UNIX` socket.
 * Handles `daemon_attach` by matching the fixture's initial `initialize` + `snapshot`,
 * then replays each subsequent `expect_outbound` -> `emit_inbound` burst verbatim
 * (rewriting response `id` to match the live request `id` while asserting command parity).
 */
function startGoldenReplayUnixServer(input: {
  readonly socketPath: string;
  readonly transcript: ProviderReplayTranscript;
  readonly onCommand?: (
    command: string,
    frame: Record<string, unknown>,
    socket: NodeNet.Socket,
  ) => boolean;
}) {
  return Effect.gen(function* () {
    const entries = input.transcript.entries;
    let cursor = 0;
    const seenRequests: Array<Record<string, unknown>> = [];

    const flushInboundUntilNextOutbound = (
      socket: NodeNet.Socket,
      matchRequestId?: string,
      overrideResponseCommand?: string,
      attachResponseBuilder?: (initData: Record<string, unknown>) => Record<string, unknown>,
    ) => {
      let rewroteFirstResponse = false;
      while (cursor < entries.length) {
        const entry = entries[cursor]!;
        if (entry.type === "expect_outbound") break;
        cursor += 1;
        if (entry.type !== "emit_inbound") continue;
        const frame = { ...(entry.frame as Record<string, unknown>) };
        if (frame.type === "response" && !rewroteFirstResponse && matchRequestId !== undefined) {
          rewroteFirstResponse = true;
          frame.id = matchRequestId;
          if (overrideResponseCommand !== undefined) {
            frame.command = overrideResponseCommand;
          }
          if (attachResponseBuilder !== undefined && typeof frame.data === "object" && frame.data) {
            frame.data = attachResponseBuilder(frame.data as Record<string, unknown>);
          }
        }
        socket.write(`${JSON.stringify(frame)}\n`);
      }
    };

    const server = yield* Effect.acquireRelease(
      Effect.callback<NodeNet.Server>((resume) => {
        const srv = NodeNet.createServer((socket) => {
          let buffer = "";
          socket.on("data", (chunk) => {
            buffer += chunk.toString("utf8");
            const parts = buffer.split("\n");
            buffer = parts.pop() ?? "";
            for (const raw of parts) {
              if (!raw.trim()) continue;
              const req = JSON.parse(raw) as Record<string, unknown>;
              seenRequests.push(req);
              const cmd = String(req.command ?? "");
              if (input.onCommand?.(cmd, req, socket)) {
                continue;
              }
              if (cmd === "daemon_close_session") {
                socket.write(
                  JSON.stringify({
                    id: req.id,
                    type: "response",
                    command: "daemon_close_session",
                    success: true,
                    data: { key: (req.params as { key?: string } | undefined)?.key ?? "" },
                  }) + "\n",
                );
                continue;
              }
              const expected = entries[cursor];
              if (expected === undefined || expected.type !== "expect_outbound") {
                socket.write(
                  JSON.stringify({
                    id: req.id,
                    type: "response",
                    command: cmd,
                    success: false,
                    error_code: "protocol_error",
                    error: `Unexpected outbound command '${cmd}' at replay cursor ${cursor}`,
                  }) + "\n",
                );
                continue;
              }
              const expectedFrame = expected.frame as Record<string, unknown>;
              const expectedCmd = String(expectedFrame.command ?? "");
              cursor += 1;

              if (req.type === "host_response") {
                assert.strictEqual(expectedFrame.type, "host_response");
                assert.strictEqual(req.id, expectedFrame.id);
                assert.strictEqual(req.ok, expectedFrame.ok);
                assert.deepStrictEqual(req.result, expectedFrame.result);
                flushInboundUntilNextOutbound(socket);
                continue;
              }

              if (cmd === "daemon_attach" && expectedCmd === "initialize") {
                const params = (req.params ?? {}) as Record<string, unknown>;
                const spec = (params.session_spec ?? {}) as Record<string, unknown>;
                flushInboundUntilNextOutbound(
                  socket,
                  String(req.id),
                  "daemon_attach",
                  (initData) => ({
                    key: String(params.key ?? "t3:pike:thread-1"),
                    session_id: "sid_1",
                    session_locator: "",
                    cwd: String(spec.cwd ?? "/tmp/workspace"),
                    model: String(spec.model ?? "anth/claude-golden"),
                    reused: false,
                    pike_version: initData.pike_version,
                    protocol_version: initData.protocol_version,
                    capabilities: initData.capabilities,
                    history_projection: String(params.history_projection ?? "full"),
                  }),
                );
                continue;
              }

              assert.strictEqual(
                cmd,
                expectedCmd,
                `Expected outbound command '${expectedCmd}' but adapter sent '${cmd}'`,
              );
              flushInboundUntilNextOutbound(socket, String(req.id));
            }
          });
        });
        srv.listen(input.socketPath, () => resume(Effect.succeed(srv)));
      }),
      (srv) =>
        Effect.callback<void>((resume) => {
          srv.close(() => resume(Effect.void));
        }),
    );

    return { server, seenRequests };
  });
}

function makeAppThread(cwd: string, modelSelection: ModelSelection): OrchestrationV2AppThread {
  const now = DateTime.makeUnsafe(1_700_000_000_000);
  return {
    createdBy: "user",
    creationSource: "web",
    id: THREAD_ID,
    projectId: ProjectId.make("proj-1"),
    title: "Pike test thread",
    providerInstanceId: PIKE_INSTANCE_ID,
    modelSelection,
    runtimeMode: "full-access",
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
  readonly cwd: string;
}): ProviderAdapter.ProviderAdapterV2TurnInput {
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
    runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
      runtimeMode: "full-access",
      interactionMode: "default",
      cwd: input.cwd,
    }),
  };
}

function collectUntilTerminal(
  eventQueue: Queue.Dequeue<ProviderAdapter.ProviderAdapterV2Event>,
): Effect.Effect<ReadonlyArray<ProviderAdapter.ProviderAdapterV2Event>> {
  return Effect.gen(function* () {
    const collected: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
    for (;;) {
      const event = yield* Queue.take(eventQueue);
      collected.push(event);
      if (event.type === "turn.terminal") {
        return collected;
      }
    }
  });
}

describe("PikeAdapterV2", () => {
  it.live(
    "replays verbatim golden transcript 01: streaming reasoning, live ToolCallDelta, authoritative turn_id, and dual-scope telemetry",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-g01-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const transcript = yield* loadVerbatimPikeReplayTranscript(
          "01_handshake_and_turn_streaming.jsonl",
          "handshake-and-turn-streaming",
          tempDir,
        );
        const { seenRequests } = yield* startGoldenReplayUnixServer({
          socketPath,
          transcript,
        });

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({
            enabled: true,
            daemonSocketPath: socketPath,
            promptCacheScope: "session",
          }),
          environment: {},
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-golden",
          options: [
            { id: "thinking", value: "off" },
            { id: "codemode", value: "off" },
            { id: "cacheRetention", value: "long" },
          ],
        };
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });

        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy,
        });

        // Pipe session events into a queue for deterministic inspection
        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session.events.pipe(
          Stream.runForEach((ev) => Queue.offer(eventQueue, ev).pipe(Effect.asVoid)),
          Effect.forkScoped,
        );

        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy,
          providerSessionId: SESSION_ID,
        });
        assert.strictEqual(providerThread.nativeThreadRef?.strength, "strong");

        // Trigger set_cache_policy matching fixture 01 line 4 before turn 1
        yield* session.applyModelSelection!({
          providerThread,
          modelSelection: {
            ...selection,
            options: [
              { id: "thinking", value: "off" },
              { id: "codemode", value: "off" },
              { id: "cacheRetention", value: "long" },
            ],
          },
        });

        const appThread = makeAppThread(tempDir, selection);
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "Read sample.txt",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );

        const events = yield* collectUntilTerminal(eventQueue);

        // Verify startTurn sent reject_if_busy: true
        const submitReq = seenRequests.find((r) => r.command === "submit_prompt");
        assert.isDefined(submitReq);
        assert.strictEqual(
          (submitReq?.params as Record<string, unknown> | undefined)?.reject_if_busy,
          true,
        );

        // Authoritative native turn_id ("turn_1", strong)
        const turnUpdates = events.filter(
          (
            e,
          ): e is Extract<
            ProviderAdapter.ProviderAdapterV2Event,
            { type: "provider_turn.updated" }
          > => e.type === "provider_turn.updated",
        );
        assert.isAtLeast(turnUpdates.length, 2);
        assert.strictEqual(turnUpdates[0]?.providerTurn.nativeTurnRef?.nativeId, "turn_1");
        assert.strictEqual(turnUpdates[0]?.providerTurn.nativeTurnRef?.strength, "strong");

        // Streaming reasoning item
        const reasoningItems = events.flatMap((e) =>
          e.type === "turn_item.updated" && e.turnItem.type === "reasoning" ? [e.turnItem] : [],
        );
        assert.isAtLeast(reasoningItems.length, 1);
        assert.isTrue(reasoningItems.some((item) => item.text.includes("Checking sample.txt")));

        // Live ToolCallDelta -> tool_started -> tool_completed for tu_read_1
        const toolItems = events
          .filter(
            (
              e,
            ): e is Extract<
              ProviderAdapter.ProviderAdapterV2Event,
              { type: "turn_item.updated" }
            > => e.type === "turn_item.updated" && e.turnItem.type === "dynamic_tool",
          )
          .map((e) => e.turnItem);
        assert.isAtLeast(toolItems.length, 2);
        assert.isTrue(toolItems.some((item) => item.nativeItemRef?.nativeId === "tu_read_1"));
        const completedTool = toolItems.find(
          (item) => item.nativeItemRef?.nativeId === "tu_read_1" && item.status === "completed",
        );
        assert.isDefined(completedTool);

        // Final assistant message
        const assistantMessages = events
          .filter(
            (
              e,
            ): e is Extract<ProviderAdapter.ProviderAdapterV2Event, { type: "message.updated" }> =>
              e.type === "message.updated" && e.message.role === "assistant",
          )
          .map((e) => e.message);
        const finalAssistant = assistantMessages.at(-1);
        assert.isDefined(finalAssistant);
        assert.strictEqual(finalAssistant?.text, "Contents: golden-sample-line");
        assert.strictEqual(finalAssistant?.streaming, false);

        // Dual-scope telemetry: latest-call context occupancy AND summed per-turn billed usage
        const telemetryUpdates = turnUpdates.filter(
          (u) =>
            u.providerTurn.tokenUsage !== undefined || u.providerTurn.turnTokenUsage !== undefined,
        );
        assert.isAtLeast(telemetryUpdates.length, 2);

        const finalTelemetry = telemetryUpdates.at(-1)!.providerTurn;
        // Latest-call context occupancy from revision 16: used_tokens=1564, max=200000, threshold=183616, ttl=3600000
        assert.strictEqual(finalTelemetry.tokenUsage?.usedTokens, 1564);
        assert.strictEqual(finalTelemetry.tokenUsage?.maxTokens, 200000);
        assert.strictEqual(finalTelemetry.tokenUsage?.autoCompactThreshold, 183616);
        assert.strictEqual(finalTelemetry.tokenUsage?.promptCacheTtlMs, 3600000);
        assert.strictEqual(finalTelemetry.tokenUsage?.promptCacheExpiresAt, "<TIMESTAMP>");
        assert.strictEqual(finalTelemetry.tokenUsage?.inputTokens, 1550);
        assert.strictEqual(finalTelemetry.tokenUsage?.cachedInputTokens, 1500);
        assert.strictEqual(finalTelemetry.tokenUsage?.outputTokens, 14);

        // Summed per-turn billed totals from revision 16:
        // input(350) + cache_read(1600) + cache_write(1200, including cache_write_1h=1000) = 3150; output = 46
        assert.strictEqual(finalTelemetry.turnTokenUsage?.usageScope, "main_agent");
        assert.strictEqual(finalTelemetry.turnTokenUsage?.usageStatus, "complete");
        assert.strictEqual(finalTelemetry.turnTokenUsage?.inputTokens, 3150);
        assert.strictEqual(finalTelemetry.turnTokenUsage?.outputTokens, 46);
        assert.strictEqual(finalTelemetry.turnTokenUsage?.cachedInputTokens, 1600);
        assert.strictEqual(finalTelemetry.turnTokenUsage?.cacheCreationTokens, 1200);
        assert.strictEqual(finalTelemetry.turnTokenUsage?.hasSubagents, false);

        // Provider thread contextUsage updated
        const threadUsageUpdates = events.filter(
          (
            e,
          ): e is Extract<
            ProviderAdapter.ProviderAdapterV2Event,
            { type: "provider_thread.updated" }
          > => e.type === "provider_thread.updated" && e.providerThread.contextUsage !== null,
        );
        assert.isAtLeast(threadUsageUpdates.length, 1);
        assert.strictEqual(
          threadUsageUpdates.at(-1)?.providerThread.contextUsage?.usedTokens,
          1564,
        );

        // Terminal event
        const terminal = events.at(-1)!;
        assert.strictEqual(terminal.type, "turn.terminal");
        if (terminal.type === "turn.terminal") {
          assert.strictEqual(terminal.status, "completed");
          assert.strictEqual(terminal.threadDisposition, "reusable");
        }

        // Session Genesis is now committed -> codemode change must be rejected!
        const capabilities = yield* adapter.getCapabilities();
        const postGenesisCodemode = yield* adapter.planSelectionTransition({
          current: selection,
          target: {
            ...selection,
            options: [
              { id: "thinking", value: "off" },
              { id: "codemode", value: "on" },
              { id: "cacheRetention", value: "long" },
            ],
          },
          sessionCapabilities: capabilities,
        });
        assert.strictEqual(postGenesisCodemode.type, "reject");
        if (postGenesisCodemode.type === "reject") {
          assert.include(postGenesisCodemode.reason, "KV");
        }
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "replays verbatim golden transcript 03: pre-commit prompt_dropped, nativeTurnKept, active steerTurn, command_output.delta, and resumeTurn",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-g03-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const transcript = yield* loadVerbatimPikeReplayTranscript(
          "03_steering_interrupt_and_resume.jsonl",
          "steering-interrupt-and-resume",
          tempDir,
        );
        const { seenRequests } = yield* startGoldenReplayUnixServer({
          socketPath,
          transcript,
        });

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-golden",
        };
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });
        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy,
        });

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session.events.pipe(
          Stream.runForEach((ev) => Queue.offer(eventQueue, ev).pipe(Effect.asVoid)),
          Effect.forkScoped,
        );

        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy,
          providerSessionId: SESSION_ID,
        });
        const appThread = makeAppThread(tempDir, selection);

        // Turn 1: submit_prompt -> interrupt_run(clear_user_queue: true) -> prompt_dropped: true
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "drop-pre-commit",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        // Wait for prompt_admitted -> provider_turn.updated
        const turn1Started = yield* Queue.take(eventQueue);
        assert.strictEqual(turn1Started.type, "provider_turn.updated");
        const turn1Id =
          turn1Started.type === "provider_turn.updated"
            ? turn1Started.providerTurn.id
            : assert.fail("expected provider_turn.updated");

        yield* session.interruptTurn({
          providerThread,
          providerTurnId: turn1Id,
        });
        const turn1Events = yield* collectUntilTerminal(eventQueue);
        const turn1Terminal = turn1Events.at(-1)!;
        assert.strictEqual(turn1Terminal.type, "turn.terminal");
        if (turn1Terminal.type === "turn.terminal") {
          assert.strictEqual(turn1Terminal.status, "interrupted");
          assert.strictEqual(turn1Terminal.promptDropped, true);
        }

        // Verify interrupt_run sent clear_user_queue: true
        const intReq = seenRequests.find((r) => r.command === "interrupt_run");
        assert.strictEqual(
          (intReq?.params as Record<string, unknown> | undefined)?.clear_user_queue,
          true,
        );

        // nativeTurnKept queries has_turn_on_active_branch and returns false for dropped turn_1
        const kept = yield* session.nativeTurnKept!({
          providerThread,
          nativeTurnId: "turn_1",
        });
        assert.strictEqual(kept, false);

        // Turn 2: submit_prompt -> bash tool_started -> steerTurn -> command_output.delta -> completed
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 2,
            prompt: "run-steerable",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );

        // Drain events until bash command_execution starts running
        const turn2PreSteer: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
        let turn2Id: typeof turn1Id | undefined;
        for (;;) {
          const ev = yield* Queue.take(eventQueue);
          turn2PreSteer.push(ev);
          if (ev.type === "provider_turn.updated" && turn2Id === undefined) {
            turn2Id = ev.providerTurn.id;
          }
          if (
            ev.type === "turn_item.updated" &&
            ev.turnItem.type === "command_execution" &&
            ev.turnItem.status === "running"
          ) {
            break;
          }
        }
        assert.isDefined(turn2Id);

        const steerMessageId = MessageId.make("msg-steer-1");
        yield* session.steerTurn({
          threadId: THREAD_ID,
          runId: RunId.make("run-2"),
          providerThread,
          providerTurnId: turn2Id!,
          message: {
            messageId: steerMessageId,
            text: "STEER_DIRECTIVE",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
          },
        });

        const turn2PostSteer = yield* collectUntilTerminal(eventQueue);
        const turn2All = [...turn2PreSteer, ...turn2PostSteer];

        // Steer lifecycle: pending -> completed
        const steerEvents = turn2All.filter(
          (e): e is Extract<ProviderAdapter.ProviderAdapterV2Event, { type: "steer.updated" }> =>
            e.type === "steer.updated" && e.messageId === steerMessageId,
        );
        assert.isTrue(steerEvents.some((e) => e.status === "pending"));
        assert.isTrue(steerEvents.some((e) => e.status === "completed"));

        // Live command_output.delta streamed
        const cmdDeltas = turn2All.filter(
          (
            e,
          ): e is Extract<
            ProviderAdapter.ProviderAdapterV2Event,
            { type: "command_output.delta" }
          > => e.type === "command_output.delta",
        );
        assert.isTrue(cmdDeltas.some((d) => d.chunk.includes("tool-ok")));

        // Command execution settled with exitCode 0
        const settledBash = turn2All.find(
          (
            e,
          ): e is Extract<ProviderAdapter.ProviderAdapterV2Event, { type: "turn_item.updated" }> =>
            e.type === "turn_item.updated" &&
            e.turnItem.type === "command_execution" &&
            e.turnItem.status === "completed",
        );
        assert.isDefined(settledBash);
        if (settledBash?.turnItem.type === "command_execution") {
          assert.strictEqual(settledBash.turnItem.exitCode, 0);
        }

        // Turn 3: native resumeTurn -> resume_run -> turn_3 completes
        yield* session.resumeTurn!({
          appThread,
          threadId: THREAD_ID,
          runId: RunId.make("run-3"),
          runOrdinal: 3,
          providerTurnOrdinal: 3,
          attemptId: RunAttemptId.make("attempt-3"),
          rootNodeId: NodeId.make("root-node-3"),
          providerThread,
          messageId: MessageId.make("msg-resume-3"),
          modelSelection: selection,
          runtimePolicy,
        });

        const turn3Events = yield* collectUntilTerminal(eventQueue);
        const turn3Update = turn3Events.find(
          (
            e,
          ): e is Extract<
            ProviderAdapter.ProviderAdapterV2Event,
            { type: "provider_turn.updated" }
          > => e.type === "provider_turn.updated",
        );
        assert.strictEqual(turn3Update?.providerTurn.nativeTurnRef?.nativeId, "turn_3");
        const turn3FinalMsg = turn3Events
          .filter(
            (
              e,
            ): e is Extract<ProviderAdapter.ProviderAdapterV2Event, { type: "message.updated" }> =>
              e.type === "message.updated" && e.message.role === "assistant",
          )
          .at(-1);
        assert.strictEqual(turn3FinalMsg?.message.text, "Resumed from active cursor.");
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "applies thinking & cache_policy mid-run, defers switch_model until settle, closes sessions on destructive unload, and supports concurrent 1:1 thread sockets",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-midrun-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const fixture01Raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
          ),
          "utf8",
        );
        const snapshotEvent = fixture01Raw
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
          .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

        let activeConnections = 0;
        let maxConcurrentConnections = 0;
        const commandLog: Array<{
          readonly key: string;
          readonly command: string;
          readonly params: unknown;
        }> = [];
        let releaseTurnFinish: (() => void) | undefined;
        const switchModelSeen = yield* Deferred.make<string>();

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              activeConnections += 1;
              maxConcurrentConnections = Math.max(maxConcurrentConnections, activeConnections);
              let key = "";
              let revision = 0;
              let buf = "";

              socket.on("close", () => {
                activeConnections -= 1;
              });

              socket.on("data", (chunk) => {
                buf += chunk.toString("utf8");
                const parts = buf.split("\n");
                buf = parts.pop() ?? "";
                for (const raw of parts) {
                  if (!raw.trim()) continue;
                  const req = JSON.parse(raw) as Record<string, unknown>;
                  const cmd = String(req.command ?? "");
                  const params = (req.params ?? {}) as Record<string, unknown>;
                  commandLog.push({ key, command: cmd, params });

                  if (cmd === "daemon_attach") {
                    key = String(params.key ?? "");
                    const spec = (params.session_spec ?? {}) as Record<string, unknown>;
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key,
                          session_id: `sid_${key}`,
                          session_locator: "",
                          cwd: String(spec.cwd ?? tempDir),
                          model: String(spec.model ?? "anth/claude-sonnet-4"),
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1"],
                          history_projection: "metadata_only",
                        },
                      }) + "\n",
                    );
                    socket.write(
                      JSON.stringify({
                        ...snapshotEvent,
                        history_projection: "metadata_only",
                      }) + "\n",
                    );
                  } else if (cmd === "submit_prompt") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "submit_prompt",
                        success: true,
                        data: { queued: false, turn_id: "turn_mid_1" },
                      }) + "\n",
                    );
                    revision += 1;
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "patch",
                        revision,
                        patch: {
                          kind: "prompt_admitted",
                          prompt: String(params.prompt ?? ""),
                          synthetic: false,
                          turn_id: "turn_mid_1",
                        },
                      }) + "\n",
                    );
                    // Wait until test releases the gate before finishing the turn
                    releaseTurnFinish = () => {
                      if (socket.destroyed) return;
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
                            turn_id: "turn_mid_1",
                            prompt_dropped: false,
                          },
                        }) + "\n",
                      );
                    };
                  } else if (cmd === "set_thinking_level") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "set_thinking_level",
                        success: true,
                        data: { thinking_level: String(params.level ?? "high") },
                      }) + "\n",
                    );
                  } else if (cmd === "set_cache_policy") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "set_cache_policy",
                        success: true,
                        data: {
                          cache_retention: String(params.cache_retention ?? "long"),
                          prompt_cache_scope: String(params.prompt_cache_scope ?? "prefix"),
                        },
                      }) + "\n",
                    );
                  } else if (cmd === "switch_model") {
                    const model = String(params.model ?? "");
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "switch_model",
                        success: true,
                        data: { provider: "oai_gw", model, thinking_level: "high" },
                      }) + "\n",
                      () => {
                        Deferred.doneUnsafe(switchModelSeen, Exit.succeed(model));
                      },
                    );
                  } else if (cmd === "daemon_close_session") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_close_session",
                        success: true,
                        data: { key: String(params.key ?? "") },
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

        const baseSelection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-sonnet-4",
          options: [
            { id: "thinking", value: "low" },
            { id: "codemode", value: "off" },
            { id: "cacheRetention", value: "short" },
          ],
        };
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });

        // Open TWO concurrent thread sessions -> must hold 2 concurrent 1:1 AF_UNIX sockets!
        const session1 = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: baseSelection,
          runtimePolicy,
        });
        const session2 = yield* adapter.openSession({
          threadId: ThreadId.make("thread-pike-2"),
          providerSessionId: ProviderSessionId.make("provider-session-pike-2"),
          modelSelection: baseSelection,
          runtimePolicy,
        });
        assert.isAtLeast(maxConcurrentConnections, 2);

        const q1 = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session1.events.pipe(
          Stream.runForEach((ev) => Queue.offer(q1, ev).pipe(Effect.asVoid)),
          Effect.forkScoped,
        );

        const thread1 = yield* session1.ensureThread({
          threadId: THREAD_ID,
          modelSelection: baseSelection,
          runtimePolicy,
          providerSessionId: SESSION_ID,
        });

        // Start turn 1 (holds in-flight on finishTurnGate)
        yield* session1.startTurn(
          makeTurnInput({
            appThread: makeAppThread(tempDir, baseSelection),
            providerThread: thread1,
            runOrdinal: 1,
            prompt: "Long running turn",
            modelSelection: baseSelection,
            cwd: tempDir,
          }),
        );
        const startedEv = yield* Queue.take(q1);
        assert.strictEqual(startedEv.type, "provider_turn.updated");

        // Mid-run applyModelSelection changing thinking, cacheRetention, AND model:
        // thinking & cacheRetention must fire IMMEDIATELY; switch_model must DEFER until settle!
        yield* session1.applyModelSelection!({
          providerThread: thread1,
          modelSelection: {
            instanceId: PIKE_INSTANCE_ID,
            model: "oai_gw/gpt-5",
            options: [
              { id: "thinking", value: "high" },
              { id: "codemode", value: "off" },
              { id: "cacheRetention", value: "long" },
            ],
          },
        });

        assert.isTrue(commandLog.some((c) => c.command === "set_thinking_level"));
        assert.isTrue(commandLog.some((c) => c.command === "set_cache_policy"));
        assert.isFalse(
          commandLog.some((c) => c.command === "switch_model"),
          "switch_model must be deferred while a turn is active",
        );

        // Release turn finish -> deferred switch_model now executes cleanly after settle!
        releaseTurnFinish?.();
        yield* collectUntilTerminal(q1);
        const switchedModel = yield* Deferred.await(switchModelSeen);
        assert.strictEqual(switchedModel, "oai_gw/gpt-5");

        // Workspace cwd change via resumeThread closes old resident session via daemon_close_session and reattaches
        const otherDir = NodePath.join(tempDir, "other-ws");
        NodeFS.mkdirSync(otherDir, { recursive: true });
        yield* session1.resumeThread({
          providerThread: thread1,
          threadId: THREAD_ID,
          runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
            runtimeMode: "full-access",
            interactionMode: "default",
            cwd: otherDir,
          }),
        });
        assert.isTrue(commandLog.some((c) => c.command === "daemon_close_session"));
        const reattachCall = commandLog.filter((c) => c.command === "daemon_attach").at(-1);
        assert.strictEqual(
          (
            (reattachCall?.params as Record<string, unknown> | undefined)?.session_spec as
              | Record<string, unknown>
              | undefined
          )?.cwd,
          otherDir,
        );

        // Destructive unloadThread({ archive: true }) also sends daemon_close_session
        const closeCountBeforeUnload = commandLog.filter(
          (c) => c.command === "daemon_close_session",
        ).length;
        yield* session1.unloadThread!({ providerThread: thread1, archive: true });
        const closeCountAfterUnload = commandLog.filter(
          (c) => c.command === "daemon_close_session",
        ).length;
        assert.isAbove(closeCountAfterUnload, closeCountBeforeUnload);
        void session2;
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "fails openSession fast when host compatibility policy rates handshake version broken",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-compat-open-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const fixture01Raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
          ),
          "utf8",
        );
        const snapshotEvent = fixture01Raw
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
          .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              let buf = "";
              socket.on("data", (chunk) => {
                buf += chunk.toString("utf8");
                const nl = buf.indexOf("\n");
                if (nl === -1) return;
                const req = JSON.parse(buf.slice(0, nl)) as Record<string, unknown>;
                socket.write(
                  JSON.stringify({
                    id: req.id,
                    type: "response",
                    command: "daemon_attach",
                    success: true,
                    data: {
                      key: "k",
                      session_id: "sid_1",
                      session_locator: "",
                      cwd: tempDir,
                      model: "anth/claude-golden",
                      reused: false,
                      pike_version: "0.0.1",
                      protocol_version: 1,
                      capabilities: ["host_protocol_v1"],
                      history_projection: "metadata_only",
                    },
                  }) + "\n",
                );
                socket.write(JSON.stringify(snapshotEvent) + "\n");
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

        const exit = yield* Effect.exit(
          adapter.openSession({
            threadId: THREAD_ID,
            providerSessionId: SESSION_ID,
            modelSelection: { instanceId: PIKE_INSTANCE_ID, model: "anth/claude-golden" },
            runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
              runtimeMode: "full-access",
              interactionMode: "default",
              cwd: tempDir,
            }),
          }),
        );
        assert.isTrue(Exit.isFailure(exit));
        if (Exit.isFailure(exit)) {
          assert.include(String(exit.cause), "0.0.1");
        }
      }).pipe(
        Effect.scoped,
        Effect.provide(
          makeTestLayer({
            compatibility: () =>
              Effect.succeed({
                status: "broken",
                message: "Pike 0.0.1 is incompatible with this T3 Code version.",
                recommendedVersion: "0.1.0",
                recommendedRange: ">=0.1.0",
              }),
          }),
        ),
      ),
  );

  it.live("settles active turn and open tools cleanly when daemon socket drops mid-turn", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-drop-" });
      const socketPath = NodePath.join(tempDir, "daemon.sock");
      const fixture01Raw = NodeFS.readFileSync(
        NodeURL.fileURLToPath(
          new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
        ),
        "utf8",
      );
      const snapshotEvent = fixture01Raw
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
        .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

      let activeSocket: NodeNet.Socket | undefined;
      yield* Effect.acquireRelease(
        Effect.callback<NodeNet.Server>((resume) => {
          const srv = NodeNet.createServer((socket) => {
            activeSocket = socket;
            let buf = "";
            socket.on("data", (chunk) => {
              buf += chunk.toString("utf8");
              const parts = buf.split("\n");
              buf = parts.pop() ?? "";
              for (const raw of parts) {
                if (!raw.trim()) continue;
                const req = JSON.parse(raw) as Record<string, unknown>;
                if (req.command === "daemon_attach") {
                  socket.write(
                    JSON.stringify({
                      id: req.id,
                      type: "response",
                      command: "daemon_attach",
                      success: true,
                      data: {
                        key: "k",
                        session_id: "sid_drop",
                        session_locator: "",
                        cwd: tempDir,
                        model: "anth/claude-golden",
                        reused: false,
                        pike_version: "0.1.0",
                        protocol_version: 1,
                        capabilities: ["host_protocol_v1"],
                        history_projection: "metadata_only",
                      },
                    }) + "\n",
                  );
                  socket.write(JSON.stringify(snapshotEvent) + "\n");
                } else if (req.command === "submit_prompt") {
                  socket.write(
                    JSON.stringify({
                      id: req.id,
                      type: "response",
                      command: "submit_prompt",
                      success: true,
                      data: { queued: false, turn_id: "turn_drop" },
                    }) + "\n",
                  );
                  socket.write(
                    JSON.stringify({
                      type: "event",
                      event: "patch",
                      revision: 1,
                      patch: {
                        kind: "prompt_admitted",
                        prompt: "crash mid tool",
                        synthetic: false,
                        turn_id: "turn_drop",
                      },
                    }) + "\n",
                  );
                  socket.write(
                    JSON.stringify({
                      type: "event",
                      event: "patch",
                      revision: 2,
                      patch: {
                        kind: "tool_started",
                        tool: {
                          tool_call_id: "tc_drop_1",
                          tool_name: "bash",
                          arguments_json: '{"command":"sleep 60"}',
                          running: true,
                        },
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

      const selection: ModelSelection = {
        instanceId: PIKE_INSTANCE_ID,
        model: "anth/claude-golden",
      };
      const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: tempDir,
      });
      const session = yield* adapter.openSession({
        threadId: THREAD_ID,
        providerSessionId: SESSION_ID,
        modelSelection: selection,
        runtimePolicy,
      });

      const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
      const pumpFiber = yield* session.events.pipe(
        Stream.runForEach((ev) => Queue.offer(eventQueue, ev).pipe(Effect.asVoid)),
        Effect.ignore,
        Effect.forkScoped,
      );

      const thread = yield* session.ensureThread({
        threadId: THREAD_ID,
        modelSelection: selection,
        runtimePolicy,
        providerSessionId: SESSION_ID,
      });
      yield* session.startTurn(
        makeTurnInput({
          appThread: makeAppThread(tempDir, selection),
          providerThread: thread,
          runOrdinal: 1,
          prompt: "crash mid tool",
          modelSelection: selection,
          cwd: tempDir,
        }),
      );

      // Wait for tool_started to project
      for (;;) {
        const ev = yield* Queue.take(eventQueue);
        if (ev.type === "turn_item.updated" && ev.turnItem.type === "command_execution") {
          break;
        }
      }

      // Abruptly destroy the daemon socket mid-turn
      activeSocket?.destroy();

      const afterDrop = yield* collectUntilTerminal(eventQueue);
      // Open bash tool must be settled before turn.terminal
      const settledTool = afterDrop.find(
        (e): e is Extract<ProviderAdapter.ProviderAdapterV2Event, { type: "turn_item.updated" }> =>
          e.type === "turn_item.updated" &&
          e.turnItem.type === "command_execution" &&
          e.turnItem.status !== "running",
      );
      assert.isDefined(settledTool);

      const terminal = afterDrop.at(-1)!;
      assert.strictEqual(terminal.type, "turn.terminal");
      if (terminal.type === "turn.terminal") {
        assert.strictEqual(terminal.status, "failed");
        assert.strictEqual(terminal.threadDisposition, "broken");
        if (terminal.status === "failed") {
          assert.strictEqual(terminal.failure.class, "transport_error");
        }
      }
      yield* Fiber.interrupt(pumpFiber).pipe(Effect.ignore);
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "plans pre-genesis codemode toggle as restart_session and recovers from daemon codemode drift via daemon_close_session",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-codemode-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const fixture01Raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
          ),
          "utf8",
        );
        const snapshotEvent = fixture01Raw
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
          .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

        let activeCodemode: string | undefined;
        const seenCommands: Array<string> = [];

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              let buf = "";
              socket.on("data", (chunk) => {
                buf += chunk.toString("utf8");
                const parts = buf.split("\n");
                buf = parts.pop() ?? "";
                for (const raw of parts) {
                  if (!raw.trim()) continue;
                  const req = JSON.parse(raw) as Record<string, unknown>;
                  const cmd = String(req.command ?? "");
                  seenCommands.push(cmd);
                  const params = (req.params ?? {}) as Record<string, unknown>;
                  if (cmd === "daemon_attach") {
                    const spec = (params.session_spec ?? {}) as Record<string, unknown>;
                    const requestedCodemode =
                      typeof spec.codemode === "string" ? spec.codemode : "off";
                    if (activeCodemode !== undefined && activeCodemode !== requestedCodemode) {
                      socket.write(
                        JSON.stringify({
                          id: req.id,
                          type: "response",
                          command: "daemon_attach",
                          success: false,
                          error_code: "invalid_argument",
                          error: `keyed session '${String(params.key)}' codemode policy mismatch`,
                        }) + "\n",
                      );
                      continue;
                    }
                    activeCodemode = requestedCodemode;
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: String(params.key),
                          session_id: `sid_${requestedCodemode}`,
                          session_locator: "",
                          cwd: tempDir,
                          model: "anth/claude-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1"],
                          history_projection: "metadata_only",
                        },
                      }) + "\n",
                    );
                    socket.write(JSON.stringify(snapshotEvent) + "\n");
                  } else if (cmd === "daemon_close_session") {
                    activeCodemode = undefined;
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_close_session",
                        success: true,
                        data: { key: String(params.key ?? "") },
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

        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });
        const selOff: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-golden",
          options: [{ id: "codemode", value: "off" }],
        };
        const selOn: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-golden",
          options: [{ id: "codemode", value: "on" }],
        };

        // Open pre-genesis session with codemode=off
        const firstScope = yield* Scope.make();
        yield* adapter
          .openSession({
            threadId: THREAD_ID,
            providerSessionId: SESSION_ID,
            modelSelection: selOff,
            runtimePolicy,
          })
          .pipe(Scope.provide(firstScope));

        // Pre-genesis codemode change -> restart_session
        const caps = yield* adapter.getCapabilities();
        const plan = yield* adapter.planSelectionTransition({
          current: selOff,
          target: selOn,
          sessionCapabilities: caps,
        });
        assert.deepStrictEqual(plan, { type: "restart_session" });

        // Close first session socket and reopen with codemode=on -> adapter closes mismatched session via daemon_close_session and reattaches cleanly
        yield* Scope.close(firstScope, Exit.void);
        const reopened = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-reopened"),
          modelSelection: selOn,
          runtimePolicy,
        });
        assert.strictEqual(reopened.providerSession.status, "ready");
        assert.include(seenCommands, "daemon_close_session");
        assert.strictEqual(activeCodemode, "on");
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "accumulates OpenAI-style continuation assistant_tool_call_delta patches that omit id and name by index",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-cont-delta-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const fixture01Raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
          ),
          "utf8",
        );
        const snapshotEvent = fixture01Raw
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
          .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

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
                  const req = JSON.parse(raw) as Record<string, unknown>;
                  const cmd = String(req.command ?? "");
                  const params = (req.params ?? {}) as Record<string, unknown>;
                  if (cmd === "daemon_attach") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: String(params.key),
                          session_id: "sid_cont_delta",
                          session_locator: "",
                          cwd: tempDir,
                          model: "magpie/codex/gpt-6-luna",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1", "live_tool_call_delta"],
                          history_projection: "metadata_only",
                        },
                      }) + "\n",
                    );
                    socket.write(JSON.stringify(snapshotEvent) + "\n");
                  } else if (cmd === "submit_prompt") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "submit_prompt",
                        success: true,
                        data: { queued: false, turn_id: "turn_cont_1" },
                      }) + "\n",
                    );
                    const frames = [
                      {
                        type: "event",
                        event: "patch",
                        revision: 1,
                        patch: {
                          kind: "prompt_admitted",
                          prompt: "run echo",
                          synthetic: false,
                          turn_id: "turn_cont_1",
                        },
                      },
                      {
                        type: "event",
                        event: "patch",
                        revision: 2,
                        patch: {
                          kind: "assistant_tool_call_delta",
                          index: 0,
                          id: "call_stream_cont",
                          name: "bash",
                          arguments_delta: '{"com',
                        },
                      },
                      {
                        type: "event",
                        event: "patch",
                        revision: 3,
                        patch: {
                          kind: "assistant_tool_call_delta",
                          index: 0,
                          arguments_delta: 'mand":"echo ok"}',
                        },
                      },
                      {
                        type: "event",
                        event: "patch",
                        revision: 4,
                        patch: {
                          kind: "run_finished",
                          outcome: "completed",
                          finish_reason: "stop",
                          turn_id: "turn_cont_1",
                          prompt_dropped: false,
                        },
                      },
                    ];
                    for (const frame of frames) {
                      socket.write(JSON.stringify(frame) + "\n");
                    }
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

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "magpie/codex/gpt-6-luna",
        };
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });
        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy,
        });

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* Stream.runForEach(session.events, (event) => Queue.offer(eventQueue, event)).pipe(
          Effect.forkScoped,
        );

        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy,
          providerSessionId: SESSION_ID,
        });

        const appThread = makeAppThread(tempDir, selection);
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "run echo",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );

        const collected = yield* collectUntilTerminal(eventQueue);
        const commandUpdates = collected.filter(
          (event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "command_execution",
        );
        assert.isAtLeast(commandUpdates.length, 2);
        assert.isTrue(
          commandUpdates.some(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "command_execution" &&
              event.turnItem.input === "echo ok",
          ),
        );
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live("unwraps deferred tool_call UI identity on tool_started and tool_completed", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-deferred-unwrap-" });
      const socketPath = NodePath.join(tempDir, "daemon.sock");
      const fixture01Raw = NodeFS.readFileSync(
        NodeURL.fileURLToPath(
          new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
        ),
        "utf8",
      );
      const snapshotEvent = fixture01Raw
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
        .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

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
                const req = JSON.parse(raw) as Record<string, unknown>;
                const cmd = String(req.command ?? "");
                const params = (req.params ?? {}) as Record<string, unknown>;
                if (cmd === "daemon_attach") {
                  socket.write(
                    JSON.stringify({
                      id: req.id,
                      type: "response",
                      command: "daemon_attach",
                      success: true,
                      data: {
                        key: String(params.key),
                        session_id: "sid_unwrap",
                        session_locator: "",
                        cwd: tempDir,
                        model: "anth/claude-golden",
                        reused: false,
                        pike_version: "0.1.0",
                        protocol_version: 1,
                        capabilities: ["host_protocol_v1", "live_tool_call_delta"],
                        history_projection: "metadata_only",
                      },
                    }) +
                      "\n" +
                      JSON.stringify(snapshotEvent) +
                      "\n",
                  );
                } else if (cmd === "submit_prompt") {
                  const frames = [
                    {
                      id: req.id,
                      type: "response",
                      command: "submit_prompt",
                      success: true,
                      data: { queued: false, turn_id: "turn_unwrap_1" },
                    },
                    {
                      type: "event",
                      event: "patch",
                      revision: 1,
                      patch: {
                        kind: "prompt_admitted",
                        prompt: "list tasks",
                        synthetic: false,
                        turn_id: "turn_unwrap_1",
                      },
                    },
                    {
                      type: "event",
                      event: "patch",
                      revision: 2,
                      patch: {
                        kind: "assistant_tool_call_delta",
                        index: 0,
                        id: "call_deferred_1",
                        name: "tool_call",
                        arguments_delta:
                          '{"name":"mcp__t3-code__list_tasks","arguments":{"status":"open"}}',
                      },
                    },
                    {
                      type: "event",
                      event: "patch",
                      revision: 3,
                      patch: {
                        kind: "tool_started",
                        tool: {
                          tool_call_id: "call_deferred_1",
                          tool_name: "mcp__t3-code__list_tasks",
                          arguments_json: '{"status":"open"}',
                          running: true,
                        },
                      },
                    },
                    {
                      type: "event",
                      event: "patch",
                      revision: 4,
                      patch: {
                        kind: "tool_completed",
                        tool_call_id: "call_deferred_1",
                        record_id: "rec_tool_deferred_1",
                        parent_id: "rec_assistant_1",
                        timestamp: "2026-12-09T12:00:02Z",
                        turn_id: "turn_unwrap_1",
                        record: {
                          type: "tool_result",
                          tool_call_id: "call_deferred_1",
                          tool_name: "mcp__t3-code__list_tasks",
                          arguments_json: '{"status":"open"}',
                          success: true,
                          content: '{"tasks":[]}',
                        },
                      },
                    },
                    {
                      type: "event",
                      event: "patch",
                      revision: 5,
                      patch: {
                        kind: "run_finished",
                        outcome: "completed",
                        finish_reason: "stop",
                        turn_id: "turn_unwrap_1",
                        prompt_dropped: false,
                      },
                    },
                  ];
                  socket.write(frames.map((frame) => JSON.stringify(frame)).join("\n") + "\n");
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
      const selection: ModelSelection = {
        instanceId: PIKE_INSTANCE_ID,
        model: "anth/claude-golden",
      };
      const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: tempDir,
      });
      const session = yield* adapter.openSession({
        threadId: THREAD_ID,
        providerSessionId: SESSION_ID,
        modelSelection: selection,
        runtimePolicy,
      });
      const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
      yield* Stream.runForEach(session.events, (event) => Queue.offer(eventQueue, event)).pipe(
        Effect.forkScoped,
      );
      const providerThread = yield* session.ensureThread({
        threadId: THREAD_ID,
        modelSelection: selection,
        runtimePolicy,
        providerSessionId: SESSION_ID,
      });
      yield* session.startTurn(
        makeTurnInput({
          appThread: makeAppThread(tempDir, selection),
          providerThread,
          runOrdinal: 1,
          prompt: "list tasks",
          modelSelection: selection,
          cwd: tempDir,
        }),
      );

      const collected = yield* collectUntilTerminal(eventQueue);
      const dynamicTools = collected
        .filter(
          (event) => event.type === "turn_item.updated" && event.turnItem.type === "dynamic_tool",
        )
        .map((event) => (event.type === "turn_item.updated" ? event.turnItem : null));
      const runningUpdates = dynamicTools.filter((item) => item?.status === "running");
      const runningUpdate = runningUpdates.at(-1);
      const completedUpdate = dynamicTools.find((item) => item?.status === "completed");
      assert.isAtLeast(runningUpdates.length, 2);
      assert.isDefined(runningUpdate);
      assert.isDefined(completedUpdate);
      if (runningUpdate?.type === "dynamic_tool") {
        assert.strictEqual(runningUpdate.toolName, "mcp__t3-code__list_tasks");
        assert.strictEqual(runningUpdate.title, "mcp__t3-code__list_tasks");
        assert.deepStrictEqual(runningUpdate.input, { status: "open" });
      }
      if (completedUpdate?.type === "dynamic_tool") {
        assert.strictEqual(completedUpdate.toolName, "mcp__t3-code__list_tasks");
        assert.strictEqual(completedUpdate.title, "mcp__t3-code__list_tasks");
      }
    }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "projects coalesced turn/steer patches delivered in the same chunk as RPC responses and rolls back failed submit_prompt",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-coalesced-race-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const fixture01Raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
          ),
          "utf8",
        );
        const snapshotEvent = fixture01Raw
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
          .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

        let submitCount = 0;
        let rev = 1;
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
                  const req = JSON.parse(raw) as Record<string, unknown>;
                  const cmd = String(req.command ?? "");
                  const params = (req.params ?? {}) as Record<string, unknown>;
                  if (cmd === "daemon_attach") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: String(params.key),
                          session_id: "sid_coalesced",
                          session_locator: "",
                          cwd: tempDir,
                          model: "anth/claude-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1", "live_tool_call_delta"],
                          history_projection: "metadata_only",
                        },
                      }) +
                        "\n" +
                        JSON.stringify(snapshotEvent) +
                        "\n",
                    );
                  } else if (cmd === "submit_prompt") {
                    submitCount += 1;
                    if (submitCount === 1) {
                      // Fail the first submit_prompt to verify rollback clears activeTurn cleanly.
                      socket.write(
                        JSON.stringify({
                          id: req.id,
                          type: "response",
                          command: "submit_prompt",
                          success: false,
                          error_code: "busy",
                          error: "transient busy",
                        }) + "\n",
                      );
                    } else {
                      // Send response + early text delta in the exact same TCP/Unix chunk (before steer arrives).
                      const burst = [
                        {
                          id: req.id,
                          type: "response",
                          command: "submit_prompt",
                          success: true,
                          data: { queued: false, turn_id: "turn_race_1" },
                        },
                        {
                          type: "event",
                          event: "patch",
                          revision: rev++,
                          patch: {
                            kind: "prompt_admitted",
                            prompt: "coalesced turn",
                            synthetic: false,
                            turn_id: "turn_race_1",
                          },
                        },
                        {
                          type: "event",
                          event: "patch",
                          revision: rev++,
                          patch: {
                            kind: "assistant_text_delta",
                            text: "early chunk before rpc wake",
                          },
                        },
                      ];
                      socket.write(burst.map((frame) => JSON.stringify(frame)).join("\n") + "\n");
                    }
                  } else if (cmd === "steer_prompt") {
                    // Send steer response + user_prompt record + run_finished in one coalesced write.
                    const burst = [
                      {
                        id: req.id,
                        type: "response",
                        command: "steer_prompt",
                        success: true,
                        data: { queued: true, mode: "steer" },
                      },
                      {
                        type: "event",
                        event: "patch",
                        revision: rev++,
                        patch: {
                          kind: "record_appended",
                          record_id: "rec_steer_1",
                          parent_id: "rec_turn_1",
                          timestamp: "2026-12-09T12:00:05Z",
                          turn_id: "turn_race_steer",
                          record: {
                            type: "user_prompt",
                            id: "rec_steer_1",
                            text: "steer right now",
                            turn_id: "turn_race_steer",
                            timestamp: "2026-12-09T12:00:05Z",
                          },
                        },
                      },
                      {
                        type: "event",
                        event: "patch",
                        revision: rev++,
                        patch: {
                          kind: "assistant_text_delta",
                          text: " steered answer",
                        },
                      },
                      {
                        type: "event",
                        event: "patch",
                        revision: rev++,
                        patch: {
                          kind: "run_finished",
                          outcome: "completed",
                          finish_reason: "stop",
                          turn_id: "turn_race_steer",
                          prompt_dropped: false,
                        },
                      },
                    ];
                    socket.write(burst.map((frame) => JSON.stringify(frame)).join("\n") + "\n");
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
        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-golden",
        };
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });
        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy,
        });
        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* Stream.runForEach(session.events, (event) => Queue.offer(eventQueue, event)).pipe(
          Effect.forkScoped,
        );
        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy,
          providerSessionId: SESSION_ID,
        });
        const appThread = makeAppThread(tempDir, selection);

        // First submit_prompt fails -> must roll back activeTurn cleanly.
        const firstExit = yield* Effect.exit(
          session.startTurn(
            makeTurnInput({
              appThread,
              providerThread,
              runOrdinal: 1,
              prompt: "will fail",
              modelSelection: selection,
              cwd: tempDir,
            }),
          ),
        );
        assert.isTrue(Exit.isFailure(firstExit));

        // Second submit_prompt succeeds with coalesced early assistant_text_delta.
        const turn2Input = makeTurnInput({
          appThread,
          providerThread,
          runOrdinal: 2,
          prompt: "coalesced turn",
          modelSelection: selection,
          cwd: tempDir,
        });
        yield* session.startTurn(turn2Input);
        // Wait for the coalesced early text delta before steering.
        const seenBeforeSteer: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
        while (true) {
          const ev = yield* Queue.take(eventQueue);
          seenBeforeSteer.push(ev);
          if (
            ev.type === "turn_item.updated" &&
            ev.turnItem.type === "assistant_message" &&
            ev.turnItem.text.includes("early chunk before rpc wake")
          ) {
            break;
          }
        }
        assert.isTrue(
          seenBeforeSteer.some(
            (ev) =>
              ev.type === "turn_item.updated" &&
              ev.turnItem.type === "assistant_message" &&
              ev.turnItem.text.includes("early chunk before rpc wake"),
          ),
        );
        const turn2StartedEvent = seenBeforeSteer.find((ev) => ev.type === "provider_turn.updated");
        assert.isDefined(turn2StartedEvent);
        const turn2ProviderTurnId =
          turn2StartedEvent?.type === "provider_turn.updated"
            ? turn2StartedEvent.providerTurn.id
            : undefined;
        assert.isDefined(turn2ProviderTurnId);

        // Steer with coalesced record_appended + run_finished in the same chunk as steer_prompt response.
        yield* session.steerTurn({
          threadId: THREAD_ID,
          runId: turn2Input.runId,
          providerThread,
          providerTurnId: turn2ProviderTurnId!,
          message: {
            messageId: MessageId.make("msg-steer-race-1"),
            text: "steer right now",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
          },
        });

        const rest = yield* collectUntilTerminal(eventQueue);
        assert.isTrue(
          rest.some(
            (ev) =>
              ev.type === "turn_item.updated" &&
              ev.turnItem.type === "assistant_message" &&
              ev.turnItem.text.includes("steered answer"),
          ),
        );
        assert.isTrue(rest.some((ev) => ev.type === "turn.terminal" && ev.status === "completed"));
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "planSelectionTransition normalizes implicit codemode and scopes post-genesis rejection per thread (including cold threads)",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-codemode-plan-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const fixture01Raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
          ),
          "utf8",
        );
        const baseSnapshot = fixture01Raw
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
          .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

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
                  const req = JSON.parse(raw) as Record<string, unknown>;
                  const cmd = String(req.command ?? "");
                  const params = (req.params ?? {}) as Record<string, unknown>;
                  if (cmd === "daemon_attach") {
                    const key = String(params.key ?? "");
                    const isThreadA = key.includes("thread-a");
                    const snap = {
                      ...baseSnapshot,
                      snapshot: {
                        ...(baseSnapshot.snapshot as Record<string, unknown>),
                        has_committed_genesis: isThreadA,
                      },
                    };
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key,
                          session_id: isThreadA ? "sid_a" : "sid_b",
                          session_locator: "",
                          cwd: tempDir,
                          model: "anth/claude-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1"],
                          history_projection: "metadata_only",
                        },
                      }) +
                        "\n" +
                        JSON.stringify(snap) +
                        "\n",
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
          settings: decodePikeSettings({
            enabled: true,
            daemonSocketPath: socketPath,
            defaultCodemode: "off",
          }),
          environment: {},
        });
        const caps = yield* adapter.getCapabilities();
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });
        const threadA = ThreadId.make("thread-a");
        const threadB = ThreadId.make("thread-b");
        const selImplicit: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-golden",
        };
        const selOff: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-golden",
          options: [{ id: "codemode", value: "off" }],
        };
        const selOn: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-golden",
          options: [{ id: "codemode", value: "on" }],
        };

        // 1. Implicit undefined vs explicit "off" (matching defaultCodemode="off") is NOT a codemode change.
        const normalizedPlan = yield* adapter.planSelectionTransition({
          threadId: threadA,
          current: selImplicit,
          target: selOff,
          sessionCapabilities: caps,
        });
        assert.deepStrictEqual(normalizedPlan, { type: "apply_on_next_turn" });

        // 2. Open Thread A (has_committed_genesis=true) and Thread B (has_committed_genesis=false).
        const scopeA = yield* Scope.make();
        yield* adapter
          .openSession({
            threadId: threadA,
            providerSessionId: ProviderSessionId.make("ps-thread-a"),
            modelSelection: selOff,
            runtimePolicy,
          })
          .pipe(Scope.provide(scopeA));
        yield* adapter.openSession({
          threadId: threadB,
          providerSessionId: ProviderSessionId.make("ps-thread-b"),
          modelSelection: selOff,
          runtimePolicy,
        });

        // Thread A rejects codemode change; Thread B still allows pre-genesis restart_session!
        const planA = yield* adapter.planSelectionTransition({
          threadId: threadA,
          current: selOff,
          target: selOn,
          sessionCapabilities: caps,
        });
        assert.strictEqual(planA.type, "reject");
        const planB = yield* adapter.planSelectionTransition({
          threadId: threadB,
          current: selOff,
          target: selOn,
          sessionCapabilities: caps,
        });
        assert.deepStrictEqual(planB, { type: "restart_session" });

        // 3. After closing Thread A's live session (cold/unloaded), Thread A STILL rejects codemode change.
        yield* Scope.close(scopeA, Exit.void);
        const planACold = yield* adapter.planSelectionTransition({
          threadId: threadA,
          current: selOff,
          target: selOn,
          sessionCapabilities: caps,
        });
        assert.strictEqual(planACold.type, "reject");

        // 4. Cold adapter with no live sessions still rejects when caller passes hasPriorTurns: true.
        const freshAdapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });
        const planPriorTurns = yield* freshAdapter.planSelectionTransition({
          threadId: ThreadId.make("thread-cold-resumed"),
          hasPriorTurns: true,
          current: selOff,
          target: selOn,
          sessionCapabilities: caps,
        });
        assert.strictEqual(planPriorTurns.type, "reject");
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "does not silently stick to a failed deferred model switch and retries before the next turn",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-deferred-switch-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const fixture01Raw = NodeFS.readFileSync(
          NodeURL.fileURLToPath(
            new URL("./__fixtures__/01_handshake_and_turn_streaming.jsonl", import.meta.url),
          ),
          "utf8",
        );
        const snapshotEvent = fixture01Raw
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as { dir: string; frame: Record<string, unknown> })
          .find((entry) => entry.dir === "s2c" && entry.frame.event === "snapshot")!.frame;

        let switchAttempts = 0;
        let finishTurn1: (() => void) | null = null;
        let rev = 1;
        const turn1Started = yield* Deferred.make<void>();
        const firstSwitchRejected = yield* Deferred.make<void>();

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
                  const req = JSON.parse(raw) as Record<string, unknown>;
                  const cmd = String(req.command ?? "");
                  const params = (req.params ?? {}) as Record<string, unknown>;
                  if (cmd === "daemon_attach") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: String(params.key),
                          session_id: "sid_switch_retry",
                          session_locator: "",
                          cwd: tempDir,
                          model: "anth/claude-sonnet-4",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: 1,
                          capabilities: ["host_protocol_v1"],
                          history_projection: "metadata_only",
                        },
                      }) +
                        "\n" +
                        JSON.stringify(snapshotEvent) +
                        "\n",
                    );
                  } else if (cmd === "submit_prompt") {
                    const turnId = `turn_sw_${rev}`;
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "submit_prompt",
                        success: true,
                        data: { queued: false, turn_id: turnId },
                      }) +
                        "\n" +
                        JSON.stringify({
                          type: "event",
                          event: "patch",
                          revision: rev++,
                          patch: {
                            kind: "prompt_admitted",
                            prompt: String(params.prompt ?? ""),
                            synthetic: false,
                            turn_id: turnId,
                          },
                        }) +
                        "\n",
                    );
                    if (finishTurn1 === null) {
                      finishTurn1 = () => {
                        socket.write(
                          JSON.stringify({
                            type: "event",
                            event: "patch",
                            revision: rev++,
                            patch: {
                              kind: "run_finished",
                              outcome: "completed",
                              finish_reason: "stop",
                              turn_id: turnId,
                              prompt_dropped: false,
                            },
                          }) + "\n",
                        );
                      };
                      Deferred.doneUnsafe(turn1Started, Exit.void);
                    } else {
                      socket.write(
                        JSON.stringify({
                          type: "event",
                          event: "patch",
                          revision: rev++,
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
                  } else if (cmd === "switch_model") {
                    switchAttempts += 1;
                    if (switchAttempts <= 2) {
                      // Fail both the background post-turn attempt (1) and the first turn-2 retry (2).
                      socket.write(
                        JSON.stringify({
                          id: req.id,
                          type: "response",
                          command: "switch_model",
                          success: false,
                          error_code: "not_found",
                          error: "model temporarily unavailable",
                        }) + "\n",
                      );
                      if (switchAttempts === 1) {
                        Deferred.doneUnsafe(firstSwitchRejected, Exit.void);
                      }
                    } else {
                      // Attempt 3 succeeds!
                      socket.write(
                        JSON.stringify({
                          id: req.id,
                          type: "response",
                          command: "switch_model",
                          success: true,
                          data: {
                            provider: "anth",
                            model: "claude-opus-4",
                            thinking_level: "off",
                          },
                        }) + "\n",
                      );
                    }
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
        const selA: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-sonnet-4",
        };
        const selB: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "anth/claude-opus-4",
        };
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });
        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selA,
          runtimePolicy,
        });
        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* Stream.runForEach(session.events, (event) => Queue.offer(eventQueue, event)).pipe(
          Effect.forkScoped,
        );
        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selA,
          runtimePolicy,
          providerSessionId: SESSION_ID,
        });
        const appThread = makeAppThread(tempDir, selA);

        // Start turn 1 on model A
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "turn 1",
            modelSelection: selA,
            cwd: tempDir,
          }),
        );
        yield* Deferred.await(turn1Started);

        // Request switch to model B while turn 1 is active -> deferred until turn 1 finishes.
        assert.isDefined(session.applyModelSelection);
        yield* session.applyModelSelection!({ providerThread, modelSelection: selB });
        assert.strictEqual(switchAttempts, 0);

        // Complete turn 1 -> background deferred switch fires (attempt 1) and is rejected by server.
        finishTurn1!();
        yield* collectUntilTerminal(eventQueue);
        yield* Deferred.await(firstSwitchRejected);
        assert.strictEqual(switchAttempts, 1);

        // Starting turn 2 with model B must retry switch_model (attempt 2 -> fails and surfaces ProviderAdapterTurnStartError instead of silently sticking).
        const turn2FailExit = yield* Effect.exit(
          session.startTurn(
            makeTurnInput({
              appThread,
              providerThread,
              runOrdinal: 2,
              prompt: "turn 2 retry fails",
              modelSelection: selB,
              cwd: tempDir,
            }),
          ),
        );
        assert.isTrue(Exit.isFailure(turn2FailExit));
        assert.strictEqual(switchAttempts, 2);

        // Retrying turn 2 again -> attempt 3 succeeds and turn 2 completes cleanly!
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 3,
            prompt: "turn 2 retry succeeds",
            modelSelection: selB,
            cwd: tempDir,
          }),
        );
        const turn2Events = yield* collectUntilTerminal(eventQueue);
        assert.isTrue(
          turn2Events.some((ev) => ev.type === "turn.terminal" && ev.status === "completed"),
        );
        assert.strictEqual(switchAttempts, 3);
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "replays verbatim golden transcript 08: negotiated M2 capabilities, set_plan_mode sync, /plan, and read-only ceiling",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-g08-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const transcript = yield* loadVerbatimPikeReplayTranscript(
          "08_plan_mode_and_read_only_ceiling.jsonl",
          "plan-mode-and-read-only-ceiling",
          tempDir,
        );
        // Filter out fixture-only diagnostic commands (redundant set_plan_mode noop, bare /plan off, get_snapshot, trailing /plan)
        // that exercise Pike internals rather than adapter turn flow, keeping the exact verbatim s2c bursts intact.
        const filteredEntries: Array<ProviderReplayTranscript["entries"][number]> = [];
        let skipUntilNextOutbound = false;
        for (const entry of transcript.entries) {
          if (entry.type === "expect_outbound") {
            const frame = entry.frame as Record<string, unknown>;
            const id = String(frame.id ?? "");
            if (
              id === "pm-noop" ||
              id === "slash-off" ||
              id === "snap-meta" ||
              id === "slash-toggle"
            ) {
              skipUntilNextOutbound = true;
              continue;
            }
            skipUntilNextOutbound = false;
          }
          if (!skipUntilNextOutbound) {
            filteredEntries.push(entry);
          }
        }
        // Renumber remaining patch revisions monotonically after filtering skipped fixture bursts
        let nextRev = 1;
        const replayTranscript: ProviderReplayTranscript = {
          ...transcript,
          entries: filteredEntries.map((entry) => {
            if (entry.type !== "emit_inbound") return entry;
            const frame = entry.frame as Record<string, unknown>;
            if (frame.type === "event" && frame.event === "patch") {
              const updated = { ...frame, revision: nextRev };
              nextRev += 1;
              return { ...entry, frame: updated };
            }
            return entry;
          }),
        };

        const { seenRequests } = yield* startGoldenReplayUnixServer({
          socketPath,
          transcript: replayTranscript,
        });

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const defaultPolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });
        const planPolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "plan",
          cwd: tempDir,
        });

        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: defaultPolicy,
        });

        // Negotiated M2 planning capabilities are enabled; lifecycle flags remain false until enabled.
        assert.strictEqual(session.providerSession.capabilities.streaming.streamsPlanText, true);
        assert.strictEqual(session.providerSession.capabilities.planning.emitsPlanUpdated, true);
        assert.strictEqual(session.providerSession.capabilities.planning.emitsTodoList, true);
        assert.strictEqual(session.providerSession.capabilities.planning.emitsProposedPlan, true);
        assert.strictEqual(
          session.providerSession.capabilities.planning.planDeltasHaveItemIds,
          true,
        );
        assert.strictEqual(
          session.providerSession.capabilities.planning.supportsStructuredQuestions,
          true,
        );
        assert.strictEqual(session.providerSession.capabilities.threads.canForkThread, true);
        assert.strictEqual(session.providerSession.capabilities.threads.canForkFromTurn, true);
        assert.strictEqual(
          session.providerSession.capabilities.threads.canForkWhileSourceRunning,
          true,
        );
        assert.strictEqual(
          session.providerSession.capabilities.threads.canForkFromSubagentThread,
          false,
        );
        assert.strictEqual(session.providerSession.capabilities.threads.canRollbackThread, true);
        assert.strictEqual(
          session.providerSession.capabilities.threads.canReadThreadSnapshot,
          true,
        );
        assert.strictEqual(
          session.providerSession.capabilities.checkpointing.appCanCheckpointFilesystem,
          true,
        );
        assert.strictEqual(
          session.providerSession.capabilities.checkpointing.providerCanRollbackConversation,
          true,
        );
        assert.strictEqual(
          session.providerSession.capabilities.checkpointing.providerRollbackReturnsSnapshot,
          true,
        );
        assert.strictEqual(
          session.providerSession.capabilities.checkpointing.providerCanReadConversationSnapshot,
          true,
        );

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        // Switching interactionMode default -> plan triggers set_plan_mode(true)
        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: planPolicy,
        });
        const appThread = makeAppThread(tempDir, selection);

        // Turn 1: stays in planPolicy -> must NOT send redundant set_plan_mode!
        yield* session.startTurn({
          ...makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "/plan Inspect and verify read-only ceiling",
            modelSelection: selection,
            cwd: tempDir,
          }),
          runtimePolicy: planPolicy,
        });

        // Wait for mandatory bash tool_approval in Plan Mode and approve it
        const events: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
        for (;;) {
          const ev = yield* Queue.take(eventQueue);
          events.push(ev);
          if (ev.type === "runtime_request.updated" && ev.runtimeRequest.status === "pending") {
            assert.strictEqual(ev.runtimeRequest.kind, "command");
            yield* session.respondToRuntimeRequest({
              requestId: ev.runtimeRequest.id,
              decision: "accept",
            });
          }
          if (ev.type === "turn.terminal") break;
        }

        const setPlanModeReqs = seenRequests.filter((r) => r.command === "set_plan_mode");
        assert.strictEqual(setPlanModeReqs.length, 1);
        assert.deepStrictEqual(setPlanModeReqs[0]?.params, { plan_mode: true });

        // Write was denied by Plan Mode read-only ceiling; bash succeeded after approval.
        const writeItem = events.find(
          (e) =>
            e.type === "turn_item.updated" &&
            e.turnItem.type === "file_change" &&
            e.turnItem.status === "failed",
        );
        assert.isDefined(writeItem);
        const bashItem = events.find(
          (e) =>
            e.type === "turn_item.updated" &&
            e.turnItem.type === "command_execution" &&
            e.turnItem.status === "completed",
        );
        assert.isDefined(bashItem);
        const terminal = events.find((e) => e.type === "turn.terminal");
        assert.isDefined(terminal);
        if (terminal?.type === "turn.terminal") {
          assert.strictEqual(terminal.status, "completed");
        }
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "replays verbatim golden transcript 09: todo_list, streaming proposed_plan, structured_question validation_error retry, and cancel-to-aborted",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-g09-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const transcript = yield* loadVerbatimPikeReplayTranscript(
          "09_planning_tools_and_structured_questions.jsonl",
          "planning-tools-and-structured-questions",
          tempDir,
        );
        yield* startGoldenReplayUnixServer({
          socketPath,
          transcript,
        });

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: {},
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });

        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy,
        });

        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy,
        });
        const appThread = makeAppThread(tempDir, selection);

        // Turn 1: update_todo -> streaming propose_plan -> ask_user (validation_error retry -> valid answer)
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "Create checklist, stream plan, and ask user.",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );

        const turn1Events: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
        let sqRequestId:
          | ProviderAdapter.ProviderAdapterV2RuntimeRequestResponseInput["requestId"]
          | undefined;
        let sawUserInputItem = false;
        for (;;) {
          const ev = yield* Queue.take(eventQueue);
          turn1Events.push(ev);
          if (ev.type === "runtime_request.updated" && ev.runtimeRequest.status === "pending") {
            assert.strictEqual(ev.runtimeRequest.kind, "user_input");
            sqRequestId = ev.runtimeRequest.id;
          }
          if (ev.type === "turn_item.updated" && ev.turnItem.type === "user_input_request") {
            sawUserInputItem = true;
          }
          if (sqRequestId !== undefined && sawUserInputItem) {
            break;
          }
        }
        assert.isDefined(sqRequestId);

        // Verify user_input_request item normalization (initial_answer: ["fast"] -> "fast", minSelections: 2)
        const userInputItem = turn1Events.find(
          (e) => e.type === "turn_item.updated" && e.turnItem.type === "user_input_request",
        );
        assert.isDefined(userInputItem);
        if (
          userInputItem?.type === "turn_item.updated" &&
          userInputItem.turnItem.type === "user_input_request"
        ) {
          assert.strictEqual(userInputItem.turnItem.questions.length, 1);
          const q = userInputItem.turnItem.questions[0]!;
          assert.strictEqual(q.id, "q_mode");
          assert.strictEqual(q.multiSelect, true);
          assert.strictEqual(q.minSelections, 2);
          assert.strictEqual(q.allowCustomAnswer, false);
          assert.strictEqual(q.initialAnswer, "fast");
          assert.strictEqual(q.required, true);
        }

        // First attempt: only 1 selection -> Pike returns validation_error -> fails cleanly WITHOUT dropping open request!
        const invalidExit = yield* Effect.exit(
          session.respondToRuntimeRequest({
            requestId: sqRequestId!,
            answers: { q_mode: ["fast"] },
          }),
        );
        assert.isTrue(Exit.isFailure(invalidExit));
        if (Exit.isFailure(invalidExit)) {
          assert.include(String(invalidExit.cause), "at least 2 selection");
        }

        // Second attempt on the SAME requestId with 2 selections -> succeeds!
        yield* session.respondToRuntimeRequest({
          requestId: sqRequestId!,
          answers: { q_mode: ["fast", "safe"] },
        });

        for (;;) {
          const ev = yield* Queue.take(eventQueue);
          turn1Events.push(ev);
          if (ev.type === "turn.terminal") break;
        }

        // Assert todo_list projection ("in_progress" -> "running")
        const todoItems = turn1Events.filter(
          (e) => e.type === "turn_item.updated" && e.turnItem.type === "todo_list",
        );
        assert.strictEqual(todoItems.length, 1);
        if (
          todoItems[0]?.type === "turn_item.updated" &&
          todoItems[0].turnItem.type === "todo_list"
        ) {
          assert.strictEqual(todoItems[0].turnItem.explanation, "Milestone 2 plan");
          assert.deepStrictEqual(todoItems[0].turnItem.steps, [
            { id: "1", text: "Draft plan", status: "running" },
            { id: "2", text: "Confirm choices", status: "pending" },
          ]);
        }

        // Assert streaming proposed_plan deltas (streaming: true -> true -> false) with stable planId
        const proposedPlanItems = turn1Events
          .filter((e) => e.type === "turn_item.updated" && e.turnItem.type === "proposed_plan")
          .map((e) =>
            e.type === "turn_item.updated" && e.turnItem.type === "proposed_plan"
              ? e.turnItem
              : undefined,
          )
          .filter((item) => item !== undefined);
        assert.strictEqual(proposedPlanItems.length, 3);
        assert.strictEqual(proposedPlanItems[0]!.streaming, true);
        assert.strictEqual(proposedPlanItems[1]!.streaming, true);
        assert.strictEqual(proposedPlanItems[2]!.streaming, false);
        assert.strictEqual(proposedPlanItems[0]!.planId, proposedPlanItems[1]!.planId);
        assert.strictEqual(proposedPlanItems[1]!.planId, proposedPlanItems[2]!.planId);
        assert.strictEqual(proposedPlanItems[2]!.title, "Golden Plan");
        assert.strictEqual(proposedPlanItems[2]!.markdown, "# Golden Plan\n- Step 1\n- Step 2\n");

        // Assert plan.updated events (1 todo_list + 3 proposed_plan: draft -> draft -> active)
        const planUpdatedEvents = turn1Events
          .filter((e) => e.type === "plan.updated")
          .map((e) => (e.type === "plan.updated" ? e.plan : undefined))
          .filter((p) => p !== undefined);
        assert.strictEqual(planUpdatedEvents.filter((p) => p.kind === "todo_list").length, 1);
        const proposedPlanArtifacts = planUpdatedEvents.filter((p) => p.kind === "proposed_plan");
        assert.deepStrictEqual(
          proposedPlanArtifacts.map((p) => p.status),
          ["draft", "draft", "active"],
        );

        // No noisy generic dynamic_tool items for update_todo / propose_plan / ask_user
        const genericTools = turn1Events.filter(
          (e) => e.type === "turn_item.updated" && e.turnItem.type === "dynamic_tool",
        );
        assert.strictEqual(genericTools.length, 0);

        // Turn 2: ask_user -> cancel -> interaction_cancelled -> aborted -> interrupted
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 2,
            prompt: "Ask user then cancel.",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );

        const turn2Events: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
        for (;;) {
          const ev = yield* Queue.take(eventQueue);
          turn2Events.push(ev);
          if (ev.type === "runtime_request.updated" && ev.runtimeRequest.status === "pending") {
            yield* session.respondToRuntimeRequest({
              requestId: ev.runtimeRequest.id,
              decision: "cancel",
            });
          }
          if (ev.type === "turn.terminal") break;
        }

        const turn2Terminal = turn2Events.find((e) => e.type === "turn.terminal");
        assert.isDefined(turn2Terminal);
        if (turn2Terminal?.type === "turn.terminal") {
          assert.strictEqual(turn2Terminal.status, "interrupted");
        }
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "degrades gracefully on M1-only binary without plan_mode/structured_questions, preserves /plan toggles when interactionMode stays constant, and expires pending questions on disconnect",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-m1-degrade-" });
        const m1SocketPath = NodePath.join(tempDir, "m1.sock");
        const m2SocketPath = NodePath.join(tempDir, "m2.sock");

        const m1SeenCommands: Array<string> = [];
        const m2SeenFrames: Array<Record<string, unknown>> = [];
        let m2ActiveSocket: NodeNet.Socket | undefined;

        const makeSimpleServer = (
          socketPath: string,
          capabilities: ReadonlyArray<string>,
          onFrame: (frame: Record<string, unknown>, socket: NodeNet.Socket) => void,
        ) =>
          Effect.acquireRelease(
            Effect.callback<NodeNet.Server>((resume) => {
              const srv = NodeNet.createServer((socket) => {
                let rev = 1;
                let turnSeq = 0;
                let buf = "";
                socket.on("data", (chunk) => {
                  buf += chunk.toString("utf8");
                  const parts = buf.split("\n");
                  buf = parts.pop() ?? "";
                  for (const line of parts) {
                    if (!line.trim()) continue;
                    const frame = JSON.parse(line) as Record<string, unknown>;
                    onFrame(frame, socket);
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
                            cwd: tempDir,
                            model: "mock-golden",
                            reused: false,
                            pike_version: "0.1.0",
                            protocol_version: 1,
                            capabilities,
                            history_projection: "metadata_only",
                          },
                        }) + "\n",
                      );
                      socket.write(
                        JSON.stringify({
                          type: "event",
                          event: "snapshot",
                          revision: rev,
                          history_projection: "metadata_only",
                          snapshot: {
                            revision: rev,
                            session_id: "sid_1",
                            session_timestamp: "2026-12-09T12:00:00Z",
                            session_locator: "",
                            session_dir: "",
                            cwd: tempDir,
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
                              config_dir: `${tempDir}/config`,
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
                          },
                        }) + "\n",
                      );
                    } else if (cmd === "set_plan_mode") {
                      const planMode = Boolean(
                        (frame.params as Record<string, unknown> | undefined)?.plan_mode,
                      );
                      socket.write(
                        JSON.stringify({
                          id,
                          type: "response",
                          command: "set_plan_mode",
                          success: true,
                          data: { plan_mode: planMode, changed: true },
                        }) + "\n",
                      );
                    } else if (cmd === "submit_prompt") {
                      turnSeq += 1;
                      const turnId = `turn_${turnSeq}`;
                      const prompt = String(
                        (frame.params as Record<string, unknown> | undefined)?.prompt ?? "",
                      );
                      socket.write(
                        JSON.stringify({
                          id,
                          type: "response",
                          command: "submit_prompt",
                          success: true,
                          data: { queued: false, turn_id: turnId },
                        }) + "\n",
                      );
                      if (prompt === "ask-and-disconnect") {
                        socket.write(
                          JSON.stringify({
                            type: "host_request",
                            id: "hr_disc",
                            kind: "structured_question",
                            interaction_id: "int_disc",
                            turn_id: turnId,
                            tool_call_id: "c_disc",
                            payload: {
                              questions: [
                                {
                                  id: "q1",
                                  header: "Pick",
                                  question: "Pick one",
                                  options: [],
                                },
                              ],
                            },
                          }) + "\n",
                        );
                      } else {
                        rev += 1;
                        socket.write(
                          JSON.stringify({
                            type: "event",
                            event: "patch",
                            revision: rev,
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

        yield* makeSimpleServer(m1SocketPath, ["host_protocol_v1", "execution_policy"], (frame) => {
          if (frame.command) m1SeenCommands.push(String(frame.command));
        });
        yield* makeSimpleServer(
          m2SocketPath,
          ["host_protocol_v1", "execution_policy", "plan_mode", "structured_questions"],
          (frame, socket) => {
            m2ActiveSocket = socket;
            m2SeenFrames.push(frame);
          },
        );

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const defaultPolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: tempDir,
        });
        const planPolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "plan",
          cwd: tempDir,
        });

        // 1. M1-only binary: planning capabilities are false, changing interactionMode never calls set_plan_mode.
        const m1Adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: m1SocketPath }),
          environment: {},
        });
        const m1Session = yield* m1Adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: defaultPolicy,
        });
        assert.strictEqual(m1Session.providerSession.capabilities.streaming.streamsPlanText, false);
        assert.strictEqual(m1Session.providerSession.capabilities.planning.emitsPlanUpdated, false);
        assert.strictEqual(
          m1Session.providerSession.capabilities.planning.supportsStructuredQuestions,
          false,
        );
        yield* m1Session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: planPolicy,
        });
        assert.isFalse(m1SeenCommands.includes("set_plan_mode"));

        // 2. M2 binary: opens with interactionMode: "plan" (sets SessionSpec.plan_mode: true),
        //    diff-only syncs default once, then preserves /plan across subsequent default-mode turns,
        //    and expires open structured_question on transport disconnect.
        const m2Adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: m2SocketPath }),
          environment: {},
        });
        const m2Session = yield* m2Adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-m2-2"),
          modelSelection: selection,
          runtimePolicy: planPolicy,
        });
        const m2Events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* m2Session.events.pipe(
          Stream.runForEach((event) => Queue.offer(m2Events, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const attachFrame = m2SeenFrames.find((f) => f.command === "daemon_attach");
        assert.strictEqual(
          (
            (attachFrame?.params as Record<string, unknown>)?.session_spec as Record<
              string,
              unknown
            >
          )?.plan_mode,
          true,
        );

        const m2Thread = yield* m2Session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: planPolicy,
        });
        const appThread = makeAppThread(tempDir, selection);

        // Switching plan -> default sends set_plan_mode(false) ONCE
        yield* m2Session.startTurn({
          ...makeTurnInput({
            appThread,
            providerThread: m2Thread,
            runOrdinal: 1,
            prompt: "switch back to default",
            modelSelection: selection,
            cwd: tempDir,
          }),
          runtimePolicy: defaultPolicy,
        });
        yield* collectUntilTerminal(m2Events);

        // Next turn still sends defaultPolicy (Web Composer default) -> must NOT send set_plan_mode again!
        yield* m2Session.startTurn({
          ...makeTurnInput({
            appThread,
            providerThread: m2Thread,
            runOrdinal: 2,
            prompt: "/plan enable via slash",
            modelSelection: selection,
            cwd: tempDir,
          }),
          runtimePolicy: defaultPolicy,
        });
        yield* collectUntilTerminal(m2Events);

        const m2SetPlanCalls = m2SeenFrames.filter((f) => f.command === "set_plan_mode");
        assert.strictEqual(m2SetPlanCalls.length, 1);
        assert.deepStrictEqual(m2SetPlanCalls[0]?.params, { plan_mode: false });

        // Disconnect while structured_question is pending -> settles as expired + transport_error terminal
        yield* m2Session.startTurn({
          ...makeTurnInput({
            appThread,
            providerThread: m2Thread,
            runOrdinal: 3,
            prompt: "ask-and-disconnect",
            modelSelection: selection,
            cwd: tempDir,
          }),
          runtimePolicy: defaultPolicy,
        });
        const discEvents: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
        for (;;) {
          const ev = yield* Queue.take(m2Events);
          discEvents.push(ev);
          if (ev.type === "runtime_request.updated" && ev.runtimeRequest.status === "pending") {
            m2ActiveSocket?.destroy();
          }
          if (ev.type === "turn.terminal") break;
        }
        assert.isTrue(
          discEvents.some(
            (ev) => ev.type === "runtime_request.updated" && ev.runtimeRequest.status === "expired",
          ),
        );
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  /**
   * Removes diagnostic request+response pairs (e.g. `get_snapshot` or `daemon_ping`)
   * from a verbatim Pike golden transcript when replaying live adapter commands.
   */
  function stripReplayTranscriptCommands(
    transcript: ProviderReplayTranscript,
    skipCommands: ReadonlySet<string>,
  ): ProviderReplayTranscript {
    const filtered: Array<(typeof transcript.entries)[number]> = [];
    const entries = transcript.entries;
    for (let i = 0; i < entries.length; i += 1) {
      const entry = entries[i]!;
      if (entry.type === "expect_outbound") {
        const cmd = String((entry.frame as Record<string, unknown>).command ?? "");
        if (skipCommands.has(cmd)) {
          const next = entries[i + 1];
          if (
            next !== undefined &&
            next.type === "emit_inbound" &&
            (next.frame as Record<string, unknown>).type === "response" &&
            String((next.frame as Record<string, unknown>).command ?? "") === cmd
          ) {
            i += 1;
          }
          continue;
        }
      }
      filtered.push(entry);
    }
    return { ...transcript, entries: filtered };
  }

  it.live(
    "replays verbatim golden transcript 10: rollbackThread (provider_turn & thread_start), genesis reset, and restart durability",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-golden-10-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const rawTranscript = yield* loadVerbatimPikeReplayTranscript(
          "10_branch_rollback_and_restart_durability.jsonl",
          "branch-rollback-and-restart",
          tempDir,
        );
        const transcript = stripReplayTranscriptCommands(rawTranscript, new Set(["get_snapshot"]));

        const restartSnapshotFrame = rawTranscript.entries.find(
          (
            entry,
          ): entry is Extract<(typeof rawTranscript.entries)[number], { type: "emit_inbound" }> =>
            entry.type === "emit_inbound" &&
            (entry.frame as Record<string, unknown>).event === "snapshot" &&
            Array.isArray(
              ((entry.frame as Record<string, unknown>).snapshot as Record<string, unknown>)
                .records,
            ) &&
            (
              ((entry.frame as Record<string, unknown>).snapshot as Record<string, unknown>)
                .records as ReadonlyArray<unknown>
            ).length > 0,
        );
        assert.isDefined(restartSnapshotFrame);
        const fullRestartSnapshot = (
          restartSnapshotFrame!.frame as { readonly snapshot: Record<string, unknown> }
        ).snapshot;
        let currentHistoryCursor: "turn_1" | "null" = "turn_1";

        const replay = yield* startGoldenReplayUnixServer({
          socketPath,
          transcript,
          onCommand: (cmd, req, socket) => {
            if (cmd === "get_history") {
              const snapshot =
                currentHistoryCursor === "turn_1"
                  ? {
                      ...fullRestartSnapshot,
                      revision: 28,
                      active_cursor: "rec_3",
                      has_committed_genesis: true,
                      retained_turn_ids: ["turn_1"],
                      lineage: ["rec_1", "rec_2", "rec_3"],
                    }
                  : {
                      ...fullRestartSnapshot,
                      revision: 31,
                      active_cursor: "",
                      has_committed_genesis: false,
                      retained_turn_ids: [],
                      lineage: [],
                    };
              socket.write(
                JSON.stringify({
                  id: req.id,
                  type: "response",
                  command: "get_history",
                  success: true,
                  data: {
                    revision: snapshot.revision,
                    history_projection: "full",
                    snapshot,
                  },
                }) + "\n",
              );
              return true;
            }
            return false;
          },
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const appThread = makeAppThread(tempDir, selection);
        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: process.env,
        });

        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });

        // Turn 1 -> commits genesis + turn_1
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "turn 1",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        const turn1Events = yield* collectUntilTerminal(eventQueue);
        const turn1Updated = turn1Events
          .filter((e) => e.type === "provider_turn.updated")
          .map((e) => (e.type === "provider_turn.updated" ? e.providerTurn : undefined))
          .filter((t) => t !== undefined)
          .at(-1);
        assert.isDefined(turn1Updated);
        assert.strictEqual(turn1Updated!.nativeTurnRef?.nativeId, "turn_1");

        // Turn 2 -> spawns background job bg_1
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 2,
            prompt: "turn 2",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        // Set session name & plan mode on future branch
        yield* session.applyThreadTitle!({ providerThread, title: "Future Branch" });
        yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "plan", cwd: tempDir },
        });

        // Post-genesis codemode change is rejected before null rollback
        const preRollbackPlan = yield* adapter.planSelectionTransition!({
          threadId: THREAD_ID,
          current: selection,
          target: {
            ...selection,
            options: [{ id: "codemode", value: "only" }],
          },
          sessionCapabilities: session.providerSession.capabilities,
        });
        assert.strictEqual(preRollbackPlan.type, "reject");

        // 1) Rollback to provider_turn (turn_1)
        currentHistoryCursor = "turn_1";
        const turn1Snapshot = yield* session.rollbackThread({
          providerThread,
          target: {
            type: "provider_turn",
            checkpointId: CheckpointId.make("cp-1"),
            appRunOrdinal: 1,
            providerTurn: turn1Updated!,
          },
          providerThreadTurns: [turn1Updated!],
        });
        assert.strictEqual(
          turn1Snapshot.providerThread.nativeConversationHeadRef?.nativeId,
          "rec_3",
        );
        assert.deepStrictEqual(
          turn1Snapshot.messages.map((m) => ({ role: m.role, text: m.text })),
          [
            { role: "user", text: "turn 1" },
            { role: "assistant", text: "Turn 1 committed." },
          ],
        );

        // 2) Rollback to thread_start (null pre-genesis)
        currentHistoryCursor = "null";
        const startSnapshot = yield* session.rollbackThread({
          providerThread,
          target: {
            type: "thread_start",
            checkpointId: CheckpointId.make("cp-0"),
            appRunOrdinal: 0,
          },
          providerThreadTurns: [turn1Updated!],
        });
        assert.strictEqual(startSnapshot.providerThread.nativeConversationHeadRef, null);
        assert.strictEqual(startSnapshot.messages.length, 0);

        // Genesis state is reset -> codemode change now plans restart_session instead of reject
        const postNullRollbackPlan = yield* adapter.planSelectionTransition!({
          threadId: THREAD_ID,
          current: selection,
          target: {
            ...selection,
            options: [{ id: "codemode", value: "only" }],
          },
          sessionCapabilities: session.providerSession.capabilities,
        });
        assert.strictEqual(postNullRollbackPlan.type, "restart_session");

        const switchBranchCalls = replay.seenRequests.filter((r) => r.command === "switch_branch");
        assert.strictEqual(switchBranchCalls.length, 2);
        assert.deepStrictEqual(switchBranchCalls[0]?.params, {
          turn_id: "turn_1",
          stop_background_jobs: true,
        });
        assert.deepStrictEqual(switchBranchCalls[1]?.params, {
          record_id: null,
          stop_background_jobs: true,
        });

        // 3) Restart boundary in fixture 10 -> fresh genesis turn_3
        const session2 = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-restart"),
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const eventQueue2 = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session2.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue2, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const providerThread2 = yield* session2.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        yield* session2.startTurn(
          makeTurnInput({
            appThread,
            providerThread: providerThread2,
            runOrdinal: 3,
            prompt: "fresh genesis after rollback",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        const turn3Events = yield* collectUntilTerminal(eventQueue2);
        const turn3Terminal = turn3Events.find((e) => e.type === "turn.terminal");
        assert.isDefined(turn3Terminal);
        if (turn3Terminal?.type === "turn.terminal") {
          assert.strictEqual(turn3Terminal.status, "completed");
        }
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "replays verbatim golden transcript 11: idempotent injectHistory and concurrent mid-run forkThread via daemon_fork_session",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-golden-11-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const worktreeDir = NodePath.join(tempDir, "worktree-fork");
        const rawTranscript = yield* loadVerbatimPikeReplayTranscript(
          "11_concurrent_fork_and_context_handoff.jsonl",
          "concurrent-fork-and-handoff",
          tempDir,
        );

        // Extract verbatim daemon_fork_session response from fixture 11 line 42
        const daemonForkResponseEntry = rawTranscript.entries.find(
          (
            entry,
          ): entry is Extract<(typeof rawTranscript.entries)[number], { type: "emit_inbound" }> =>
            entry.type === "emit_inbound" &&
            (entry.frame as Record<string, unknown>).command === "daemon_fork_session",
        );
        assert.isDefined(daemonForkResponseEntry);
        const daemonForkResponseFrame = daemonForkResponseEntry!.frame as Record<string, unknown>;

        // Strip daemon_ping, inline fork_session (we test daemon_fork_session concurrently via control RPC), and trailing daemon_fork_session
        const transcript = stripReplayTranscriptCommands(
          rawTranscript,
          new Set(["daemon_ping", "fork_session", "daemon_fork_session"]),
        );

        const controlForkCalls: Array<Record<string, unknown>> = [];
        const replay = yield* startGoldenReplayUnixServer({
          socketPath,
          transcript,
          onCommand: (cmd, req, socket) => {
            if (cmd === "daemon_fork_session") {
              controlForkCalls.push(req);
              socket.write(
                JSON.stringify({
                  ...daemonForkResponseFrame,
                  id: req.id,
                }) + "\n",
              );
              return true;
            }
            return false;
          },
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const appThread = makeAppThread(tempDir, selection);
        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: process.env,
        });

        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: {
            runtimeMode: "approval-required",
            interactionMode: "default",
            cwd: tempDir,
          },
        });
        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: {
            runtimeMode: "approval-required",
            interactionMode: "default",
            cwd: tempDir,
          },
        });

        // 1) Idempotent injectHistory twice -> returns true and identical deterministic SHA-256 handoff_id
        const historicalMessages = [
          {
            role: "user" as const,
            text: "Earlier operator request",
            threadId: THREAD_ID,
            runId: null,
            itemId: TurnItemId.make("hist-item-1"),
            providerThreadId: providerThread.id,
            status: "completed",
            kind: "user_message",
          },
          {
            role: "assistant" as const,
            text: "Earlier assistant conclusion",
            threadId: THREAD_ID,
            runId: null,
            itemId: TurnItemId.make("hist-item-2"),
            providerThreadId: providerThread.id,
            status: "completed",
            kind: "assistant_message",
          },
        ];
        const injected1 = yield* session.injectHistory!({
          providerThread,
          context: "Prior session summary handed off to Pike.",
          messages: historicalMessages,
        });
        const injected2 = yield* session.injectHistory!({
          providerThread,
          context: "Prior session summary handed off to Pike.",
          messages: historicalMessages,
        });
        assert.strictEqual(injected1, true);
        assert.strictEqual(injected2, true);

        const injectCalls = replay.seenRequests.filter((r) => r.command === "inject_history");
        assert.strictEqual(injectCalls.length, 2);
        const handoffId1 = (injectCalls[0]?.params as Record<string, unknown> | undefined)
          ?.handoff_id;
        const handoffId2 = (injectCalls[1]?.params as Record<string, unknown> | undefined)
          ?.handoff_id;
        assert.isString(handoffId1);
        assert.strictEqual(handoffId1, handoffId2);

        // 2) Turn 1 commits after handoff
        yield* session.startTurn({
          ...makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "Continue after handoff",
            modelSelection: selection,
            cwd: tempDir,
          }),
          runtimePolicy: {
            runtimeMode: "approval-required",
            interactionMode: "default",
            cwd: tempDir,
          },
        });
        const turn1Events = yield* collectUntilTerminal(eventQueue);
        const turn1 = turn1Events
          .filter((e) => e.type === "provider_turn.updated")
          .map((e) => (e.type === "provider_turn.updated" ? e.providerTurn : undefined))
          .filter((t) => t !== undefined)
          .at(-1);
        assert.isDefined(turn1);
        assert.strictEqual(turn1!.nativeTurnRef?.nativeId, "turn_1");

        // 3) Turn 2 starts and pauses on tool_approval -> fork concurrently while Turn 2 is active!
        yield* session.startTurn({
          ...makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 2,
            prompt: "Run bash requiring approval",
            modelSelection: selection,
            cwd: tempDir,
          }),
          runtimePolicy: {
            runtimeMode: "approval-required",
            interactionMode: "default",
            cwd: tempDir,
          },
        });

        const forkedThreadId = ThreadId.make("thread-pike-forked-1");
        let forkedThread: OrchestrationV2ProviderThread | undefined;
        const turn2Events: Array<ProviderAdapter.ProviderAdapterV2Event> = [];
        for (;;) {
          const ev = yield* Queue.take(eventQueue);
          turn2Events.push(ev);
          if (ev.type === "runtime_request.updated" && ev.runtimeRequest.status === "pending") {
            // Concurrent mid-run fork via daemon_fork_session control RPC while Turn 2 is paused!
            forkedThread = yield* session.forkThread({
              sourceProviderThread: providerThread,
              sourceProviderTurns: [turn1!],
              providerTurnId: turn1!.id,
              targetThreadId: forkedThreadId,
              runtimePolicy: {
                runtimeMode: "approval-required",
                interactionMode: "default",
                cwd: worktreeDir,
              },
            });
            // Now approve Turn 2 and verify it completes uninterrupted
            yield* session.respondToRuntimeRequest({
              requestId: ev.runtimeRequest.id,
              decision: "accept",
            });
          }
          if (ev.type === "turn.terminal") break;
        }

        assert.isDefined(forkedThread);
        assert.strictEqual(forkedThread!.appThreadId, forkedThreadId);
        assert.strictEqual(forkedThread!.providerSessionId, null);
        assert.strictEqual(
          forkedThread!.nativeThreadRef?.nativeId,
          `${tempDir}/sessions/session_2.jsonl`,
        );
        assert.strictEqual(forkedThread!.nativeConversationHeadRef?.nativeId, "rec_4");
        assert.deepStrictEqual(forkedThread!.forkedFrom, {
          providerThreadId: providerThread.id,
          providerTurnId: turn1!.id,
        });

        assert.strictEqual(controlForkCalls.length, 1);
        assert.deepStrictEqual(controlForkCalls[0]?.params, {
          source_key: `t3:${PIKE_INSTANCE_ID}:${THREAD_ID}`,
          source_locator: `${tempDir}/sessions/session_1.jsonl`,
          up_to_turn_id: "turn_1",
          target_cwd: worktreeDir,
        });

        const turn2Terminal = turn2Events.find((e) => e.type === "turn.terminal");
        assert.isDefined(turn2Terminal);
        if (turn2Terminal?.type === "turn.terminal") {
          assert.strictEqual(turn2Terminal.status, "completed");
        }
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "replays verbatim golden transcript 12: metadata_only attach, noop & real compactThread, /compact slash, and on-demand readThreadSnapshot",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-golden-12-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const rawTranscript = yield* loadVerbatimPikeReplayTranscript(
          "12_compaction_and_full_history_hydration.jsonl",
          "compaction-and-full-history",
          tempDir,
        );
        const transcript = stripReplayTranscriptCommands(rawTranscript, new Set(["get_snapshot"]));

        const replay = yield* startGoldenReplayUnixServer({ socketPath, transcript });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const appThread = makeAppThread(tempDir, selection);
        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: process.env,
        });

        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const eventQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );

        // Verify routine daemon_attach stayed on metadata_only
        const attachCall = replay.seenRequests.find((r) => r.command === "daemon_attach");
        assert.strictEqual(
          (attachCall?.params as Record<string, unknown> | undefined)?.history_projection,
          "metadata_only",
        );

        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });

        // 1) Bare /compact on empty branch -> noop compaction settles cleanly without error
        yield* session.compactThread!(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 1,
            prompt: "/compact",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        const noopEvents = yield* collectUntilTerminal(eventQueue);
        const noopCompaction = noopEvents
          .filter((e) => e.type === "turn_item.updated" && e.turnItem.type === "compaction")
          .map((e) =>
            e.type === "turn_item.updated" && e.turnItem.type === "compaction"
              ? e.turnItem
              : undefined,
          )
          .filter((item) => item !== undefined)
          .at(-1);
        assert.isDefined(noopCompaction);
        assert.strictEqual(noopCompaction!.status, "completed");
        assert.strictEqual(noopCompaction!.beforeTokenCount, 0);
        assert.strictEqual(noopCompaction!.afterTokenCount, 0);
        const noopTerminal = noopEvents.find((e) => e.type === "turn.terminal");
        assert.isDefined(noopTerminal);
        if (noopTerminal?.type === "turn.terminal") {
          assert.strictEqual(noopTerminal.status, "completed");
          assert.strictEqual(noopTerminal.failure, null);
        }

        // 2) Turn 1 & Turn 2
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 2,
            prompt: "x".repeat(200),
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 3,
            prompt: "y".repeat(200),
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        // 3) compactThread with custom instructions -> projects completed compaction TurnItem
        yield* session.compactThread!(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 4,
            prompt: "/compact preserve endpoints",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        const compactEvents = yield* collectUntilTerminal(eventQueue);
        const compactItem = compactEvents
          .filter((e) => e.type === "turn_item.updated" && e.turnItem.type === "compaction")
          .map((e) =>
            e.type === "turn_item.updated" && e.turnItem.type === "compaction"
              ? e.turnItem
              : undefined,
          )
          .filter((item) => item !== undefined)
          .at(-1);
        assert.isDefined(compactItem);
        assert.strictEqual(compactItem!.status, "completed");
        assert.strictEqual(compactItem!.summary, "GOLDEN-COMPACT-SUM-1");
        assert.strictEqual(compactItem!.beforeTokenCount, 90);
        assert.strictEqual(compactItem!.afterTokenCount, 138);

        const compactCalls = replay.seenRequests.filter((r) => r.command === "compact_session");
        assert.strictEqual(compactCalls.length, 2);
        assert.strictEqual(compactCalls[0]?.params, undefined);
        assert.deepStrictEqual(compactCalls[1]?.params, { instructions: "preserve endpoints" });

        // 4) Turn 3 & /compact keep details via startTurn
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 5,
            prompt: "z".repeat(200),
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        yield* collectUntilTerminal(eventQueue);

        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 6,
            prompt: "/compact keep details",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        const slashCompactEvents = yield* collectUntilTerminal(eventQueue);
        const slashCompactItem = slashCompactEvents
          .filter((e) => e.type === "turn_item.updated" && e.turnItem.type === "compaction")
          .map((e) =>
            e.type === "turn_item.updated" && e.turnItem.type === "compaction"
              ? e.turnItem
              : undefined,
          )
          .filter((item) => item !== undefined)
          .at(-1);
        assert.isDefined(slashCompactItem);
        assert.strictEqual(slashCompactItem!.status, "completed");
        assert.strictEqual(slashCompactItem!.summary, "GOLDEN-SLASH-SUM-2");
        assert.strictEqual(slashCompactItem!.beforeTokenCount, 90);
        assert.strictEqual(slashCompactItem!.afterTokenCount, 137);

        // 5) On-demand readThreadSnapshot invokes get_history and hydrates full active branch
        const fullSnapshot = yield* session.readThreadSnapshot({ providerThread });
        assert.strictEqual(
          fullSnapshot.providerThread.nativeConversationHeadRef?.nativeId,
          "rec_9",
        );
        const userMsgs = fullSnapshot.messages.filter((m) => m.role === "user");
        const assistantMsgs = fullSnapshot.messages.filter((m) => m.role === "assistant");
        const systemMsgs = fullSnapshot.messages.filter((m) => m.role === "system");
        assert.strictEqual(userMsgs.length, 3);
        assert.strictEqual(assistantMsgs.length, 3);
        assert.deepStrictEqual(
          systemMsgs.map((m) => m.text),
          ["GOLDEN-COMPACT-SUM-1", "GOLDEN-SLASH-SUM-2"],
        );
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "handles M1 lifecycle degradation (injectHistory -> false, rollback/fork typed errors), proactive/reactive mid-turn compaction, and readThreadSnapshot handoff/reasoning/pending_interactions",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-m2-lifecycle-edge-" });
        const m1Socket = NodePath.join(tempDir, "m1.sock");
        const m2Socket = NodePath.join(tempDir, "m2.sock");

        const makeServer = (
          socketPath: string,
          capabilities: ReadonlyArray<string>,
          onCommand?: (
            cmd: string,
            req: Record<string, unknown>,
            socket: NodeNet.Socket,
            nextRev: () => number,
          ) => void,
        ) =>
          Effect.acquireRelease(
            Effect.callback<NodeNet.Server>((resume) => {
              const srv = NodeNet.createServer((socket) => {
                let rev = 1;
                const nextRev = () => {
                  rev += 1;
                  return rev;
                };
                let buf = "";
                socket.on("data", (chunk) => {
                  buf += chunk.toString("utf8");
                  const parts = buf.split("\n");
                  buf = parts.pop() ?? "";
                  for (const line of parts) {
                    if (!line.trim()) continue;
                    const req = JSON.parse(line) as Record<string, unknown>;
                    const cmd = String(req.command ?? "");
                    const id = String(req.id ?? "");
                    if (cmd === "daemon_attach") {
                      socket.write(
                        JSON.stringify({
                          id,
                          type: "response",
                          command: "daemon_attach",
                          success: true,
                          data: {
                            key: "k",
                            session_id: "sid_edge",
                            session_locator: `${tempDir}/edge.jsonl`,
                            cwd: tempDir,
                            model: "mock-golden",
                            reused: false,
                            pike_version: "0.1.0",
                            protocol_version: 1,
                            capabilities,
                            history_projection: "metadata_only",
                          },
                        }) + "\n",
                      );
                      socket.write(
                        JSON.stringify({
                          type: "event",
                          event: "snapshot",
                          revision: rev,
                          history_projection: "metadata_only",
                          snapshot: {
                            revision: rev,
                            session_id: "sid_edge",
                            session_timestamp: "2026-12-09T12:00:00Z",
                            session_locator: `${tempDir}/edge.jsonl`,
                            session_dir: tempDir,
                            cwd: tempDir,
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
                            persisted: true,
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
                              config_dir: `${tempDir}/config`,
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
                          },
                        }) + "\n",
                      );
                    } else if (cmd === "daemon_close_session") {
                      socket.write(
                        JSON.stringify({
                          id,
                          type: "response",
                          command: "daemon_close_session",
                          success: true,
                          data: { key: "k" },
                        }) + "\n",
                      );
                    } else {
                      onCommand?.(cmd, req, socket, nextRev);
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

        const m1Seen: Array<string> = [];
        yield* makeServer(m1Socket, ["host_protocol_v1", "scoped_history_projection"], (cmd) => {
          m1Seen.push(cmd);
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/mock-golden",
        };
        const appThread = makeAppThread(tempDir, selection);

        // 1) M1 degradation: injectHistory returns false, rollbackThread & forkThread fail with typed errors
        const m1Adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: m1Socket }),
          environment: process.env,
        });
        const m1Session = yield* m1Adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const m1Thread = yield* m1Session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const m1Injected = yield* m1Session.injectHistory!({
          providerThread: m1Thread,
          context: "Handoff summary",
          messages: [],
        });
        assert.strictEqual(m1Injected, false);
        assert.strictEqual(m1Seen.includes("inject_history"), false);

        const m1RollbackExit = yield* Effect.exit(
          m1Session.rollbackThread({
            providerThread: m1Thread,
            target: {
              type: "thread_start",
              checkpointId: CheckpointId.make("cp-m1"),
              appRunOrdinal: 0,
            },
            providerThreadTurns: [],
          }),
        );
        assert.isTrue(Exit.isFailure(m1RollbackExit));

        const m1ForkExit = yield* Effect.exit(
          m1Session.forkThread({
            sourceProviderThread: m1Thread,
            targetThreadId: ThreadId.make("thread-fork-m1"),
          }),
        );
        assert.isTrue(Exit.isFailure(m1ForkExit));

        // 2) M2 server: proactive & reactive compaction mid-turn + rich readThreadSnapshot
        yield* makeServer(
          m2Socket,
          [
            "host_protocol_v1",
            "scoped_history_projection",
            "branch_rollback",
            "fork_session",
            "context_handoff",
          ],
          (cmd, req, socket, nextRev) => {
            const id = String(req.id ?? "");
            if (cmd === "submit_prompt") {
              socket.write(
                JSON.stringify({
                  id,
                  type: "response",
                  command: "submit_prompt",
                  success: true,
                  data: { queued: false, turn_id: "turn_auto" },
                }) + "\n",
              );
              const emit = (patch: Record<string, unknown>) => {
                socket.write(
                  JSON.stringify({
                    type: "event",
                    event: "patch",
                    revision: nextRev(),
                    patch,
                  }) + "\n",
                );
              };
              emit({
                kind: "prompt_admitted",
                prompt: "Trigger proactive & reactive compaction",
                synthetic: false,
                turn_id: "turn_auto",
              });
              emit({
                kind: "compaction_started",
                reason: "threshold",
                trigger: "proactive",
                compaction_attempt: 1,
              });
              emit({
                kind: "compaction_completed",
                status: "completed",
                trigger: "proactive",
                before_tokens: 95000,
                after_tokens: 18000,
                summary: "Proactive threshold summary",
                compacted_record_count: 12,
                kept_record_count: 2,
              });
              emit({
                kind: "compaction_started",
                reason: "overflow",
                trigger: "reactive",
                compaction_attempt: 1,
              });
              emit({
                kind: "compaction_completed",
                status: "completed",
                trigger: "reactive",
                before_tokens: 120000,
                after_tokens: 22000,
                summary: "Reactive overflow summary",
                compacted_record_count: 4,
                kept_record_count: 1,
              });
              emit({
                kind: "assistant_text_delta",
                text: "Continued seamlessly after compaction.",
              });
              emit({
                kind: "run_finished",
                outcome: "completed",
                finish_reason: "stop",
                turn_id: "turn_auto",
                prompt_dropped: false,
              });
            } else if (cmd === "get_history") {
              socket.write(
                JSON.stringify({
                  id,
                  type: "response",
                  command: "get_history",
                  success: true,
                  data: {
                    revision: 10,
                    history_projection: "full",
                    snapshot: {
                      revision: 10,
                      session_id: "sid_edge",
                      session_timestamp: "2026-12-09T12:00:00Z",
                      session_locator: `${tempDir}/edge.jsonl`,
                      session_dir: tempDir,
                      cwd: tempDir,
                      session_name: "",
                      provider: "mock",
                      model: "mock-golden",
                      thinking_level: "medium",
                      cache_retention: "short",
                      prompt_cache_scope: "prefix",
                      steering_mode: "one_at_a_time",
                      follow_up_mode: "one_at_a_time",
                      auto_compaction_enabled: true,
                      auto_retry_enabled: true,
                      plan_mode: false,
                      persisted: true,
                      status: "idle",
                      active_cursor: "rec_3",
                      record_count: 3,
                      retained_turn_ids: ["turn_auto"],
                      unsupported_record_count: 0,
                      has_deferred_prefix: false,
                      has_committed_genesis: true,
                      lineage: ["rec_h", "rec_2", "rec_3"],
                      records: [
                        {
                          type: "context_handoff",
                          id: "rec_h",
                          parent_id: null,
                          handoff_id: "handoff-abc",
                          context: "Cross-provider summary",
                          messages: [
                            { role: "user", text: "Prior Q" },
                            { role: "assistant", text: "Prior A" },
                          ],
                          timestamp_ms: 1_700_000_001_000,
                        },
                        {
                          type: "user",
                          id: "rec_2",
                          parent_id: "rec_h",
                          turn_id: "turn_auto",
                          text: "Native prompt",
                          timestamp_ms: 1_700_000_002_000,
                        },
                        {
                          type: "assistant",
                          id: "rec_3",
                          parent_id: "rec_2",
                          turn_id: "turn_auto",
                          reasoning: "Internal chain of thought",
                          text: "Native answer",
                          timestamp_ms: 1_700_000_003_000,
                        },
                      ],
                      labels: [],
                      prompt: "Native prompt",
                      active_turn_id: "",
                      last_turn_id: "turn_auto",
                      last_prompt_dropped: false,
                      streaming_text: "",
                      streaming_reasoning: "",
                      streaming_tool_calls: [],
                      active_tools: [],
                      active_background_jobs: [],
                      execution_policy: { preset: "approval_required" },
                      pending_interactions: [
                        {
                          interaction_id: "int_open_q",
                          kind: "structured_question",
                          payload: {
                            questions: [
                              {
                                id: "q1",
                                header: "Scope",
                                question: "Which target?",
                                options: [{ label: "A", description: "Option A" }],
                              },
                            ],
                          },
                        },
                      ],
                      recovery: { phase: "idle" },
                      queued_prompts: [],
                      prompt_runs: 1,
                      interrupt_requested: false,
                      last_outcome: "completed",
                      resources: {
                        config_dir: `${tempDir}/config`,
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
                    },
                  },
                }) + "\n",
              );
            }
          },
        );

        const m2Adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: m2Socket }),
          environment: process.env,
        });
        const m2Session = yield* m2Adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-m2-edge"),
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const m2Events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* m2Session.events.pipe(
          Stream.runForEach((event) => Queue.offer(m2Events, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const m2Thread = yield* m2Session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });

        yield* m2Session.startTurn(
          makeTurnInput({
            appThread,
            providerThread: m2Thread,
            runOrdinal: 1,
            prompt: "Trigger proactive & reactive compaction",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        const autoEvents = yield* collectUntilTerminal(m2Events);
        const completedCompactions = autoEvents
          .filter(
            (e) =>
              e.type === "turn_item.updated" &&
              e.turnItem.type === "compaction" &&
              e.turnItem.status === "completed",
          )
          .map((e) =>
            e.type === "turn_item.updated" && e.turnItem.type === "compaction"
              ? e.turnItem
              : undefined,
          )
          .filter((item) => item !== undefined);
        assert.strictEqual(completedCompactions.length, 2);
        assert.strictEqual(completedCompactions[0]!.summary, "Proactive threshold summary");
        assert.strictEqual(completedCompactions[0]!.beforeTokenCount, 95000);
        assert.strictEqual(completedCompactions[0]!.afterTokenCount, 18000);
        assert.strictEqual(completedCompactions[1]!.summary, "Reactive overflow summary");
        assert.strictEqual(completedCompactions[1]!.beforeTokenCount, 120000);
        assert.strictEqual(completedCompactions[1]!.afterTokenCount, 22000);
        // Turn continued and emitted assistant message + single terminal event
        const terminals = autoEvents.filter((e) => e.type === "turn.terminal");
        assert.strictEqual(terminals.length, 1);

        // 3) readThreadSnapshot distinguishes context_handoff from native turns, maps reasoningMessageIds & pending runtimeRequests
        const hydrated = yield* m2Session.readThreadSnapshot({ providerThread: m2Thread });
        assert.strictEqual(hydrated.messages.length, 4);
        assert.strictEqual(hydrated.messages[0]!.role, "system");
        assert.include(hydrated.messages[0]!.text, "Cross-provider summary");
        assert.strictEqual(hydrated.messages[1]!.role, "user");
        assert.strictEqual(hydrated.messages[1]!.text, "Native prompt");
        assert.strictEqual(hydrated.messages[2]!.role, "assistant");
        assert.strictEqual(hydrated.messages[2]!.text, "Internal chain of thought");
        assert.strictEqual(hydrated.messages[3]!.role, "assistant");
        assert.strictEqual(hydrated.messages[3]!.text, "Native answer");
        assert.deepStrictEqual(hydrated.reasoningMessageIds, [hydrated.messages[2]!.id]);
        assert.strictEqual(hydrated.runtimeRequests.length, 1);
        assert.strictEqual(hydrated.runtimeRequests[0]!.kind, "user_input");
        assert.strictEqual(hydrated.runtimeRequests[0]!.status, "pending");
        assert.strictEqual(hydrated.runtimeRequests[0]!.nativeRequestRef?.nativeId, "int_open_q");
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  function startMockUnixServer(
    socketPath: string,
    onFrame: (socket: NodeNet.Socket, frame: Record<string, unknown>) => void,
  ) {
    return Effect.acquireRelease(
      Effect.callback<NodeNet.Server>((resume) => {
        const srv = NodeNet.createServer((socket) => {
          let buf = "";
          socket.on("data", (chunk) => {
            buf += chunk.toString("utf8");
            const parts = buf.split("\n");
            buf = parts.pop() ?? "";
            for (const line of parts) {
              if (!line.trim()) continue;
              const frame = JSON.parse(line) as Record<string, unknown>;
              onFrame(socket, frame);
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
  }

  it.live(
    "settles bare /plan, /plan on, and /plan off via startTurn cleanly without hanging and keeps thread ready for the next turn",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-slash-plan-" });
        const socketPath = NodePath.join(tempDir, "pike-plan.sock");
        let revision = 1;
        let planMode = false;

        yield* startMockUnixServer(socketPath, (socket, frame) => {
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
                  key: "plan-slash-key",
                  session_id: "sid_plan_slash",
                  session_locator: `${tempDir}/plan_slash.jsonl`,
                  cwd: tempDir,
                  model: "mock/model-a",
                  reused: false,
                  pike_version: "0.2.0",
                  protocol_version: 1,
                  capabilities: [
                    "host_protocol_v1",
                    "scoped_history_projection",
                    "native_turn_id",
                    "plan_mode",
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
                snapshot: {
                  revision: 1,
                  session_id: "sid_plan_slash",
                  session_timestamp: "2026-12-10T00:00:00Z",
                  session_locator: `${tempDir}/plan_slash.jsonl`,
                  session_dir: tempDir,
                  cwd: tempDir,
                  session_name: "",
                  provider: "mock",
                  model: "mock/model-a",
                  thinking_level: "off",
                  cache_retention: "short",
                  prompt_cache_scope: "prefix",
                  steering_mode: "one_at_a_time",
                  follow_up_mode: "one_at_a_time",
                  auto_compaction_enabled: true,
                  auto_retry_enabled: true,
                  plan_mode: false,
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
                    config_dir: `${tempDir}/config`,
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
                },
              }) + "\n",
            );
          } else if (cmd === "set_execution_policy" || cmd === "set_plan_mode") {
            socket.write(
              JSON.stringify({
                id,
                type: "response",
                command: cmd,
                success: true,
                data: cmd === "set_plan_mode" ? { plan_mode: planMode, changed: false } : {},
              }) + "\n",
            );
          } else if (cmd === "submit_prompt") {
            const prompt = String(
              (frame.params as Record<string, unknown> | undefined)?.prompt ?? "",
            ).trim();
            if (prompt === "/plan" || prompt === "/plan on" || prompt === "/plan off") {
              planMode = prompt === "/plan on" ? true : prompt === "/plan off" ? false : !planMode;
              revision += 1;
              socket.write(
                JSON.stringify({
                  type: "event",
                  event: "patch",
                  revision,
                  patch: { kind: "plan_mode_changed", plan_mode: planMode },
                }) + "\n",
              );
              // Pike handles /plan locally without starting a Prompt Run (no turn_id, no run_finished).
              socket.write(
                JSON.stringify({
                  id,
                  type: "response",
                  command: "submit_prompt",
                  success: true,
                  data: { queued: false },
                }) + "\n",
              );
              return;
            }
            socket.write(
              JSON.stringify({
                id,
                type: "response",
                command: "submit_prompt",
                success: true,
                data: { queued: false, turn_id: "turn_after_plan" },
              }) + "\n",
            );
            for (const patch of [
              { kind: "prompt_admitted", prompt, synthetic: false, turn_id: "turn_after_plan" },
              { kind: "assistant_text_delta", text: "Ready after plan toggle." },
              {
                kind: "run_finished",
                outcome: "completed",
                finish_reason: "stop",
                turn_id: "turn_after_plan",
                prompt_dropped: false,
              },
            ]) {
              revision += 1;
              socket.write(
                JSON.stringify({ type: "event", event: "patch", revision, patch }) + "\n",
              );
            }
          }
        });

        const adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: socketPath }),
          environment: process.env,
        });
        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/model-a",
        };
        const appThread = makeAppThread(tempDir, selection);
        const session = yield* adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-slash-plan"),
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const eventsQueue = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* session.events.pipe(
          Stream.runForEach((event) => Queue.offer(eventsQueue, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const providerThread = yield* session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });

        for (const [idx, slashCmd] of (["/plan", "/plan on", "/plan off"] as const).entries()) {
          const runOrdinal = idx + 1;
          yield* session.startTurn(
            makeTurnInput({
              appThread,
              providerThread,
              runOrdinal,
              prompt: slashCmd,
              modelSelection: selection,
              cwd: tempDir,
            }),
          );
          const turnEvents = yield* collectUntilTerminal(eventsQueue);
          const terminal = turnEvents.find((e) => e.type === "turn.terminal");
          assert.isDefined(terminal);
          assert.strictEqual(
            terminal?.type === "turn.terminal" ? terminal.status : undefined,
            "completed",
          );
          assert.strictEqual(
            terminal?.type === "turn.terminal" ? terminal.failure : undefined,
            null,
          );
        }

        // Subsequent normal turn runs cleanly on the same thread.
        yield* session.startTurn(
          makeTurnInput({
            appThread,
            providerThread,
            runOrdinal: 4,
            prompt: "Follow-up prompt after /plan toggles",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        const followUpEvents = yield* collectUntilTerminal(eventsQueue);
        const followUpTerminal = followUpEvents.find((e) => e.type === "turn.terminal");
        assert.isDefined(followUpTerminal);
        assert.strictEqual(
          followUpTerminal?.type === "turn.terminal" ? followUpTerminal.status : undefined,
          "completed",
        );
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "settles failed manual compactThread once without double-settling, fails once on pre-compaction RPC error, and handles M1 legacy compact_session payloads",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-compact-edge-" });
        const m2Socket = NodePath.join(tempDir, "pike-m2-compact.sock");
        const m1Socket = NodePath.join(tempDir, "pike-m1-compact.sock");

        let m2Revision = 1;
        let m2CompactCalls = 0;

        yield* startMockUnixServer(m2Socket, (socket, frame) => {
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
                  key: "compact-edge-m2",
                  session_id: "sid_compact_m2",
                  session_locator: `${tempDir}/compact_m2.jsonl`,
                  cwd: tempDir,
                  model: "mock/model-a",
                  reused: false,
                  pike_version: "0.2.0",
                  protocol_version: 1,
                  capabilities: ["host_protocol_v1", "scoped_history_projection", "native_turn_id"],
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
                snapshot: {
                  revision: 1,
                  session_id: "sid_compact_m2",
                  session_timestamp: "2026-12-10T00:00:00Z",
                  session_locator: `${tempDir}/compact_m2.jsonl`,
                  session_dir: tempDir,
                  cwd: tempDir,
                  session_name: "",
                  provider: "mock",
                  model: "mock/model-a",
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
                    config_dir: `${tempDir}/config`,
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
                },
              }) + "\n",
            );
          } else if (cmd === "set_execution_policy") {
            socket.write(
              JSON.stringify({ id, type: "response", command: cmd, success: true, data: {} }) +
                "\n",
            );
          } else if (cmd === "compact_session") {
            m2CompactCalls += 1;
            if (m2CompactCalls === 1) {
              // Call 1: Pike emits compaction_started + compaction_completed(failed) AND returns RPC error.
              for (const patch of [
                { kind: "compaction_started", trigger: "manual", reason: "manual" },
                {
                  kind: "compaction_completed",
                  status: "failed",
                  trigger: "manual",
                  before_tokens: 50000,
                  after_tokens: 50000,
                  summary: "",
                  compacted_record_count: 0,
                  kept_record_count: 10,
                  error: "Summarizer backend timed out",
                },
              ]) {
                m2Revision += 1;
                socket.write(
                  JSON.stringify({ type: "event", event: "patch", revision: m2Revision, patch }) +
                    "\n",
                );
              }
              socket.write(
                JSON.stringify({
                  id,
                  type: "response",
                  command: "compact_session",
                  success: false,
                  error: "Summarizer backend timed out",
                  error_code: "compaction_failed",
                }) + "\n",
              );
            } else {
              // Call 2: RPC fails before compaction starts (no compaction_completed emitted).
              socket.write(
                JSON.stringify({
                  id,
                  type: "response",
                  command: "compact_session",
                  success: false,
                  error: "Session is busy",
                  error_code: "busy",
                }) + "\n",
              );
            }
          }
        });

        const selection: ModelSelection = {
          instanceId: PIKE_INSTANCE_ID,
          model: "mock/model-a",
        };
        const appThread = makeAppThread(tempDir, selection);

        const m2Adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: m2Socket }),
          environment: process.env,
        });
        const m2Session = yield* m2Adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-compact-m2"),
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const m2Events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* m2Session.events.pipe(
          Stream.runForEach((event) => Queue.offer(m2Events, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const m2Thread = yield* m2Session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });

        // 1) Failed manual compaction that emitted compaction_completed(failed): must NOT throw TurnStartError!
        const failedCompactExit = yield* Effect.exit(
          m2Session.compactThread!(
            makeTurnInput({
              appThread,
              providerThread: m2Thread,
              runOrdinal: 1,
              prompt: "/compact",
              modelSelection: selection,
              cwd: tempDir,
            }),
          ),
        );
        assert.isTrue(Exit.isSuccess(failedCompactExit));
        const failedEvents = yield* collectUntilTerminal(m2Events);
        const failedTerminals = failedEvents.filter((e) => e.type === "turn.terminal");
        assert.strictEqual(failedTerminals.length, 1);
        assert.strictEqual(
          failedTerminals[0]?.type === "turn.terminal" ? failedTerminals[0].status : undefined,
          "failed",
        );

        // 2) Pre-compaction RPC error (no compaction_completed): must throw ProviderAdapterTurnStartError once.
        const preStartFailExit = yield* Effect.exit(
          m2Session.compactThread!(
            makeTurnInput({
              appThread,
              providerThread: m2Thread,
              runOrdinal: 2,
              prompt: "/compact",
              modelSelection: selection,
              cwd: tempDir,
            }),
          ),
        );
        assert.isTrue(Exit.isFailure(preStartFailExit));

        // 3) Legacy M1 binary returning old compact_session payload without status/trigger/before_tokens/after_tokens
        //    and without emitting compaction_completed.
        yield* startMockUnixServer(m1Socket, (socket, frame) => {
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
                  key: "compact-edge-m1",
                  session_id: "sid_compact_m1",
                  session_locator: `${tempDir}/compact_m1.jsonl`,
                  cwd: tempDir,
                  model: "mock/model-a",
                  reused: false,
                  pike_version: "0.1.0",
                  protocol_version: 1,
                  capabilities: ["host_protocol_v1", "scoped_history_projection", "native_turn_id"],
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
                snapshot: {
                  revision: 1,
                  session_id: "sid_compact_m1",
                  session_timestamp: "2026-12-10T00:00:00Z",
                  session_locator: `${tempDir}/compact_m1.jsonl`,
                  session_dir: tempDir,
                  cwd: tempDir,
                  session_name: "",
                  provider: "mock",
                  model: "mock/model-a",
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
                    config_dir: `${tempDir}/config`,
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
                },
              }) + "\n",
            );
          } else if (cmd === "set_execution_policy") {
            socket.write(
              JSON.stringify({ id, type: "response", command: cmd, success: true, data: {} }) +
                "\n",
            );
          } else if (cmd === "compact_session") {
            socket.write(
              JSON.stringify({
                id,
                type: "response",
                command: "compact_session",
                success: true,
                data: {
                  summary: "Legacy M1 summary",
                  compacted_record_count: 4,
                  kept_record_count: 2,
                  first_kept_record_id: "rec_5",
                  tokens_before: 42000,
                  estimated_tokens_after: 8000,
                },
              }) + "\n",
            );
          }
        });

        const m1Adapter = yield* makePikeAdapterV2({
          instanceId: PIKE_INSTANCE_ID,
          settings: decodePikeSettings({ enabled: true, daemonSocketPath: m1Socket }),
          environment: process.env,
        });
        const m1Session = yield* m1Adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: ProviderSessionId.make("provider-session-pike-compact-m1"),
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });
        const m1Events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        yield* m1Session.events.pipe(
          Stream.runForEach((event) => Queue.offer(m1Events, event).pipe(Effect.asVoid)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const m1Thread = yield* m1Session.ensureThread({
          threadId: THREAD_ID,
          modelSelection: selection,
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: tempDir },
        });

        yield* m1Session.compactThread!(
          makeTurnInput({
            appThread,
            providerThread: m1Thread,
            runOrdinal: 1,
            prompt: "/compact keep API details",
            modelSelection: selection,
            cwd: tempDir,
          }),
        );
        const m1TurnEvents = yield* collectUntilTerminal(m1Events);
        const m1CompactionItem = m1TurnEvents.find(
          (e) =>
            e.type === "turn_item.updated" &&
            e.turnItem.type === "compaction" &&
            e.turnItem.status === "completed",
        );
        assert.isDefined(m1CompactionItem);
        if (
          m1CompactionItem?.type === "turn_item.updated" &&
          m1CompactionItem.turnItem.type === "compaction"
        ) {
          assert.strictEqual(m1CompactionItem.turnItem.summary, "Legacy M1 summary");
          assert.strictEqual(m1CompactionItem.turnItem.beforeTokenCount, 42000);
          assert.strictEqual(m1CompactionItem.turnItem.afterTokenCount, 8000);
        }
        const m1Terminal = m1TurnEvents.find((e) => e.type === "turn.terminal");
        assert.isDefined(m1Terminal);
        assert.strictEqual(
          m1Terminal?.type === "turn.terminal" ? m1Terminal.status : undefined,
          "completed",
        );
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );
});
