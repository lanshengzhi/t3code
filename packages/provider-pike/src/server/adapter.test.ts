// @effect-diagnostics nodeBuiltinImport:off - tests replay checked-in golden transcripts over temp AF_UNIX sockets.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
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
    );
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
});
