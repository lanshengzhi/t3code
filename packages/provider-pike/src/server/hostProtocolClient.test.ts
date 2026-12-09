// @effect-diagnostics nodeBuiltinImport:off - tests read checked-in golden fixtures and bind temp Unix sockets.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Queue from "effect/Queue";

import {
  PIKE_HOST_PROTOCOL_VERSION,
  decodePikeInboundFrame,
  type PikeInboundFrame,
} from "./hostProtocolSchema.ts";
import { connectPikeUnixClient } from "./hostProtocolClient.ts";

function readGoldenLines(name: string): ReadonlyArray<{
  readonly dir: "c2s" | "s2c";
  readonly frame: Record<string, unknown>;
}> {
  const raw = NodeFS.readFileSync(
    NodeURL.fileURLToPath(new URL(`./__fixtures__/${name}`, import.meta.url)),
    "utf8",
  );
  return raw
    .trim()
    .split("\n")
    .filter((line) => line.trim().length > 0)
    .map(
      (line) =>
        JSON.parse(line) as {
          readonly dir: "c2s" | "s2c";
          readonly frame: Record<string, unknown>;
        },
    );
}

describe("hostProtocolSchema & HostProtocolClient", () => {
  it("decodes every server-to-client frame from verbatim golden transcripts 01 and 03", () => {
    for (const fixture of [
      "01_handshake_and_turn_streaming.jsonl",
      "03_steering_interrupt_and_resume.jsonl",
    ]) {
      const lines = readGoldenLines(fixture);
      const s2cFrames = lines.filter((entry) => entry.dir === "s2c");
      assert.isAtLeast(s2cFrames.length, 10);

      let lastRevision: number | undefined;
      for (const entry of s2cFrames) {
        const decoded: PikeInboundFrame = decodePikeInboundFrame(entry.frame);
        if (decoded.type === "event" && decoded.event === "snapshot") {
          lastRevision = decoded.revision;
        } else if (decoded.type === "event" && decoded.event === "patch") {
          assert.isDefined(lastRevision);
          assert.strictEqual(decoded.revision, lastRevision! + 1);
          lastRevision = decoded.revision;
        }
      }
    }
  });

  it.effect(
    "negotiates daemon_attach handshake over AF_UNIX, streams ordered patches, and correlates host_request/host_response",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-hpc-" });
        const socketPath = NodePath.join(tempDir, "daemon.sock");
        const receivedFrames: Array<Record<string, unknown>> = [];
        const hostResponseSeen = yield* Deferred.make<Record<string, unknown>>();

        const fixture01 = readGoldenLines("01_handshake_and_turn_streaming.jsonl");
        const snapshotEvent = fixture01.find(
          (entry) => entry.dir === "s2c" && entry.frame.event === "snapshot",
        )!.frame;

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
                  const msg = JSON.parse(raw) as Record<string, unknown>;
                  receivedFrames.push(msg);
                  if (msg.type === "host_response") {
                    Deferred.doneUnsafe(hostResponseSeen, Exit.succeed(msg));
                  } else if (msg.type === "request" && msg.command === "daemon_attach") {
                    socket.write(
                      JSON.stringify({
                        id: msg.id,
                        type: "response",
                        command: "daemon_attach",
                        success: true,
                        data: {
                          key: "t3:pike:thread-1",
                          session_id: "sid_1",
                          session_locator: "/tmp/s1.jsonl",
                          cwd: tempDir,
                          model: "anth/claude-golden",
                          reused: false,
                          pike_version: "0.1.0",
                          protocol_version: PIKE_HOST_PROTOCOL_VERSION,
                          capabilities: ["host_protocol_v1", "scoped_history_projection"],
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
                  } else if (msg.type === "request" && msg.command === "set_thinking_level") {
                    socket.write(
                      JSON.stringify({
                        id: msg.id,
                        type: "response",
                        command: "set_thinking_level",
                        success: true,
                        data: { thinking_level: "high" },
                      }) + "\n",
                    );
                    socket.write(
                      JSON.stringify({
                        type: "event",
                        event: "patch",
                        revision: 1,
                        patch: {
                          kind: "session_settings_changed",
                          thinking_level: "high",
                        },
                      }) + "\n",
                    );
                    socket.write(
                      JSON.stringify({
                        type: "host_request",
                        id: "hr_1",
                        kind: "tool_approval",
                        interaction_id: "int_1",
                        turn_id: "turn_1",
                        tool_call_id: "tc_1",
                        payload: { tool_name: "bash", command: "echo hi" },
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

        const client = yield* connectPikeUnixClient({ socketPath });
        const attached = yield* client.daemonAttach({
          key: "t3:pike:thread-1",
          historyProjection: "metadata_only",
          sessionSpec: {
            session_mode: "new",
            cwd: tempDir,
            allow_interactions: true,
            async_mcp_startup: true,
            history_projection: "metadata_only",
          },
        });

        assert.strictEqual(attached.pikeVersion, "0.1.0");
        assert.strictEqual(attached.protocolVersion, 1);
        assert.strictEqual(attached.historyProjection, "metadata_only");
        assert.strictEqual(attached.snapshot.session_id, "sid_1");

        const thinking = yield* client.setThinkingLevel("high");
        assert.strictEqual(thinking.thinkingLevel, "high");

        const ev1 = yield* Queue.take(client.events);
        assert.strictEqual(ev1.type, "event");
        if (ev1.type === "event" && ev1.event === "patch") {
          assert.strictEqual(ev1.revision, 1);
        } else {
          assert.fail("expected patch event");
        }

        const ev2 = yield* Queue.take(client.events);
        assert.strictEqual(ev2.type, "host_request");
        if (ev2.type === "host_request") {
          assert.strictEqual(ev2.id, "hr_1");
          assert.strictEqual(ev2.kind, "tool_approval");
        } else {
          assert.fail("expected host_request event");
        }

        yield* client.sendHostResponse({
          id: "hr_1",
          ok: true,
          result: { decision: "accept" },
        });

        const sentHostResp = yield* Deferred.await(hostResponseSeen);
        assert.strictEqual(sentHostResp.id, "hr_1");
        assert.strictEqual(sentHostResp.ok, true);
        assert.isTrue(receivedFrames.some((frame) => frame.type === "host_response"));
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("fails stream immediately when ReadModelPatch revision skips monotonically", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-rev-gap-" });
      const socketPath = NodePath.join(tempDir, "daemon.sock");
      const fixture01 = readGoldenLines("01_handshake_and_turn_streaming.jsonl");
      const snapshotEvent = fixture01.find(
        (entry) => entry.dir === "s2c" && entry.frame.event === "snapshot",
      )!.frame;

      yield* Effect.acquireRelease(
        Effect.callback<NodeNet.Server>((resume) => {
          const srv = NodeNet.createServer((socket) => {
            let buffer = "";
            socket.on("data", (chunk) => {
              buffer += chunk.toString("utf8");
              const nl = buffer.indexOf("\n");
              if (nl === -1) return;
              const msg = JSON.parse(buffer.slice(0, nl)) as Record<string, unknown>;
              socket.write(
                JSON.stringify({
                  id: msg.id,
                  type: "response",
                  command: "initialize",
                  success: true,
                  data: {
                    pike_version: "0.1.0",
                    protocol_version: PIKE_HOST_PROTOCOL_VERSION,
                    capabilities: ["host_protocol_v1"],
                  },
                }) + "\n",
              );
              socket.write(JSON.stringify(snapshotEvent) + "\n");
              // Skip revision 1 and jump straight to revision 5
              socket.write(
                JSON.stringify({
                  type: "event",
                  event: "patch",
                  revision: 5,
                  patch: { kind: "interrupt_requested" },
                }) + "\n",
              );
            });
          });
          srv.listen(socketPath, () => resume(Effect.succeed(srv)));
        }),
        (srv) =>
          Effect.callback<void>((resume) => {
            srv.close(() => resume(Effect.void));
          }),
      );

      const client = yield* connectPikeUnixClient({ socketPath });
      yield* client.initialize({ historyProjection: "full" });
      const nextExit = yield* Effect.exit(Queue.take(client.events));
      assert.isTrue(Exit.isFailure(nextExit));
      if (Exit.isFailure(nextExit)) {
        assert.include(String(nextExit.cause), "Out-of-order ReadModelPatch revision 5");
      }
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("fails fast on protocol_version mismatch during handshake", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-proto-err-" });
      const socketPath = NodePath.join(tempDir, "daemon.sock");

      yield* Effect.acquireRelease(
        Effect.callback<NodeNet.Server>((resume) => {
          const srv = NodeNet.createServer((socket) => {
            let buffer = "";
            socket.on("data", (chunk) => {
              buffer += chunk.toString("utf8");
              const nl = buffer.indexOf("\n");
              if (nl === -1) return;
              const msg = JSON.parse(buffer.slice(0, nl)) as Record<string, unknown>;
              socket.write(
                JSON.stringify({
                  id: msg.id,
                  type: "response",
                  command: msg.command,
                  success: true,
                  data: {
                    pike_version: "2.0.0",
                    protocol_version: 2,
                    capabilities: [],
                  },
                }) + "\n",
              );
            });
          });
          srv.listen(socketPath, () => resume(Effect.succeed(srv)));
        }),
        (srv) =>
          Effect.callback<void>((resume) => {
            srv.close(() => resume(Effect.void));
          }),
      );

      const client = yield* connectPikeUnixClient({ socketPath });
      const exit = yield* Effect.exit(client.initialize({ historyProjection: "metadata_only" }));
      assert.isTrue(Exit.isFailure(exit));
      if (Exit.isFailure(exit)) {
        assert.include(String(exit.cause), "protocol version 2");
      }
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it("decodes continuation assistant_tool_call_delta patches that omit id and name", () => {
    const first = decodePikeInboundFrame({
      type: "event",
      event: "patch",
      revision: 1,
      patch: {
        kind: "assistant_tool_call_delta",
        index: 0,
        id: "call_stream_1",
        name: "bash",
        arguments_delta: "",
      },
    });
    const continuation = decodePikeInboundFrame({
      type: "event",
      event: "patch",
      revision: 2,
      patch: {
        kind: "assistant_tool_call_delta",
        index: 0,
        arguments_delta: '{"command":"echo ok"}',
      },
    });

    assert.strictEqual(first.type, "event");
    assert.strictEqual(continuation.type, "event");
    if (continuation.type === "event" && continuation.event === "patch") {
      assert.strictEqual(continuation.patch.kind, "assistant_tool_call_delta");
      if (continuation.patch.kind === "assistant_tool_call_delta") {
        assert.strictEqual(continuation.patch.index, 0);
        assert.isUndefined(continuation.patch.id);
        assert.isUndefined(continuation.patch.name);
        assert.strictEqual(continuation.patch.arguments_delta, '{"command":"echo ok"}');
      }
    }
  });
});
