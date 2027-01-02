// oxlint-disable effecttsgo/node-builtin-import -- tests verify daemon_generate_text over temp AF_UNIX sockets.
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import { PikeSettings } from "../settings.ts";
import { makePikeDaemonSupervisor } from "./daemonSupervisor.ts";
import { makePikeTextGeneration } from "./textGeneration.ts";

const decodePikeSettings = Schema.decodeSync(PikeSettings);
const PIKE_INSTANCE_ID = ProviderInstanceId.make("pike");

const makeTestLayer = (options?: TestProviderHost.TestProviderHostOptions) =>
  Layer.mergeAll(
    NodeServices.layer,
    TestProviderHost.layer(options).pipe(Layer.provide(NodeServices.layer)),
  );

describe("Pike text generation (daemon_generate_text + pike generate --json)", () => {
  it.live(
    "uses daemon_generate_text over running daemon socket for structured output, attachments, and review-guide investigate mode",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-textgen-daemon-" });
        const socketPath = NodePath.join(tempDir, "pike.sock");
        const seenParams: Array<Record<string, unknown>> = [];

        yield* Effect.acquireRelease(
          Effect.callback<NodeNet.Server>((resume) => {
            const srv = NodeNet.createServer((socket) => {
              socket.on("error", () => {});
              let buf = "";
              socket.on("data", (chunk) => {
                buf += chunk.toString("utf8");
                const parts = buf.split("\n");
                buf = parts.pop() ?? "";
                for (const line of parts) {
                  if (!line.trim()) continue;
                  const req = JSON.parse(line) as Record<string, unknown>;
                  if (req.command !== "daemon_generate_text") continue;
                  const params = (req.params ?? {}) as Record<string, unknown>;
                  seenParams.push(params);
                  const schemaName = (params.output_schema as { name?: string } | undefined)?.name;

                  if (schemaName === "generateCommitMessage") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_generate_text",
                        success: true,
                        data: {
                          text: "",
                          json: {
                            subject: "fix(pike): wire attachments",
                            body: "Uses attachments.",
                          },
                          provider: "anth",
                          model: "claude-sonnet-4",
                        },
                      }) + "\n",
                    );
                  } else if (schemaName === "generateReviewGuide") {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_generate_text",
                        success: true,
                        data: {
                          text: "",
                          json: {
                            stops: [
                              {
                                title: "Pike protocol sync",
                                summary: "Aligns Pike host protocol schemas and capabilities.",
                                attention: null,
                                excerpts: [],
                                files: [
                                  {
                                    path: "packages/provider-pike/src/server/adapter.ts",
                                    note: "Wired attachments and invoked_skills",
                                  },
                                ],
                                notes: [],
                                questions: [],
                              },
                            ],
                          },
                          provider: "anth",
                          model: "claude-sonnet-4",
                        },
                      }) + "\n",
                    );
                  } else {
                    socket.write(
                      JSON.stringify({
                        id: req.id,
                        type: "response",
                        command: "daemon_generate_text",
                        success: false,
                        error: "Upstream rate limit exceeded",
                        error_code: "provider_error",
                        data: {
                          code: "provider_error",
                          message: "Upstream rate limit exceeded",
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

        const settings = decodePikeSettings({ daemonSocketPath: socketPath });
        const daemonSupervisor = yield* makePikeDaemonSupervisor({
          instanceId: PIKE_INSTANCE_ID,
          binaryPath: settings.binaryPath,
          externalSocketPath: socketPath,
          stateDir: tempDir,
          environment: {},
        });
        const host = yield* ProviderHost.ProviderHost;
        const textGen = yield* makePikeTextGeneration({
          settings,
          environment: {},
          daemonSupervisor,
          host,
        });

        const commit = yield* textGen.generateCommitMessage({
          cwd: tempDir,
          branch: "pike",
          stagedSummary: "M packages/provider-pike/src/server/adapter.ts",
          stagedPatch: "+attachments",
          modelSelection: {
            instanceId: PIKE_INSTANCE_ID,
            model: "anth/claude-sonnet-4",
            options: [{ id: "thinking", value: "medium" }],
          },
        });
        assert.strictEqual(commit.subject, "fix(pike): wire attachments");
        assert.strictEqual(commit.body, "Uses attachments.");

        const guide = yield* textGen.generateReviewGuide({
          cwd: `${tempDir}/worktree`,
          projectCwd: `${tempDir}/repo`,
          number: 42,
          title: "Pike protocol sync",
          description: "Updates provider-pike to match Pike HEAD.",
          baseBranch: "main",
          baseCommit: "abc1234",
          settledReview: "",
          modelSelection: {
            instanceId: PIKE_INSTANCE_ID,
            model: "anth/claude-sonnet-4",
          },
        });
        assert.strictEqual(guide.stops.length, 1);
        assert.strictEqual(guide.stops[0]?.title, "Pike protocol sync");

        const failExit = yield* Effect.exit(
          textGen.generateThreadTitle({
            cwd: tempDir,
            message: "Fix bug",
            attachments: [
              {
                type: "image",
                id: "img-1",
                name: "bug.png",
                mimeType: "image/png",
                sizeBytes: 42,
              },
            ],
            modelSelection: {
              instanceId: PIKE_INSTANCE_ID,
              model: "anth/claude-sonnet-4",
            },
          }),
        );
        assert.isTrue(Exit.isFailure(failExit));
        if (Exit.isFailure(failExit)) {
          assert.include(String(failExit.cause), "Upstream rate limit exceeded");
        }

        assert.strictEqual(seenParams.length, 3);
        assert.strictEqual(seenParams[0]?.model, "anth/claude-sonnet-4");
        assert.strictEqual(seenParams[0]?.thinking, "medium");
        assert.isUndefined(seenParams[0]?.investigate);

        const investigateParam = seenParams[1]?.investigate as
          | {
              readonly cwd: string;
              readonly extra_read_roots?: ReadonlyArray<string>;
              readonly timeout_ms: number;
            }
          | undefined;
        assert.isDefined(investigateParam);
        assert.deepStrictEqual(investigateParam, {
          cwd: `${tempDir}/worktree`,
          extra_read_roots: [`${tempDir}/repo`],
          timeout_ms: investigateParam!.timeout_ms,
        });

        assert.deepStrictEqual(seenParams[2]?.attachments, [
          {
            path: NodePath.join(host.paths.attachmentsDir, "img-1"),
            mime_type: "image/png",
            filename: "bug.png",
          },
        ]);
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );

  it.live(
    "falls back to standalone 'pike generate --json' CLI when daemon is not running and handles JSON text fallback + error envelopes",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-textgen-cli-" });
        const binaryPath = writeFakeCli({
          directory: tempDir,
          name: "pike",
          source: `
            const args = process.argv.slice(2);
            if (args[0] !== "generate" || args[1] !== "--json") {
              process.stderr.write("unexpected args: " + args.join(" "));
              process.exit(2);
            }
            let raw = "";
            process.stdin.setEncoding("utf8");
            process.stdin.on("data", (chunk) => { raw += chunk; });
            process.stdin.on("end", () => {
              const req = JSON.parse(raw);
              if (req.prompt.includes("FAIL_ME")) {
                process.stdout.write(JSON.stringify({
                  error: { code: "auth_error", message: "Missing credentials", retryable: false }
                }));
                process.exit(1);
              }
              process.stdout.write(JSON.stringify({
                text: JSON.stringify({ title: "CLI fallback title" }),
                provider: "anth",
                model: req.model || "default"
              }));
            });
          `,
        });

        const settings = decodePikeSettings({ binaryPath });
        const daemonSupervisor = yield* makePikeDaemonSupervisor({
          instanceId: PIKE_INSTANCE_ID,
          binaryPath,
          externalSocketPath: "",
          stateDir: tempDir,
          environment: {},
        });
        const host = yield* ProviderHost.ProviderHost;
        const textGen = yield* makePikeTextGeneration({
          settings,
          environment: {},
          daemonSupervisor,
          host,
        });

        const ok = yield* textGen.generateThreadTitle({
          cwd: tempDir,
          message: "Hello Pike",
          modelSelection: {
            instanceId: PIKE_INSTANCE_ID,
            model: "anth/claude-sonnet-4",
          },
        });
        assert.strictEqual(ok.title, "CLI fallback title");

        const errExit = yield* Effect.exit(
          textGen.generateThreadTitle({
            cwd: tempDir,
            message: "FAIL_ME",
            modelSelection: {
              instanceId: PIKE_INSTANCE_ID,
              model: "anth/claude-sonnet-4",
            },
          }),
        );
        assert.isTrue(Exit.isFailure(errExit));
        if (Exit.isFailure(errExit)) {
          assert.include(String(errExit.cause), "Missing credentials");
        }
      }).pipe(Effect.scoped, Effect.provide(makeTestLayer())),
  );
});
