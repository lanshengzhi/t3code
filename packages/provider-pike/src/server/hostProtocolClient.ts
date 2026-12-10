// @effect-diagnostics nodeBuiltinImport:off - 1:1 AF_UNIX Host Protocol client over Node net.Socket.
import * as NodeNet from "node:net";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import {
  PIKE_HOST_PROTOCOL_VERSION,
  decodePikeCompactSessionData,
  decodePikeDaemonAttachData,
  decodePikeForkSessionData,
  decodePikeGetSnapshotData,
  decodePikeHasTurnData,
  decodePikeInboundFrame,
  decodePikeInitializeData,
  decodePikeInjectHistoryData,
  decodePikeResumeRunData,
  decodePikeSetCachePolicyData,
  decodePikeSetPlanModeData,
  decodePikeSetThinkingLevelData,
  decodePikeSubmitPromptData,
  decodePikeSwitchBranchData,
  decodePikeSwitchModelData,
  type PikeCompactSessionDataWire,
  type PikeContextHandoffMessageWire,
  type PikeExecutionPolicySpecWire,
  type PikeGetSnapshotDataWire,
  type PikeHistoryProjection,
  type PikeInboundEventFrame,
  type PikeMcpReconcileOpWire,
  type PikeReadModelSnapshotWire,
  type PikeSessionSpecWire,
  type PikeSnapshotEventFrame,
} from "./hostProtocolSchema.ts";

const DEFAULT_REQUEST_TIMEOUT_MS = 15_000;
const DEFAULT_HANDSHAKE_TIMEOUT_MS = 15_000;
const DEFAULT_COMPACT_TIMEOUT_MS = 120_000;

const decodeJsonLine = Schema.decodeSync(Schema.fromJsonString(Schema.Unknown));
const encodeJsonLine = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

export class PikeHostProtocolError extends Schema.TaggedError<
  PikeHostProtocolError,
  { readonly brand: unique symbol }
>()("PikeHostProtocolError", {
  command: Schema.String,
  detail: Schema.String,
  errorCode: Schema.optional(Schema.String),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `Pike Host Protocol ${this.command} failed${this.errorCode ? ` (${this.errorCode})` : ""}: ${this.detail}`;
  }
}

export interface PikeLineTransport {
  readonly writeLine: (line: string) => Effect.Effect<void, PikeHostProtocolError>;
  readonly lines: Stream.Stream<string, PikeHostProtocolError>;
  readonly close: Effect.Effect<void>;
}

export interface PikeHandshakeResult {
  readonly pikeVersion: string;
  readonly protocolVersion: number;
  readonly capabilities: ReadonlyArray<string>;
  readonly historyProjection: PikeHistoryProjection;
  readonly snapshot: PikeReadModelSnapshotWire;
  readonly sessionId: string;
  readonly sessionLocator: string;
  readonly cwd: string;
  readonly model: string;
  readonly key?: string;
  readonly reused?: boolean;
}

export interface PikeHostProtocolClient {
  readonly events: Queue.Dequeue<PikeInboundEventFrame, Cause.Done | PikeHostProtocolError>;
  readonly closed: Deferred.Deferred<void, PikeHostProtocolError>;
  readonly daemonAttach: (input: {
    readonly key: string;
    readonly historyProjection: PikeHistoryProjection;
    readonly sessionSpec: PikeSessionSpecWire;
    readonly timeoutMs?: number;
  }) => Effect.Effect<PikeHandshakeResult, PikeHostProtocolError>;
  readonly initialize: (input?: {
    readonly clientName?: string;
    readonly clientVersion?: string;
    readonly historyProjection?: PikeHistoryProjection;
    readonly timeoutMs?: number;
  }) => Effect.Effect<PikeHandshakeResult, PikeHostProtocolError>;
  readonly submitPrompt: (input: {
    readonly prompt: string;
    readonly images?: ReadonlyArray<{ readonly data: string; readonly mime_type: string }>;
    readonly rejectIfBusy?: boolean;
  }) => Effect.Effect<
    { readonly queued: boolean; readonly turnId?: string },
    PikeHostProtocolError
  >;
  readonly steerPrompt: (input: {
    readonly prompt: string;
    readonly images?: ReadonlyArray<{ readonly data: string; readonly mime_type: string }>;
  }) => Effect.Effect<{ readonly queued: boolean }, PikeHostProtocolError>;
  readonly interruptRun: (input?: {
    readonly clearUserQueue?: boolean;
  }) => Effect.Effect<void, PikeHostProtocolError>;
  readonly resumeRun: () => Effect.Effect<{ readonly turnId?: string }, PikeHostProtocolError>;
  readonly hasTurnOnActiveBranch: (turnId: string) => Effect.Effect<boolean, PikeHostProtocolError>;
  readonly switchModel: (
    model: string,
  ) => Effect.Effect<
    { readonly provider: string; readonly model: string; readonly thinkingLevel: string },
    PikeHostProtocolError
  >;
  readonly setThinkingLevel: (
    level: string,
  ) => Effect.Effect<{ readonly thinkingLevel: string }, PikeHostProtocolError>;
  readonly setCachePolicy: (input: {
    readonly cacheRetention?: string;
    readonly promptCacheScope?: string;
    readonly clearPromptCacheScope?: boolean;
  }) => Effect.Effect<
    { readonly cacheRetention: string; readonly promptCacheScope: string },
    PikeHostProtocolError
  >;
  readonly setSessionName: (name: string) => Effect.Effect<void, PikeHostProtocolError>;
  readonly setPlanMode: (
    planMode: boolean,
  ) => Effect.Effect<
    { readonly planMode: boolean; readonly changed: boolean },
    PikeHostProtocolError
  >;
  readonly switchBranch: (input: {
    readonly recordId?: string | null;
    readonly turnId?: string;
    readonly stopBackgroundJobs?: boolean;
  }) => Effect.Effect<{ readonly activeCursor: string }, PikeHostProtocolError>;
  readonly forkSession: (input?: {
    readonly sourceLocator?: string;
    readonly sourceKey?: string;
    readonly upToTurnId?: string;
    readonly upToEntryId?: string;
    readonly targetCwd?: string;
  }) => Effect.Effect<
    {
      readonly sessionId: string;
      readonly sessionLocator: string;
      readonly activeCursor: string | null;
    },
    PikeHostProtocolError
  >;
  readonly injectHistory: (input: {
    readonly handoffId?: string;
    readonly context?: string;
    readonly messages: ReadonlyArray<PikeContextHandoffMessageWire>;
  }) => Effect.Effect<
    {
      readonly recordId: string;
      readonly deduplicated: boolean;
      readonly activeCursor: string;
    },
    PikeHostProtocolError
  >;
  readonly compactSession: (input?: {
    readonly instructions?: string;
    readonly timeoutMs?: number;
  }) => Effect.Effect<PikeCompactSessionDataWire, PikeHostProtocolError>;
  readonly getHistory: () => Effect.Effect<PikeGetSnapshotDataWire, PikeHostProtocolError>;
  // Execution policy, interaction resolution, and ephemeral MCP reconciliation commands:
  readonly setExecutionPolicy: (
    policy: PikeExecutionPolicySpecWire,
  ) => Effect.Effect<unknown, PikeHostProtocolError>;
  readonly reconcileMcpServers: (
    operations: ReadonlyArray<PikeMcpReconcileOpWire>,
  ) => Effect.Effect<void, PikeHostProtocolError>;
  readonly resolveInteraction: (
    params: Readonly<Record<string, unknown>>,
  ) => Effect.Effect<void, PikeHostProtocolError>;
  readonly sendHostResponse: (input: {
    readonly id: string;
    readonly ok: boolean;
    readonly result?: Readonly<Record<string, unknown>>;
    readonly error?: string;
    readonly awaitInteractionId?: string;
    readonly timeoutMs?: number;
  }) => Effect.Effect<void, PikeHostProtocolError>;
  readonly close: Effect.Effect<void>;
}

function validateProtocolVersion(
  command: string,
  pikeVersion: string,
  protocolVersion: number,
): Effect.Effect<void, PikeHostProtocolError> {
  if (protocolVersion !== PIKE_HOST_PROTOCOL_VERSION) {
    return Effect.fail(
      new PikeHostProtocolError({
        command,
        detail: `Pike ${pikeVersion || "binary"} reported unsupported host protocol version ${protocolVersion} (expected ${PIKE_HOST_PROTOCOL_VERSION}). Update Pike or T3 Code.`,
        errorCode: "protocol_error",
      }),
    );
  }
  return Effect.void;
}

const connectPikeUnixTransport = Effect.fn("PikeHostProtocol.connectUnixTransport")(
  function* (input: {
    readonly socketPath: string;
    readonly connectTimeoutMs?: number;
  }): Effect.fn.Return<PikeLineTransport, PikeHostProtocolError, Scope.Scope> {
    const lineQueue = yield* Queue.unbounded<string, Cause.Done | PikeHostProtocolError>();
    const socket = yield* Effect.callback<NodeNet.Socket, PikeHostProtocolError>((resume) => {
      let settled = false;
      const conn = NodeNet.createConnection({ path: input.socketPath });
      const onConnect = () => {
        if (settled) return;
        settled = true;
        conn.off("error", onConnectError);
        resume(Effect.succeed(conn));
      };
      const onConnectError = (cause: Error) => {
        if (settled) return;
        settled = true;
        conn.destroy();
        resume(
          Effect.fail(
            new PikeHostProtocolError({
              command: "connect",
              detail: `Could not connect to Pike daemon socket '${input.socketPath}'.`,
              errorCode: "io_error",
              cause,
            }),
          ),
        );
      };
      conn.once("connect", onConnect);
      conn.once("error", onConnectError);
      return Effect.sync(() => {
        if (!settled) {
          settled = true;
          conn.destroy();
        }
      });
    }).pipe(
      Effect.timeoutOrElse({
        duration: input.connectTimeoutMs ?? 5_000,
        orElse: () =>
          Effect.fail(
            new PikeHostProtocolError({
              command: "connect",
              detail: `Timed out connecting to Pike daemon socket '${input.socketPath}'.`,
              errorCode: "timeout",
            }),
          ),
      }),
    );

    let buffer = "";
    let ended = false;
    const finishQueue = (error?: PikeHostProtocolError) => {
      if (ended) return;
      ended = true;
      if (error !== undefined) {
        Queue.failCauseUnsafe(lineQueue, Cause.fail(error));
      } else {
        Queue.endUnsafe(lineQueue);
      }
    };

    socket.on("data", (chunk: Buffer) => {
      buffer += chunk.toString("utf8");
      for (;;) {
        const newlineIndex = buffer.indexOf("\n");
        if (newlineIndex === -1) break;
        const line = buffer.slice(0, newlineIndex).trim();
        buffer = buffer.slice(newlineIndex + 1);
        if (line.length > 0) {
          Queue.offerUnsafe(lineQueue, line);
        }
      }
    });

    socket.on("error", (cause: Error) => {
      finishQueue(
        new PikeHostProtocolError({
          command: "transport",
          detail: "Pike socket transport error.",
          errorCode: "io_error",
          cause,
        }),
      );
    });

    socket.on("close", () => {
      const trailing = buffer.trim();
      buffer = "";
      if (trailing.length > 0) {
        Queue.offerUnsafe(lineQueue, trailing);
      }
      finishQueue();
    });

    const close = Effect.sync(() => {
      finishQueue();
      if (!socket.destroyed) {
        socket.destroy();
      }
    });

    yield* Effect.addFinalizer(() => close);

    const writeLine = (line: string): Effect.Effect<void, PikeHostProtocolError> =>
      Effect.callback<void, PikeHostProtocolError>((resume) => {
        if (socket.destroyed || !socket.writable) {
          resume(
            Effect.fail(
              new PikeHostProtocolError({
                command: "write",
                detail: "Pike socket is closed.",
                errorCode: "io_error",
              }),
            ),
          );
          return;
        }
        socket.write(`${line}\n`, "utf8", (err) => {
          if (err) {
            resume(
              Effect.fail(
                new PikeHostProtocolError({
                  command: "write",
                  detail: "Failed to write to Pike socket.",
                  errorCode: "io_error",
                  cause: err,
                }),
              ),
            );
          } else {
            resume(Effect.void);
          }
        });
      });

    return {
      writeLine,
      lines: Stream.fromQueue(lineQueue),
      close,
    } satisfies PikeLineTransport;
  },
);

const makePikeHostProtocolClient = Effect.fn("PikeHostProtocol.makeClient")(function* (
  transport: PikeLineTransport,
): Effect.fn.Return<PikeHostProtocolClient, never, Scope.Scope> {
  const eventQueue = yield* Queue.unbounded<
    PikeInboundEventFrame,
    Cause.Done | PikeHostProtocolError
  >();
  const closed = yield* Deferred.make<void, PikeHostProtocolError>();
  const initialSnapshotDeferred = yield* Deferred.make<
    PikeSnapshotEventFrame,
    PikeHostProtocolError
  >();

  let nextRequestSeq = 0;
  let lastRevision: number | undefined;
  let hasInitialSnapshot = false;
  let closedFlag = false;

  const pendingRequests = new Map<
    string,
    {
      readonly command: string;
      readonly deferred: Deferred.Deferred<unknown, PikeHostProtocolError>;
    }
  >();
  const pendingHostResponses = new Map<
    string,
    {
      readonly interactionId: string;
      readonly deferred: Deferred.Deferred<void, PikeHostProtocolError>;
    }
  >();

  const settleHostResponseWaiter = (input: {
    readonly hostRequestId?: string;
    readonly interactionId?: string;
  }) => {
    if (input.hostRequestId !== undefined) {
      const direct = pendingHostResponses.get(input.hostRequestId);
      if (direct !== undefined) {
        pendingHostResponses.delete(input.hostRequestId);
        Deferred.doneUnsafe(direct.deferred, Exit.void);
      }
    }
    if (input.interactionId !== undefined) {
      for (const [reqId, entry] of pendingHostResponses) {
        if (entry.interactionId === input.interactionId) {
          pendingHostResponses.delete(reqId);
          Deferred.doneUnsafe(entry.deferred, Exit.void);
        }
      }
    }
  };

  const failAllPending = (error: PikeHostProtocolError) => {
    for (const [id, entry] of pendingRequests) {
      pendingRequests.delete(id);
      Deferred.doneUnsafe(entry.deferred, Exit.fail(error));
    }
    for (const [id, entry] of pendingHostResponses) {
      pendingHostResponses.delete(id);
      Deferred.doneUnsafe(entry.deferred, Exit.fail(error));
    }
    if (!hasInitialSnapshot) {
      Deferred.doneUnsafe(initialSnapshotDeferred, Exit.fail(error));
    }
  };

  const failClient = (error: PikeHostProtocolError) => {
    if (closedFlag) return;
    closedFlag = true;
    failAllPending(error);
    Queue.failCauseUnsafe(eventQueue, Cause.fail(error));
    Deferred.doneUnsafe(closed, Exit.fail(error));
  };

  const endClientCleanly = () => {
    if (closedFlag) return;
    closedFlag = true;
    const closedError = new PikeHostProtocolError({
      command: "transport",
      detail: "Pike Host Protocol connection closed before response arrived.",
      errorCode: "io_error",
    });
    failAllPending(closedError);
    Queue.endUnsafe(eventQueue);
    Deferred.doneUnsafe(closed, Exit.void);
  };

  const handleInboundLine = (rawLine: string): Effect.Effect<void> =>
    Effect.sync(() => {
      if (closedFlag) return;
      let parsed: unknown;
      try {
        parsed = decodeJsonLine(rawLine);
      } catch (cause) {
        failClient(
          new PikeHostProtocolError({
            command: "parse",
            detail: "Pike emitted invalid JSON line.",
            errorCode: "protocol_error",
            cause,
          }),
        );
        return;
      }

      let frame;
      try {
        frame = decodePikeInboundFrame(parsed);
      } catch (cause) {
        failClient(
          new PikeHostProtocolError({
            command: "decode",
            detail: "Pike emitted invalid Host Protocol frame.",
            errorCode: "protocol_error",
            cause,
          }),
        );
        return;
      }

      if (frame.type === "response") {
        const id = frame.id;
        if (id === undefined) return;
        const pending = pendingRequests.get(id);
        if (pending !== undefined) {
          pendingRequests.delete(id);
          if (frame.success) {
            Deferred.doneUnsafe(pending.deferred, Exit.succeed(frame.data));
          } else {
            Deferred.doneUnsafe(
              pending.deferred,
              Exit.fail(
                new PikeHostProtocolError({
                  command: frame.command,
                  detail: frame.error.slice(0, 500),
                  ...(frame.error_code !== undefined ? { errorCode: frame.error_code } : {}),
                }),
              ),
            );
          }
          return;
        }
        const pendingHostResp = pendingHostResponses.get(id);
        if (pendingHostResp !== undefined) {
          pendingHostResponses.delete(id);
          if (frame.success) {
            Deferred.doneUnsafe(pendingHostResp.deferred, Exit.void);
          } else {
            Deferred.doneUnsafe(
              pendingHostResp.deferred,
              Exit.fail(
                new PikeHostProtocolError({
                  command: frame.command,
                  detail: frame.error.slice(0, 500),
                  ...(frame.error_code !== undefined ? { errorCode: frame.error_code } : {}),
                }),
              ),
            );
          }
        }
        return;
      }

      if (frame.type === "event" && frame.event === "snapshot") {
        lastRevision = frame.revision;
        if (!hasInitialSnapshot) {
          hasInitialSnapshot = true;
          Deferred.doneUnsafe(initialSnapshotDeferred, Exit.succeed(frame));
        } else {
          Queue.offerUnsafe(eventQueue, frame);
        }
        return;
      }

      if (frame.type === "event" && frame.event === "patch") {
        if (lastRevision !== undefined && frame.revision !== lastRevision + 1) {
          failClient(
            new PikeHostProtocolError({
              command: "patch",
              detail: `Out-of-order ReadModelPatch revision ${frame.revision} (expected ${lastRevision + 1}).`,
              errorCode: "protocol_error",
            }),
          );
          return;
        }
        lastRevision = frame.revision;
        if (frame.patch.kind === "interaction_resolved") {
          settleHostResponseWaiter({ interactionId: frame.patch.interaction_id });
        }
        Queue.offerUnsafe(eventQueue, frame);
        return;
      }

      if (frame.type === "event" && frame.event === "interaction_cancelled") {
        settleHostResponseWaiter({
          hostRequestId: frame.request_id,
          ...(frame.interaction_id !== undefined ? { interactionId: frame.interaction_id } : {}),
        });
      }

      Queue.offerUnsafe(eventQueue, frame);
    });

  const readerFiber = yield* transport.lines.pipe(
    Stream.runForEach(handleInboundLine),
    Effect.matchCause({
      onFailure: (cause) => {
        const err = cause.reasons
          .map((reason) => ("error" in reason ? reason.error : undefined))
          .find((value): value is PikeHostProtocolError => value !== undefined);
        failClient(
          err ??
            new PikeHostProtocolError({
              command: "transport",
              detail: "Pike Host Protocol reader failed.",
              errorCode: "io_error",
              cause,
            }),
        );
      },
      onSuccess: () => {
        endClientCleanly();
      },
    }),
    Effect.forkScoped,
  );

  const close = Effect.gen(function* () {
    endClientCleanly();
    yield* transport.close;
    yield* Fiber.interrupt(readerFiber).pipe(Effect.ignore);
  });

  yield* Effect.addFinalizer(() => close);

  const sendRequest = Effect.fn("PikeHostProtocol.sendRequest")(function* (
    command: string,
    params?: Readonly<Record<string, unknown>>,
    timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
  ) {
    if (closedFlag) {
      return yield* new PikeHostProtocolError({
        command,
        detail: "Pike Host Protocol client is closed.",
        errorCode: "io_error",
      });
    }
    nextRequestSeq += 1;
    const id = `t3-${nextRequestSeq}`;
    const deferred = yield* Deferred.make<unknown, PikeHostProtocolError>();
    pendingRequests.set(id, { command, deferred });

    const payload =
      params !== undefined
        ? { type: "request", id, command, params }
        : { type: "request", id, command };

    yield* transport.writeLine(encodeJsonLine(payload)).pipe(
      Effect.tapError((error) =>
        Effect.sync(() => {
          pendingRequests.delete(id);
          Deferred.doneUnsafe(deferred, Exit.fail(error));
        }),
      ),
    );

    return yield* Deferred.await(deferred).pipe(
      Effect.timeoutOrElse({
        duration: timeoutMs,
        orElse: () => {
          pendingRequests.delete(id);
          return Effect.fail(
            new PikeHostProtocolError({
              command,
              detail: `Timed out waiting for Pike '${command}' response after ${timeoutMs} ms.`,
              errorCode: "timeout",
            }),
          );
        },
      }),
      Effect.onInterrupt(() =>
        Effect.sync(() => {
          pendingRequests.delete(id);
        }),
      ),
    );
  });

  const awaitInitialSnapshot = (
    command: string,
    timeoutMs: number,
  ): Effect.Effect<PikeSnapshotEventFrame, PikeHostProtocolError> =>
    Deferred.await(initialSnapshotDeferred).pipe(
      Effect.timeoutOrElse({
        duration: timeoutMs,
        orElse: () =>
          Effect.fail(
            new PikeHostProtocolError({
              command,
              detail: `Timed out waiting for initial ReadModel snapshot after ${timeoutMs} ms.`,
              errorCode: "timeout",
            }),
          ),
      }),
    );

  const decodeData = <T>(
    command: string,
    decoder: (raw: unknown) => T,
    raw: unknown,
  ): Effect.Effect<T, PikeHostProtocolError> =>
    Effect.try({
      try: () => decoder(raw),
      catch: (cause) =>
        new PikeHostProtocolError({
          command,
          detail: `Failed to decode Pike '${command}' response.`,
          errorCode: "protocol_error",
          cause,
        }),
    });

  return {
    events: eventQueue,
    closed,
    daemonAttach: Effect.fn("PikeHostProtocol.daemonAttach")(function* (input) {
      const timeoutMs = input.timeoutMs ?? DEFAULT_HANDSHAKE_TIMEOUT_MS;
      const raw = yield* sendRequest(
        "daemon_attach",
        {
          key: input.key,
          protocol_version: PIKE_HOST_PROTOCOL_VERSION,
          history_projection: input.historyProjection,
          session_spec: input.sessionSpec,
        },
        timeoutMs,
      );
      const data = yield* decodeData("daemon_attach", decodePikeDaemonAttachData, raw);
      yield* validateProtocolVersion("daemon_attach", data.pike_version, data.protocol_version);
      const snapEvent = yield* awaitInitialSnapshot("daemon_attach", timeoutMs);
      return {
        pikeVersion: data.pike_version,
        protocolVersion: data.protocol_version,
        capabilities: data.capabilities,
        historyProjection: snapEvent.history_projection,
        snapshot: snapEvent.snapshot,
        sessionId: data.session_id || snapEvent.snapshot.session_id,
        sessionLocator: data.session_locator || snapEvent.snapshot.session_locator,
        cwd: data.cwd || snapEvent.snapshot.cwd,
        model: data.model || snapEvent.snapshot.model,
        key: data.key,
        reused: data.reused,
      };
    }),
    initialize: Effect.fn("PikeHostProtocol.initialize")(function* (input) {
      const timeoutMs = input?.timeoutMs ?? DEFAULT_HANDSHAKE_TIMEOUT_MS;
      const params: Record<string, unknown> = {
        protocol_version: PIKE_HOST_PROTOCOL_VERSION,
      };
      if (input?.clientName !== undefined) params.client_name = input.clientName;
      if (input?.clientVersion !== undefined) params.client_version = input.clientVersion;
      if (input?.historyProjection !== undefined) {
        params.history_projection = input.historyProjection;
      }
      const raw = yield* sendRequest("initialize", params, timeoutMs);
      const data = yield* decodeData("initialize", decodePikeInitializeData, raw);
      yield* validateProtocolVersion("initialize", data.pike_version, data.protocol_version);
      const snapEvent = yield* awaitInitialSnapshot("initialize", timeoutMs);
      return {
        pikeVersion: data.pike_version,
        protocolVersion: data.protocol_version,
        capabilities: data.capabilities,
        historyProjection: snapEvent.history_projection,
        snapshot: snapEvent.snapshot,
        sessionId: snapEvent.snapshot.session_id,
        sessionLocator: snapEvent.snapshot.session_locator,
        cwd: snapEvent.snapshot.cwd,
        model: snapEvent.snapshot.model,
      };
    }),
    submitPrompt: Effect.fn("PikeHostProtocol.submitPrompt")(function* (input) {
      const params: Record<string, unknown> = {
        prompt: input.prompt,
        reject_if_busy: input.rejectIfBusy ?? true,
      };
      if (input.images && input.images.length > 0) {
        params.images = input.images;
      }
      const raw = yield* sendRequest("submit_prompt", params);
      const data = yield* decodeData("submit_prompt", decodePikeSubmitPromptData, raw);
      return {
        queued: data.queued,
        ...(data.turn_id !== undefined ? { turnId: data.turn_id } : {}),
      };
    }),
    steerPrompt: Effect.fn("PikeHostProtocol.steerPrompt")(function* (input) {
      const params: Record<string, unknown> = { prompt: input.prompt };
      if (input.images && input.images.length > 0) {
        params.images = input.images;
      }
      const raw = yield* sendRequest("steer_prompt", params);
      const data = yield* decodeData("steer_prompt", decodePikeSubmitPromptData, raw);
      return { queued: data.queued };
    }),
    interruptRun: (input) =>
      sendRequest("interrupt_run", {
        clear_user_queue: input?.clearUserQueue ?? true,
      }).pipe(Effect.asVoid),
    resumeRun: Effect.fn("PikeHostProtocol.resumeRun")(function* () {
      const raw = yield* sendRequest("resume_run");
      const data = yield* decodeData("resume_run", decodePikeResumeRunData, raw);
      return data.turn_id !== undefined ? { turnId: data.turn_id } : {};
    }),
    hasTurnOnActiveBranch: Effect.fn("PikeHostProtocol.hasTurnOnActiveBranch")(function* (
      turnId: string,
    ) {
      const raw = yield* sendRequest("has_turn_on_active_branch", { turn_id: turnId });
      const data = yield* decodeData("has_turn_on_active_branch", decodePikeHasTurnData, raw);
      return data.present;
    }),
    switchModel: Effect.fn("PikeHostProtocol.switchModel")(function* (model: string) {
      const raw = yield* sendRequest("switch_model", { model });
      const data = yield* decodeData("switch_model", decodePikeSwitchModelData, raw);
      return {
        provider: data.provider,
        model: data.model,
        thinkingLevel: data.thinking_level,
      };
    }),
    setThinkingLevel: Effect.fn("PikeHostProtocol.setThinkingLevel")(function* (level: string) {
      const raw = yield* sendRequest("set_thinking_level", { level });
      const data = yield* decodeData("set_thinking_level", decodePikeSetThinkingLevelData, raw);
      return { thinkingLevel: data.thinking_level };
    }),
    setCachePolicy: Effect.fn("PikeHostProtocol.setCachePolicy")(function* (input) {
      const params: Record<string, unknown> = {};
      if (input.cacheRetention !== undefined) params.cache_retention = input.cacheRetention;
      if (input.promptCacheScope !== undefined) {
        params.prompt_cache_scope = input.promptCacheScope;
      }
      if (input.clearPromptCacheScope !== undefined) {
        params.clear_prompt_cache_scope = input.clearPromptCacheScope;
      }
      const raw = yield* sendRequest("set_cache_policy", params);
      const data = yield* decodeData("set_cache_policy", decodePikeSetCachePolicyData, raw);
      return {
        cacheRetention: data.cache_retention,
        promptCacheScope: data.prompt_cache_scope,
      };
    }),
    setSessionName: (name) => sendRequest("set_session_name", { name }).pipe(Effect.asVoid),
    setPlanMode: Effect.fn("PikeHostProtocol.setPlanMode")(function* (planMode: boolean) {
      const raw = yield* sendRequest("set_plan_mode", { plan_mode: planMode });
      const data = yield* decodeData("set_plan_mode", decodePikeSetPlanModeData, raw);
      return {
        planMode: data.plan_mode,
        changed: data.changed,
      };
    }),
    switchBranch: Effect.fn("PikeHostProtocol.switchBranch")(function* (input) {
      const params: Record<string, unknown> = {};
      if (input.recordId !== undefined) params.record_id = input.recordId;
      if (input.turnId !== undefined) params.turn_id = input.turnId;
      if (input.stopBackgroundJobs !== undefined) {
        params.stop_background_jobs = input.stopBackgroundJobs;
      }
      const raw = yield* sendRequest("switch_branch", params);
      const data = yield* decodeData("switch_branch", decodePikeSwitchBranchData, raw);
      return { activeCursor: data.active_cursor };
    }),
    forkSession: Effect.fn("PikeHostProtocol.forkSession")(function* (input) {
      const params: Record<string, unknown> = {};
      if (input?.sourceLocator !== undefined) params.source_locator = input.sourceLocator;
      if (input?.sourceKey !== undefined) params.source_key = input.sourceKey;
      if (input?.upToTurnId !== undefined) params.up_to_turn_id = input.upToTurnId;
      if (input?.upToEntryId !== undefined) params.up_to_entry_id = input.upToEntryId;
      if (input?.targetCwd !== undefined) params.target_cwd = input.targetCwd;
      const raw = yield* sendRequest(
        "fork_session",
        Object.keys(params).length > 0 ? params : undefined,
      );
      const data = yield* decodeData("fork_session", decodePikeForkSessionData, raw);
      return {
        sessionId: data.session_id,
        sessionLocator: data.session_locator,
        activeCursor: data.active_cursor,
      };
    }),
    injectHistory: Effect.fn("PikeHostProtocol.injectHistory")(function* (input) {
      const params: Record<string, unknown> = {
        messages: input.messages,
      };
      if (input.handoffId !== undefined) params.handoff_id = input.handoffId;
      if (input.context !== undefined) params.context = input.context;
      const raw = yield* sendRequest("inject_history", params);
      const data = yield* decodeData("inject_history", decodePikeInjectHistoryData, raw);
      return {
        recordId: data.record_id,
        deduplicated: data.deduplicated,
        activeCursor: data.active_cursor,
      };
    }),
    compactSession: Effect.fn("PikeHostProtocol.compactSession")(function* (input) {
      const instructions = input?.instructions?.trim();
      const params =
        instructions !== undefined && instructions.length > 0 ? { instructions } : undefined;
      const raw = yield* sendRequest(
        "compact_session",
        params,
        input?.timeoutMs ?? DEFAULT_COMPACT_TIMEOUT_MS,
      );
      return yield* decodeData("compact_session", decodePikeCompactSessionData, raw);
    }),
    getHistory: Effect.fn("PikeHostProtocol.getHistory")(function* () {
      const raw = yield* sendRequest("get_history");
      return yield* decodeData("get_history", decodePikeGetSnapshotData, raw);
    }),
    setExecutionPolicy: (policy) => sendRequest("set_execution_policy", { policy }),
    reconcileMcpServers: (operations) =>
      sendRequest("reconcile_mcp_servers", { operations }).pipe(Effect.asVoid),
    resolveInteraction: (params) => sendRequest("resolve_interaction", params).pipe(Effect.asVoid),
    sendHostResponse: Effect.fn("PikeHostProtocol.sendHostResponse")(function* (input) {
      const frame: Record<string, unknown> = {
        type: "host_response",
        id: input.id,
        ok: input.ok,
      };
      if (input.result !== undefined) frame.result = input.result;
      if (input.error !== undefined) frame.error = input.error;
      if (input.awaitInteractionId === undefined) {
        yield* transport.writeLine(encodeJsonLine(frame));
        return;
      }
      if (closedFlag) {
        return yield* new PikeHostProtocolError({
          command: "host_response",
          detail: "Pike Host Protocol client is closed.",
          errorCode: "io_error",
        });
      }
      const timeoutMs = input.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
      const deferred = yield* Deferred.make<void, PikeHostProtocolError>();
      pendingHostResponses.set(input.id, {
        interactionId: input.awaitInteractionId,
        deferred,
      });
      yield* transport.writeLine(encodeJsonLine(frame)).pipe(
        Effect.tapError((error) =>
          Effect.sync(() => {
            pendingHostResponses.delete(input.id);
            Deferred.doneUnsafe(deferred, Exit.fail(error));
          }),
        ),
      );
      yield* Deferred.await(deferred).pipe(
        Effect.timeoutOrElse({
          duration: timeoutMs,
          orElse: () => {
            pendingHostResponses.delete(input.id);
            return Effect.fail(
              new PikeHostProtocolError({
                command: "host_response",
                detail: `Timed out waiting for Pike host_response settlement after ${timeoutMs} ms.`,
                errorCode: "timeout",
              }),
            );
          },
        }),
        Effect.onInterrupt(() =>
          Effect.sync(() => {
            pendingHostResponses.delete(input.id);
          }),
        ),
      );
    }),
    close,
  } satisfies PikeHostProtocolClient;
});

export const connectPikeUnixClient = Effect.fn("PikeHostProtocol.connectUnixClient")(
  function* (input: {
    readonly socketPath: string;
    readonly connectTimeoutMs?: number;
  }): Effect.fn.Return<PikeHostProtocolClient, PikeHostProtocolError, Scope.Scope> {
    const transport = yield* connectPikeUnixTransport(input);
    return yield* makePikeHostProtocolClient(transport);
  },
);
