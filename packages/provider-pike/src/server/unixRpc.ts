// @effect-diagnostics nodeBuiltinImport:off - shared AF_UNIX JSONL control RPC helper for Pike daemon communication.
import * as NodeNet from "node:net";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

const decodeJsonLine = Schema.decodeSync(Schema.fromJsonString(Schema.Unknown));
const encodeJsonLine = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

let nextUnixRpcSeq = 0;

export class PikeUnixRpcError extends Schema.TaggedError<
  PikeUnixRpcError,
  { readonly brand: unique symbol }
>()("PikeUnixRpcError", {
  command: Schema.String,
  reason: Schema.Literals([
    "connect_failed",
    "socket_closed",
    "invalid_json",
    "non_object",
    "timeout",
  ]),
  socketPath: Schema.String,
  timeoutMs: Schema.optional(Schema.Number),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    switch (this.reason) {
      case "connect_failed":
        return `Could not connect to Pike daemon socket '${this.socketPath}'.`;
      case "socket_closed":
        return `Pike daemon socket '${this.socketPath}' closed before responding.`;
      case "invalid_json":
        return "Pike daemon returned invalid JSON.";
      case "non_object":
        return "Pike daemon returned non-object JSON response.";
      case "timeout":
        return `Timed out waiting for Pike daemon at '${this.socketPath}' after ${this.timeoutMs ?? 0} ms.`;
    }
  }
}

export const sendPikeUnixControlRpc = Effect.fn("PikeUnixRpc.sendControlRpc")(function* (input: {
  readonly socketPath: string;
  readonly command: string;
  readonly idPrefix?: string;
  readonly params?: Readonly<Record<string, unknown>>;
  readonly timeoutMs: number;
}): Effect.fn.Return<Record<string, unknown>, PikeUnixRpcError> {
  return yield* Effect.callback<Record<string, unknown>, PikeUnixRpcError>((resume) => {
    let settled = false;
    let buffer = "";
    const socket = NodeNet.createConnection({ path: input.socketPath });
    nextUnixRpcSeq += 1;
    const id = `${input.idPrefix ?? "t3-rpc"}-${nextUnixRpcSeq}`;

    const finish = (effect: Effect.Effect<Record<string, unknown>, PikeUnixRpcError>) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resume(effect);
    };

    socket.on("connect", () => {
      const frame =
        input.params !== undefined
          ? { type: "request", id, command: input.command, params: input.params }
          : { type: "request", id, command: input.command };
      socket.write(`${encodeJsonLine(frame)}\n`);
    });

    socket.on("data", (chunk: Buffer) => {
      buffer += chunk.toString("utf8");
      const newlineIndex = buffer.indexOf("\n");
      if (newlineIndex === -1) return;
      const line = buffer.slice(0, newlineIndex).trim();
      if (line.length === 0) return;
      try {
        const parsed = decodeJsonLine(line);
        if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
          finish(
            Effect.fail(
              new PikeUnixRpcError({
                command: input.command,
                reason: "non_object",
                socketPath: input.socketPath,
              }),
            ),
          );
          return;
        }
        finish(Effect.succeed(parsed as Record<string, unknown>));
      } catch (cause) {
        finish(
          Effect.fail(
            new PikeUnixRpcError({
              command: input.command,
              reason: "invalid_json",
              socketPath: input.socketPath,
              cause,
            }),
          ),
        );
      }
    });

    socket.on("error", (cause) => {
      finish(
        Effect.fail(
          new PikeUnixRpcError({
            command: input.command,
            reason: "connect_failed",
            socketPath: input.socketPath,
            cause,
          }),
        ),
      );
    });

    socket.on("close", () => {
      finish(
        Effect.fail(
          new PikeUnixRpcError({
            command: input.command,
            reason: "socket_closed",
            socketPath: input.socketPath,
          }),
        ),
      );
    });

    return Effect.sync(() => {
      if (!settled) {
        settled = true;
        socket.destroy();
      }
    });
  }).pipe(
    Effect.timeoutOrElse({
      duration: input.timeoutMs,
      orElse: () =>
        Effect.fail(
          new PikeUnixRpcError({
            command: input.command,
            reason: "timeout",
            socketPath: input.socketPath,
            timeoutMs: input.timeoutMs,
          }),
        ),
    }),
  );
});
