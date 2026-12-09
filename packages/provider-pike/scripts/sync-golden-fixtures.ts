#!/usr/bin/env node
// Syncs or verifies verbatim golden transcripts from PIKE_BIN into src/server/__fixtures__/.

import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";

import { syncPikeGoldenFixtures } from "../src/server/goldenFixtures.ts";

const command = Command.make(
  "sync-golden-fixtures",
  {
    pikeBin: Flag.String("pike-bin").pipe(
      Flag.withDescription("Path to compiled pike binary (defaults to $PIKE_BIN)."),
      Flag.optional,
    ),
    pikeRepo: Flag.String("pike-repo").pipe(
      Flag.withDescription(
        "Path to pike repository root (defaults to $PIKE_REPO or inferred from PIKE_BIN).",
      ),
      Flag.optional,
    ),
    goldenTestBin: Flag.String("golden-test-bin").pipe(
      Flag.withDescription(
        "Path to compiled pike_tests binary (defaults to $PIKE_GOLDEN_TEST_BIN or sibling of PIKE_BIN).",
      ),
      Flag.optional,
    ),
    check: Flag.Boolean("check").pipe(
      Flag.withDescription(
        "Verify live PIKE_BIN output and byte-for-byte parity without modifying checked-in fixtures.",
      ),
      Flag.withDefault(false),
    ),
    rebuild: Flag.Boolean("rebuild").pipe(
      Flag.withDescription(
        "Force rebuilding Pike golden targets via scripts/update_host_golden.sh (sync mode only).",
      ),
      Flag.withDefault(false),
    ),
    skipTests: Flag.Boolean("skip-tests").pipe(
      Flag.withDescription("Skip running @t3tools/provider-pike vitest suite after schema checks."),
      Flag.withDefault(false),
    ),
  },
  (input) =>
    Effect.gen(function* () {
      const envPikeBin = yield* Config.String("PIKE_BIN").pipe(Config.option);
      const envPikeRepo = yield* Config.String("PIKE_REPO").pipe(Config.option);
      const envGoldenTestBin = yield* Config.String("PIKE_GOLDEN_TEST_BIN").pipe(Config.option);

      const pikeBin = Option.getOrElse(
        Option.orElse(input.pikeBin, () => envPikeBin),
        () => "",
      );
      const pikeRepo = Option.getOrUndefined(Option.orElse(input.pikeRepo, () => envPikeRepo));
      const goldenTestBin = Option.getOrUndefined(
        Option.orElse(input.goldenTestBin, () => envGoldenTestBin),
      );

      const result = yield* syncPikeGoldenFixtures({
        mode: input.check ? "check" : "sync",
        pikeBin,
        pikeRepo,
        goldenTestBin,
        rebuild: input.rebuild,
        runTests: !input.skipTests,
      });

      const totalBytes = result.files.reduce((sum, entry) => sum + entry.byteLength, 0);
      const totalFrames = result.files.reduce((sum, entry) => sum + entry.frameCount, 0);
      yield* Console.log(
        `[provider-pike] fixtures:${result.mode} OK — ${result.files.length} files (${totalFrames} frames, ${totalBytes} bytes) verified verbatim from ${result.pikeBin}` +
          (result.testsExecuted ? " + provider-pike tests passed" : ""),
      );
    }),
).pipe(
  Command.withDescription(
    "Regenerate or verify @t3tools/provider-pike golden transcripts directly from a compiled PIKE_BIN.",
  ),
);

if (import.meta.main) {
  Command.run(command, { version: "0.1.0" }).pipe(
    Effect.provide(NodeServices.layer),
    NodeRuntime.runMain,
  );
}
