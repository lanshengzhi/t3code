import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  PIKE_GOLDEN_FIXTURE_FILES,
  syncPikeGoldenFixtures,
  validatePikeGoldenFixturesDir,
} from "./goldenFixtures.ts";

const FIXTURES_DIR = new URL("./__fixtures__", import.meta.url);

describe("PIKE_BIN golden-transcript sync and validation", () => {
  it.effect("validates all 7 checked-in golden fixtures against provider-pike Effect Schemas", () =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const fixturesDir = yield* path.fromFileUrl(FIXTURES_DIR);
      const report = yield* validatePikeGoldenFixturesDir(fixturesDir);

      assert.deepStrictEqual(
        report.files.map((entry) => entry.file),
        [...PIKE_GOLDEN_FIXTURE_FILES],
      );
      assert.strictEqual(report.files.length, 7);
      for (const entry of report.files) {
        assert.isAtLeast(entry.frameCount, 1);
      }
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("fails with clear error when PIKE_BIN is missing", () =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(
        syncPikeGoldenFixtures({
          mode: "check",
          pikeBin: "",
          runTests: false,
        }),
      );
      assert.isTrue(exit._tag === "Failure");
      if (exit._tag === "Failure") {
        assert.include(String(exit.cause), "PIKE_BIN");
      }
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "sync mode invokes generator with PIKE_BIN and PIKE_UPDATE_GOLDEN=1, validates, and copies verbatim; check mode verifies byte-for-byte parity and detects drift",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const checkedInDir = yield* path.fromFileUrl(FIXTURES_DIR);
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-golden-sync-" });

        const fakePikeRepo = path.join(tempDir, "pike-repo");
        const sourceFixturesDir = path.join(fakePikeRepo, "tests", "fixtures", "host_protocol");
        const targetFixturesDir = path.join(tempDir, "target-fixtures");
        const markerPath = path.join(tempDir, "generator-invocations.jsonl");

        yield* fs.makeDirectory(sourceFixturesDir, { recursive: true });
        yield* fs.makeDirectory(targetFixturesDir, { recursive: true });

        const fakePikeBin = writeFakeCli({
          directory: tempDir,
          name: "pike",
          source: `process.exit(0);\n`,
        });

        const fakeGeneratorBin = writeFakeCli({
          directory: tempDir,
          name: "pike_tests",
          source: `
import * as fs from "node:fs";
import * as path from "node:path";

const sourceFixtures = ${JSON.stringify(checkedInDir)};
const outDir = ${JSON.stringify(sourceFixturesDir)};
const markerPath = ${JSON.stringify(markerPath)};

const record = {
  pikeBin: process.env.PIKE_BIN ?? null,
  updateGolden: process.env.PIKE_UPDATE_GOLDEN ?? null,
  argv: process.argv.slice(2),
};
fs.appendFileSync(markerPath, JSON.stringify(record) + "\\n");

const files = fs.readdirSync(sourceFixtures).sort();
if (process.env.PIKE_UPDATE_GOLDEN === "1") {
  fs.mkdirSync(outDir, { recursive: true });
  for (const file of files) {
    fs.copyFileSync(path.join(sourceFixtures, file), path.join(outDir, file));
  }
  process.exit(0);
}

for (const file of files) {
  const expected = fs.readFileSync(path.join(sourceFixtures, file));
  const actual = fs.readFileSync(path.join(outDir, file));
  if (!expected.equals(actual)) {
    console.error("Mismatch in " + file);
    process.exit(1);
  }
}
process.exit(0);
`,
        });

        // 1. Sync mode populates targetFixturesDir verbatim
        const syncResult = yield* syncPikeGoldenFixtures({
          mode: "sync",
          pikeBin: fakePikeBin,
          pikeRepo: fakePikeRepo,
          goldenTestBin: fakeGeneratorBin,
          targetFixturesDir,
          runTests: false,
        });

        assert.strictEqual(syncResult.mode, "sync");
        assert.strictEqual(syncResult.files.length, 7);

        for (const file of PIKE_GOLDEN_FIXTURE_FILES) {
          const expectedBytes = yield* fs.readFile(path.join(checkedInDir, file));
          const copiedBytes = yield* fs.readFile(path.join(targetFixturesDir, file));
          assert.deepStrictEqual(Array.from(copiedBytes), Array.from(expectedBytes));
        }

        // 2. Check mode succeeds with zero drift
        const checkResult = yield* syncPikeGoldenFixtures({
          mode: "check",
          pikeBin: fakePikeBin,
          pikeRepo: fakePikeRepo,
          goldenTestBin: fakeGeneratorBin,
          targetFixturesDir,
          runTests: false,
        });
        assert.strictEqual(checkResult.mode, "check");
        assert.strictEqual(checkResult.files.length, 7);

        // Verify exact generator invocations
        const invocationsRaw = yield* fs.readFileString(markerPath);
        const invocations = invocationsRaw
          .trim()
          .split("\n")
          .map(
            (line) =>
              JSON.parse(line) as {
                pikeBin: string | null;
                updateGolden: string | null;
                argv: Array<string>;
              },
          );
        assert.strictEqual(invocations.length, 2);
        assert.strictEqual(invocations[0]?.pikeBin, fakePikeBin);
        assert.strictEqual(invocations[0]?.updateGolden, "1");
        assert.include(invocations[0]?.argv ?? [], "--test-case=*Host Protocol Golden*");
        assert.strictEqual(invocations[1]?.pikeBin, fakePikeBin);
        assert.isNull(invocations[1]?.updateGolden);

        // 3. Hand-editing any checked-in fixture causes --check mode to fail with drift error
        const driftedFile = path.join(targetFixturesDir, "01_handshake_and_turn_streaming.jsonl");
        const original = yield* fs.readFileString(driftedFile);
        yield* fs.writeFileString(driftedFile, original + "\n");

        const driftExit = yield* Effect.exit(
          syncPikeGoldenFixtures({
            mode: "check",
            pikeBin: fakePikeBin,
            pikeRepo: fakePikeRepo,
            goldenTestBin: fakeGeneratorBin,
            targetFixturesDir,
            runTests: false,
          }),
        );
        assert.isTrue(driftExit._tag === "Failure");
        if (driftExit._tag === "Failure") {
          assert.include(String(driftExit.cause), "01_handshake_and_turn_streaming.jsonl");
        }
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("rejects invalid schema frames before overwriting target fixtures", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const checkedInDir = yield* path.fromFileUrl(FIXTURES_DIR);
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "pike-golden-invalid-" });

      const fakePikeRepo = path.join(tempDir, "pike-repo");
      const sourceFixturesDir = path.join(fakePikeRepo, "tests", "fixtures", "host_protocol");
      const targetFixturesDir = path.join(tempDir, "target-fixtures");
      yield* fs.makeDirectory(sourceFixturesDir, { recursive: true });
      yield* fs.makeDirectory(targetFixturesDir, { recursive: true });

      // Seed target with sentinel content to prove it is not overwritten on validation error
      const sentinelFile = path.join(targetFixturesDir, "05_probe_ready_catalog.json");
      yield* fs.writeFileString(sentinelFile, "SENTINEL_UNCHANGED");

      const fakePikeBin = writeFakeCli({
        directory: tempDir,
        name: "pike",
        source: `process.exit(0);\n`,
      });

      const badGeneratorBin = writeFakeCli({
        directory: tempDir,
        name: "pike_tests",
        source: `
import * as fs from "node:fs";
import * as path from "node:path";

const sourceFixtures = ${JSON.stringify(checkedInDir)};
const outDir = ${JSON.stringify(sourceFixturesDir)};
fs.mkdirSync(outDir, { recursive: true });
for (const file of fs.readdirSync(sourceFixtures)) {
  fs.copyFileSync(path.join(sourceFixtures, file), path.join(outDir, file));
}
// Corrupt fixture 05 to break PikeProbeResultWire schema
fs.writeFileSync(path.join(outDir, "05_probe_ready_catalog.json"), JSON.stringify({ bogus: true }));
process.exit(0);
`,
      });

      const exit = yield* Effect.exit(
        syncPikeGoldenFixtures({
          mode: "sync",
          pikeBin: fakePikeBin,
          pikeRepo: fakePikeRepo,
          goldenTestBin: badGeneratorBin,
          targetFixturesDir,
          runTests: false,
        }),
      );
      assert.isTrue(exit._tag === "Failure");
      if (exit._tag === "Failure") {
        assert.include(String(exit.cause), "05_probe_ready_catalog.json");
      }
      assert.strictEqual(yield* fs.readFileString(sentinelFile), "SENTINEL_UNCHANGED");
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
