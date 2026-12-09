# `@t3tools/provider-pike`

T3 Code provider driver for Pike's Host Protocol (`pike --mode host`, `pike probe --json`, and the Resident Daemon `AF_UNIX` transport).

## Golden Transcript Synchronization (`PIKE_BIN`)

All protocol and probe fixtures under `src/server/__fixtures__/` are recorded verbatim from Pike's built-in Mock Adapter (`tests/fixtures/host_protocol/` in `pike`). Never hand-edit fixture frames.

Regenerate fixtures from a compiled `pike` binary, validate them against `@t3tools/provider-pike`'s Effect Schemas, and run the package test suite:

```bash
PIKE_BIN=/path/to/pike/build/dev/pike vp run --filter @t3tools/provider-pike fixtures:sync
```

Verify live `PIKE_BIN` output and byte-for-byte parity without modifying checked-in fixtures:

```bash
PIKE_BIN=/path/to/pike/build/dev/pike vp run --filter @t3tools/provider-pike fixtures:check
```

Optional overrides:

- `PIKE_REPO` / `--pike-repo <dir>`: explicit path to the `pike` repository root (inferred from `PIKE_BIN` when omitted).
- `PIKE_GOLDEN_TEST_BIN` / `--golden-test-bin <path>`: explicit path to `pike_tests` (defaults to sibling `pike_tests` next to `PIKE_BIN`, or falls back to `scripts/update_host_golden.sh` in sync mode).
- `--rebuild`: force rebuilding Pike golden targets via `scripts/update_host_golden.sh` before syncing.
- `--skip-tests`: skip running the `@t3tools/provider-pike` vitest suite after schema validation.
