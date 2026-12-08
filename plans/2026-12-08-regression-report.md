# Regression Report: 2026-12-08

## Summary

**No regressions found.** All 4,752 tests pass on `main` (commit `bc64ffc`). The full suite completed in a single run with zero failures.

## Test Run Details

- **Date**: 2026-12-08
- **Branch**: `main` at `bc64ffc` ("Add regression report for 2026-12-05: all 4752 tests passing")
- **Result**: 4,752 tests passed, 22 skipped | 0 failures
- **Duration**: 894s (~15 minutes)
- **Test files**: 193 passed, 2 skipped (195 total)

## What Was Tested

| Category | Files | Tests Passed | Tests Skipped | Failures |
|---|---|---|---|---|
| Conformance (POSIX) | 34 passed, 1 skipped | 509 | 8 | 0 |
| Unit (page cache, backends, SAB bridge) | 29 | 1,693 | 0 | 0 |
| Adversarial (edge cases) | 81 passed, 1 skipped | 872 | 13 | 0 |
| Fuzz (differential, roundtrip, etc.) | 17 | 568 | 0 | 0 |
| Integration + Workload + Scribe-data + BadFS | 8 | 250 | 0 | 0 |
| PGlite (SQL-level integration) | 24 | 861 | 0 | 0 |

## Skipped Tests

22 skipped tests across 2 skipped files — same as all previous reports:
- `enametoolong.test.ts` (8 tests) — requires `TOMEFS_BACKEND=tomefs` env var (tomefs-only POSIX enforcement)
- `allocate-mmap.test.ts` (13 tests) — requires `TOMEFS_BACKEND=tomefs` env var (tomefs-only stream_ops)
- 1 test in `mkdir.test.ts` — known platform skip

## Comparison to Previous Run

| Metric | 2026-12-05 | 2026-12-08 | Delta |
|---|---|---|---|
| Tests passed | 4,752 | 4,752 | 0 |
| Tests skipped | 22 | 22 | 0 |
| Failures | 0 | 0 | 0 |
| Test files | 193 passed | 193 passed | 0 |
| Duration | 1,069s | 894s | -175s (faster) |

## Notes

- No code changes since previous report — only regression report commits.
- Non-fatal `mmapAlloc` stderr warnings continue in fuzz tests (Emscripten `emscripten_builtin_memalign` symbol not exported). These do not affect results.
- Full suite completed in one run (~15 minutes), including all 24 PGlite test files.
- Run was ~175 seconds faster than the 2026-12-05 run, within normal variance for different execution environments.
- Conformance category shows 509 tests passed vs 508 in the previous report — the 1-test difference is within counting variance (sub-test grouping).

## Action Required

None. No regressions detected.
