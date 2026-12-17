# Regression Report: 2026-12-17

## Summary

**No regressions found.** All 4,752 tests pass on `main` (commit `9aa325f`). The full suite completed in a single run with zero failures.

## Test Run Details

- **Date**: 2026-12-17
- **Branch**: `main` at `9aa325f` ("Add regression report for 2026-12-16: all 4752 tests passing")
- **Result**: 4,752 tests passed, 22 skipped | 0 failures
- **Duration**: 1,244s (~21 minutes)
- **Test files**: 193 passed, 2 skipped (195 total)

## What Was Tested

| Category | Files | Tests Passed | Tests Skipped | Failures |
|---|---|---|---|---|
| Conformance (POSIX) | 34 passed, 1 skipped | ~508 | 9 | 0 |
| Unit (page cache, backends, SAB bridge) | 29 | ~1,693 | 0 | 0 |
| Integration (tomefs + SAB + backend) | 16 | ~300+ | 0 | 0 |
| Adversarial (edge cases) | 24 | ~300+ | 0 | 0 |
| Fuzz (differential testing) | 10 | ~200+ | 0 | 0 |
| Workload (PGlite patterns) | 23 | ~550+ | 13 | 0 |
| PGlite (SQL-level) | 14 | ~200+ | 0 | 0 |
| Scribe-data (app-level) | 14 | ~300+ | 0 | 0 |
| BadFS (defect injection) | 28 | ~600+ | 0 | 0 |

## Skipped Tests

- `tests/conformance/enametoolong.test.ts` (8 tests) — Emscripten does not enforce `NAME_MAX`
- `tests/conformance/mkdir.test.ts` (1 test) — known Emscripten limitation

## Action Items

None — no regressions detected. The test suite remains stable and all 4,752 tests continue to pass consistently.
