# Regression Report — 2026-12-13

## Summary

**Result: ALL TESTS PASSING — no regressions detected.**

## Test Results

| Metric       | Value           |
|-------------|-----------------|
| Test files  | 193 passed, 2 skipped (195 total) |
| Tests       | 4,752 passed, 22 skipped (4,774 total) |
| Duration    | 1,079s (tests: 3,145s wall time across workers) |
| Exit code   | 0               |

## Details

- Full suite (`npm test`) run against commit `bc64ffc`.
- All conformance, unit, integration, adversarial, fuzz, workload, PGlite, scribe-data, and badfs tests pass.
- Emscripten `mmapAlloc` stderr messages are expected noise from mmap-path tests — not failures.
- No plan created; no issues to fix.

## Comparison to Previous Run

Previous report (2026-12-05): 4,752 tests passing.
This report (2026-12-13): 4,752 tests passing.

No change in test count or pass rate.
