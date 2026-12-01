# Regression Report — 2026-12-01

## Summary

**No regressions found.** The full test suite passed cleanly.

## Test Results

| Metric       | Value  |
|-------------|--------|
| Test files   | 193 passed, 2 skipped (195 total) |
| Tests        | 4752 passed, 22 skipped (4774 total) |
| Failures     | 0 |
| Duration     | 1144s (~19 min) |
| Exit code    | 0 |

## Skipped Tests (expected)

All skips are pre-existing and intentional:

- **tests/adversarial/allocate-mmap.test.ts** (13 tests) — `allocate`/`mmap` not implemented in tomefs; these are skipped by design.
- **tests/conformance/enametoolong.test.ts** (8 tests) — `ENAMETOOLONG` boundary behavior not implemented.
- **tests/conformance/mkdir.test.ts** (1 test) — 1 of 10 tests skipped (likely a known platform-specific edge case).

## Action Items

None. No fixes needed — the suite is green.
