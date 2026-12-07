# Test Reduction Baseline — 2026-09-27

> - **Status:** Archived evidence, kept because [`test-reduction-policy.md`](../test-reduction-policy.md) cites it. It is not a deletion target, and its counts are not current.
> - **Basis:** `pytest-cov` over the full Python lane on 2026-09-27, plus the 2026-09-28 clone re-sweep recorded in [`measurement-methods.md`](../measurement-methods.md).
> - **Canonical for:** the measured counts, line-total reconciliation, and structural bucket classification behind the policy's conclusions.
> - **Not canonical for:** current test counts, delete/merge decisions, or the safety rules; [`test-reduction-policy.md`](../test-reduction-policy.md) owns those.
> - **Then inspect:** [`test-reduction-policy.md`](../test-reduction-policy.md) and [`testing.md`](../testing.md).

The baseline below is the measurement record moved out of the active policy. Links to other docs are one level up.

## Baseline (2026-09-27, coverage-verified)

Measured with `pytest-cov` over the full Python lane (see [`testing.md`](../testing.md) for the
plugin install):

| Measure | Value |
|---|---|
| Python collection (`-m "not slow and not packaging and not release"`) | 5,450 tests across 685 files |
| Full-lane run | 5,513 passed, 1 skipped, 134 deselected |
| Collected Python test lines | 151,524 |
| Tests area line count (`loc_budget.py`, all tracked languages) | 212,502 |
| `src/` files measured | 635 |
| `src/` files with **zero** covered lines | **3** |

The two line totals differ because `loc_budget.py` counts every tracked source file under `tests/`
(including the `.mjs` frontend units), while the 151,524 figure is the collected Python test files
only. Neither is wrong; do not compare them directly.

### Bucket distribution — the merge hypothesis is dead

Classified structurally from the collection node ids (a `--cov=src` run only reports `src/**`, so it
cannot answer "did this test file cover any src line" — do not gate a bucket on it):

| Bucket | Files | Lines | % of lines | Tests |
|---|---:|---:|---:|---:|
| `behavior` | 585 | 116,924 | 77% | 4,471 |
| `mock-bound` | 95 | 33,784 | 22% | 934 |
| `table-heavy` | **5** | **816** | **0.5%** | 45 |

The `table-heavy` bucket — the merge-candidate class the reduction plan was built around — is
essentially **empty**: 5 files, 816 lines. The largest is
`tests/jobs_static/test_static_pagination_follow.py` (600 lines, 29 tests). There is no bulk
parameterised-table reduction to make.

`mock-bound` at 22% is the only bucket of any size, and mock-heavy is not the same as
restating-implementation: those files exercise real behaviour through injected doubles, and the
retained boundaries in `test-reduction-policy.md` cover exactly that class. Do not treat
"mock-heavy" as a deletion signal.

The three uncovered `src/` files are `src/ship/desktop_app/__main__.py`,
`src/ship/desktop_app/cli.py`, and `src/source_discovery.py`. All three are bootstrap shims that
exist to be importable and delegate to the real module, so their behaviour is covered by the module
they dispatch into. They are not coverage gaps and need no test.

**The corpus is not dominated by restatement.** A zero-coverage sweep over `src/` finds three
trivial shims, not a large untested surface. Reduction therefore has to be justified test-by-test
against that policy's safety rules; there is no bulk target. Line count is not the objective —
212k test lines supporting 5,452 behavioural cases is not evidence of waste.
