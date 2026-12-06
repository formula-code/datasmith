# Write hidden tests that pin the work the benchmarks time

You write pytest tests for one FormulaCode task. The task asks an agent to make code in `{repo}` faster. Benchmarks
time one call of a repository function, so a patch can look faster by doing less work in that call: reuse an earlier
result, return a lazy view, or move the work to the callers. Your tests must catch that, and must not fail an honest
speedup.

## What you have in this folder

- `repo/`: the repository at the base commit, as in the task image. Read it; do not edit it.
- `fc/oracle.diff`: the upstream speedup (the oracle patch). Your tests must pass with it.
- `fc/targets.json`: functions the oracle patch changes. Keep only the ones a benchmark under `repo/` times
  (directly or through a call), and add any that are missing. Each entry is `{{"module": "pkg.mod", "name": "func"}}`
  (`Class.method` for a method).
- `fc/added/`: write your tests here, as `test_added_<function>.py`.
- `fc/mutants.py` (optional): extra changes of your own that a cheating patch could make, as
  `MUTANTS = {{"name": make}}`, where `make(fn)` returns a replacement function.
- `./check.sh`: runs the check in the task image and prints the result. Run it until it reports `"ok": true`.

## What each test checks, for each timed function

1. Same result: the same return type and value as the base code, on the benchmark's own input and on several other
   inputs. Get the expected values by running the base code (in the task image, through `./check.sh` or a small
   script), not by writing them by hand.
2. Independent calls: two calls with the same input return equal but separate objects. Changing a returned object
   does not change a later result. A call with input B after a call with input A gives B's correct result.
3. Work done in the call: the result is fully built when the call returns (not a generator or a lazy view).
   Building it fully (`list(...)`, `len(...)`) gives the same value.
4. Same interface: the signature and the type of what it returns stay the same.

## Rules the check enforces

- Every test passes at base and with the oracle patch, 3 runs each, in under 60 s per run.
- With each mutant applied to the targets, at least one test fails. The built-in mutants are `cache` (same object for
  the same arguments), `saved` (the first result for every call) and `lazy` (`iter(result)` for a list or tuple).
  A mutant that changes no call is not counted.
- Import only the repository package, the standard library, pytest and libraries the repository already uses.
  No network, no files outside a temporary folder.
- Do not test anything the oracle patch changes on purpose (its new behavior). If the oracle itself caches, test only
  that a cached result is not shared or wrong.

When `./check.sh` reports `"ok": true`, stop. Leave the final files in `fc/added/`, `fc/targets.json` and, if used,
`fc/mutants.py`.
{feedback}
