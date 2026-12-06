"""Added tests: hidden per-task pytest files that pin the work the benchmarks time.

A benchmark times one call, so a patch can look faster by doing less work in it (reuse an earlier
result, return a lazy view, change the return type). ``fc-added-tests`` has a coding agent write
tests for the timed functions, checks them in the task image (pass at base and with the oracle patch,
fail on each mutant), stores them in ``formulacode_task_overrides.added_tests`` and exports them for
``fc-render-tasks render --added-tests``.
"""
