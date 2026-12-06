-- Hidden per-task pytest files that pin the work the benchmarks time, written and checked by fc-added-tests.
alter table formulacode_task_overrides
  add column if not exists added_tests jsonb;

comment on column formulacode_task_overrides.added_tests is
  '{"files": {name: source}, "targets", "check", "sha", ...}; {"status": "failed", "reason"} when no test passed the check; NULL = not written.';
