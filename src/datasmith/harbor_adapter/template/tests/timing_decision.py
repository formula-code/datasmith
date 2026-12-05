"""Whether the correctness results already decide the reward, so test.sh can skip the timing.
Same rules as fcrl.grading gates.pytest_regression and gates.snapshot_verdict; runs on Python 3.8."""

import json
import sys
from pathlib import Path


def read_object(path):
    try:
        value = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def pytest_regressed(test_results, oracle_failing=()):
    ignored = set(oracle_failing or ())
    for key in ("regression", "regression_wide"):
        reg = (test_results or {}).get(key) or {}
        ids = reg.get("regressed")
        if isinstance(ids, list):
            if set(ids) - ignored or int(reg.get("n_regressed") or 0) > len(ids):
                return True
        elif int(reg.get("n_regressed") or 0) > 0:
            return True
    return False


def snapshot_summary_verdict(summary):
    transitions = [v for k, v in summary.items() if "-to-" in k and type(v) is int and v >= 0]
    regressed = bool(summary.get("pass-to-fail", 0) or summary.get("skip-to-fail", 0))
    if regressed or summary.get("passed") is False:
        return False
    if sum(transitions) > 0:
        return True
    return None


def snapshot_regressed(log_dir, owner, skip_libs):
    if owner.casefold() in {lib.strip().casefold() for lib in skip_libs}:
        return False
    if any(snapshot_summary_verdict(read_object(p)) is False for p in Path(log_dir).glob("summary_*.json")):
        return True
    status = read_object(Path(log_dir) / "snapshot_status.json")
    return bool(status.get("timed_out")) and not status.get("base_also_timed_out")


def decide(log_dir, patch_files, owner, oracle_failing=(), skip_libs=("dask",)):
    """"no_patch", "pytest_regression", "snapshots_regressed" or None (time the patch)."""
    if int(patch_files) == 0:
        return "no_patch"
    log_dir = Path(log_dir)
    results = read_object(log_dir / "test_results.json")
    if pytest_regressed(results, oracle_failing):
        return "pytest_regression"
    if snapshot_regressed(log_dir, owner, set(skip_libs)):
        return "snapshots_regressed"
    status = read_object(log_dir / "pytest_status.json")
    if status.get("timed_out") and not status.get("inconclusive") and not status.get("base_also_timed_out"):
        return "pytest_timed_out"
    if status.get("inconclusive") or status.get("base_also_timed_out"):
        return "pytest_inconclusive"
    if owner.casefold() not in {lib.strip().casefold() for lib in skip_libs}:
        if read_object(log_dir / "snapshot_download.json").get("state") == "unavailable":
            return "snapshot_unavailable"
    return None


if __name__ == "__main__":
    log_dir, patch_files, owner, failing_json, skip_libs = sys.argv[1:6]
    try:
        failing = json.loads(failing_json or "[]")
    except ValueError:
        failing = []
    reason = decide(log_dir, patch_files, owner, failing, [x for x in skip_libs.split(",") if x])
    print(reason or "")
