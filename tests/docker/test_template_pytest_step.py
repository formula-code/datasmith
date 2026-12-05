"""A killed or timed-out pytest runner must not stop test.sh before the reward step.

bluesky/tiled#1283 (2026-09-30): the runner was killed after its tests passed, test.sh exited with its status, no
reward file was written, and all six trials were discarded although their timing data was complete.
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

_TEST_SH = Path(__file__).parents[2] / "src" / "datasmith" / "harbor_adapter" / "template" / "tests" / "test.sh"


def _pytest_block() -> str:
    text = _TEST_SH.read_text()
    start = text.index("pytest_start=$(date +%s)")
    end = text.index("# ── Timing check")
    block = re.sub(r"\{%-? else %\}.*?\{%-? endif %\}", "", text[start:end], flags=re.DOTALL)
    block = re.sub(r"\{%-? if run_pytest %\}", "", block)
    return re.sub(r"\{\{[^}]*\}\}", "BASE", block)


def _run(tmp_path: Path, runner: str, *, mapped: bool = True) -> subprocess.CompletedProcess:
    if mapped:
        (tmp_path / "test_results.json").write_text("{}")
    script = f"""set -euo pipefail
LOG_DIR={tmp_path}
FC_BASE=BASE
_fc_skip_pytest=
_tests_lease=1
ts() {{ date +%s; }}
mg_release() {{ :; }}
fc_run() {{ "$@"; }}
python() {{ if [ "$1" = - ]; then command python3 "$@"; else {runner}; fi; }}
timeout() {{ shift 2; "$@"; }}
{_pytest_block()}
echo REACHED_REWARD
"""
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30)


def test_killed_runner_still_reaches_reward(tmp_path: Path) -> None:
    out = _run(tmp_path, "return 137")
    assert "REACHED_REWARD" in out.stdout, out.stderr
    assert "keeping any completed results" in out.stderr
    assert (tmp_path / "test_results.json").exists()
    status = json.loads((tmp_path / "pytest_status.json").read_text())
    assert status["wide_timed_out"] and not status["timed_out"]


def test_killed_runner_without_mapped_results_is_inconclusive(tmp_path: Path) -> None:
    out = _run(tmp_path, "return 124", mapped=False)
    assert "REACHED_REWARD" in out.stdout, out.stderr
    status = json.loads((tmp_path / "pytest_status.json").read_text())
    assert status["timed_out"] and not status["wide_timed_out"] and status["inconclusive"]


def test_passing_runner_keeps_results(tmp_path: Path) -> None:
    out = _run(tmp_path, "return 0")
    assert "REACHED_REWARD" in out.stdout, out.stderr
    assert (tmp_path / "test_results.json").exists()
