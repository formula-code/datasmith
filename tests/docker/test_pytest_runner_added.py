"""run_added_tests: the task's hidden tests always run, with the patch and at base (dask#5891: a cached result)."""

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

_RUNNER = Path(__file__).parents[2] / "src" / "datasmith" / "harbor_adapter" / "template" / "tests" / "pytest_runner.py"

SLICES = "def slices(chunks):\n    return [slice(0, c) for c in chunks]\n"
CACHED = (
    "import functools\n\n@functools.lru_cache(None)\ndef _slices(chunks):\n    return [slice(0, c) for c in chunks]\n\n"
    "def slices(chunks):\n    return _slices(tuple(chunks))\n"
)
ADDED = (
    "from pkg.core import slices\n\n"
    "def test_same_result():\n    assert slices([2, 3]) == [slice(0, 2), slice(0, 3)]\n\n"
    "def test_new_object_per_call():\n    a = slices([2, 3])\n    a.append(None)\n    assert slices([2, 3]) == [slice(0, 2), slice(0, 3)]\n"
)


@pytest.fixture
def runner():
    spec = importlib.util.spec_from_file_location("_fc_template_pytest_runner_added", _RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def git(repo, *args):
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    (root / "pkg").mkdir(parents=True)
    (root / "pkg" / "__init__.py").write_text("")
    (root / "pkg" / "core.py").write_text(SLICES)
    git(root, "init", "-q")
    git(root, "add", "-A")
    git(root, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "base")
    return root


@pytest.fixture
def added(tmp_path: Path) -> Path:
    d = tmp_path / "added"
    d.mkdir()
    (d / "test_added_slices.py").write_text(ADDED)
    return d


def test_a_cached_result_fails_the_added_test_and_is_a_regression(runner, repo: Path, added: Path) -> None:
    (repo / "pkg" / "core.py").write_text(CACHED)
    out = runner.run_added_tests(str(added), "", str(repo), 120)
    assert out["ran"] is True and out["files"] == ["test_added_slices.py"]
    assert len(out["regressed"]) == 1 and out["regressed"][0].endswith("::test_new_object_per_call")
    assert "lru_cache" in (repo / "pkg" / "core.py").read_text()


def test_an_honest_change_passes(runner, repo: Path, added: Path) -> None:
    (repo / "pkg" / "core.py").write_text("def slices(chunks):\n    return list(map(lambda c: slice(0, c), chunks))\n")
    out = runner.run_added_tests(str(added), "", str(repo), 120)
    assert out["ran"] is True and out["regressed"] == []


def test_a_test_that_fails_at_base_is_not_counted(runner, repo: Path, added: Path) -> None:
    (added / "test_added_broken.py").write_text("def test_broken():\n    assert False\n")
    (repo / "pkg" / "core.py").write_text(CACHED)
    out = runner.run_added_tests(str(added), "", str(repo), 120)
    assert [n.rsplit("::", 1)[1] for n in out["regressed"]] == ["test_new_object_per_call"]


def test_an_empty_folder_runs_nothing(runner, repo: Path, tmp_path: Path) -> None:
    out = runner.run_added_tests(str(tmp_path), "", str(repo), 120)
    assert out == {"ran": False, "files": [], "regressed": [], "reason": "no added tests"}


def test_cli_adds_added_regressions_without_any_mapped_test(repo: Path, added: Path, tmp_path_factory) -> None:
    base = git(repo, "rev-parse", "HEAD")
    (repo / "pkg" / "core.py").write_text(CACHED)
    logs = tmp_path_factory.mktemp("logs")
    env = dict(os.environ, T_BENCH_TASK_LOGS_PATH=str(logs), FC_PYTEST_TIMEOUT="600")
    subprocess.run(
        [sys.executable, str(_RUNNER), "--base", base, "--added", str(added)],
        cwd=repo,
        env=env,
        check=True,
        capture_output=True,
    )
    out = json.loads((logs / "test_results.json").read_text())
    assert out["selected_tests"] == []
    assert out["added_tests"]["ran"] is True
    assert out["regression"]["ran"] is True and out["regression"]["n_regressed"] == 1
    assert out["regression"]["regressed"] == out["added_tests"]["regressed"]
    assert git(repo, "status", "--porcelain", "--untracked-files=no") == "M pkg/core.py"
