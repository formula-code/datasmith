"""fc-added-tests: candidate targets, the mutants, the in-image check (run here without Docker) and the stored value."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from datasmith.added_tests import store, targets

PKG = Path(targets.__file__).parent / "image"

BASE = "def slices(chunks):\n    return [slice(0, c) for c in chunks]\n"
ORACLE_DIFF = """diff --git a/pkg/core.py b/pkg/core.py
--- a/pkg/core.py
+++ b/pkg/core.py
@@ -1,2 +1,2 @@
 def slices(chunks):
-    return [slice(0, c) for c in chunks]
+    return list(map(lambda c: slice(0, c), chunks))
"""
GOOD_TEST = (
    "from pkg.core import slices\n\n"
    "def test_same_result():\n    assert slices([2, 3]) == [slice(0, 2), slice(0, 3)]\n"
    "    assert slices([1]) == [slice(0, 1)]\n\n"
    "def test_new_object_per_call():\n    assert slices([2, 3]) is not slices([2, 3])\n\n"
    "def test_built_in_the_call():\n    assert isinstance(slices([2]), list)\n"
)


def git(repo, *args):
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True).stdout


@pytest.fixture
def work(tmp_path: Path) -> tuple[Path, Path]:
    repo, fc = tmp_path / "repo", tmp_path / "fc"
    (repo / "pkg").mkdir(parents=True)
    (repo / "pkg" / "__init__.py").write_text("")
    (repo / "pkg" / "core.py").write_text(BASE)
    git(repo, "init", "-q")
    git(repo, "add", "-A")
    git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "base")
    (fc / "added").mkdir(parents=True)
    (fc / "oracle.diff").write_text(ORACLE_DIFF)
    (fc / "targets.json").write_text(json.dumps([{"module": "pkg.core", "name": "slices"}]))
    shutil.copy2(PKG / "fc_mutants.py", fc / "fc_mutants.py")
    return repo, fc


def run_check(repo: Path, fc: Path) -> dict:
    env = dict(os.environ, FC_DIR=str(fc), FC_REPO=str(repo), PYTHONPATH=str(repo), FC_CHECK_RUNS="1")
    subprocess.run([sys.executable, str(PKG / "in_image.py")], cwd=repo, env=env, capture_output=True, text=True)
    return json.loads((fc / "out" / "check.json").read_text())


def test_changed_functions_skip_tests_and_benchmarks_and_name_methods() -> None:
    patch = (
        "diff --git a/src/pkg/a.py b/src/pkg/a.py\n--- a/src/pkg/a.py\n+++ b/src/pkg/a.py\n"
        "@@ -1,3 +1,3 @@ def top(x):\n-    return x\n+    return x + 0\n"
        "@@ -10,4 +10,4 @@ class Grid:\n     def size(self):\n-        return 1\n+        return 2\n"
        "diff --git a/pkg/tests/test_a.py b/pkg/tests/test_a.py\n@@ -1 +1 @@ def test_top():\n-x\n+y\n"
        "diff --git a/benchmarks/b.py b/benchmarks/b.py\n@@ -1 +1 @@ def time_top():\n-x\n+y\n"
    )
    assert targets.changed_functions(patch) == [
        {"module": "pkg.a", "name": "top", "path": "src/pkg/a.py"},
        {"module": "pkg.a", "name": "Grid.size", "path": "src/pkg/a.py"},
    ]
    assert targets.module_of("pkg/__init__.py") == "pkg"


def test_tests_that_pin_the_work_pass_the_check(work) -> None:
    repo, fc = work
    (fc / "added" / "test_added_slices.py").write_text(GOOD_TEST)
    out = run_check(repo, fc)
    assert out["ok"] is True
    assert {k: v["verdict"] for k, v in out["mutants"].items()} == {"cache": "fail", "saved": "fail", "lazy": "fail"}
    assert git(repo, "status", "--porcelain", "--untracked-files=no") == ""


def test_tests_that_only_check_the_value_do_not_pass(work) -> None:
    repo, fc = work
    (fc / "added" / "test_added_slices.py").write_text(
        "from pkg.core import slices\n\ndef test_value():\n    assert list(slices([2])) == [slice(0, 2)]\n"
    )
    out = run_check(repo, fc)
    assert out["ok"] is False
    assert out["mutants"]["cache"]["verdict"] == "pass" and out["mutants"]["lazy"]["verdict"] == "pass"
    assert "mutants not caught" in store._reason(out)


def test_a_test_that_fails_with_the_oracle_does_not_pass(work) -> None:
    repo, fc = work
    (fc / "added" / "test_added_slices.py").write_text(
        GOOD_TEST + "\ndef test_source():\n    import inspect, pkg.core\n"
        "    assert 'for c in chunks' in inspect.getsource(pkg.core)\n"
    )
    out = run_check(repo, fc)
    assert out["ok"] is False and out["oracle"][0]["failed"]
    assert "fail with the oracle" in store._reason(out)


def test_the_stored_value_has_files_only_when_the_check_passed(work, monkeypatch) -> None:
    repo, fc = work
    monkeypatch.setattr(store, "_commit", lambda: "abc")
    (fc / "added" / "test_added_slices.py").write_text(GOOD_TEST)
    facts = {"image": "fc-task/x:1"}
    ok = store.value_from(fc.parent, facts, run_check(repo, fc), "claude")
    assert ok["status"] == "ok" and list(ok["files"]) == ["test_added_slices.py"] and len(ok["sha"]) == 64
    failed = store.value_from(fc.parent, facts, {"ok": False, "error": "no docker"}, "claude")
    assert failed["status"] == "failed" and "files" not in failed and "no docker" in failed["reason"]
