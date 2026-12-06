"""One work folder per task: the base repo from the image, the oracle diff, the candidate targets and check.sh."""

from __future__ import annotations

import json
import shlex
import shutil
import subprocess
import tomllib
from pathlib import Path
from typing import Any

from datasmith.added_tests.targets import changed_functions

HERE = Path(__file__).parent / "image"
# As prepare.sh: the image's ASV environment holds the repo's dependencies.
ACTIVATE = (
    "set +u; source /etc/profile.d/asv_utils.sh || true; source /etc/profile.d/asv_build_vars.sh || true; set -u; "
    'eval "$(micromamba shell hook --shell=bash)"; micromamba activate "$ENV_NAME"'
)


def task_facts(task_dir: Path) -> dict[str, Any]:
    """The rendered task's record (tests/config.json) and its pinned image."""
    rec = json.loads((task_dir / "tests" / "config.json").read_text())
    image = tomllib.loads((task_dir / "task.toml").read_text()).get("environment", {}).get("docker_image")
    if not image:
        raise ValueError(f"{task_dir}: no docker_image pinned in task.toml")
    return {
        "task_id": rec["task_id"],
        "owner": rec["owner"],
        "repo": rec["repo"],
        "issue_number": int(rec["issue_number"]),
        "patch": rec["patch"],
        "image": image,
    }


def prepare(task_dir: Path, work: Path) -> dict[str, Any]:
    """Create ``work`` for the task; an existing folder keeps the agent's files."""
    facts = task_facts(task_dir)
    fc = work / "fc"
    (fc / "added").mkdir(parents=True, exist_ok=True)
    (fc / "oracle.diff").write_text(facts["patch"])
    for name in ("in_image.py", "fc_mutants.py"):
        shutil.copy2(HERE / name, fc / name)
    if not (fc / "targets.json").exists():
        (fc / "targets.json").write_text(json.dumps(changed_functions(facts["patch"]), indent=1) + "\n")
    if not (work / "repo").exists():
        cid = subprocess.run(["docker", "create", facts["image"]], check=True, capture_output=True, text=True).stdout
        try:
            subprocess.run(["docker", "cp", f"{cid.strip()}:/workspace/repo", str(work / "repo")], check=True)
        finally:
            subprocess.run(["docker", "rm", cid.strip()], capture_output=True)
    script = f"#!/usr/bin/env bash\nexec {shlex.join(check_command(work, facts['image']))}\n"
    (work / "check.sh").write_text(script)
    (work / "check.sh").chmod(0o755)
    (work / "task.json").write_text(json.dumps({k: v for k, v in facts.items() if k != "patch"}, indent=1) + "\n")
    return facts


def check_command(work: Path, image: str) -> list[str]:
    inner = f"{ACTIVATE}; python /fc/in_image.py; rc=$?; chown -R {_owner(work)} /fc/out; exit $rc"
    return [
        "docker",
        "run",
        "--rm",
        "--network",
        "none",
        "-v",
        f"{(work / 'fc').resolve()}:/fc",
        image,
        "bash",
        "-c",
        inner,
    ]


def _owner(work: Path) -> str:
    st = work.stat()
    return f"{st.st_uid}:{st.st_gid}"


def check(work: Path, image: str, timeout: int = 3600) -> dict[str, Any]:
    """Run the check in the image; the full result is in fc/out/check.json."""
    shutil.rmtree(work / "fc" / "out", ignore_errors=True)
    proc = subprocess.run(check_command(work, image), capture_output=True, text=True, timeout=timeout)
    try:
        result: dict[str, Any] = json.loads((work / "fc" / "out" / "check.json").read_text())
    except (OSError, ValueError):
        result = {"ok": False, "error": (proc.stdout + proc.stderr)[-2000:]}
    return result
