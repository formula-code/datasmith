"""Read and write ``formulacode_task_overrides.added_tests`` (service role only)."""

from __future__ import annotations

import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from datasmith.harbor_adapter.adapter import added_tests_sha
from datasmith.utils.db import batch_upsert, fetch_all
from datasmith.utils.overrides import TABLE


def value_from(work: Path, facts: dict[str, Any], check: dict[str, Any], agent: str) -> dict[str, Any]:
    """The stored value for a checked work folder: the files only when the check passed."""
    fc = work / "fc"
    common = {
        "check": _summary(check),
        "image": facts["image"],
        "agent": agent,
        "datasmith_commit": _commit(),
        "written_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    if not check.get("ok"):
        return {"status": "failed", "reason": _reason(check), **common}
    files = {p.name: p.read_text() for p in sorted((fc / "added").glob("test_*.py"))}
    value = {
        "status": "ok",
        "files": files,
        "sha": added_tests_sha(files),
        "targets": json.loads((fc / "targets.json").read_text()),
        **common,
    }
    if (fc / "mutants.py").exists():
        value["mutants"] = (fc / "mutants.py").read_text()
    return value


def _summary(check: dict[str, Any]) -> dict[str, Any]:
    runs = check.get("base", []) + check.get("oracle", [])
    return {
        "ok": bool(check.get("ok")),
        "base_runs": len(check.get("base", [])),
        "oracle_runs": len(check.get("oracle", [])),
        "max_seconds": max((r["seconds"] for r in runs), default=None),
        "mutants": {k: v["verdict"] for k, v in (check.get("mutants") or {}).items()},
    }


def _reason(check: dict[str, Any]) -> str:
    if check.get("error"):
        return "check did not run: " + str(check["error"])[-300:]
    base = sorted({f for r in check.get("base", []) for f in r["failed"]})
    oracle = sorted({f for r in check.get("oracle", []) for f in r["failed"]})
    passed = [k for k, v in (check.get("mutants") or {}).items() if v["verdict"] == "pass"]
    parts = [
        f"fail at base: {base[:3]}" if base else "",
        f"fail with the oracle: {oracle[:3]}" if oracle else "",
        f"mutants not caught: {passed}" if passed else "",
        "oracle patch does not apply" if check.get("oracle_applied") is False else "",
    ]
    return "; ".join(p for p in parts if p) or "no mutant changed a call"


def _commit() -> str | None:
    proc = subprocess.run(
        ["git", "-C", str(Path(__file__).parent), "rev-parse", "HEAD"], capture_output=True, text=True
    )
    return proc.stdout.strip() or None


def store(facts: dict[str, Any], value: dict[str, Any]) -> None:
    row = {"owner": facts["owner"], "repo": facts["repo"], "issue_number": facts["issue_number"], "added_tests": value}
    batch_upsert(TABLE, [row])


def stored() -> dict[str, dict[str, Any]]:
    """``{task_id: added_tests}`` for every row that has a value."""
    from datasmith.harbor_adapter.utils import make_task_id

    rows = fetch_all(TABLE, select="owner, repo, issue_number, added_tests")
    return {
        make_task_id(r["owner"], r["repo"], r["issue_number"]): r["added_tests"] for r in rows if r.get("added_tests")
    }


def export(out: Path) -> int:
    """Write ``{task_id: {file name: source}}`` for ``fc-render-tasks render --added-tests``."""
    files = {t: v["files"] for t, v in stored().items() if v.get("status") == "ok" and v.get("files")}
    out.write_text(json.dumps(files, indent=1, sort_keys=True) + "\n")
    return len(files)
