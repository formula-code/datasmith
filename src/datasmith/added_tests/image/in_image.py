"""The check, run in the task image (Python 3.8+) by check.sh: the added tests must pass at base and with the oracle
patch, every run, and fail on each mutant that changes a call. Writes /fc/out/check.json."""

import glob
import importlib.util
import json
import os
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

FC = os.environ.get("FC_DIR") or "/fc"
REPO = os.environ.get("FC_REPO") or "/workspace/repo"
RUNS = int(os.environ.get("FC_CHECK_RUNS") or 3)
LIMIT_S = float(os.environ.get("FC_CHECK_LIMIT_S") or 60)


def sh(cmd, **kw):
    return subprocess.run(cmd, cwd=REPO, capture_output=True, text=True, **kw)


def pytest(label, env=None):
    xml = os.path.join(FC, "out", f"{label}.xml")
    files = sorted(glob.glob(os.path.join(FC, "added", "test_*.py")))
    t0 = time.monotonic()
    cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "--rootdir", REPO, "-o", "addopts="]
    proc = sh([*cmd, "--junitxml", xml, *files], env=dict(os.environ, **(env or {})), timeout=LIMIT_S * 5)
    out = {"seconds": round(time.monotonic() - t0, 1), "passed": 0, "failed": [], "tail": proc.stdout[-1500:]}
    try:
        for case in ET.parse(xml).getroot().iter("testcase"):  # noqa: S314
            name = case.get("classname", "") + "::" + case.get("name", "")
            if case.find("failure") is not None or case.find("error") is not None:
                out["failed"].append(name)
            elif case.find("skipped") is None:
                out["passed"] += 1
    except (OSError, ET.ParseError):
        out["failed"].append("<no results>")
    return out


def rebuild():
    if subprocess.run(["bash", "-c", "command -v rebuild-repo"], capture_output=True).returncode == 0:
        return sh(["rebuild-repo"]).returncode == 0
    return None


def all_pass(runs):
    return all(not r["failed"] and r["passed"] > 0 and r["seconds"] <= LIMIT_S for r in runs)


def main():
    os.makedirs(os.path.join(FC, "out"), exist_ok=True)
    result = {"base": [pytest(f"base{i}") for i in range(RUNS)]}
    applied = sh(["git", "apply", "--whitespace=nowarn", os.path.join(FC, "oracle.diff")])
    result["oracle_applied"] = applied.returncode == 0
    if applied.returncode == 0:
        result["oracle_rebuild"] = rebuild()
        result["oracle"] = [pytest(f"oracle{i}") for i in range(RUNS)]
        sh(["git", "apply", "-R", "--whitespace=nowarn", os.path.join(FC, "oracle.diff")])
        rebuild()
    else:
        result["oracle_error"] = applied.stderr[-800:]
    names = ["cache", "saved", "lazy"]
    extra = os.path.join(FC, "mutants.py")
    if os.path.exists(extra):
        spec = importlib.util.spec_from_file_location("fc_extra_mutants", extra)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        names += [n for n in getattr(mod, "MUTANTS", {}) if n not in names]
    result["mutants"] = {}
    for name in names:
        report = os.path.join(FC, "out", f"mutant_{name}.json")
        run = pytest(
            "mutant_" + name,
            env={
                "FC_MUTANT": name,
                "FC_TARGETS": os.path.join(FC, "targets.json"),
                "FC_MUTANT_REPORT": report,
                "FC_EXTRA_MUTANTS": extra,
                "PYTHONPATH": FC + os.pathsep + os.environ.get("PYTHONPATH", ""),
                "PYTEST_ADDOPTS": "-p fc_mutants",
            },
        )
        try:
            with open(report) as fh:
                rep = json.load(fh)
        except (OSError, ValueError):
            rep = {}
        # Only `lazy` depends on what the function returns (a list or tuple); the others change any function.
        changed = bool(rep.get("replaced")) and (name != "lazy" or rep.get("changed_calls", 0) > 0)
        verdict = "fail" if run["failed"] else ("pass" if changed else "not_applicable")
        result["mutants"][name] = {"verdict": verdict, "report": rep, "failed": run["failed"][:5]}
    verdicts = [m["verdict"] for m in result["mutants"].values()]
    result["ok"] = (
        all_pass(result["base"])
        and result.get("oracle_applied")
        and all_pass(result.get("oracle", []))
        and "pass" not in verdicts
        and "fail" in verdicts
    )
    with open(os.path.join(FC, "out", "check.json"), "w") as fh:
        json.dump(result, fh, indent=1)
    print(
        json.dumps({
            "ok": result["ok"],
            "mutants": {k: v["verdict"] for k, v in result["mutants"].items()},
            "base_failed": sorted({f for r in result["base"] for f in r["failed"]}),
            "oracle_failed": sorted({f for r in result.get("oracle", []) for f in r["failed"]}),
        })
    )
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
