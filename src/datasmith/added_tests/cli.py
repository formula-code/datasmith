"""fc-added-tests: write, check, store and export each task's hidden tests.

fc-added-tests run --agent claude --work /scratch/added TASK_DIR...   # write with the agent, check, store
fc-added-tests check --work /scratch/added TASK_DIR...                # check the files in the work folders again
fc-added-tests export --out added_tests.json                          # for fc-render-tasks render --added-tests
fc-added-tests status TASK_DIR...                                     # stored state against the rendered folder
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from datasmith.added_tests import store as db
from datasmith.added_tests import workdir
from datasmith.harbor_adapter.adapter import added_tests_sha

PROMPT = (Path(__file__).parent / "prompt.md").read_text()


def _feedback(check: dict) -> str:
    if not check:
        return ""
    return "\n## The last check failed\n\n" + db._reason(check) + "\n\nRun `./check.sh` to see the full output.\n"


def run_task(task_dir: Path, work_root: Path, agent_name: str, rounds: int, timeout: int, save: bool) -> dict:
    from datasmith.agents.installed import get_agent

    work = work_root / task_dir.name
    facts = workdir.prepare(task_dir, work)
    agent = get_agent([agent_name])
    if agent.name() != agent_name:
        raise SystemExit(f"agent {agent_name!r} is not installed")
    result: dict = {}
    for n in range(rounds):
        prompt = PROMPT.format(repo=f"{facts['owner']}/{facts['repo']}", feedback=_feedback(result))
        agent.exec(prompt, timeout=timeout, workdir=str(work))
        result = workdir.check(work, facts["image"])
        print(f"[added-tests] {facts['task_id']} round {n + 1}: ok={result.get('ok')}", file=sys.stderr)
        if result.get("ok"):
            break
    value = db.value_from(work, facts, result, agent_name)
    if save:
        db.store(facts, value)
    return value


def cmd_run(args: argparse.Namespace) -> int:
    have = db.stored() if not args.force else {}
    bad = 0
    for task_dir in args.task_dirs:
        if have.get(task_dir.name, {}).get("status") == "ok":
            print(f"{task_dir.name}\tstored")
            continue
        value = run_task(task_dir, args.work, args.agent, args.rounds, args.timeout, not args.no_store)
        bad += value["status"] != "ok"
        print(f"{task_dir.name}\t{value['status']}\t{value.get('reason', '')}")
    return 1 if bad else 0


def cmd_check(args: argparse.Namespace) -> int:
    bad = 0
    for task_dir in args.task_dirs:
        work = args.work / task_dir.name
        facts = workdir.prepare(task_dir, work)
        result = workdir.check(work, facts["image"])
        bad += not result.get("ok")
        print(
            f"{task_dir.name}\t{'ok' if result.get('ok') else 'failed'}\t{'' if result.get('ok') else db._reason(result)}"
        )
    return 1 if bad else 0


def cmd_export(args: argparse.Namespace) -> int:
    print(f"[added-tests] {db.export(args.out)} task(s) -> {args.out}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    have = db.stored()
    for task_dir in args.task_dirs:
        value = have.get(task_dir.name) or {}
        added = task_dir / "tests" / "added"
        files = {p.name: p.read_text() for p in sorted(added.glob("test_*.py"))} if added.is_dir() else {}
        rendered = added_tests_sha(files) if files else None
        state = value.get("status", "none")
        same = "rendered" if rendered and rendered == value.get("sha") else ("not rendered" if state == "ok" else "")
        print("\t".join([task_dir.name, state, same, value.get("reason", "")]).rstrip())
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        prog="fc-added-tests", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    sub = ap.add_subparsers(dest="cmd", required=True)
    rn = sub.add_parser("run", help="write with the agent, check, store")
    rn.add_argument("task_dirs", nargs="+", type=Path)
    rn.add_argument("--agent", required=True, choices=["claude", "codex", "gemini", "qwen"])
    rn.add_argument("--work", required=True, type=Path)
    rn.add_argument("--rounds", type=int, default=3)
    rn.add_argument("--timeout", type=int, default=3600, help="seconds per agent round")
    rn.add_argument("--force", action="store_true", help="write again when a checked value is stored")
    rn.add_argument("--no-store", action="store_true")
    rn.set_defaults(fn=cmd_run)
    ck = sub.add_parser("check", help="check the files in the work folders again")
    ck.add_argument("task_dirs", nargs="+", type=Path)
    ck.add_argument("--work", required=True, type=Path)
    ck.set_defaults(fn=cmd_check)
    ex = sub.add_parser("export", help="json {task_id: {file: source}} for render --added-tests")
    ex.add_argument("--out", required=True, type=Path)
    ex.set_defaults(fn=cmd_export)
    st = sub.add_parser("status", help="stored state against the rendered folders")
    st.add_argument("task_dirs", nargs="+", type=Path)
    st.set_defaults(fn=cmd_status)
    args = ap.parse_args(argv)
    return int(args.fn(args))


if __name__ == "__main__":
    sys.exit(main())
