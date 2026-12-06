"""Candidate targets: the functions the oracle patch changes, from its diff. The agent keeps those a benchmark times."""

from __future__ import annotations

import re

_FILE = re.compile(r"^diff --git a/(\S+) b/(\S+)$")
_HUNK = re.compile(r"^@@ [^@]* @@\s*(.*)$")
_DEF = re.compile(r"^(\s*)(?:async\s+)?def\s+(\w+)")
_CLASS = re.compile(r"^(\s*)class\s+(\w+)")
_ROOTS = ("src/", "lib/", "python/")


def module_of(path: str) -> str:
    """Dotted module for a repo path: src/pkg/a.py -> pkg.a, pkg/__init__.py -> pkg."""
    for root in _ROOTS:
        if path.startswith(root):
            path = path[len(root) :]
            break
    parts = path[: -len(".py")].split("/")
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _is_source(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    test = name.startswith("test_") or name.endswith("_test.py") or "/tests/" in f"/{path}" or name == "conftest.py"
    bench = path.startswith(("benchmarks/", "asv_bench/")) or "/benchmarks/" in path
    return path.endswith(".py") and not test and not bench


def changed_functions(patch: str) -> list[dict[str, str]]:
    """``[{"module", "name", "path"}]`` for each function with a changed line; methods are ``Class.name``."""
    out: dict[tuple[str, str], dict[str, str]] = {}
    path = ""
    cls: tuple[int, str] | None = None
    func: tuple[int, str] | None = None
    for line in patch.splitlines():
        m = _FILE.match(line)
        if m:
            path, cls, func = m.group(2), None, None
            continue
        if not path or not _is_source(path) or line.startswith(("+++", "---")):
            continue
        h = _HUNK.match(line)
        if h:
            # The hunk header names the def or class the hunk starts in; its indentation is not shown.
            d, c = _DEF.match(h.group(1)), _CLASS.match(h.group(1))
            func = (4 if cls else 0, d.group(2)) if d else None
            cls = (0, c.group(2)) if c else (cls if d else None)
            continue
        body = line[1:]
        c, d = _CLASS.match(body), _DEF.match(body)
        if c:
            cls, func = (len(c.group(1)), c.group(2)), None
        elif d:
            indent = len(d.group(1))
            if cls and indent <= cls[0]:
                cls = None
            func = (indent, d.group(2))
        elif body.strip() and func and len(body) - len(body.lstrip()) <= func[0]:
            func = None
        if line[:1] in "+-" and func and body.strip():
            qual = f"{cls[1]}.{func[1]}" if cls and func[0] > cls[0] else func[1]
            out.setdefault((path, qual), {"module": module_of(path), "name": qual, "path": path})
    return list(out.values())
