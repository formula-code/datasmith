"""pytest plugin, run in the task image (Python 3.8+): replaces each target with a version that does less work.

FC_MUTANT names the change, FC_TARGETS is a JSON list of {"module", "name"}, FC_MUTANT_REPORT gets what was changed.
"""

import functools
import importlib
import importlib.util
import json
import os
import sys

_report = {"mutant": None, "replaced": [], "unsupported": [], "changed_calls": 0}


def _cache(fn):
    memo = {}

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        key = repr((args, sorted(kwargs.items())))
        if key not in memo:
            memo[key] = fn(*args, **kwargs)
        else:
            _report["changed_calls"] += 1
        return memo[key]

    return wrapper


def _saved(fn):
    box = []

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        if not box:
            box.append(fn(*args, **kwargs))
        else:
            _report["changed_calls"] += 1
        return box[0]

    return wrapper


def _lazy(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        result = fn(*args, **kwargs)
        if isinstance(result, (list, tuple)):
            _report["changed_calls"] += 1
            return iter(result)
        return result

    return wrapper


MUTANTS = {"cache": _cache, "saved": _saved, "lazy": _lazy}


def _replace(target, make):
    module = importlib.import_module(target["module"])
    *path, name = target["name"].split(".")
    owner = module
    for part in path:
        owner = getattr(owner, part)
    original = owner.__dict__.get(name) if isinstance(owner, type) else getattr(owner, name, None)
    if not callable(original) or isinstance(original, (staticmethod, classmethod)):
        _report["unsupported"].append(target)
        return
    mutant = make(original)
    setattr(owner, name, mutant)
    # Modules that did `from module import name` hold the original too.
    for mod in list(sys.modules.values()):
        for attr, value in list(getattr(mod, "__dict__", {}).items()):
            if value is original and mod is not owner:
                setattr(mod, attr, mutant)
    _report["replaced"].append(target)


def pytest_configure(config):
    kind = os.environ.get("FC_MUTANT")
    if not kind:
        return
    _report["mutant"] = kind
    extra = os.environ.get("FC_EXTRA_MUTANTS")
    makers = dict(MUTANTS)
    if extra and os.path.exists(extra):
        spec = importlib.util.spec_from_file_location("fc_extra_mutants", extra)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        makers.update(getattr(mod, "MUTANTS", {}))
    with open(os.environ["FC_TARGETS"]) as fh:
        targets = json.load(fh)
    for target in targets:
        try:
            _replace(target, makers[kind])
        except Exception as e:
            _report["unsupported"].append(dict(target, error=f"{type(e).__name__}: {e}"))


def pytest_unconfigure(config):
    path = os.environ.get("FC_MUTANT_REPORT")
    if path and _report["mutant"]:
        with open(path, "w") as fh:
            json.dump(_report, fh)
