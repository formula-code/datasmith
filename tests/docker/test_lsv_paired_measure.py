"""Paired LSV measure: A-B-B-A order, the patched tree is always back in place, paired log-ratio math."""

import importlib.util
import math
import shutil
import sys
import sysconfig
from pathlib import Path
from types import SimpleNamespace

import pytest

_TEMPLATE = Path(__file__).parents[2] / "src" / "datasmith" / "harbor_adapter" / "template" / "tests"


def _load(name):
    spec = importlib.util.spec_from_file_location(f"fc_{name}_test", _TEMPLATE / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def m(tmp_path, monkeypatch):
    mod = _load("lsv_measure")
    for attr, name, side in (("REPO_ROOT", "repo", "patched"), ("BASE_COPY", ".fc_base", "base")):
        d = tmp_path / name
        d.mkdir()
        (d / "side").write_text(side)
        monkeypatch.setattr(mod, attr, d)
    monkeypatch.setattr(mod, "PARKED", tmp_path / ".fc_patched")
    (tmp_path / "tmp").mkdir()
    monkeypatch.setattr(mod, "TEMP_ROOTS", (tmp_path / "tmp",))
    monkeypatch.setattr(mod.tempfile, "tempdir", str(tmp_path / "tmp"))
    return mod


def _side(m):
    return (m.REPO_ROOT / "side").read_text()


def test_rounds_alternate_abba(m):
    seen = []
    m.run_paired(lambda: seen.append(_side(m)) or {}, 4)
    assert seen == ["base", "patched", "patched", "base"] * 2
    assert _side(m) == "patched" and (m.BASE_COPY / "side").read_text() == "base"


def test_rounds_remove_the_temp_dirs_benchmarks_leave(m):
    keep = Path(m.tempfile.gettempdir()) / "before"
    keep.mkdir()
    m.run_paired(lambda: Path(m.tempfile.mkdtemp()).joinpath("array").write_text("x") and {}, 2)
    assert list(Path(m.tempfile.gettempdir()).iterdir()) == [keep]


def test_error_on_base_side_leaves_repo_patched(m):
    def run():
        if _side(m) == "base":
            raise RuntimeError("benchmark crashed")
        return {}

    with pytest.raises(RuntimeError):
        m.run_paired(run, 3)
    assert _side(m) == "patched" and (m.BASE_COPY / "side").read_text() == "base"
    assert not m.PARKED.exists()


def test_paired_rebuilds_use_their_own_native_artifacts(m, tmp_path):
    if not shutil.which("cc") or not Path(sysconfig.get_paths()["include"], "Python.h").is_file():
        pytest.skip("requires a C compiler and Python headers")
    source = tmp_path / "paired_ext.c"
    source.write_text("""
#include <Python.h>
static struct PyModuleDef module = {PyModuleDef_HEAD_INIT, "paired_ext", NULL, -1, NULL};
PyMODINIT_FUNC PyInit_paired_ext(void) {
    PyObject *result = PyModule_Create(&module);
    PyModule_AddStringConstant(result, "side", SIDE);
    return result;
}
""")
    script = tmp_path / "build.py"
    script.write_text("""
from pathlib import Path
import subprocess
import sys
import sysconfig

side = Path("side").read_text()
output = Path(sysconfig.get_path("purelib"), "paired_ext" + sysconfig.get_config_var("EXT_SUFFIX"))
subprocess.run(["cc", "-shared", "-fPIC", "-I", sysconfig.get_paths()["include"],
                '-DSIDE="' + side + '"', sys.argv[1], "-o", output], check=True)
""")
    seen = []

    def run(side, sides):
        actual = m.subprocess.check_output(
            [sides[side]._python, "-c", "import paired_ext; print(paired_ext.side)"], text=True, cwd="/"
        ).strip()
        assert actual == _side(m)
        seen.append(actual)
        return {}

    session = SimpleNamespace(_python=sys.executable)
    cmd = f'python "{script}" "{source}"'
    with m.paired_builds(session, cmd, tmp_path / "rebuild.log", ["paired_ext"]) as (sides, origins):
        native = [origins[side]["modules"]["paired_ext"][0] for side in ("base", "patched")]
        assert len({entry["sha256"] for entry in native}) == 2
        assert len({Path(entry["path"]).parent for entry in native}) == 2
        m.run_paired(lambda: run("patched", sides), 2, run_base=lambda: run("base", sides))
    assert seen == ["base", "patched", "patched", "base"]
    assert _side(m) == "patched" and (m.BASE_COPY / "side").read_text() == "base"


def test_failed_base_rebuild_leaves_repo_patched(m, tmp_path):
    with pytest.raises(m.subprocess.CalledProcessError):
        with m.paired_builds(SimpleNamespace(), '[ "$(cat side)" = patched ]', tmp_path / "rebuild.log", ["paired_ext"]):
            pytest.fail("build should fail before measurement")
    assert _side(m) == "patched" and (m.BASE_COPY / "side").read_text() == "base"
    assert not m.PARKED.exists()


def test_paired_stats_median_log_ratio():
    m = _load("lsv_measure")
    rounds = [
        {"base": {"a": 2.0, "b": 1.0}, "patched": {"a": 1.0, "b": 1.0}},
        {"base": {"a": 4.0}, "patched": {"a": 1.0, "b": 1.0}},
        {"base": {"a": 1.0, "b": 1.0}, "patched": {"a": 1.0}},
    ]
    stats = m.paired_stats(rounds, 2)
    assert set(stats) == {"a"}
    assert stats["a"]["log_ratios"] == pytest.approx([math.log(2), math.log(4), 0.0])
    assert stats["a"]["speedup"] == pytest.approx(2.0)
    assert stats["a"]["mad_log_ratio"] == pytest.approx(math.log(2))
    assert stats["a"]["base_times"] == [2.0, 4.0, 1.0]


def test_parser_prefers_paired_speedup():
    p = _load("parser")
    bench = {"a": {"baseline": 3.0, "current": 1.0, "paired": {"speedup": 1.5}}, "b": {"baseline": 2.0, "current": 1.0}}
    assert p.compute_per_benchmark_speedups(bench) == {"a": 1.5, "b": 2.0}
