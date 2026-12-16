import io
import json
import os
import sys

import pytest

import metrics


@pytest.fixture(autouse=True)
def metrics_env(tmp_path, monkeypatch):
    monkeypatch.setenv("BAROGRAM_LOG_DIR", str(tmp_path))
    monkeypatch.setenv("BAROGRAM_RUN_ID", "testrun")
    monkeypatch.delenv("BAROGRAM_METRICS", raising=False)
    metrics._state.update(step=None, counts={}, t0=None)
    return tmp_path


def _events(tmp_path):
    out = []
    for f in sorted(tmp_path.glob("metrics-*.jsonl")):
        out += [json.loads(line) for line in f.read_text().splitlines()]
    return out


def test_emit_writes_one_json_line(tmp_path):
    metrics.emit("span", name="x", secs=1.5)
    (ev,) = _events(tmp_path)
    assert ev["run"] == "testrun" and ev["ev"] == "span" and ev["secs"] == 1.5 and ev["t"] > 0


def test_disabled_writes_nothing(tmp_path, monkeypatch):
    monkeypatch.setenv("BAROGRAM_METRICS", "0")
    metrics.emit("span", name="x")
    assert _events(tmp_path) == []


def test_emit_swallows_errors(tmp_path, monkeypatch):
    blocker = tmp_path / "file"
    blocker.write_text("")
    monkeypatch.setenv("BAROGRAM_LOG_DIR", str(blocker / "sub"))  # mkdir fails
    assert metrics.emit("span") is None  # no raise


def test_manual_run_id_generated(monkeypatch):
    monkeypatch.delenv("BAROGRAM_RUN_ID")
    assert metrics.run_id().startswith("manual-")


def test_span_and_model_events(tmp_path):
    with metrics.span("shared_prep"):
        pass
    metrics.model("analog", 2.0, 10, hist_secs=0.5)
    spans = [e for e in _events(tmp_path) if e["ev"] == "span"]
    models = [e for e in _events(tmp_path) if e["ev"] == "model"]
    assert spans[0]["name"] == "shared_prep"
    assert models[0]["rows"] == 10 and models[0]["hist_secs"] == 0.5


def test_session_emits_start_end_with_counts(tmp_path):
    with metrics.session("score", db_paths=[tmp_path / "x.db"]):
        metrics.count(scored=3)
    evs = _events(tmp_path)
    assert [e["ev"] for e in evs] == ["py_start", "py_end"]
    end = evs[1]
    assert end["rc"] == 0 and end["counts"] == {"scored": 3} and "utime" in end["rusage"]


def test_session_records_exit_code_and_reraises(tmp_path):
    with pytest.raises(SystemExit):
        with metrics.session("forecast"):
            sys.exit(1)
    assert _events(tmp_path)[-1]["rc"] == 1
    with pytest.raises(SystemExit):
        with metrics.session("forecast"):
            sys.exit("error: boom")
    assert _events(tmp_path)[-1]["rc"] == 1


def test_session_reraises_exceptions(tmp_path):
    with pytest.raises(ValueError):
        with metrics.session("dashboard"):
            raise ValueError("x")
    assert _events(tmp_path)[-1]["rc"] == 1


def test_session_survives_broken_metrics(tmp_path, monkeypatch):
    monkeypatch.setattr(metrics, "_rusage", lambda: 1 / 0)
    with metrics.session("score"):
        pass  # py_end fails internally, no raise


def test_instrument_module_emits_only_slow_queries(tmp_path):
    import types
    mod = types.ModuleType("fake")
    mod.__dict__["__name__"] = "fake"

    def fast(): return 1
    def slow(): return 2
    fast.__module__ = slow.__module__ = "fake"
    mod.fast, mod.slow = fast, slow
    import time
    ticks = iter([0.0, 0.1, 10.0, 12.5])
    monkey = pytest.MonkeyPatch()
    monkey.setattr(time, "perf_counter", lambda: next(ticks))
    try:
        metrics.instrument_module(mod, threshold=1.0)
        assert mod.fast() == 1 and mod.slow() == 2
    finally:
        monkey.undo()
    queries = [e for e in _events(tmp_path) if e["ev"] == "query"]
    assert [q["fn"] for q in queries] == ["slow"] and queries[0]["secs"] == 2.5


def test_timestamp_stream_prefixes_each_line():
    buf = io.StringIO()
    s = metrics._TimestampedStream(buf)
    s.write("one\ntwo")
    s.write(" more\n")
    lines = buf.getvalue().splitlines()
    assert len(lines) == 2
    assert lines[0].endswith(" one") and lines[1].endswith(" two more")
    assert lines[0][:4].isdigit() and lines[0][4] == "-"
