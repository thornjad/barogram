import json
import plistlib
import time
from datetime import datetime
from types import SimpleNamespace

import metrics
import runs_report as rr


def _ts(h, m, s=0, day=(2026, 12, 15)):
    return datetime(*day, h, m, s).timestamp()


def _run(rid, start, end, steps, rc=0, pid=1):
    evs = [{"t": start, "run": rid, "ev": "run_start", "pid": pid}]
    t = start
    for name, secs, src in steps:
        evs.append({"t": t + secs, "run": rid, "ev": "step", "step": name, "t0": t, "t1": t + secs, "rc": src})
        t += secs
    if end is not None:
        evs.append({"t": end, "run": rid, "ev": "run_end", "rc": rc})
    return evs


def _plist(tmp_path, hours):
    p = tmp_path / "x.plist"
    p.write_bytes(plistlib.dumps({"StartCalendarInterval": [{"Hour": h, "Minute": m} for h, m in hours]}))
    return p


def test_build_runs_step_durations_and_status():
    evs = _run("r1", _ts(6, 0, 1), _ts(6, 10), [("score", 60, 0), ("forecast", 500, 0)])
    (run,) = rr.build_runs(evs, now=_ts(12, 0))
    assert run["status"] == "ok"
    assert run["steps"]["score"]["secs"] == 60 and run["steps"]["forecast"]["secs"] == 500
    assert run["secs"] == _ts(6, 10) - _ts(6, 0, 1)


def test_failed_run_status():
    evs = _run("r1", _ts(6, 0), _ts(6, 5), [("score", 30, 1)], rc=1)
    (run,) = rr.build_runs(evs, now=_ts(12, 0))
    assert run["status"] == "failed"


def test_unfinished_dead_run():
    evs = _run("r1", _ts(6, 0), None, [("score", 30, 0)], pid=999999999)
    (run,) = rr.build_runs(evs, now=_ts(12, 0))
    assert run["status"] == "died" and run["secs"] == _ts(12, 0) - _ts(6, 0)


def test_io_frac_from_rusage():
    evs = _run("r1", _ts(6, 0), _ts(6, 5), [("forecast", 100, 0)])
    evs.append({"t": _ts(6, 2), "run": "r1", "ev": "py_end", "step": "forecast", "rc": 0, "wall": 100.0,
                "rusage": {"utime": 20.0, "stime": 10.0}})
    (run,) = rr.build_runs(evs, now=_ts(12, 0))
    assert abs(run["steps"]["forecast"]["io_frac"] - 0.7) < 1e-9


def test_slot_classification_ran_overlap_missed(tmp_path):
    plist = _plist(tmp_path, [(6, 0), (9, 0), (10, 20), (12, 0), (15, 0)])
    evs = _run("a", _ts(6, 0, 2), _ts(7, 18), [("forecast", 4000, 0)])
    evs += _run("b", _ts(9, 0, 1), _ts(11, 0), [("forecast", 7000, 0)])
    evs += _run("c", _ts(15, 0, 3), _ts(15, 5), [("score", 60, 0)])
    now = _ts(16, 0)
    runs = rr.build_runs(evs, now)
    slots = rr.classify_slots(runs, rr.schedule_slots(plist, _ts(5, 0), now), now)
    states = {time.strftime("%H:%M", time.localtime(s["slot"])): s for s in slots}
    assert states["06:00"]["state"] == "ran" and round(states["06:00"]["late"]) == 2
    assert states["10:20"] == {"slot": _ts(10, 20), "state": "skipped_overlap", "run": "b"}
    assert states["12:00"]["state"] == "missed"
    assert states["15:00"]["state"] == "ran"


def test_future_slots_excluded(tmp_path):
    plist = _plist(tmp_path, [(6, 0), (21, 0)])
    assert rr.schedule_slots(plist, _ts(5, 0), _ts(10, 0)) == [_ts(6, 0)]


def test_missing_plist_gives_no_slots(tmp_path):
    assert rr.schedule_slots(tmp_path / "nope.plist", 0, 10**10) == []


def test_load_events_skips_old_and_bad_lines(tmp_path):
    now = time.time()
    day = time.strftime("%Y-%m-%d", time.localtime(now))
    lines = [json.dumps({"t": now - 10, "run": "r", "ev": "run_start"}), "not json",
             json.dumps({"t": 5, "run": "old", "ev": "run_start"})]
    (tmp_path / f"metrics-{day}.jsonl").write_text("\n".join(lines))
    evs = rr.load_events(tmp_path, now - 3600)
    assert [e["run"] for e in evs] == ["r"]


def test_cmd_runs_end_to_end(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("BAROGRAM_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(rr, "PLIST", _plist(tmp_path, [(0, 0)]))
    now = time.time()
    evs = _run("r1", now - 600, now - 300, [("score", 100, 0), ("forecast", 150, 0)])
    evs.append({"t": now - 400, "run": "r1", "ev": "model", "step": "forecast", "name": "analog",
                "secs": 12.0, "rows": 5, "status": "ok", "hist_secs": 1.0})
    day = time.strftime("%Y-%m-%d", time.localtime(now))
    (tmp_path / f"metrics-{day}.jsonl").write_text("\n".join(json.dumps(e) for e in evs))
    rr.cmd_runs(SimpleNamespace(days=1, run=None, format="table"))
    out = capsys.readouterr().out
    assert "r1" in out and "forecast" in out
    rr.cmd_runs(SimpleNamespace(days=1, run="r1", format="table"))
    assert "analog" in capsys.readouterr().out
    rr.cmd_runs(SimpleNamespace(days=1, run=None, format="json"))
    assert "runs" in json.loads(capsys.readouterr().out)


def test_cmd_runs_empty(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("BAROGRAM_LOG_DIR", str(tmp_path))
    rr.cmd_runs(SimpleNamespace(days=1, run=None, format="table"))
    assert "no runs" in capsys.readouterr().out
