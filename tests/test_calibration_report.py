import sqlite3

import barogram as bg
import db
from tests.test_cmd_forecast_staleness import _FakeConf, _make_output_db_on_disk


def _insert(conn, i, confidence, mae, variable="temperature"):
    conn.execute(
        """
        insert into forecasts (model_id, model, member_id, issued_at, valid_at, lead_hours, variable,
                               value, confidence, observed, error, mae, scored_at)
        values (1, 'persistence', 1, ?, ?, 6, ?, 20.0, ?, 20.0, 0.0, ?, 1)
        """,
        (1000 + i, 1000 + i + 6 * 3600, variable, confidence, mae),
    )


def _run(tmp_path, capsys, rows):
    out = _make_output_db_on_disk(tmp_path)
    conn = db.open_output_db(str(out))
    for i, (confidence, mae, *variable) in enumerate(rows):
        _insert(conn, i, confidence, mae, *variable)
    conn.close()
    return _report(out, "unused")


def _report(out, inp):
    conn = db.open_output_db(str(out))
    try:
        return bg._calibration_report(_FakeConf(inp, out), conn)
    finally:
        conn.close()


def _band(report, label):
    return next(b for b in report["bands"] if b["band"] == label)


def test_report_gives_count_mean_stated_hit_rate_and_mae_per_band(tmp_path, capsys):
    # ten rows stated 0.85; nine landed inside the 1.11 band, one missed by 5
    rows = [(0.85, 0.5)] * 9 + [(0.85, 5.0)]
    b = _band(_run(tmp_path, capsys, rows), "80-90%")
    assert b == {"band": "80-90%", "rows": 10, "mean_stated": 0.85, "hit_rate": 0.9, "mean_mae": 0.95}


def test_pressure_uses_its_own_hit_band(tmp_path, capsys):
    rows = [(0.25, 1.4, "pressure")] * 2 + [(0.25, 1.6, "pressure")] * 2   # 1.5 hPa band
    assert _band(_run(tmp_path, capsys, rows), "20-30%")["hit_rate"] == 0.5


def test_no_rows_with_confidence_gives_no_bands(tmp_path, capsys):
    assert _run(tmp_path, capsys, [])["bands"] == []


def test_table_prints_bands_and_empty_notice(tmp_path, capsys):
    bg._print_insights_table({"generated_at": 0, "n_scored_runs_alltime": 0, "accuracy_window_runs": 10,
                              "calibration": _run(tmp_path, capsys, [(0.85, 0.5)])})
    out = capsys.readouterr().out
    assert "confidence calibration" in out and "80-90%" in out
    bg._print_insights_table({"generated_at": 0, "n_scored_runs_alltime": 0, "accuracy_window_runs": 10,
                              "calibration": {"match_coverage": None, "bands": []}})
    assert "no scored rows" in capsys.readouterr().out


def test_report_counts_match_coverage(tmp_path, monkeypatch):
    out = _make_output_db_on_disk(tmp_path)
    conn = db.open_output_db(str(out))
    _insert(conn, 0, 0.5, 0.5)   # scored run issued at 1000
    conn.close()
    inp = tmp_path / "in.db"
    sqlite3.connect(inp).close()
    monkeypatch.setattr(db, "latest_tempest_obs", lambda c: {"timestamp": 5000})
    # one match near the scored run, one far from it
    monkeypatch.setattr(bg._confidence, "find_default_matches", lambda c, ts: [(1100, 0.9), (900000, 0.5)])
    assert _report(out, inp)["match_coverage"] == {"shared": 2, "covered": 1}


def test_report_coverage_none_without_input_db(tmp_path, capsys):
    assert _run(tmp_path, capsys, [(0.5, 0.5)])["match_coverage"] is None
