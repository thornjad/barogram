import sqlite3

import dashboard

NOW = 1_700_000_000


def _conn(rows):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("create table forecasts (model_id integer, model text, issued_at integer)")
    conn.executemany("insert into forecasts values (?, ?, ?)", rows)
    return conn


def test_retired_model_not_flagged():
    conn = _conn([(100, "barogram_ensemble", NOW), (101, "ensemble_bias_correction", NOW - 30 * 86400)])
    assert dashboard._stale_models(conn, NOW) == []


def test_active_stale_model_still_flagged():
    conn = _conn([(100, "barogram_ensemble", NOW), (5, "pressure_tendency", NOW - 3 * 3600)])
    assert dashboard._stale_models(conn, NOW) == ["pressure_tendency"]


def test_fresh_models_not_flagged():
    conn = _conn([(100, "barogram_ensemble", NOW), (5, "pressure_tendency", NOW - 3600)])
    assert dashboard._stale_models(conn, NOW) == []
