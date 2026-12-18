import dashboard
from tests.conftest import make_output_db

NOW = 1_700_000_000


def _conn(rows):
    conn = make_output_db()
    conn.executemany(
        "insert into forecasts (model_id, model, member_id, issued_at, valid_at, lead_hours, variable)"
        " values (?, ?, 0, ?, ?, 1, 'temperature')",
        [(m, n, t, t + 3600) for m, n, t in rows],
    )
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
