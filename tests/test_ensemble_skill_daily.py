"""db.ensemble_skill_daily: 11:00 Central daily snapshots, trailing-window pooling."""
import datetime
from zoneinfo import ZoneInfo

import db
from tests.conftest import make_output_db

_CT = ZoneInfo("America/Chicago")


def _epoch(y, m, d, h):
    return int(datetime.datetime(y, m, d, h, tzinfo=_CT).timestamp())


def _seed(conn, issued_at, model_id, mae, variable="temperature"):
    conn.execute(
        "insert into forecasts (model_id, model, member_id, issued_at, valid_at, lead_hours,"
        " variable, value, mae, scored_at) values (?, 'm', 0, ?, ?, 1, ?, 1.0, ?, ?)",
        (model_id, issued_at, issued_at + 3600, variable, mae, issued_at + 7200),
    )


def test_window_pools_and_snapshot_cutoff():
    conn = make_output_db()
    # climo mae 2.0, ensemble mae 1.0 -> 50% skill, one run per day at 10:00 CT
    for day in range(1, 6):
        t = _epoch(2026, 1, day, 10)
        _seed(conn, t, 2, 2.0)
        _seed(conn, t, 100, 1.0)
    # run after the 11:00 snapshot on Jan 5 belongs to Jan 6 -> excluded when now is Jan 5 12:00
    t = _epoch(2026, 1, 5, 12)
    _seed(conn, t, 2, 2.0)
    _seed(conn, t, 100, 2.0)
    out = db.ensemble_skill_daily(conn, _epoch(2026, 1, 5, 12), windows=(3,), key_leads=(1,))
    assert out["days"][0] == "2026-01-01" and out["days"][-1] == "2026-01-05"
    s = out["series"][3]
    assert s[:2] == [None, None]  # window not yet full
    assert s[2:] == [50.0, 50.0, 50.0]


def test_before_snapshot_uses_yesterday():
    conn = make_output_db()
    for day in (1, 2):
        t = _epoch(2026, 1, day, 10)
        _seed(conn, t, 2, 2.0)
        _seed(conn, t, 100, 1.0)
    out = db.ensemble_skill_daily(conn, _epoch(2026, 1, 2, 10), windows=(1,), key_leads=(1,))
    assert out["days"][-1] == "2026-01-01"


def _seed_pressure_then_stop(conn):
    # climo + ensemble temperature every day (50% skill); ensemble pressure only on day 1
    # (95% skill) while climo keeps forecasting it, like the ensemble after pressure was cut
    for day in range(1, 6):
        t = _epoch(2026, 1, day, 10)
        _seed(conn, t, 2, 2.0)
        _seed(conn, t, 100, 1.0)
        _seed(conn, t, 2, 2.0, "pressure")
    _seed(conn, _epoch(2026, 1, 1, 10), 100, 0.1, "pressure")


def test_pressure_excluded_by_default():
    conn = make_output_db()
    _seed_pressure_then_stop(conn)
    out = db.ensemble_skill_daily(conn, _epoch(2026, 1, 5, 12), windows=(3,), key_leads=(1,))
    assert out["series"][3][2:] == [50.0, 50.0, 50.0]


def test_sparse_pair_does_not_make_series_jump():
    conn = make_output_db()
    _seed_pressure_then_stop(conn)
    out = db.ensemble_skill_daily(
        conn, _epoch(2026, 1, 5, 12), windows=(3,), key_leads=(1,),
        variables=("temperature", "pressure"),
    )
    # day-1 pressure sample (1 of 3 climo samples) is under the coverage floor, so it
    # never inflates the average and nothing changes when it leaves the window
    assert out["series"][3][2:] == [50.0, 50.0, 50.0]
