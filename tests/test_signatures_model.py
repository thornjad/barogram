"""signatures (model 31): night rebound members fire only on the signature, forecast the mean
change that followed past nights with it, and abstain otherwise.

Every synthetic night repeats one temperature profile, so the expected forecast is exact: the
live night's own next hour. Profile (local hour, deg C): low of 10 from 00:00 to 01:00, climb to 12
at 03:00 (a 2 degree rebound off the low), 0.5 per hour to 06:00.
"""
import datetime as dt

import db
import models.signatures as sig
from tests.conftest import make_input_db, make_output_db

_POINTS = [(0, 10.0), (1, 10.0), (3, 12.0), (6, 13.5), (20, 14.0), (24, 10.0)]


def _temp(hour: float) -> float:
    for (h0, t0), (h1, t1) in zip(_POINTS, _POINTS[1:]):
        if h0 <= hour <= h1:
            return t0 + (t1 - t0) * (hour - h0) / (h1 - h0)
    raise ValueError(hour)


def _seed(conn, days: int, pressure_slope: float = -0.5, flat: bool = False, until_hour: int = 3):
    """days of 15-minute obs from Oct 1 local, then the live day through until_hour. Returns
    the live day's timestamp at until_hour."""
    start = dt.datetime(2026, 10, 1)
    live = None
    for d in range(days + 1):
        for minute in range(0, 24 * 60, 15):
            t = start + dt.timedelta(days=d, minutes=minute)
            if d == days and minute > until_hour * 60:
                break
            hour = minute / 60
            temp = 12.0 if flat else _temp(hour)
            pressure = 1012.0 + pressure_slope * ((hour - 20) % 24)
            conn.execute(
                """insert into tempest_obs (station_id, timestamp, air_temp, dew_point, station_pressure,
                   wind_avg) values ('KTEST', ?, ?, ?, ?, 1.0)""",
                (int(t.timestamp()), temp, temp - 3.0, pressure))
            live = t
    return int(live.timestamp())


def _run(conn, live_ts, **kw):
    all_obs = db.tempest_obs_in_range(conn, 0, live_ts)
    obs = dict(all_obs[-1])
    return sig.run(obs, live_ts, conn_in=conn, all_obs=all_obs, **kw)


def _cell(rows, member, lead=1):
    return next(r for r in rows if r["member_id"] == member and r["lead_hours"] == lead)


def test_advection_member_fires_and_forecasts_the_next_hour():
    conn = make_input_db()
    rows = _run(conn, _seed(conn, 10))
    assert _cell(rows, 1)["value"] == __import__("pytest").approx(12.5)
    assert _cell(rows, 2)["value"] is None
    assert _cell(rows, 0)["value"] == __import__("pytest").approx(12.5)


def test_mixing_member_fires_when_pressure_is_not_falling():
    conn = make_input_db()
    rows = _run(conn, _seed(conn, 10, pressure_slope=0.5))
    assert _cell(rows, 2)["value"] == __import__("pytest").approx(12.5)
    assert _cell(rows, 1)["value"] is None


def test_abstains_without_a_rebound():
    conn = make_input_db()
    rows = _run(conn, _seed(conn, 10, flat=True))
    assert all(r["value"] is None for r in rows)
    assert all(r["confidence"] is None for r in rows)


def test_abstains_in_daytime():
    conn = make_input_db()
    rows = _run(conn, _seed(conn, 10, until_hour=12))
    assert all(r["value"] is None for r in rows)


def test_needs_enough_prior_nights():
    conn = make_input_db()
    rows = _run(conn, _seed(conn, 2))
    assert all(r["value"] is None for r in rows)


def test_emits_every_member_at_every_lead():
    conn = make_input_db()
    rows = _run(conn, _seed(conn, 10))
    assert len(rows) == 24 * 3
    assert {r["member_id"] for r in rows} == {0, 1, 2}
    assert {r["variable"] for r in rows} == {"temperature"}


def test_firing_member_states_a_confidence_even_without_history():
    conn = make_input_db()
    rows = _run(conn, _seed(conn, 10))
    assert _cell(rows, 1)["confidence"] == 0.0
    assert _cell(rows, 2)["confidence"] is None


def test_registered_in_a_migrated_output_db():
    conn = make_output_db()
    model = conn.execute("select name, type from models where id = 31").fetchone()
    assert (model["name"], model["type"]) == ("signatures", "base")
    names = {r["member_id"]: r["name"] for r in conn.execute("select * from members where model_id = 31")}
    assert names == {0: None, 1: "night_rebound_adv", 2: "night_rebound_mix"}
