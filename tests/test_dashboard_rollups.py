import pathlib

import pytest

import db
from tests.conftest import make_output_db

_ISSUED = 1_700_000_000
_seq = iter(range(1, 10_000))


def _insert(conn, model_id, model, member_id, variable, lead, *, step=10_800):
    issued = _ISSUED + next(_seq) * step
    return conn.execute(
        """
        insert into forecasts
            (model_id, model, member_id, issued_at, valid_at, lead_hours, variable, value)
        values (?, ?, ?, ?, ?, ?, ?, 20.0)
        """,
        (model_id, model, member_id, issued, issued + lead * 3600, lead, variable),
    ).lastrowid


def _score(conn, fid, error):
    db.update_scored_forecasts(conn, [{
        "id": fid, "observed": 20.0 - error, "error": error, "mae": abs(error),
        "scored_at": _ISSUED + 99999,
    }])


def _seed(conn):
    ids = []
    for i in range(40):
        ids.append(_insert(conn, 1 + i % 2, "persistence" if i % 2 == 0 else "climatological_mean",
                           0, "temperature" if i % 3 else "dewpoint", 6 + i % 3))
    ids.append(_insert(conn, 1, "persistence", 3, "temperature", 6))  # non-zero member
    for i, fid in enumerate(ids):
        _score(conn, fid, (i % 7) - 3.0)
    _insert(conn, 1, "persistence", 0, "pressure", 6)  # unscored
    return ids


def _norm(rows):
    out = []
    for r in rows:
        d = {k: v for k, v in dict(r).items() if k != "since_epoch"}
        out.append({k: (pytest.approx(v) if isinstance(v, float) else v) for k, v in d.items()})
    return out


def _assert_all_match(conn):
    assert _norm(db.diurnal_errors(conn)) == _norm(db._diurnal_errors_scan(conn))
    epochs = [0, (_ISSUED // 86400 + 1) * 86400, (_ISSUED // 86400 + 3) * 86400]
    fast, scan = db.accuracy_windows(conn, epochs), db._accuracy_windows_scan(conn, epochs)
    key = lambda r: (r["model_id"], r["variable"], r["lead_hours"])
    for e in epochs:
        assert _norm(sorted(fast[e], key=key)) == _norm(sorted(scan[e], key=key))
    cutoffs = [0, _ISSUED + 5 * 10_800, _ISSUED + 25 * 10_800 + 1]
    assert db.accuracy_run_count_multi(conn, cutoffs) == db._accuracy_run_count_multi_scan(conn, cutoffs)


def test_rollups_match_scans_after_scoring():
    conn = make_output_db()
    _seed(conn)
    _assert_all_match(conn)
    assert len(db.diurnal_errors(conn)) > 0


def test_rollups_match_after_rescore_and_delete():
    conn = make_output_db()
    ids = _seed(conn)
    conn.execute("update forecasts set scored_at = null, error = null, mae = null, observed = null"
                 " where id in (?, ?, ?)", tuple(ids[:3]))
    conn.execute("delete from forecasts where id in (?, ?)", (ids[10], ids[11]))
    _assert_all_match(conn)
    _score(conn, ids[0], 2.0)
    _assert_all_match(conn)


def test_rollups_ignore_prune_style_updates():
    conn = make_output_db()
    ids = _seed(conn)
    before = [tuple(r) for r in conn.execute("select * from score_rollup_hour order by 1,2,3")]
    conn.execute("update forecasts set value = null, observed = null where id = ?", (ids[0],))
    assert [tuple(r) for r in conn.execute("select * from score_rollup_hour order by 1,2,3")] == before


def test_migration_backfills_rows_scored_before_it_ran():
    conn = make_output_db()
    _seed(conn)
    for t in conn.execute("select name from sqlite_master where type = 'trigger' and"
                          " (name like 'score_rollup_day%' or name like 'score_rollup_hour%'"
                          " or name like 'scored_runs%')").fetchall():
        conn.execute(f"drop trigger {t['name']}")
    for tbl in ("score_rollup_day", "score_rollup_hour", "scored_runs"):
        conn.execute(f"drop table {tbl}")
    conn.execute("delete from applied_migrations where filename = '079_dashboard_rollups.sql'")

    db.run_migrations(conn, pathlib.Path(db.__file__).parent / "migrations")

    _assert_all_match(conn)
