import pytest

import db
from tests.conftest import make_output_db

_ISSUED = 1_700_000_000


_seq = iter(range(1, 10_000))


def _insert(conn, model_id, model, member_id, variable, lead, *, value=20.0):
    issued = _ISSUED + next(_seq) * 10_800
    cur = conn.execute(
        """
        insert into forecasts
            (model_id, model, member_id, issued_at, valid_at, lead_hours, variable, value)
        values (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (model_id, model, member_id, issued, issued + lead * 3600, lead, variable, value),
    )
    return cur.lastrowid


def _score(conn, fid, error):
    db.update_scored_forecasts(conn, [{
        "id": fid, "observed": 20.0 - error, "error": error, "mae": abs(error),
        "scored_at": _ISSUED + 99999,
    }])


def _assert_matches_scan(conn):
    fast = [dict(r) for r in db.score_summary(conn)]
    scan = [dict(r) for r in db._score_summary_scan(conn)]
    assert len(fast) == len(scan)
    for f, s in zip(fast, scan):
        assert f.keys() == s.keys()
        for k in f:
            if isinstance(s[k], float):
                assert f[k] == pytest.approx(s[k])
            else:
                assert f[k] == s[k]


def _seed(conn):
    ids = [
        _insert(conn, 1, "persistence", 0, "temperature", 6),
        _insert(conn, 1, "persistence", 0, "temperature", 6),
        _insert(conn, 1, "persistence", 0, "dewpoint", 6),
        _insert(conn, 100, "barogram_ensemble", 0, "temperature", 12),
        _insert(conn, 100, "barogram_ensemble", 0, "temperature", 12),
    ]
    for fid, err in zip(ids, (1.5, -2.5, 0.5, 3.0, -1.0)):
        _score(conn, fid, err)
    return ids


def test_rollup_matches_a_direct_scan_after_scoring():
    conn = make_output_db()
    _seed(conn)
    _insert(conn, 1, "persistence", 0, "pressure", 6)  # unscored: must not count

    _assert_matches_scan(conn)
    assert len(db.score_summary(conn)) == 3


def test_rollup_matches_after_a_rescore_nulls_scored_rows():
    conn = make_output_db()
    ids = _seed(conn)

    conn.execute(
        "update forecasts set scored_at = null, observed = null, error = null, mae = null "
        "where id in (?, ?)", (ids[0], ids[3]))

    _assert_matches_scan(conn)


def test_rollup_drops_a_group_whose_last_row_is_unscored():
    conn = make_output_db()
    ids = _seed(conn)

    conn.execute(
        "update forecasts set scored_at = null, observed = null, error = null, mae = null "
        "where id = ?", (ids[2],))

    assert not any(r["variable"] == "dewpoint" for r in db.score_summary(conn))
    _assert_matches_scan(conn)


def test_rollup_matches_after_a_delete():
    conn = make_output_db()
    ids = _seed(conn)

    conn.execute("delete from forecasts where id = ?", (ids[1],))

    _assert_matches_scan(conn)


def test_rollup_ignores_prune_style_updates():
    conn = make_output_db()
    ids = _seed(conn)
    before = [tuple(r) for r in conn.execute("select * from score_rollup order by 1,2,3,4")]

    conn.execute("update forecasts set value = null, observed = null where id = ?", (ids[0],))

    after = [tuple(r) for r in conn.execute("select * from score_rollup order by 1,2,3,4")]
    assert after == before


def test_migration_backfills_rows_scored_before_it_ran():
    conn = make_output_db()
    ids = _seed(conn)
    conn.execute("drop trigger score_rollup_add_new")
    conn.execute("drop trigger score_rollup_remove_old")
    conn.execute("drop trigger score_rollup_remove_deleted")
    conn.execute("drop table score_rollup")
    conn.execute("delete from applied_migrations where filename = '076_score_rollup.sql'")

    db.run_migrations(conn, __import__("pathlib").Path(db.__file__).parent / "migrations")

    _assert_matches_scan(conn)
