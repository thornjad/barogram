import math
import sqlite3

import models._confidence as confidence
from models import ensemble
from models._confidence import Conf

_DAY = 86400
_HOUR = 3600
_NOW = 20_000_000 - 20_000_000 % _DAY + 12 * _HOUR


def _row(variable, lead, issued, mae):
    return {"variable": variable, "lead_hours": lead, "issued_at": issued, "mae": mae}


def _usual(variable="temperature", lead=1, mae=1.0, days=10):
    """Enough old history that the cell has a yardstick (usual error `mae`)."""
    return [_row(variable, lead, _NOW - (30 + d) * _DAY, mae) for d in range(days)]


def _recent(variable, lead, hours_ago, mae):
    """A realized row: valid `hours_ago` before now, issued `lead` hours earlier."""
    return _row(variable, lead, _NOW - int(hours_ago * _HOUR) - lead * _HOUR, mae)


# --- CellHistory.recent_index ---

def test_typical_recent_error_reads_one():
    hist = confidence.CellHistory(_usual() + [_recent("temperature", 1, 1, 1.0), _recent("temperature", 1, 2, 1.0)])
    assert math.isclose(hist.recent_index("temperature", _NOW), 1.0)


def test_hot_hand_below_one_and_cold_hand_above_one():
    hot = confidence.CellHistory(_usual() + [_recent("temperature", 1, 1, 0.2), _recent("temperature", 1, 2, 0.2)])
    cold = confidence.CellHistory(_usual() + [_recent("temperature", 1, 1, 3.0), _recent("temperature", 1, 2, 3.0)])
    assert hot.recent_index("temperature", _NOW) < 0.5
    assert cold.recent_index("temperature", _NOW) > 2.0


def test_newer_errors_count_more():
    hist = confidence.CellHistory(_usual() + [_recent("temperature", 1, 1, 0.0), _recent("temperature", 1, 10, 2.0)])
    r = hist.recent_index("temperature", _NOW)
    w_new, w_old = math.exp(-1 / confidence._RECENT_TAU_H), math.exp(-10 / confidence._RECENT_TAU_H)
    assert math.isclose(r, w_old * 2.0 / (w_new + w_old))


def test_fewer_than_two_realized_rows_is_unknown():
    assert confidence.CellHistory(_usual() + [_recent("temperature", 1, 1, 0.2)]).recent_index("temperature", _NOW) is None
    assert confidence.CellHistory(_usual()).recent_index("temperature", _NOW) is None


def test_rows_not_yet_valid_or_too_old_are_ignored():
    future = _row("temperature", 6, _NOW - 2 * _HOUR, 9.0)           # valid in 4 h
    old = _recent("temperature", 2, 13, 9.0)                          # valid 13 h ago
    hist = confidence.CellHistory(_usual(lead=6) + _usual(lead=2) + _usual() + [
        future, old, _recent("temperature", 1, 1, 1.0), _recent("temperature", 1, 2, 1.0)])
    assert math.isclose(hist.recent_index("temperature", _NOW), 1.0)


def test_a_cell_without_enough_history_has_no_yardstick():
    short = _usual(days=confidence._MIN_HISTORY_DAYS - 2)
    hist = confidence.CellHistory(short + [_recent("temperature", 1, 1, 0.2), _recent("temperature", 1, 2, 0.2)])
    assert hist.recent_index("temperature", _NOW) is None


def test_other_variables_are_ignored():
    hist = confidence.CellHistory(_usual("pressure") + [_recent("pressure", 1, 1, 0.1), _recent("pressure", 1, 2, 0.1)])
    assert hist.recent_index("temperature", _NOW) is None


def test_filled_rows_never_count():
    hist = confidence.CellHistory(_usual() + [_recent("temperature", 1, 1, 1.0), _recent("temperature", 1, 2, 1.0)])
    hist.add_filled("temperature", 1, __import__("numpy").array([_NOW - 2 * _HOUR]), __import__("numpy").array([0.0]))
    assert math.isclose(hist.recent_index("temperature", _NOW), 1.0)


# --- lift_confidence / unlift_confidence ---

def test_lift_is_neutral_without_recent_skill_or_at_long_lead():
    assert confidence.lift_confidence(0.3, None, 1.0) == 0.3
    assert confidence.lift_confidence(0.3, 0.1, confidence.recent_taper(8)) == 0.3
    assert confidence.recent_taper(8) == 0.0 and confidence.recent_taper(30) == 0.0


def test_hot_hand_lifts_and_cold_hand_lowers():
    taper = confidence.recent_taper(1)
    assert confidence.lift_confidence(0.01, 0.2, taper) > 0.1
    assert confidence.lift_confidence(0.8, 4.0, taper) < 0.8


def test_lifted_confidence_stays_below_one():
    assert confidence.lift_confidence(0.9999, 0.0, 1.0) < 1.0


def test_unlift_undoes_lift():
    for c, r, taper in ((0.0, 0.3, 0.875), (0.4, 2.5, 0.5), (0.97, 0.0, 1.0)):
        assert math.isclose(confidence.unlift_confidence(confidence.lift_confidence(c, r, taper), r, taper), c, abs_tol=1e-12)
    assert confidence.unlift_confidence(0.3, None, 0.9) == 0.3


def test_confidence_for_cell_lifts_only_when_run_time_is_set():
    history = _usual() + [_recent("temperature", 1, 1, 0.1), _recent("temperature", 1, 2, 0.1)]
    plain = confidence.confidence_for_cell(history, "temperature", 1, [])
    assert plain == 0.0
    confidence.set_run_time(_NOW)
    lifted = confidence.confidence_for_cell(history, "temperature", 1, [])
    assert lifted > 0.1
    assert confidence.confidence_for_cell(history, "temperature", 12, []) == 0.0   # past the taper


# --- Conf, member_confidences, combine_pattern ---

def test_conf_is_a_float_that_sqlite_stores_as_real():
    c = Conf(0.4, 0.8, 0.5, 0.3)
    assert isinstance(c, float) and c == 0.4 and c.base == 0.3
    db = sqlite3.connect(":memory:")
    db.execute("create table t (x real)")
    db.execute("insert into t values (?)", (c,))
    assert db.execute("select x, typeof(x) from t").fetchone() == (0.4, "real")
    assert not isinstance(c + 0.0, Conf)


def test_member_confidences_returns_conf_or_plain_floats():
    history = _usual() + [_recent("temperature", 1, 1, 0.1), _recent("temperature", 1, 2, 0.1)]
    confidence.set_run_time(_NOW)
    got = confidence.member_confidences({1: history}, [], [1], "temperature", 1)[1]
    assert isinstance(got, Conf) and got.recent is not None and got.base == 0.0 and got > 0
    plain = confidence.member_confidences({1: history}, [], [1], "temperature", 1, recent_in_blend=False)[1]
    assert type(plain) is float and plain == got


def _blend(confidences, values=None):
    values = values or {1: 10.0, 2: 20.0, 3: 30.0, 4: 40.0}
    pairs = list(values.items())
    return confidence.combine_pattern(pairs, {m: 1.0 for m in values}, confidences)[0]


def test_blend_is_unchanged_without_recent_skill():
    plain = {m: 0.5 for m in range(1, 5)}
    assert _blend(plain) == _blend({m: Conf(0.5) for m in plain})


def test_a_hot_member_gains_influence_and_a_cold_one_loses_it():
    base = _blend({m: 0.5 for m in range(1, 5)})
    conf = {1: Conf(0.5, 0.2, 1.0), 2: Conf(0.5, 1.0, 1.0), 3: Conf(0.5, 1.0, 1.0), 4: Conf(0.5, 3.0, 1.0)}
    assert _blend(conf) < base     # the low member (10) is hot and the high one (40) is cold


def test_the_taper_scales_the_effect_to_nothing():
    conf = {1: Conf(0.5, 0.2, 0.0), 2: Conf(0.5, 1.0, 0.0), 3: Conf(0.5, 1.0, 0.0), 4: Conf(0.5, 3.0, 0.0)}
    assert math.isclose(_blend(conf), _blend({m: 0.5 for m in range(1, 5)}))


def test_too_few_peers_leaves_the_blend_unchanged():
    conf = {1: Conf(0.5, 0.2, 1.0), 2: Conf(0.5, 3.0, 1.0), 3: 0.5, 4: 0.5}
    assert math.isclose(_blend(conf), _blend({m: 0.5 for m in range(1, 5)}))


def test_the_blend_uses_the_confidence_before_the_lift():
    # lifted values differ, bases are equal: the blend must see equal bases
    conf = {m: Conf(0.9, 1.0, 1.0, 0.5) for m in range(1, 5)}
    assert math.isclose(_blend(conf), _blend({m: 0.5 for m in range(1, 5)}))


def test_a_member_at_the_floor_can_still_move():
    conf = {1: Conf(0.0, 0.2, 1.0), 2: Conf(0.0, 1.0, 1.0), 3: Conf(0.0, 1.0, 1.0), 4: Conf(0.0, 3.0, 1.0)}
    assert _blend(conf) < _blend({m: 0.0 for m in range(1, 5)})


# --- ensemble.blend_cells ---

def _inputs(conf):
    return [{"model_id": m, "variable": "temperature", "lead_hours": 1, "value": 10.0 * m,
             "valid_at": _NOW, "confidence": conf} for m in range(1, 5)]


def test_ensemble_blend_cells_reweights_only_when_given_recent_skill():
    from models._utils import _sector
    weights = {(m, "temperature", 1, _sector(_NOW)): 1.0 for m in range(1, 5)}
    rs = {1: 0.2, 2: 1.0, 3: 1.0, 4: 3.0}
    base = ensemble.blend_cells(_inputs(0.5), weights)[("temperature", 1)]["mean"]
    same = ensemble.blend_cells(_inputs(0.5), weights, recent=lambda m, v, l: (None, 0.0))[("temperature", 1)]["mean"]
    moved = ensemble.blend_cells(_inputs(0.5), weights, recent=lambda m, v, l: (rs[m], 1.0))[("temperature", 1)]["mean"]
    assert same == base and moved < base


def test_ensemble_blend_uses_the_unlifted_input():
    from models._utils import _sector
    weights = {(m, "temperature", 1, _sector(_NOW)): 1.0 for m in range(1, 5)}
    rs = {1: 0.2, 2: 1.0, 3: 1.0, 4: 3.0}
    lifted = {m: confidence.lift_confidence(0.5, rs[m], 1.0) for m in rs}
    rows = [{**r, "confidence": lifted[r["model_id"]]} for r in _inputs(0.5)]
    got = ensemble.blend_cells(rows, weights, recent=lambda m, v, l: (rs[m], 1.0))[("temperature", 1)]["mean"]
    expect = _blend({m: Conf(0.5, rs[m], 1.0) for m in rs})
    assert math.isclose(got, expect)
