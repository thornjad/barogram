# signatures: specialists that abstain unless a rare pattern shows in the Tempest data, and
# when one fires state confidence from their own matches and their own spread (see
# docs/031_signatures.md and docs/confidence.md "Own-evidence models"). Temperature only.
#
# members:
#   1  night_rebound_adv   temperature climbed 1.5C or more off the overnight low while pressure
#                           fell 1 hPa or more over 3h (warm advection): forecasts the mean
#                           change that followed on past nights with the same signature
#   2  night_rebound_mix   the same climb with pressure steady or rising (mixing, not advection)

import bisect
import datetime as dt

import db
import models._confidence as _confidence
from models._climo_weights import LEAD_HOURS
from models._signatures import kernel_matches
from models._utils import _sector

MODEL_ID = 31
MODEL_NAME = "signatures"
NEEDS_CONN_IN = True
NEEDS_WEIGHTS = True
NEEDS_ALL_OBS = True
NEEDS_MATCH_HISTORY = True

_VARIABLE = "temperature"
_COL = "air_temp"

_NIGHT_END_HOUR = 6          # fires only on runs issued before 06:00 local, before sunrise heating
_SOLAR_FLOOR_W = 5.0
_REBOUND_C = 1.5             # climb off the lowest temperature of the last 7h that counts as a rebound
_REBOUND_WINDOW_SEC = 7 * 3600
_MIN_WINDOW_OBS = 24         # of about 84 at the 5 minute cadence
_ADVECTION_DP_HPA = -1.0     # 3h pressure change at or below this: advection, above: mixing
_LOOKUP_SEC = 900
_MIN_NIGHTS = 3              # distinct nights behind a (group, lead) mean before it forecasts
_TRAIN_HOURS = range(0, _NIGHT_END_HOUR)

# one unit of distance per feature, for this model's own matches
_SCALES = {"reb": 1.5, "dP3": 1.5, "dep": 2.0, "dT3": 1.5}

_MEMBERS = {1: "night_rebound_adv", 2: "night_rebound_mix"}
_GROUP_OF_MEMBER = {1: "adv", 2: "mix"}


class _Series:
    def __init__(self, all_obs):
        self.rows = sorted(all_obs, key=lambda r: r["timestamp"])
        self.ts = [r["timestamp"] for r in self.rows]

    def near(self, t, win=_LOOKUP_SEC):
        i = bisect.bisect_left(self.ts, t)
        best = None
        for j in (i - 1, i):
            if 0 <= j < len(self.ts) and abs(self.ts[j] - t) <= win and (
                    best is None or abs(self.ts[j] - t) < abs(self.ts[best] - t)):
                best = j
        return self.rows[best] if best is not None else None

    def features(self, t):
        now, past = self.near(t), self.near(t - 3 * 3600)
        if now is None or past is None:
            return None
        if None in (now["air_temp"], now["dew_point"], now["station_pressure"],
                    past["air_temp"], past["station_pressure"]):
            return None
        lo = bisect.bisect_left(self.ts, t - _REBOUND_WINDOW_SEC)
        hi = bisect.bisect_right(self.ts, t)
        temps = [r["air_temp"] for r in self.rows[lo:hi] if r["air_temp"] is not None]
        if len(temps) < _MIN_WINDOW_OBS:
            return None
        return {"timestamp": t, "T": now["air_temp"], "reb": now["air_temp"] - min(temps),
                "dep": now["air_temp"] - now["dew_point"],
                "dT3": now["air_temp"] - past["air_temp"],
                "dP3": now["station_pressure"] - past["station_pressure"]}


def _group(f):
    """'adv' or 'mix' when the rebound signature is present in features f, else None."""
    if f is None or f["reb"] < _REBOUND_C:
        return None
    return "adv" if f["dP3"] <= _ADVECTION_DP_HPA else "mix"


def _is_night_run(obs):
    sr = obs.get("solar_radiation")
    return dt.datetime.fromtimestamp(obs["timestamp"]).hour < _NIGHT_END_HOUR and (
        sr is None or sr <= _SOLAR_FLOOR_W)


def _day_starts(series, before_ts):
    first = dt.datetime.fromtimestamp(series.ts[0]).replace(hour=0, minute=0, second=0, microsecond=0)
    d = first
    out = []
    while d.timestamp() < before_ts:
        out.append(d)
        d += dt.timedelta(days=1)
    return out


def _conditionals(series, before_ts):
    """Mean change at each lead after past nights showing the signature, per (group, lead), with
    at least _MIN_NIGHTS distinct nights behind it."""
    accum: dict[tuple[str, int], dict] = {}
    for day in _day_starts(series, before_ts):
        for hour in _TRAIN_HOURS:
            t = int((day + dt.timedelta(hours=hour)).timestamp())
            f = series.features(t)
            group = _group(f)
            if group is None:
                continue
            for lead in LEAD_HOURS:
                fut = series.near(t + lead * 3600)
                if fut is not None and fut["air_temp"] is not None:
                    accum.setdefault((group, lead), {}).setdefault(day.toordinal(), []).append(
                        fut["air_temp"] - f["T"])
    out = {}
    for key, by_night in accum.items():
        if len(by_night) >= _MIN_NIGHTS:
            # one value per night so a long rebound night doesn't outweigh a short one
            out[key] = sum(sum(v) / len(v) for v in by_night.values()) / len(by_night)
    return out


def _own_matches(series, live, before_ts):
    """This model's own match list: one snapshot per past day at the live clock time, similarity
    from the small rebound feature set instead of the shared 30-feature fingerprint."""
    live_dt = dt.datetime.fromtimestamp(live["timestamp"])
    secs = live_dt.hour * 3600 + live_dt.minute * 60
    live_day = live_dt.replace(hour=0, minute=0, second=0, microsecond=0).toordinal()
    candidates = []
    for day in _day_starts(series, before_ts):
        if day.toordinal() >= live_day:
            continue
        f = series.features(int(day.timestamp()) + secs)
        if f is not None:
            candidates.append(f)
    return kernel_matches(live, candidates, _SCALES)


def run(obs, issued_at, *, conn_in, weights=None, all_obs=None,
        member_history=None, default_matches=None):
    if all_obs is None:
        all_obs = db.tempest_obs_in_range(conn_in, 0, issued_at)
    series = _Series(all_obs)
    live = series.features(obs["timestamp"]) if series.ts and _is_night_run(obs) else None
    live_group = _group(live)

    conds, confidence_cache = {}, {}
    if live_group is not None:
        conds = _conditionals(series, obs["timestamp"])
        own = _own_matches(series, live, obs["timestamp"])
        own_spread = _confidence.own_spread(conn_in, own)
        for lead in LEAD_HOURS:
            confidence_cache[lead] = _confidence.member_confidences(
                member_history, default_matches, list(_MEMBERS), _VARIABLE, lead,
                matched_ts_by_mid={mid: own for mid in _MEMBERS}, spread=own_spread)

    rows = []
    for lead in LEAD_HOURS:
        valid_at = obs["timestamp"] + lead * 3600
        pairs, confidences = [], {}
        for mid, group in _GROUP_OF_MEMBER.items():
            value = None
            confidence = None
            if group == live_group and obs[_COL] is not None:
                delta = conds.get((group, lead))
                if delta is not None:
                    value = obs[_COL] + delta
                    confidence = confidence_cache[lead][mid]
                    pairs.append((mid, value))
                    confidences[mid] = confidence
            rows.append({"model_id": MODEL_ID, "model": MODEL_NAME, "member_id": mid,
                         "issued_at": issued_at, "valid_at": valid_at, "lead_hours": lead,
                         "variable": _VARIABLE, "value": value, "confidence": confidence})
        mean, group_confidence = None, None
        if pairs:
            member_weights = {mid: (weights or {}).get((mid, _VARIABLE, lead, _sector(valid_at)))
                              for mid, _ in pairs}
            mean, group_confidence = _confidence.combine_pattern(pairs, member_weights, confidences)
        rows.append({"model_id": MODEL_ID, "model": MODEL_NAME, "member_id": 0,
                     "issued_at": issued_at, "valid_at": valid_at, "lead_hours": lead,
                     "variable": _VARIABLE, "value": mean, "spread": None,
                     "confidence": group_confidence})
    return rows
