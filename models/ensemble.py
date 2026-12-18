# barogram_ensemble: meta-ensemble combining member_id=0 from all base models.
# base models are discovered dynamically via the models table (type='base')
# so adding a new base model requires no changes here.

import math

import db
import models._confidence as _confidence
import models._self_correction as _self_correction
from models._utils import _sector

MODEL_ID = 100
MODEL_NAME = "barogram_ensemble"
MODEL_TYPE = "ensemble"
NEEDS_CONN_OUT = True
READS_RUN_ROWS = True  # reads this run's base-model rows from the db, so barogram.py flushes pending inserts first
NEEDS_WEIGHTS = True
NEEDS_MATCH_HISTORY = True

# the ensemble's own self-correction member, formerly the separate model 101
# (ensemble_bias_correction). inside this model a member id is the contributing
# model's id, so 101 is simply the id this member already had.
_SELF_CORRECTION_MEMBER = 101


def _blend_confidence(stored, recent, taper):
    """A base model's stored (already lifted) confidence, carrying its recent skill and the
    confidence before the lift into the blend."""
    return _confidence.Conf(stored, recent, taper, _confidence.unlift_confidence(stored, recent, taper))


def blend_cells(inputs: list, weights: dict | None = None, recent=None) -> dict:
    """Group ensemble_inputs rows by (variable, lead_hours) and compute the
    weighted, confidence-adjusted blend each cell would produce.

    Returns {(variable, lead_hours): {"valid_at", "model_values", "mean",
    "confidence"}}; model_values is {model_id: (value, valid_at, confidence)}.

    recent, when given, is a callable (model_id, variable, lead_hours) -> (R, taper) for
    how that base model has done lately (see _confidence.recent_state). Its confidence
    then carries that into the blend, which scales each model's influence by how it is
    doing against its peers. The stored confidence is unchanged (each base model's own
    member 0 confidence already includes recent skill).

    Pulled out of run() so the blend math lives in one place.
    """
    cells: dict = {}
    for row in inputs:
        if row["value"] is None:
            continue
        key = (row["variable"], row["lead_hours"])
        cells.setdefault(key, {})[row["model_id"]] = (row["value"], row["valid_at"], row["confidence"])

    blended = {}
    for (variable, lead_hours), model_values in cells.items():
        if not model_values:
            continue

        cell_valid_at = next(iter(model_values.values()))[1]
        sector = _sector(cell_valid_at)
        valid_pairs = [(mid, v) for mid, (v, _, _) in model_values.items()]
        member_weights = {
            mid: (weights.get((mid, variable, lead_hours, sector)) if weights else None)
            for mid in model_values
        }
        confidences = {mid: c for mid, (_, _, c) in model_values.items()}
        if recent is not None:
            confidences = {
                mid: c if c is None else _blend_confidence(c, *recent(mid, variable, lead_hours))
                for mid, c in confidences.items()
            }
        mean, group_confidence = _confidence.combine_pattern(valid_pairs, member_weights, confidences)

        blended[(variable, lead_hours)] = {
            "valid_at": cell_valid_at,
            "model_values": model_values,
            "mean": mean,
            "confidence": group_confidence,
        }
    return blended


def run(obs, issued_at: int, *, conn_out, weights=None, member_history=None,
        default_matches=None) -> list[dict]:
    """Combine member_id=0 forecasts from all base models into one ensemble.

    Each contributing base model becomes one member of this ensemble. weights
    is a dict keyed by (member_id, variable, lead_hours, sector); sector is
    derived from valid_at hour. Absent keys fall back to equal weighting.
    Produces one member row per base model plus a member_id=0 row (weighted,
    confidence-adjusted mean + spread) per (variable, lead_hours). Confidence
    of the base-model members comes straight from ensemble_inputs, since each
    base model's own member_id=0 row already carries its own confidence.
    member_id=0 here is the raw blend; the ensemble's self-correction member
    (101) is added alongside it, from the raw blend, and sc_blend.apply folds it
    into the final member 0 the same way it does for every base model.
    """
    db.sync_ensemble_members(conn_out)

    inputs = db.ensemble_inputs(conn_out, issued_at)
    if not inputs:
        return []

    blended = blend_cells(inputs, weights, recent=lambda mid, variable, lead: _confidence.recent_state(
        (member_history or {}).get(mid, []), variable, lead))

    rows = []
    for (variable, lead_hours), cell in blended.items():
        model_values = cell["model_values"]

        # one member row per contributing base model (member_id == base model_id)
        for model_id, (value, valid_at, confidence) in model_values.items():
            rows.append({
                "model_id": MODEL_ID,
                "model": MODEL_NAME,
                "member_id": model_id,
                "issued_at": issued_at,
                "valid_at": valid_at,
                "lead_hours": lead_hours,
                "variable": variable,
                "value": value,
                "confidence": confidence,
            })

        mean = cell["mean"]
        vals = [v for v, _, _ in model_values.values()]
        spread = math.sqrt(sum((v - mean) ** 2 for v in vals) / len(vals))

        rows.append({
            "model_id": MODEL_ID,
            "model": MODEL_NAME,
            "member_id": 0,
            "issued_at": issued_at,
            "valid_at": cell["valid_at"],
            "lead_hours": lead_hours,
            "variable": variable,
            "value": mean,
            "spread": spread,
            "confidence": cell["confidence"],
        })

        corrected = _self_correction.corrected_value(
            conn_out, MODEL_ID, variable, lead_hours, mean, issued_at
        )
        rows.append({
            "model_id": MODEL_ID,
            "model": MODEL_NAME,
            "member_id": _SELF_CORRECTION_MEMBER,
            "issued_at": issued_at,
            "valid_at": cell["valid_at"],
            "lead_hours": lead_hours,
            "variable": variable,
            "value": corrected,
            "confidence": _confidence.member_confidences(
                member_history, default_matches, [_SELF_CORRECTION_MEMBER], variable, lead_hours
            )[_SELF_CORRECTION_MEMBER],
        })

    return rows
