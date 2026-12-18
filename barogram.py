#!/usr/bin/env python3
# barogram — personal weather forecast ensemble
# requires Python 3.11+; no Windows support

import argparse
import datetime
import shutil
import sqlite3
import subprocess
import sys
import time
import traceback
from collections import defaultdict
from pathlib import Path

import config as cfg
import dashboard as dash
import score as scorer
import sc_blend
import db
import fmt
import history_fill
import metrics
import runs_report
import sync as _sync
import models.analog as analog
import models.dewpoint_tendency as dewpoint_tendency
import models.dry_airmass_diurnal as dry_airmass_diurnal
import models.frontal_trigger as frontal_trigger
import models.full_state_analog as full_state_analog
import models.multivariate_trend as multivariate_trend
import models.airmass_diurnal as airmass_diurnal
import models.bogo as bogo
import models.climatological_mean as climatological_mean
import models.climo_deviation as climo_deviation
import models.diurnal_curve as diurnal_curve
import models.diurnal_rate_anomaly as diurnal_rate_anomaly
import models.ensemble as barogram_ensemble
import models.external_corrected as external_corrected
import models.inverse_pressure_transfer as inverse_pressure_transfer
import models.meta_forecast as meta_forecast
import models.moisture_trajectory as moisture_trajectory
import models.signatures as signatures
import models.nws as nws_model
import models.persistence as persistence
import models.pressure_consensus_transfer as pressure_consensus_transfer
import models.pressure_damped_diurnal as pressure_damped_diurnal
import models.pressure_tendency as pressure_tendency
import models.pressure_trajectory as pressure_trajectory
import models.pressure_trend_cascade as pressure_trend_cascade
import models.radiational_cooling as radiational_cooling
import models.regime_stability as regime_stability
import models.solar_ramp as solar_ramp
import models.storm_trajectory as storm_trajectory
import models.surface_signs as surface_signs
import models.synoptic_state_machine as synoptic_state_machine
import models.tempest_forecast as tempest_forecast_model
import models.trend_climo_blend as trend_climo_blend
import models.weighted_climatological_mean as weighted_climatological_mean
import models.wind_veer_detector as wind_veer_detector
import models._confidence as _confidence
import similarity_tune

def _huber(e: float, delta: float) -> float:
    ae = abs(e)
    return 0.5 * e * e if ae <= delta else delta * (ae - 0.5 * delta)


def _mean_huber(errors: list, delta: float) -> float:
    return sum(_huber(e, delta) for e in errors) / len(errors)


_REF_BY_VAR = {
    "temperature": climatological_mean.MODEL_ID,
    "dewpoint":    climatological_mean.MODEL_ID,
    "pressure":    persistence.MODEL_ID,
}
# the "beat this to be trustworthy" baseline, shared by cmd_tune's skill-weight
# scoring (loss vs ref_loss) and confidence's reference_scale table (see
# models/_confidence.py) -- one shared choice per variable, not two
# independently-drifting ideas of what a naive reference forecast is.



_MODELS = [
    persistence,
    climatological_mean,
    weighted_climatological_mean,
    climo_deviation,
    pressure_tendency,
    diurnal_curve,
    airmass_diurnal,
    analog,
    dry_airmass_diurnal,
    full_state_analog,
    multivariate_trend,
    surface_signs,
    synoptic_state_machine,
    bogo,
    pressure_trend_cascade,
    pressure_damped_diurnal,
    wind_veer_detector,
    frontal_trigger,
    dewpoint_tendency,
    solar_ramp,
    regime_stability,
    radiational_cooling,
    diurnal_rate_anomaly,
    storm_trajectory,
    pressure_trajectory,
    moisture_trajectory,
    trend_climo_blend,
    signatures,
    pressure_consensus_transfer,  # reads pressure predictions written above, this run
    inverse_pressure_transfer,    # reads temp/dewpoint predictions written above, this run
    nws_model,
    tempest_forecast_model,
    external_corrected,
    barogram_ensemble,  # must be last of the models that feed the ensemble: reads base model rows from current run
    meta_forecast,  # after the ensemble: reads its rows and the externals' rows, feeds nothing
]

_LOCAL_ENV = Path(__file__).parent / "barogram.local.toml"

# every model anchors valid_at to this obs's timestamp, not to issued_at -- if it's
# this stale, every lead hour's valid_at is off by the same amount and the forecast
# isn't describing current conditions at all
_STALE_OBS_THRESHOLD_SEC = 3600


def _sync_check():
    conf = _sync.load_env(_LOCAL_ENV)
    if conf is None:
        return
    with metrics.span("sync_wait"):
        result = _sync.wait_for_idle(conf)
    if result is False:
        sys.exit("error: syncthing is actively syncing — aborting to avoid write conflict")


def _alert_stale_obs(age_sec: int) -> None:
    message = f"latest Tempest obs is {age_sec / 3600:.1f}h old — forecast aborted"
    print(f"error: {message}", file=sys.stderr)
    notifier = shutil.which("terminal-notifier")
    if notifier:
        subprocess.run(
            [notifier, "-title", "barogram", "-message", message,
             "-group", "barogram", "-sound", "default"],
            check=False,
        )


def cmd_conditions(args, conf):
    try:
        conn = db.open_input_db(conf.input_db)
    except FileNotFoundError as e:
        sys.exit(f"error: {e}")
    try:
        db.validate_schema(conn)
    except ValueError as e:
        sys.exit(f"error: {e}")

    tempest = db.latest_tempest_obs(conn)
    nws = db.latest_nws_obs(conn)

    if tempest:
        name = tempest["name"] or tempest["station_id"]
        print(f"{name} ({tempest['station_id']}) \u2014 {fmt.ts(tempest['timestamp'])}")
        print(f"  Temperature:   {fmt.temp(tempest['air_temp'])}")
        print(f"  Dewpoint:      {fmt.temp(tempest['dew_point'])}")
        print(f"  Pressure:      {fmt.val(tempest['station_pressure'], '.1f', ' hPa')} (station)")
        gust = tempest["wind_gust"]
        gust_str = f", gusts to {fmt.val(gust, '.1f', ' m/s')}" if gust is not None else ""
        print(f"  Wind:          {fmt.wind_dir(tempest['wind_direction'])} "
              f"{fmt.val(tempest['wind_avg'], '.1f', ' m/s')}{gust_str}")
        print(f"  Precipitation: {fmt.val(tempest['precip_accum_day'], '.1f', ' mm')} today")
        print(f"  UV Index:      {fmt.val(tempest['uv_index'], '.1f')}")
        print(f"  Solar:         {fmt.val(tempest['solar_radiation'], '.0f', ' W/m\u00b2')}")
        lc = tempest["lightning_count"]
        print(f"  Lightning:     {lc if lc is not None else 0} strikes")
    else:
        print("no Tempest observations found")

    print()

    if nws:
        name = nws["name"] or nws["station_id"]
        print(f"NWS {nws['station_id']} ({name}) \u2014 {fmt.ts(nws['timestamp'])}")
        print(f"  Temperature:   {fmt.temp(nws['air_temp'])}")
        print(f"  Dewpoint:      {fmt.temp(nws['dew_point'])}")
        print(f"  Wind:          {fmt.wind_dir(nws['wind_direction'])} "
              f"{fmt.val(nws['wind_speed'], '.1f', ' m/s')}")
        print(f"  Pressure:      {fmt.val(nws['sea_level_pressure'], '.1f', ' hPa')}")
        print(f"  Sky:           {nws['sky_cover'] or '\u2014'}")
        print(f"  METAR:         {nws['raw_metar'] or '\u2014'}")
    else:
        print("no NWS observations found")


def _member_zero_confidence(rows: list[dict], member_history: dict | None, default_matches) -> None:
    """Give every member 0 row its own confidence, computed the way any member's is, from
    member 0's own scored history. A multi-member model's value is a blend of its members, but
    its confidence is never an average of theirs: members' confidences only weight the
    combination of values. For a single-member model whose member 0 already computed it this
    way the result is the same number."""
    if member_history is None:
        return
    for row in rows:
        if row.get("member_id", 0) != 0 or row.get("value") is None:
            continue
        row["confidence"] = _confidence.confidence_for_cell(
            member_history.get(0, []), row["variable"], row["lead_hours"], default_matches or [])


def cmd_forecast(args, conf):
    _sync_check()
    issued_at = int(time.time())
    migrations_dir = Path(__file__).parent / "migrations"

    try:
        conn_in = db.open_input_db(conf.input_db)
    except FileNotFoundError as e:
        sys.exit(f"error: {e}")
    try:
        db.validate_schema(conn_in)
    except ValueError as e:
        sys.exit(f"error: {e}")

    conn_out = db.open_output_db(conf.output_db)
    db.run_migrations(conn_out, migrations_dir)

    obs = db.latest_tempest_obs(conn_in)
    if obs is None:
        sys.exit("error: no Tempest observations in input database")
    obs_age = issued_at - obs["timestamp"]
    if obs_age > _STALE_OBS_THRESHOLD_SEC:
        _alert_stale_obs(obs_age)
        sys.exit(1)

    needs_history = any(getattr(m, "NEEDS_MATCH_HISTORY", False) for m in _MODELS)
    with metrics.span("shared_prep"):
        shared_all_obs = (
            db.tempest_obs_in_range(conn_in, 0, issued_at)
            if any(getattr(m, "NEEDS_ALL_OBS", False) for m in _MODELS)
            else None
        )
        shared_location = (
            db.tempest_station_location(conn_in)
            if any(getattr(m, "NEEDS_LOCATION", False) for m in _MODELS)
            else None
        )
        shared_default_matches = (
            _confidence.find_default_matches(conn_in, obs["timestamp"])
            if needs_history
            else None
        )
        if needs_history:
            _confidence.set_run_time(issued_at)
            _confidence.set_spread(
                _confidence.matched_day_spreads(conn_in, shared_default_matches or [])
            )

        history_since = issued_at - _confidence._CONFIDENCE_WINDOW_DAYS * 86400
        fill_obs = (
            history_fill.ObsIndex.load(conn_in, history_since - 3600)
            if needs_history
            else None
        )

    sc_blend_models = db.sc_blend_models(conn_out)
    total_rows = 0
    failed = []
    pending: list[dict] = []

    def flush_pending():
        # one transaction per batch: cold-cache commits were 10-100 s each when written per model
        if pending:
            db.insert_forecasts(conn_out, pending)
            pending.clear()

    for model in _MODELS:
        model_t0 = time.perf_counter()
        hist_secs = None
        try:
            kwargs = {}
            if getattr(model, "NEEDS_CONF", False):
                kwargs["conf"] = conf
            if getattr(model, "NEEDS_CONN_IN", False):
                kwargs["conn_in"] = conn_in
            if getattr(model, "NEEDS_CONN_OUT", False):
                kwargs["conn_out"] = conn_out
            if getattr(model, "READS_RUN_ROWS", False):
                flush_pending()
            if getattr(model, "NEEDS_WEIGHTS", False):
                kwargs["weights"] = db.load_weights(conn_out, model.MODEL_ID)
            if getattr(model, "NEEDS_ALL_OBS", False):
                kwargs["all_obs"] = shared_all_obs
            if getattr(model, "NEEDS_LOCATION", False):
                kwargs["location"] = shared_location
            if getattr(model, "NEEDS_MATCH_HISTORY", False):
                hist_t0 = time.perf_counter()
                member_ids = db.member_ids_for_model(conn_out, model.MODEL_ID)
                kwargs["member_history"] = {
                    mid: history_fill.filled_history(conn_out, model.MODEL_ID, mid, history_since, fill_obs)
                    for mid in member_ids
                }
                kwargs["default_matches"] = shared_default_matches
                hist_secs = time.perf_counter() - hist_t0
            rows = model.run(obs, issued_at, **kwargs)
            if model.MODEL_ID in sc_blend_models:
                # a blend bug must not drop the model's own forecast: fall back to its
                # unblended rows and report it, instead of losing every registered model
                try:
                    rows = sc_blend.apply(
                        rows, sc_members=sc_blend_models[model.MODEL_ID],
                        weights=kwargs.get("weights"),
                    )
                except Exception as e:
                    print(f"  {model.MODEL_NAME}: sc blend ERROR — {e}", file=sys.stderr)
                    traceback.print_exc(file=sys.stderr)
                    failed.append(f"{model.MODEL_NAME} (stage two)")
            if not getattr(model, "STATES_OWN_MEMBER_ZERO_CONFIDENCE", False):
                _member_zero_confidence(rows, kwargs.get("member_history"), shared_default_matches)
            pending.extend(rows)
            total_rows += len(rows)
            print(f"  {model.MODEL_NAME}: {len(rows)} rows")
            metrics.model(model.MODEL_NAME, time.perf_counter() - model_t0, len(rows),
                          hist_secs=hist_secs)
        except Exception as e:
            print(f"  {model.MODEL_NAME}: ERROR — {e}", file=sys.stderr)
            traceback.print_exc(file=sys.stderr)
            failed.append(model.MODEL_NAME)
            metrics.model(model.MODEL_NAME, time.perf_counter() - model_t0, 0,
                          status="error", hist_secs=hist_secs)

    try:
        flush_pending()
    except Exception as e:
        print(f"forecast insert ERROR — {e}", file=sys.stderr)
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    metrics.count(forecast_rows=total_rows, failed_models=len(failed))
    if total_rows == 0:
        print("forecast failed: no rows written", file=sys.stderr)
        sys.exit(1)

    db.set_metadata(conn_out, "last_forecast", str(issued_at))
    if failed:
        print(f"forecast complete with errors: {', '.join(failed)}", file=sys.stderr)
    else:
        print("forecast complete")


def cmd_dashboard(args, conf):
    output = Path(__file__).parent / "dashboard.html"
    migrations_dir = Path(__file__).parent / "migrations"

    try:
        conn_in = db.open_input_db(conf.input_db)
    except FileNotFoundError as e:
        sys.exit(f"error: {e}")
    try:
        db.validate_schema(conn_in)
    except ValueError as e:
        sys.exit(f"error: {e}")

    conn_out = db.open_output_db(conf.output_db)
    db.run_migrations(conn_out, migrations_dir)

    try:
        with metrics.span("dashboard_generate"):
            dash.generate(conn_in, conn_out, output, machine_id=args.machine_id)
    except ValueError as e:
        sys.exit(f"error: {e}")
    print(f"wrote {output}")
    metrics.count(dashboard_bytes=output.stat().st_size)
    with metrics.span("publish"):
        _publish_dashboard(output)


def _publish_dashboard(output):
    """Copy the dashboard into serve/, the only directory the LAN server exposes.

    Serving the repo root would leak barogram.toml and barogram.local.toml (API
    tokens). The copy goes through a temp name so a request never sees a partial file.
    """
    serve_dir = output.parent / "serve"
    serve_dir.mkdir(exist_ok=True)
    tmp = serve_dir / ".index.html.tmp"
    shutil.copyfile(output, tmp)
    tmp.replace(serve_dir / "index.html")


def cmd_score(args, conf):
    _sync_check()
    migrations_dir = Path(__file__).parent / "migrations"

    try:
        conn_in = db.open_input_db(conf.input_db)
    except FileNotFoundError as e:
        sys.exit(f"error: {e}")
    try:
        db.validate_schema(conn_in)
    except ValueError as e:
        sys.exit(f"error: {e}")

    conn_out = db.open_output_db(conf.output_db)
    db.run_migrations(conn_out, migrations_dir)

    result = scorer.run(conn_in, conn_out)
    print(f"scored {result['scored']}, skipped {result['skipped']}")
    metrics.count(scored=result["scored"], skipped=result["skipped"])


_WEEKLY_ANCHOR_WEEKDAY = 0  # monday
_WEEKLY_ANCHOR_HOUR = 9


def _weekly_anchor(now: float) -> int:
    """Unix epoch of the most recent Monday 09:00 local at or before now."""
    dt = datetime.datetime.fromtimestamp(now)
    anchor = dt.replace(hour=_WEEKLY_ANCHOR_HOUR, minute=0, second=0, microsecond=0)
    anchor -= datetime.timedelta(days=(dt.weekday() - _WEEKLY_ANCHOR_WEEKDAY) % 7)
    if anchor > dt:
        anchor -= datetime.timedelta(days=7)
    return int(anchor.timestamp())


def _weekly_job_due(last_run: str | None, now: float) -> bool:
    """True when the job has not run since the most recent Monday 09:00.

    Anchoring to the calendar slot, not to the last run's time, keeps a late
    catch-up run from shifting later weeks off Monday 09:00.
    """
    if last_run is None:
        return True
    return int(last_run) < _weekly_anchor(now)


def cmd_prune(args, conf):
    migrations_dir = Path(__file__).parent / "migrations"
    conn_out = db.open_output_db(conf.output_db)
    db.run_migrations(conn_out, migrations_dir)

    if args.if_due and not _weekly_job_due(db.get_metadata(conn_out, "last_prune"), time.time()):
        print("prune is current for this week, skipping")
        return

    cutoff = int(time.time()) - args.days * 86400

    if args.dry_run:
        n = conn_out.execute(
            """
            select count(*) from forecasts
            where valid_at < ? and scored_at is not null
              and (value is not null or spread is not null or observed is not null)
            """,
            (cutoff,),
        ).fetchone()[0]
        print(f"would prune {n} rows older than {args.days} days (dry run, no changes written)")
        return

    n = db.prune_old_forecast_details(conn_out, cutoff)
    print(f"pruned {n} rows older than {args.days} days")
    metrics.count(pruned=n)

    with metrics.span("incremental_vacuum"):
        db.incremental_vacuum(conn_out)
    print("ran incremental vacuum")

    db.set_metadata(conn_out, "last_prune", str(int(time.time())))


def cmd_query(args, conf):
    import json as json_mod

    if args.input:
        try:
            conn = db.open_input_db(conf.input_db)
        except FileNotFoundError as e:
            sys.exit(f"error: {e}")
    else:
        migrations_dir = Path(__file__).parent / "migrations"
        conn = db.open_output_db(conf.output_db)
        db.run_migrations(conn, migrations_dir)

    try:
        cur = conn.execute(args.sql)
    except Exception as e:
        sys.exit(f"error: {e}")

    rows = cur.fetchall()
    if not rows:
        print("(no rows)")
        return

    cols = list(rows[0].keys())

    if args.format == "json":
        print(json_mod.dumps([dict(r) for r in rows], indent=2))
        return

    str_rows = [[str(r[c]) if r[c] is not None else "" for c in cols] for r in rows]
    widths = []
    for i, c in enumerate(cols):
        col_vals = [row[i] for row in str_rows]
        widths.append(max(len(c), max((len(v) for v in col_vals), default=0)))

    def fmt_row(vals):
        return "  ".join(v.ljust(w) for v, w in zip(vals, widths))

    print(fmt_row(cols))
    print("  ".join("-" * w for w in widths))
    for row in str_rows:
        print(fmt_row(row))


def _convert_forecast_value(var: str, val: float | None) -> float | None:
    if val is None:
        return None
    if var in ("temperature", "dewpoint"):
        return val * 9 / 5 + 32
    return val


def _convert_error_value(var: str, val: float | None) -> float | None:
    if val is None:
        return None
    if var in ("temperature", "dewpoint"):
        return val * 1.8
    return val


def _print_insights_table(result: dict) -> None:
    print(f"generated:    {fmt.ts(result['generated_at'])}")
    print(f"scored runs (alltime):  {result['n_scored_runs_alltime']}")
    print(f"accuracy window:        {result['accuracy_window_runs']} runs")

    ef = result.get("ensemble_forecast")
    if ef:
        print(f"\nensemble forecast  (issued {fmt.ts(ef['issued_at'])})")
        header = f"  {'lead':>4}  {'temp (F)':>10}  {'dewpt (F)':>10}  {'pres (hPa)':>11}"
        print(header)
        print("  " + "-" * (len(header) - 2))
        for lead in sorted(ef["leads"], key=int):
            lv = ef["leads"][lead]
            t = fmt.val(lv.get("temperature"), ".1f")
            d = fmt.val(lv.get("dewpoint"), ".1f")
            p = fmt.val(lv.get("pressure"), ".1f")
            print(f"  {lead+'h':>4}  {t:>10}  {d:>10}  {p:>11}")

    accuracy = result.get("model_accuracy", {})
    if accuracy:
        print("\nmodel accuracy  (last 10 scored runs, converted units)")
        for model_name, variables in sorted(accuracy.items()):
            print(f"\n  {model_name}")
            print(f"    {'variable':14}  {'6h MAE':>8}  {'12h MAE':>8}  {'18h MAE':>8}  {'24h MAE':>8}"
                  f"  {'6h bias':>8}  {'12h bias':>8}  {'18h bias':>8}  {'24h bias':>8}")
            print("    " + "-" * 102)
            for var, stats in sorted(variables.items()):
                def _f(k):
                    v = stats.get(k)
                    return f"{v:.3f}" if v is not None else "—"
                row = (f"    {var:14}"
                       f"  {_f('mae_6h'):>8}  {_f('mae_12h'):>8}  {_f('mae_18h'):>8}  {_f('mae_24h'):>8}"
                       f"  {_f('bias_6h'):>8}  {_f('bias_12h'):>8}  {_f('bias_18h'):>8}  {_f('bias_24h'):>8}")
                print(row)

    cal = result.get("calibration")
    if cal:
        cov = cal["match_coverage"]
        if cov is None:
            print("\nanalog matches now: unavailable (input db missing or empty)")
        else:
            print(f"\nanalog matches now: {cov['shared']} shared, {cov['covered']} covered by scored "
                  "forecasts (0 covered = every model's confidence is 0)")
        print("\nconfidence calibration  (all scored rows with stored confidence; "
              "hit = inside 2 F / 2 F / 1.5 hPa)")
        if not cal["bands"]:
            print("  no scored rows with a confidence value yet")
        else:
            print(f"  {'stated':>8}  {'rows':>9}  {'mean stated':>12}  {'hit rate':>9}  {'mean mae':>9}")
            for b in cal["bands"]:
                print(f"  {b['band']:>8}  {b['rows']:9d}  {b['mean_stated']:12.3f}  "
                      f"{b['hit_rate']:9.3f}  {b['mean_mae']:9.3f}")


def _compute_slp_offset(conf) -> float:
    """Return the station→SLP pressure offset (hPa) from the latest Tempest obs.

    Mirrors dashboard._slp_correction. Returns 0.0 on any failure so callers
    can proceed with station pressure unchanged.
    """
    try:
        conn_in = db.open_input_db(conf.input_db)
    except (FileNotFoundError, Exception):
        return 0.0
    try:
        obs = db.latest_tempest_obs(conn_in)
        if obs is None:
            return 0.0
        sp = obs["station_pressure"]
        if sp is None:
            return 0.0
        try:
            slp_stored = obs["sea_level_pressure"]
            if slp_stored is not None:
                return slp_stored - sp
        except (IndexError, KeyError):
            pass
        elevation_m = db.tempest_station_elevation(conn_in)
        if elevation_m <= 0.0:
            return 0.0
        temp = obs["air_temp"]
        if temp is None:
            return 0.0
        return fmt.to_slp(sp, temp, elevation_m) - sp
    except Exception:
        return 0.0


def cmd_insights(args, conf):
    import json as json_mod

    output_db_path = Path(conf.output_db)
    if not output_db_path.exists():
        print("{}")
        return

    migrations_dir = Path(__file__).parent / "migrations"
    conn_out = db.open_output_db(conf.output_db)
    db.run_migrations(conn_out, migrations_dir)

    count_row = conn_out.execute("select count(*) as n from forecasts").fetchone()
    if count_row["n"] == 0:
        print("{}")
        return

    generated_at = int(time.time())
    n_scored_runs = db.accuracy_run_count(conn_out, 0)
    slp_offset = _compute_slp_offset(conf)

    all_latest = db.latest_forecast_per_model(conn_out)
    ens_rows = [r for r in all_latest
                if r["model"] == "barogram_ensemble" and r["member_id"] == 0]

    ens_issued_at = ens_rows[0]["issued_at"] if ens_rows else None
    leads: dict = {}
    for r in ens_rows:
        lead = str(r["lead_hours"])
        if lead not in leads:
            leads[lead] = {}
        var = r["variable"]
        raw_val = r["value"]
        if var == "pressure" and raw_val is not None:
            raw_val = raw_val + slp_offset
        val = _convert_forecast_value(var, raw_val)
        spread = _convert_error_value(var, r["spread"])
        leads[lead][var] = round(val, 2) if val is not None else None
        if spread is not None:
            leads[lead][f"{var}_spread"] = round(spread, 2)

    ensemble_forecast = {"issued_at": ens_issued_at, "leads": leads} if ens_issued_at else None

    _TARGET_MODELS = {"nws", "tempest_forecast", "barogram_ensemble"}
    _ALL_LEADS = [1, 6, 12, 18, 24]
    _ACCURACY_WINDOW = 10
    summary = db.score_summary_last_n_runs(conn_out, _ACCURACY_WINDOW)
    summary = [r for r in summary if r["member_id"] == 0 and r["model"] in _TARGET_MODELS]

    accuracy: dict = {}
    for r in summary:
        model_name = r["model"]
        var = r["variable"]
        lead = r["lead_hours"]
        mae = _convert_error_value(var, r["avg_mae"])
        bias = _convert_error_value(var, r["avg_bias"])
        accuracy.setdefault(model_name, {})
        if var not in accuracy[model_name]:
            accuracy[model_name][var] = {f"mae_{l}h": None for l in _ALL_LEADS}
            accuracy[model_name][var].update({f"bias_{l}h": None for l in _ALL_LEADS})
        accuracy[model_name][var][f"mae_{lead}h"] = round(mae, 3) if mae is not None else None
        accuracy[model_name][var][f"bias_{lead}h"] = round(bias, 3) if bias is not None else None

    result: dict = {
        "generated_at": generated_at,
        "n_scored_runs_alltime": n_scored_runs,
        "accuracy_window_runs": _ACCURACY_WINDOW,
    }
    if ensemble_forecast:
        result["ensemble_forecast"] = ensemble_forecast
    result["model_accuracy"] = accuracy
    if args.calibration:
        result["calibration"] = _calibration_report(conf, conn_out)

    if args.format == "json":
        print(json_mod.dumps(result, indent=2))
    else:
        _print_insights_table(result)


def cmd_tune(args, conf):
    _sync_check()
    migrations_dir = Path(__file__).parent / "migrations"
    conn_out = db.open_output_db(conf.output_db)
    db.run_migrations(conn_out, migrations_dir)

    if args.if_due and not _weekly_job_due(db.get_metadata(conn_out, "last_tune"), time.time()):
        print("tune is current for this week, skipping")
        return

    if args.min_runs < 1:
        print("error: --min-runs must be >= 1")
        return
    if args.floor <= 0:
        print("error: --floor must be > 0")
        return
    if not (0.0 <= args.pool_alpha <= 1.0):
        print("error: --pool-alpha must be between 0 and 1")
        return
    if not (0.0 < args.subfloor_fraction <= 1.0):
        print("error: --subfloor-fraction must be between 0 (exclusive) and 1")
        return
    if not (0.0 < args.huber_percentile <= 100.0):
        print("error: --huber-percentile must be between 0 (exclusive) and 100")
        return

    _SECTOR_LABELS = {0: "night 00-05", 1: "morning 06-11", 2: "afternoon 12-17", 3: "evening 18-23"}
    _TUNE_WINDOW_DAYS = 400
    since = int(time.time()) - _TUNE_WINDOW_DAYS * 86400
    print(f"tuning window: last {_TUNE_WINDOW_DAYS} days (since {time.strftime('%Y-%m-%d', time.localtime(since))})")

    weighted_model_ids = {m.MODEL_ID for m in _MODELS if getattr(m, "NEEDS_WEIGHTS", False)}
    model_names = {m.MODEL_ID: m.MODEL_NAME for m in _MODELS if getattr(m, "NEEDS_WEIGHTS", False)}

    huber_deltas = db.huber_delta_per_variable(conn_out, args.huber_percentile, since=since)
    print(f"Huber deltas ({args.huber_percentile:.0f}th percentile of abs error):")
    for var, d in sorted(huber_deltas.items()):
        print(f"  {var}: {d:.3f}")

    ref_raw = db.reference_errors_by_sector(conn_out, list(set(_REF_BY_VAR.values())), since=since)
    _ref_sect_err: dict = {}
    _ref_pool_err: dict = {}
    for r in ref_raw:
        sk = (r["model_id"], r["variable"], r["lead_hours"], r["sector"])
        pk = (r["model_id"], r["variable"], r["lead_hours"])
        _ref_sect_err.setdefault(sk, []).append(r["error"])
        _ref_pool_err.setdefault(pk, []).append(r["error"])
    ref_pool_huber: dict = {}
    for (mid, variable, lead_hours), errors in _ref_pool_err.items():
        if len(errors) >= args.min_runs:
            delta = huber_deltas.get(variable, 1.0)
            h = _mean_huber(errors, delta)
            if h > 0:
                ref_pool_huber[(mid, variable, lead_hours)] = h
    ref_sect_huber: dict = {}
    for (mid, variable, lead_hours, sector), errors in _ref_sect_err.items():
        if len(errors) >= args.min_runs:
            delta = huber_deltas.get(variable, 1.0)
            h = _mean_huber(errors, delta)
            if h > 0:
                ref_sect_huber[(mid, variable, lead_hours, sector)] = h

    raw_rows = db.raw_errors_by_sector(conn_out, since=since)

    # group raw errors by cell
    _sector_error_lists: dict = {}
    _pooled_error_lists: dict = {}
    for r in raw_rows:
        if r["model_id"] not in weighted_model_ids or r["member_id"] <= 0:
            continue
        sk = (r["model_id"], r["member_id"], r["variable"], r["lead_hours"], r["sector"])
        pk = (r["model_id"], r["member_id"], r["variable"], r["lead_hours"])
        _sector_error_lists.setdefault(sk, []).append(r["error"])
        _pooled_error_lists.setdefault(pk, []).append(r["error"])

    # pooled Huber loss across all sectors; only qualifying cells
    pooled_huber = {}
    pooled_n = {}
    for (model_id, member_id, variable, lead_hours), errors in _pooled_error_lists.items():
        pooled_n[(model_id, member_id, variable, lead_hours)] = len(errors)
        if len(errors) >= args.min_runs:
            delta = huber_deltas.get(variable, 1.0)
            h = _mean_huber(errors, delta)
            if h > 0:
                pooled_huber[(model_id, member_id, variable, lead_hours)] = h

    if not pooled_huber:
        print(f"no qualifying data (need >= {args.min_runs} scored rows per cell; "
              f"run 'score' first or lower --min-runs)")
        return

    # sector Huber loss: (model_id, member_id, variable, lead_hours, sector) -> (huber_loss, n)
    sector_huber = {}
    for (model_id, member_id, variable, lead_hours, sector), errors in _sector_error_lists.items():
        if len(errors) >= args.min_runs:
            delta = huber_deltas.get(variable, 1.0)
            h = _mean_huber(errors, delta)
            if h > 0:
                sector_huber[(model_id, member_id, variable, lead_hours, sector)] = (h, len(errors))

    # group pooled data by (model_id, variable, lead_hours) -> {member_id: huber_loss}
    pooled_groups: dict = defaultdict(dict)
    for (model_id, member_id, variable, lead_hours), h in pooled_huber.items():
        pooled_groups[(model_id, variable, lead_hours)][member_id] = h

    all_weights = {model_id: {} for model_id in weighted_model_ids}
    all_skills = {model_id: {} for model_id in weighted_model_ids}
    for (model_id, variable, lead_hours), pooled_by_member in pooled_groups.items():
        for sector in range(4):
            # members with too little total history sit at the floor: their pooled loss
            # covers a different mix of hours than the reference's, so a skill score
            # against it is not comparable (e.g. a storm-only model scored mostly overnight)
            sparse = {mid for mid in pooled_by_member
                      if pooled_n[(model_id, mid, variable, lead_hours)] < args.min_total_runs}
            blended = {}
            sector_scored = set()
            for mid, p_h in pooled_by_member.items():
                if mid in sparse:
                    continue
                s_data = sector_huber.get((model_id, mid, variable, lead_hours, sector))
                if s_data and s_data[1] >= args.min_runs and s_data[0] > 0:
                    blended[mid] = (1 - args.pool_alpha) * s_data[0] + args.pool_alpha * p_h
                    sector_scored.add(mid)
                else:
                    # sparse sector: fall back to pooled even when pool_alpha=0
                    blended[mid] = p_h
            ref_model_id = _REF_BY_VAR.get(variable)
            p_ref = ref_pool_huber.get((ref_model_id, variable, lead_hours)) if ref_model_id else None
            if p_ref is not None:
                s_ref = ref_sect_huber.get((ref_model_id, variable, lead_hours, sector))
                if s_ref is not None:
                    ref_loss = (1 - args.pool_alpha) * s_ref + args.pool_alpha * p_ref
                else:
                    ref_loss = p_ref
            else:
                ref_loss = None
            n_members = len(pooled_by_member)
            min_w = args.floor / n_members
            sub_w = min_w * args.subfloor_fraction
            if ref_loss is not None:
                # pooled-fallback members compare against the pooled reference, not the sector one
                cell_skills = {mid: 1.0 - h / (ref_loss if mid in sector_scored else p_ref)
                               for mid, h in blended.items()}
                proportional = {mid: s for mid, s in cell_skills.items() if s > 0}
                prop_total = sum(proportional.values())
                fractions = ({mid: s / prop_total for mid, s in proportional.items()}
                             if prop_total > 0 else {})
                raw_final = {}
                for mid in blended:
                    s = cell_skills[mid]
                    if s > 0:
                        raw_final[mid] = max(fractions[mid], min_w)
                    elif s == 0.0:
                        raw_final[mid] = min_w
                    else:
                        raw_final[mid] = sub_w
            elif blended:
                print(f"warning: no reference loss for {variable} lead={lead_hours}h "
                      f"sector={sector}, using inverse-Huber")
                raw = {mid: 1.0 / h for mid, h in blended.items()}
                raw_total = sum(raw.values())
                fractions = {mid: w / raw_total for mid, w in raw.items()}
                cell_skills = {mid: None for mid in blended}
                raw_final = {mid: max(f, min_w) for mid, f in fractions.items()}
            else:
                cell_skills = {}
                raw_final = {}
            for mid in sparse:
                raw_final[mid] = min_w
                cell_skills[mid] = None
            total_w = sum(raw_final.values())
            final = {mid: w / total_w for mid, w in raw_final.items()}
            for mid, w in final.items():
                all_weights[model_id][(mid, variable, lead_hours, sector)] = w
                all_skills[model_id][(mid, variable, lead_hours, sector)] = cell_skills[mid]

    for model_id in sorted(all_weights):
        name = model_names.get(model_id, f"model {model_id}")
        if not all_weights[model_id]:
            print(f"\n{name}: no qualifying data")
            continue
        print(f"\npool_alpha={args.pool_alpha:.2f}")
        print(f"{name}:")
        cur_sector = None
        for key in sorted(all_weights[model_id], key=lambda k: (k[3], k[2], k[0], k[1])):
            mid, variable, lead_hours, sector = key
            weight = all_weights[model_id][key]
            if sector != cur_sector:
                print(f"  sector={sector} ({_SECTOR_LABELS[sector]}):")
                cur_sector = sector
            skill = all_skills[model_id].get((mid, variable, lead_hours, sector))
            skill_str = f"{skill:.3f}" if skill is not None else "n/a"
            print(f"    member={mid:2d}  {variable:12s}  lead={lead_hours:2d}h  "
                  f"weight={weight:.4f}  (skill={skill_str})")

    if args.dry_run:
        print("\n(dry run — no changes written)")
        return

    now = int(time.time())
    for model_id, weights_dict in all_weights.items():
        if weights_dict:
            db.save_weights(conn_out, model_id, weights_dict, now)
    db.set_metadata(conn_out, "last_tune", str(now))
    total = sum(len(v) for v in all_weights.values())
    print(f"\nwrote {total} weight rows")


_REPORT_HIT_TOLERANCE = {"temperature": 1.11, "dewpoint": 1.11, "pressure": 1.5}   # 2 F, 2 F, 1.5 hPa


def _match_coverage(conf, conn_out):
    """(shared, covered) match counts for the latest Tempest obs, or None when the input db
    is unavailable. shared = matches find_default_matches returns now; covered = those with a
    scored forecast run within _MATCH_HOUR_TOLERANCE_SEC, i.e. the ones confidence can use.
    Covered near 0 means confidence is collapsing for lack of analogs, not from a bug."""
    try:
        conn_in = db.open_input_db(conf.input_db)
    except (FileNotFoundError, sqlite3.Error):
        return None
    try:
        obs = db.latest_tempest_obs(conn_in)
        if obs is None:
            return None
        matches = _confidence.find_default_matches(conn_in, obs["timestamp"])
    except sqlite3.Error:
        return None
    finally:
        conn_in.close()
    issued = [r[0] for r in conn_out.execute(
        "select distinct issued_at from forecasts where scored_at is not null")]
    tol = _confidence._MATCH_HOUR_TOLERANCE_SEC
    covered = sum(1 for ts, _ in matches if any(abs(i - ts) <= tol for i in issued))
    return len(matches), covered


def _print_match_coverage(conf, conn_out):
    cov = _match_coverage(conf, conn_out)
    if cov is None:
        print("analog matches now: unavailable (input db missing or empty)")
    else:
        print(f"analog matches now: {cov[0]} shared, {cov[1]} covered by scored forecasts "
              "(0 covered = every model's confidence is 0)")
    print()


def _calibration_report(conf, conn_out) -> dict:
    """Read-only honesty report: per 10-point band of stated confidence, how often forecasts
    landed inside a fixed band (2 F, 2 F, 1.5 hPa) and how big their errors were. Nothing here
    feeds back into confidence. Only rows whose confidence is still stored (prune clears it after
    30 days) appear. The band counts double as the spread histogram of confidence across runs.
    match_coverage is {"shared", "covered"} or None when the input db is unavailable."""
    cov = _match_coverage(conf, conn_out)
    bands = defaultdict(list)   # band -> [(stated confidence, hit, mae)]
    for r in db.confidence_calibration_rows(conn_out):
        band = min(int(r["confidence"] * 10), 9)
        bands[band].append((r["confidence"], r["mae"] <= _REPORT_HIT_TOLERANCE[r["variable"]], r["mae"]))

    rows = []
    for band in range(10):
        obs = bands.get(band)
        if not obs:
            continue
        rows.append({
            "band": f"{band * 10}-{band * 10 + 10}%",
            "rows": len(obs),
            "mean_stated": round(sum(c for c, _, _ in obs) / len(obs), 3),
            "hit_rate": round(sum(1 for _, h, _ in obs if h) / len(obs), 3),
            "mean_mae": round(sum(m for _, _, m in obs) / len(obs), 3),
        })
    return {
        "match_coverage": {"shared": cov[0], "covered": cov[1]} if cov else None,
        "bands": rows,
    }


def cmd_doctor(args, conf):
    """Diagnostic checks to reduce collisions between concurrent sessions.

    Detects the orphaned-members gap (a scored forecast member with no row in
    members) without fixing it -- another session may already be mid-fix on a
    specific one -- and prints the next free migration number and next free
    member_id per model, so a session can check-and-reserve in one step
    instead of racing manual `ls migrations | tail` / `grep MODEL_ID` checks.
    """
    migrations_dir = Path(__file__).parent / "migrations"
    conn_out = db.open_output_db(conf.output_db)
    db.run_migrations(conn_out, migrations_dir)

    _print_match_coverage(conf, conn_out)
    print("consistency check -- forecasts members missing from members table")
    orphans = db.find_orphan_members(conn_out)
    if not orphans:
        print("clean -- no orphaned members")
    else:
        print(f"{'model_id':>8}  {'model':<28} {'member_id':>9} {'rows':>10}")
        for o in orphans:
            print(f"{o['model_id']:>8}  {o['model']:<28} {o['member_id']:>9} {o['n']:>10}")

    print()
    print(f"next free migration number: {db.next_migration_number(migrations_dir):03d}")

    print()
    print("next free member_id per model:")
    print(f"{'model_id':>8}  {'model':<28} {'next_member_id':>14}")
    for row in db.next_member_ids(conn_out):
        print(f"{row['model_id']:>8}  {row['model']:<28} {row['next_member_id']:>14}")


def cmd_tune_similarity(args, conf):
    conn_in = db.open_input_db(conf.input_db)
    labels = [label for label, _, _ in similarity_tune.TARGETS]
    print("similarity-match backtest -- full history, walk-forward, no future leakage")
    print("scores each weight vector by predicting each test day's actual change in")
    print("temperature, dewpoint and pressure at +3h and +12h as the mean change across its")
    print("matched days. Each cell is mae / baseline mae (baseline = mean change over all")
    print("earlier days): under 1 beats ignoring the fingerprint, lower is better.\n")
    print(f"{'weight vector':<44} {'w/ matches':>10} " + " ".join(f"{l:>9}" for l in labels) + f" {'score':>7}")
    for name, weights in similarity_tune.CANDIDATE_WEIGHT_VECTORS.items():
        result = similarity_tune.evaluate_weight_vector(conn_in, weights)
        cells = " ".join(
            f"{result['targets'][l]['ratio']:>9.3f}" if l in result["targets"] and result["targets"][l]["ratio"] is not None else f"{'n/a':>9}"
            for l in labels)
        score = f"{result['score']:.3f}" if result["score"] is not None else "n/a"
        print(f"{name:<44} {result['n_with_matches']:>10} {cells} {score:>7}")


def main():
    script_dir = Path(__file__).parent
    default_config = script_dir / "barogram.toml"

    parser = argparse.ArgumentParser(
        prog="barogram",
        description="personal weather forecast ensemble",
    )
    parser.add_argument(
        "--config",
        metavar="PATH",
        default=str(default_config),
        help="config file (default: barogram.toml next to this script)",
    )
    parser.add_argument(
        "--machine-id",
        metavar="LABEL",
        default=None,
        help="optional label shown in dashboard timestamps (e.g. 'secondary')",
    )
    subparsers = parser.add_subparsers(dest="command", metavar="command")
    subparsers.add_parser("conditions", help="show latest observed conditions")
    subparsers.add_parser(
        "forecast", help="run forecast models and write to output database"
    )
    subparsers.add_parser(
        "dashboard", help="generate dashboard.html from latest forecast run"
    )
    subparsers.add_parser(
        "score", help="score past forecasts against observations"
    )
    p = subparsers.add_parser(
        "prune", help="drop raw forecast value/observed past their debugging window"
    )
    p.add_argument(
        "--days", type=int, default=30, metavar="N",
        help="keep raw value/spread/observed for this many days (default: 30)",
    )
    p.add_argument(
        "--dry-run", action="store_true",
        help="print how many rows would be pruned without writing",
    )
    p.add_argument(
        "--if-due", action="store_true",
        help="run only if not yet run since the most recent Monday 09:00 local; "
             "otherwise exit 0 without doing anything",
    )
    p = subparsers.add_parser(
        "query", help="run a SQL query against the output or input database"
    )
    p.add_argument("sql", help="SQL query to execute")
    p.add_argument(
        "--input", action="store_true",
        help="query the input (wxlog) database instead of barogram.db",
    )
    p.add_argument(
        "--format", choices=["table", "json"], default="table",
        help="output format (default: table)",
    )
    p = subparsers.add_parser(
        "insights", help="emit forecast and accuracy summary as JSON"
    )
    p.add_argument(
        "--calibration", action="store_true",
        help="also report confidence calibration (slow: scans every scored row, about a minute)",
    )
    p.add_argument(
        "--format", choices=["json", "table"], default="json",
        help="output format (default: json)",
    )
    p = subparsers.add_parser(
        "tune", help="compute skill-score member weights from scoring history"
    )
    p.add_argument(
        "--if-due", action="store_true",
        help="run only if not yet run since the most recent Monday 09:00 local; "
             "otherwise exit 0 without doing anything",
    )
    p.add_argument(
        "--min-runs", type=int, default=3, metavar="N",
        help="min scored rows per (member, variable, lead) to include (default: 3)",
    )
    p.add_argument(
        "--min-total-runs", type=int, default=30, metavar="N",
        help="min scored rows across all sectors for a member to earn a skill-based "
             "weight; members below this sit at the floor (default: 30)",
    )
    p.add_argument(
        "--floor", type=float, default=0.08, metavar="F",
        help="weight fraction reserved for skill=0 members (default: 0.08)",
    )
    p.add_argument(
        "--subfloor-fraction", type=float, default=0.35, metavar="SF",
        help="subfloor as a fraction of floor; applied to members with skill < 0 (default: 0.35)",
    )
    p.add_argument(
        "--huber-percentile", type=float, default=80.0, metavar="P",
        help="percentile of abs(error) used to set per-variable Huber delta (default: 80)",
    )
    p.add_argument(
        "--pool-alpha", type=float, default=0.10, metavar="A",
        help="pooled-weight blend fraction (0–1); sector and pooled Huber are blended "
             "at this ratio; sectors with insufficient data always fall back to pooled "
             "regardless of this value (default: 0.10)",
    )
    p.add_argument(
        "--dry-run", action="store_true",
        help="print weights without writing to database",
    )
    subparsers.add_parser(
        "tune-similarity",
        help="backtest candidate analog-matching weight vectors against held-out skill",
    )
    subparsers.add_parser(
        "doctor",
        help="check for orphaned members and report next free migration/member_id",
    )
    p = subparsers.add_parser(
        "runs", help="report scheduled-run timings, skipped triggers and slow steps"
    )
    p.add_argument("--days", type=int, default=7, metavar="N",
                   help="how many days back to report (default: 7)")
    p.add_argument("--run", metavar="ID", default=None,
                   help="show per-model, span and query detail for one run (id prefix ok)")
    p.add_argument("--format", choices=["table", "json"], default="table",
                   help="output format (default: table)")

    args = parser.parse_args()

    if args.command is None:
        parser.print_help()
        sys.exit(0)

    conf = cfg.load(args.config)

    if args.command in _METRIC_COMMANDS:
        metrics.install_log_timestamps()
        with metrics.session(args.command, db_paths=(conf.output_db,)):
            metrics.instrument_module(db)
            _dispatch(args, conf)
    else:
        _dispatch(args, conf)


_METRIC_COMMANDS = {"score", "tune", "forecast", "dashboard", "prune"}


def _dispatch(args, conf):
    if args.command == "conditions":
        cmd_conditions(args, conf)
    elif args.command == "forecast":
        cmd_forecast(args, conf)
    elif args.command == "dashboard":
        cmd_dashboard(args, conf)
    elif args.command == "score":
        cmd_score(args, conf)
    elif args.command == "prune":
        cmd_prune(args, conf)
    elif args.command == "query":
        cmd_query(args, conf)
    elif args.command == "insights":
        cmd_insights(args, conf)
    elif args.command == "tune":
        cmd_tune(args, conf)
    elif args.command == "tune-similarity":
        cmd_tune_similarity(args, conf)
    elif args.command == "doctor":
        cmd_doctor(args, conf)
    elif args.command == "runs":
        runs_report.cmd_runs(args)


if __name__ == "__main__":
    main()
