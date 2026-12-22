import bisect
import datetime
import math
import sqlite3
from pathlib import Path

# minimum columns required from the wxlog schema for barogram to function
REQUIRED_COLUMNS: dict[str, set[str]] = {
    "tempest_obs": {
        "station_id", "timestamp", "air_temp", "station_pressure",
        "dew_point", "wind_avg", "wind_gust", "wind_direction",
        "precip_accum_day", "solar_radiation", "uv_index", "lightning_count",
    },
    "nws_obs": {
        "station_id", "timestamp", "air_temp", "dew_point",
        "wind_speed", "wind_direction", "sea_level_pressure", "sky_cover", "raw_metar",
    },
    "stations": {"station_id", "source", "name", "latitude", "longitude", "elevation", "agl"},
}


def get_metadata(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute(
        "select value from metadata where key = ?", (key,)
    ).fetchone()
    return row[0] if row else None


def set_metadata(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "insert or replace into metadata (key, value) values (?, ?)",
        (key, value),
    )


def open_input_db(path: str) -> sqlite3.Connection:
    # read-only URI mode: barogram never writes to wxlog's database
    p = Path(path).resolve()
    if not p.exists():
        raise FileNotFoundError(f"input database not found: {p}")
    conn = sqlite3.connect(f"file:{p}?mode=ro", uri=True, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma foreign_keys=on")
    return conn


def validate_schema(conn: sqlite3.Connection) -> None:
    tables = {row[0] for row in conn.execute(
        "select name from sqlite_master where type='table'"
    )}
    for table, required_cols in REQUIRED_COLUMNS.items():
        if table not in tables:
            raise ValueError(
                f"input database is missing required table '{table}' — "
                f"is this a wxlog database?"
            )
        actual_cols = {row[1] for row in conn.execute(f"pragma table_info({table})")}
        missing = required_cols - actual_cols
        if missing:
            raise ValueError(
                f"table '{table}' is missing required columns: "
                f"{', '.join(sorted(missing))}"
            )


def latest_tempest_obs(conn: sqlite3.Connection) -> dict | None:
    row = conn.execute(
        """
        select t.*, s.name
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
        order by t.timestamp desc
        limit 1
        """
    ).fetchone()
    return dict(row) if row is not None else None


def latest_nws_obs(conn: sqlite3.Connection) -> dict | None:
    row = conn.execute(
        """
        select n.*, s.name
        from nws_obs n
        join stations s on s.station_id = n.station_id
        where s.source = 'nws'
        order by n.timestamp desc
        limit 1
        """
    ).fetchone()
    return dict(row) if row is not None else None


def recent_tempest_obs(conn: sqlite3.Connection, limit: int = 50) -> list[dict]:
    return [dict(r) for r in conn.execute(
        """
        select t.*, s.name
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
        order by t.timestamp desc
        limit ?
        """,
        (limit,),
    ).fetchall()]


def recent_nws_obs(conn: sqlite3.Connection, limit: int = 50) -> list[dict]:
    return [dict(r) for r in conn.execute(
        """
        select n.*, s.name
        from nws_obs n
        join stations s on s.station_id = n.station_id
        where s.source = 'nws'
        order by n.timestamp desc
        limit ?
        """,
        (limit,),
    ).fetchall()]


def nearest_tempest_obs(
    conn: sqlite3.Connection, timestamp: int, window_sec: int = 1800
) -> dict | None:
    row = conn.execute(
        """
        select t.timestamp, t.air_temp, t.dew_point, t.station_pressure, t.wind_avg,
               t.wind_direction, t.solar_radiation, t.uv_index, t.wind_gust,
               t.lightning_count, t.precip_accum_day, t.precip, t.wind_lull,
               t.relative_humidity, t.battery, t.lightning_avg_distance,
               t.lightning_strike_last_distance, t.nc_rain
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and t.timestamp between ? and ?
        order by abs(t.timestamp - ?) asc
        limit 1
        """,
        (timestamp - window_sec, timestamp + window_sec, timestamp),
    ).fetchone()
    return dict(row) if row is not None else None


def tempest_obs_range_for_scoring(
    conn: sqlite3.Connection, earliest: int, latest: int, window_sec: int = 1800
) -> list[dict]:
    """Fetch all Tempest obs that could match forecasts with valid_at in [earliest, latest].

    Returns rows ordered by timestamp asc. Includes t.timestamp so callers can
    build an in-memory index for O(log n) nearest-neighbor lookup.
    """
    return [dict(r) for r in conn.execute(
        """
        select t.timestamp, t.air_temp, t.dew_point, t.station_pressure, t.wind_avg,
               t.wind_direction, t.solar_radiation, t.wind_gust,
               t.lightning_count, t.precip_accum_day
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and t.timestamp between ? and ?
        order by t.timestamp asc
        """,
        (earliest - window_sec, latest + window_sec),
    ).fetchall()]


def tempest_station_location(conn: sqlite3.Connection) -> tuple[float, float] | None:
    row = conn.execute(
        "select latitude, longitude from stations where source = 'tempest' limit 1"
    ).fetchone()
    if row is None or row["latitude"] is None or row["longitude"] is None:
        return None
    return (row["latitude"], row["longitude"])


def tempest_station_elevation(conn: sqlite3.Connection) -> float:
    """Return the effective elevation (m ASL) of the Tempest station.

    Combines the station's ground elevation with the sensor's height above
    ground (agl) so that SLP reduction uses the actual sensor altitude.
    Returns 0.0 if elevation data is unavailable.
    """
    row = conn.execute(
        "select elevation, agl from stations where source = 'tempest' limit 1"
    ).fetchone()
    if row is None:
        return 0.0
    elev = row["elevation"] or 0.0
    agl = row["agl"] or 0.0
    return elev + agl


def climo_bucket_means(
    conn: sqlite3.Connection,
    month: int,
    hour: int,
    min_obs: int = 30,
) -> dict[str, float | None]:
    _sql = """
        select
            avg(t.air_temp)           as temperature,
            avg(t.dew_point)          as dewpoint,
            avg(t.station_pressure)   as pressure,
            count(*)                  as n
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and cast(strftime('%m', datetime(t.timestamp, 'unixepoch', 'localtime')) as integer) = ?
          and cast(strftime('%H', datetime(t.timestamp, 'unixepoch', 'localtime')) as integer) = ?
        """
    _sql_fallback = """
        select
            avg(t.air_temp)           as temperature,
            avg(t.dew_point)          as dewpoint,
            avg(t.station_pressure)   as pressure,
            count(*)                  as n
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and cast(strftime('%H', datetime(t.timestamp, 'unixepoch', 'localtime')) as integer) = ?
        """
    row = conn.execute(_sql, (month, hour)).fetchone()
    if row is None or row["n"] < min_obs:
        row = conn.execute(_sql_fallback, (hour,)).fetchone()
    if row is None or row["n"] < min_obs:
        return {}
    return {
        "temperature": row["temperature"],
        "dewpoint": row["dewpoint"],
        "pressure": row["pressure"],
    }



def climo_bucket_obs(
    conn: sqlite3.Connection,
    month: int,
    hour: int,
) -> list:
    rows = conn.execute(
        """
        select t.timestamp, t.air_temp, t.dew_point,
               t.station_pressure, t.wind_avg, t.wind_direction
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and cast(strftime('%m', datetime(t.timestamp, 'unixepoch', 'localtime')) as integer) = ?
          and cast(strftime('%H', datetime(t.timestamp, 'unixepoch', 'localtime')) as integer) = ?
        order by t.timestamp desc
        """,
        (month, hour),
    ).fetchall()
    if rows:
        return rows
    return conn.execute(
        """
        select t.timestamp, t.air_temp, t.dew_point,
               t.station_pressure, t.wind_avg, t.wind_direction
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and cast(strftime('%H', datetime(t.timestamp, 'unixepoch', 'localtime')) as integer) = ?
        order by t.timestamp desc
        """,
        (hour,),
    ).fetchall()


def update_scored_forecasts(conn: sqlite3.Connection, rows: list[dict]) -> None:
    conn.execute("begin")
    try:
        conn.executemany(
            """
            update forecasts
            set observed = :observed, error = :error, mae = :mae, scored_at = :scored_at
            where id = :id and scored_at is null
            """,
            rows,
        )
        conn.execute("commit")
    except Exception:
        conn.execute("rollback")
        raise


def score_summary(conn: sqlite3.Connection) -> list:
    # reads score_rollup (migration 076), kept exact by triggers on forecasts, rather than
    # scanning every scored row
    return conn.execute(
        """
        select r.model_id, m.name as model, m.type, r.member_id, mem.name as member_name,
               r.variable, r.lead_hours,
               r.n as n,
               case when r.n_mae > 0 then r.sum_mae / r.n_mae end as avg_mae,
               case when r.n_err > 0 then r.sum_err / r.n_err end as avg_bias
        from score_rollup r
        join models m on m.id = r.model_id
        left join members mem on mem.model_id = r.model_id and mem.member_id = r.member_id
        where r.n > 0
        order by r.model_id, r.member_id, r.variable, r.lead_hours
        """
    ).fetchall()


def _score_summary_scan(conn: sqlite3.Connection) -> list:
    """score_summary computed by scanning forecasts directly; the rollup's reference."""
    return conn.execute(
        """
        select f.model_id, f.model, m.type, f.member_id, mem.name as member_name,
               f.variable, f.lead_hours,
               count(*) as n, avg(f.mae) as avg_mae, avg(f.error) as avg_bias
        from forecasts f
        join models m on m.id = f.model_id
        left join members mem on mem.model_id = f.model_id and mem.member_id = f.member_id
        where f.scored_at is not null
        group by f.model_id, f.model, m.type, f.member_id, mem.name, f.variable, f.lead_hours
        order by f.model_id, f.member_id, f.variable, f.lead_hours
        """
    ).fetchall()




def huber_delta_per_variable(conn: sqlite3.Connection, percentile: float = 80.0,
                              since: int | None = None) -> dict:
    """Compute per-variable Huber delta from scored non-external forecasts.

    Returns {variable: delta} where delta is the given percentile of abs(error).
    Errors below delta are penalized quadratically; above delta, linearly.
    since: if given, a unix epoch cutoff — only forecasts with valid_at >= since
    are considered. None means no cutoff (all-time).
    """
    # member_id > 0 excludes every model's own aggregate row; type = 'base' additionally
    # excludes barogram_ensemble, whose member_id > 0 rows mirror base models' own
    # already confidence-adjusted member_id=0 values onto its own rows. Without both,
    # this pool would partly reflect confidence's own effect back onto itself.
    since_clause = "and f.valid_at >= ?" if since is not None else ""
    rows = conn.execute(
        f"""
        select f.variable, abs(f.error) as abs_error
        from forecasts f indexed by idx_forecasts_history_cover
        join models m on m.id = f.model_id
        where m.type = 'base'
          and f.member_id > 0
          and f.scored_at is not null
          and f.mae is not null
          and f.error is not null
          {since_clause}
        """,
        (since,) if since is not None else (),
    ).fetchall()
    by_var: dict = {}
    for r in rows:
        by_var.setdefault(r["variable"], []).append(r["abs_error"])
    deltas = {}
    for var, errors in by_var.items():
        errors.sort()
        idx = max(0, min(math.ceil(len(errors) * percentile / 100.0) - 1, len(errors) - 1))
        deltas[var] = errors[idx]
    return deltas


def raw_errors_by_sector(conn: sqlite3.Connection, since: int | None = None) -> list:
    """Raw signed errors per (model_id, member_id, variable, lead_hours, sector).

    Excludes external models. Includes member_id=0 rows; callers filter as needed. Rows come
    back in index order, not sorted: the caller groups them. Read through the covering
    idx_forecasts_history_cover (migration 081) instead of one table fetch per row.
    Sector is derived from valid_at local hour:
    0=night(00-05), 1=morning(06-11), 2=afternoon(12-17), 3=evening(18-23).
    Used by cmd_tune for Huber loss aggregation.
    since: if given, a unix epoch cutoff — only forecasts with valid_at >= since
    are considered. None means no cutoff (all-time).
    """
    since_clause = "and f.valid_at >= ?" if since is not None else ""
    return conn.execute(
        f"""
        select
            f.model_id, f.member_id, f.variable, f.lead_hours,
            case
                when cast(strftime('%H', datetime(f.valid_at, 'unixepoch', 'localtime')) as integer) < 6  then 0
                when cast(strftime('%H', datetime(f.valid_at, 'unixepoch', 'localtime')) as integer) < 12 then 1
                when cast(strftime('%H', datetime(f.valid_at, 'unixepoch', 'localtime')) as integer) < 18 then 2
                else 3
            end as sector,
            f.error
        from forecasts f indexed by idx_forecasts_history_cover
        join models m on m.id = f.model_id
        where m.type != 'external'
          and f.scored_at is not null
          and f.mae is not null
          and f.error is not null
          {since_clause}
        """,
        (since,) if since is not None else (),
    ).fetchall()


def model_error_history(conn: sqlite3.Connection, model_id: int, member_id: int,
                         since: int) -> list:
    """Every scored row for one (model_id, member_id) pair, since a cutoff.

    Feeds models/_confidence.py's confidence_for_cell: variable/lead_hours to
    filter to one cell, issued_at to bucket by calendar day, mae as the error.
    """
    return conn.execute(
        """
        select variable, lead_hours, issued_at, mae
        from forecasts
        where model_id = ? and member_id = ? and issued_at >= ?
          and mae is not null and scored_at is not null
        """,
        (model_id, member_id, since),
    ).fetchall()


def model_history_rows(conn: sqlite3.Connection, model_id: int, member_id: int,
                       since: int) -> list:
    """model_error_history plus the signed error and the forecast value (null once `prune`
    has cleared it), which history_fill.py needs to interpolate between lead hours."""
    return conn.execute(
        """
        select variable, lead_hours, issued_at, mae, value, error
        from forecasts
        where model_id = ? and member_id = ? and issued_at >= ?
          and mae is not null and scored_at is not null
        """,
        (model_id, member_id, since),
    ).fetchall()


def tempest_obs_since(conn: sqlite3.Connection, since: int) -> list:
    """(timestamp, air_temp, dew_point, station_pressure) of every Tempest observation at or
    after `since`, in time order."""
    return conn.execute(
        """
        select t.timestamp, t.air_temp, t.dew_point, t.station_pressure
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest' and t.timestamp >= ?
        order by t.timestamp asc
        """,
        (since,),
    ).fetchall()


def model_signed_error_history(conn: sqlite3.Connection, model_id: int, member_id: int,
                                variable: str, lead_hours: int, since: int) -> list:
    """Every scored (error, issued_at) row for one (model_id, member_id,
    variable, lead_hours) cell, since a cutoff.

    Selects only columns idx_forecasts_history_cover holds (and repeats its
    `mae is not null` predicate, always true with error) so the read never
    touches the table; fetching observed/value cost ~15 s per call cold.

    Unlike model_error_history (unsigned mae, every cell at once), this keeps
    error's sign and scopes to a single cell -- what a bias-correction model
    needs to learn the mean signed error to counteract, not just how large
    errors tend to be.
    """
    return conn.execute(
        """
        select error, issued_at
        from forecasts
        where model_id = ? and member_id = ? and variable = ? and lead_hours = ?
          and issued_at >= ? and error is not null and mae is not null
          and scored_at is not null
        """,
        (model_id, member_id, variable, lead_hours, since),
    ).fetchall()


def confidence_calibration_rows(conn: sqlite3.Connection, since: int | None = None) -> list:
    """Every scored row that has a real confidence value: (model_id, member_id,
    variable, lead_hours, confidence, mae). Feeds _calibration_report's decile
    bucketing -- checks whether a higher claimed confidence actually tracks
    lower real forecast error, the calibration measurement models/_confidence.py
    itself has no way to validate on its own.
    """
    since_clause = "and issued_at >= ?" if since is not None else ""
    return conn.execute(
        f"""
        select model_id, member_id, variable, lead_hours, confidence, mae
        from forecasts
        where confidence is not null and mae is not null and scored_at is not null
          {since_clause}
        """,
        (since,) if since is not None else (),
    ).fetchall()


def member_ids_for_model(conn: sqlite3.Connection, model_id: int) -> list[int]:
    """Every registered member_id for a model, including 0."""
    return [
        r["member_id"] for r in conn.execute(
            "select member_id from members where model_id = ? order by member_id",
            (model_id,),
        ).fetchall()
    ]


# a model's output without its self-correction, stored as its own scored member.
# non-positive so everything that already skips aggregate rows (tune, the huber
# delta pool, the dashboard member lists) skips it with no extra code.
RAW_MIX_ID = -1


def has_raw_mix(conn: sqlite3.Connection, model_id: int) -> bool:
    """True when the model stores its raw mix and so takes part in the sc blend."""
    return conn.execute(
        "select 1 from members where model_id = ? and member_id = ? and name = 'raw_mix'",
        (model_id, RAW_MIX_ID),
    ).fetchone() is not None


def sc_blend_models(conn: sqlite3.Connection) -> dict[int, list[tuple[int, str]]]:
    """{model_id: [(sc_member_id, name), ...]} for every model that has a raw_mix member."""
    rows = conn.execute(
        """
        select r.model_id, m.member_id, m.name
        from members r
        left join members m
          on m.model_id = r.model_id and m.name in ('self_correction', 'self_correction_fast')
        where r.member_id = ? and r.name = 'raw_mix'
        order by r.model_id, m.member_id
        """,
        (RAW_MIX_ID,),
    ).fetchall()
    result: dict[int, list[tuple[int, str]]] = {}
    for r in rows:
        sc = result.setdefault(r["model_id"], [])
        if r["member_id"] is not None:
            sc.append((r["member_id"], r["name"]))
    return result


def reference_errors_by_sector(conn: sqlite3.Connection, model_ids: list,
                                since: int | None = None) -> list:
    """Raw signed errors for member_id=0 rows of the given reference model IDs.

    Used by cmd_tune to compute independent reference Huber losses for BSS
    weighting. Sector derivation matches raw_errors_by_sector.
    since: if given, a unix epoch cutoff — only forecasts with valid_at >= since
    are considered. None means no cutoff (all-time).
    """
    placeholders = ",".join("?" * len(model_ids))
    since_clause = "and f.valid_at >= ?" if since is not None else ""
    params = list(model_ids) + ([since] if since is not None else [])
    return conn.execute(
        f"""
        select
            f.model_id, f.variable, f.lead_hours,
            case
                when cast(strftime('%H', datetime(f.valid_at, 'unixepoch', 'localtime')) as integer) < 6  then 0
                when cast(strftime('%H', datetime(f.valid_at, 'unixepoch', 'localtime')) as integer) < 12 then 1
                when cast(strftime('%H', datetime(f.valid_at, 'unixepoch', 'localtime')) as integer) < 18 then 2
                else 3
            end as sector,
            f.error
        from forecasts f
        where f.model_id in ({placeholders})
          and f.member_id = 0
          and f.scored_at is not null
          and f.error is not null
          {since_clause}
        order by f.model_id, f.variable, f.lead_hours, sector
        """,
        params,
    ).fetchall()


def score_summary_since(conn: sqlite3.Connection, since: int) -> list:
    return conn.execute(
        """
        select f.model_id, f.model, m.type, f.member_id, mem.name as member_name,
               f.variable, f.lead_hours,
               count(*) as n, avg(f.mae) as avg_mae, avg(f.error) as avg_bias
        from forecasts f
        join models m on m.id = f.model_id
        left join members mem on mem.model_id = f.model_id and mem.member_id = f.member_id
        where f.scored_at is not null and f.member_id = 0 and f.issued_at >= ?
        group by f.model_id, f.model, m.type, f.member_id, mem.name, f.variable, f.lead_hours
        order by f.model_id, f.member_id, f.variable, f.lead_hours
        """,
        (since,),
    ).fetchall()


def score_summary_last_n_runs(conn: sqlite3.Connection, n: int) -> list:
    return conn.execute(
        """
        with recent as (
            select distinct issued_at
            from forecasts
            where scored_at is not null and lead_hours = 24
            order by issued_at desc
            limit ?
        )
        select f.model_id, f.model, m.type, f.member_id, mem.name as member_name,
               f.variable, f.lead_hours,
               count(*) as n, avg(f.mae) as avg_mae, avg(f.error) as avg_bias
        from forecasts f
        join models m on m.id = f.model_id
        left join members mem on mem.model_id = f.model_id and mem.member_id = f.member_id
        join recent r on r.issued_at = f.issued_at
        where f.scored_at is not null
        group by f.model_id, f.model, m.type, f.member_id, mem.name, f.variable, f.lead_hours
        order by f.model_id, f.member_id, f.variable, f.lead_hours
        """,
        (n,),
    ).fetchall()


def accuracy_by_lead(conn: sqlite3.Connection, n: int) -> list:
    """Per-(model, variable, lead_hours) avg MAE from the last n scored runs.

    Uses any scored issued_at (not just those with 24h data) so that external
    models that only produce 6/12/18h forecasts are included.
    """
    return conn.execute(
        """
        with recent as (
            select distinct issued_at
            from forecasts
            where scored_at is not null
            order by issued_at desc
            limit ?
        )
        select f.model_id, f.model, m.type, f.variable, f.lead_hours,
               avg(f.mae) as avg_mae
        from forecasts f
        join models m on m.id = f.model_id
        join recent r on r.issued_at = f.issued_at
        where f.scored_at is not null and f.member_id = 0
        group by f.model_id, f.model, m.type, f.variable, f.lead_hours
        order by f.model_id, f.variable, f.lead_hours
        """,
        (n,),
    ).fetchall()


def accuracy_since(conn: sqlite3.Connection, since: int) -> list:
    """Per-(model, variable, lead_hours) avg MAE for forecasts issued since `since`."""
    return conn.execute(
        """
        select f.model_id, f.model, m.type, f.variable, f.lead_hours,
               avg(f.mae) as avg_mae
        from forecasts f
        join models m on m.id = f.model_id
        where f.scored_at is not null and f.member_id = 0
          and f.issued_at >= ?
        group by f.model_id, f.model, m.type, f.variable, f.lead_hours
        order by f.model_id, f.variable, f.lead_hours
        """,
        (since,),
    ).fetchall()


def accuracy_run_count(conn: sqlite3.Connection, since: int) -> int:
    """Count of distinct scored forecast runs issued since `since` epoch.

    Walks issued_at via index seeks (one per run) instead of scanning every forecast row.
    """
    row = conn.execute(
        """
        with recursive runs(ts) as (
            select min(issued_at) from forecasts where issued_at >= ?
            union all
            select (select min(issued_at) from forecasts where issued_at > runs.ts)
            from runs where ts is not null
        )
        select count(*) as n from runs
        where ts is not null
          and exists (select 1 from forecasts where issued_at = runs.ts and scored_at is not null)
        """,
        (since,),
    ).fetchone()
    return row["n"] if row else 0


def score_summary_last_n_runs_multi(conn: sqlite3.Connection, ns: list[int]) -> dict[int, list]:
    """score_summary_last_n_runs for multiple N values in a single query.

    Returns {n: rows} where rows has the same shape as score_summary_last_n_runs.
    Each N value gets its own CTE and aggregation branch, merged via UNION ALL.
    n values must be positive integers (they are interpolated into SQL identifiers).
    """
    cte_parts = []
    select_parts = []
    for n in ns:
        cte_name = f"runs_{n}"
        cte_parts.append(
            f"{cte_name} as ("
            f"select distinct issued_at from forecasts "
            f"where scored_at is not null and lead_hours = 24 "
            f"order by issued_at desc limit {n})"
        )
        select_parts.append(
            f"select {n} as n_runs, f.model_id as model_id, f.model as model, "
            f"m.type as type, f.member_id as member_id, mem.name as member_name, "
            f"f.variable as variable, f.lead_hours as lead_hours, "
            f"count(*) as n, avg(f.mae) as avg_mae, avg(f.error) as avg_bias, "
            f"avg(f.confidence) as avg_confidence "
            f"from forecasts f "
            f"join models m on m.id = f.model_id "
            f"left join members mem on mem.model_id = f.model_id and mem.member_id = f.member_id "
            f"join {cte_name} r on r.issued_at = f.issued_at "
            f"where f.scored_at is not null "
            f"group by f.model_id, f.model, m.type, f.member_id, mem.name, f.variable, f.lead_hours"
        )
    sql = (
        "with " + ", ".join(cte_parts) + " "
        + " union all ".join(select_parts)
        + " order by n_runs desc, model_id, member_id, variable, lead_hours"
    )
    result: dict[int, list] = {n: [] for n in ns}
    for r in conn.execute(sql).fetchall():
        result[r["n_runs"]].append(r)
    return result


def accuracy_windows(conn: sqlite3.Connection, since_epochs: list[int]) -> dict[int, list]:
    """accuracy_since for multiple since-epoch values, read from score_rollup_day.

    Returns {since_epoch: rows} where rows has the same shape as accuracy_since.
    The rollup is per utc issued day, so a window starts at the first day boundary
    on or after its cutoff (epoch 0 is all time).
    """
    result: dict[int, list] = {}
    for epoch in since_epochs:
        result[epoch] = conn.execute(
            """
            select r.model_id, m.name as model, m.type, r.variable, r.lead_hours,
                   sum(r.sum_mae) / sum(r.n_mae) as avg_mae
            from score_rollup_day r join models m on m.id = r.model_id
            where r.day >= ?
            group by r.model_id, m.name, m.type, r.variable, r.lead_hours
            having sum(r.n_mae) > 0
            """,
            (-(-epoch // 86400),),
        ).fetchall()
    return result


def _accuracy_windows_scan(conn: sqlite3.Connection, since_epochs: list[int]) -> dict[int, list]:
    """accuracy_since for multiple since-epoch values in a single query.

    Returns {since_epoch: rows} where rows has the same shape as accuracy_since.
    Each epoch value appears twice in the parameter list (SELECT tag + WHERE filter).
    """
    branches = []
    params: list = []
    for epoch in since_epochs:
        branches.append(
            "select ? as since_epoch, f.model_id, f.model, m.type, f.variable, f.lead_hours, "
            "avg(f.mae) as avg_mae "
            "from forecasts f join models m on m.id = f.model_id "
            "where f.scored_at is not null and f.member_id = 0 and f.issued_at >= ? "
            "group by f.model_id, f.model, m.type, f.variable, f.lead_hours"
        )
        params.extend([epoch, epoch])
    sql = " union all ".join(branches)
    result: dict[int, list] = {epoch: [] for epoch in since_epochs}
    for r in conn.execute(sql, params).fetchall():
        result[r["since_epoch"]].append(r)
    return result


def confidence_by_lead(conn: sqlite3.Connection, n: int) -> list:
    """Per-(model, variable, lead_hours) avg confidence from the last n scored runs."""
    return conn.execute(
        """
        with recent as (
            select distinct issued_at
            from forecasts
            where scored_at is not null
            order by issued_at desc
            limit ?
        )
        select f.model_id, f.model, m.type, f.variable, f.lead_hours,
               avg(f.confidence) as avg_confidence
        from forecasts f
        join models m on m.id = f.model_id
        join recent r on r.issued_at = f.issued_at
        where f.scored_at is not null and f.member_id = 0
        group by f.model_id, f.model, m.type, f.variable, f.lead_hours
        order by f.model_id, f.variable, f.lead_hours
        """,
        (n,),
    ).fetchall()


def accuracy_run_count_last_n(conn: sqlite3.Connection, n: int) -> int:
    """Count of distinct scored runs actually included in accuracy_by_lead(n)."""
    row = conn.execute(
        """
        select count(*) as cnt from (
            select distinct issued_at
            from forecasts
            where scored_at is not null
            order by issued_at desc
            limit ?
        )
        """,
        (n,),
    ).fetchone()
    return row["cnt"] if row else 0



def accuracy_run_count_multi(conn: sqlite3.Connection, since_epochs: list[int]) -> dict[int, int]:
    """accuracy_run_count for multiple since-epoch values, read from scored_runs.

    Returns {since_epoch: count of distinct runs with a scored row}.
    """
    return {
        epoch: conn.execute(
            "select count(*) as n from scored_runs where n > 0 and issued_at >= ?", (epoch,)
        ).fetchone()["n"]
        for epoch in since_epochs
    }


def _accuracy_run_count_multi_scan(conn: sqlite3.Connection, since_epochs: list[int]) -> dict[int, int]:
    """accuracy_run_count for multiple since-epoch values in a single query.

    Returns {since_epoch: count}.
    """
    branches = []
    params: list = []
    for epoch in since_epochs:
        branches.append(
            "select ? as since_epoch, count(distinct issued_at) as n "
            "from forecasts where scored_at is not null and issued_at >= ?"
        )
        params.extend([epoch, epoch])
    sql = " union all ".join(branches)
    result = {epoch: 0 for epoch in since_epochs}
    for r in conn.execute(sql, params).fetchall():
        result[r["since_epoch"]] = r["n"]
    return result


def score_timeseries(conn: sqlite3.Connection, since: int | None = None) -> list:
    """Per-run average MAE by model/variable/lead for member_id=0, ordered by run time."""
    since_clause = "and f.issued_at >= :since" if since is not None else ""
    return conn.execute(
        f"""
        select f.model_id, f.model, m.type, f.member_id, f.variable, f.lead_hours, f.issued_at,
               avg(f.mae) as avg_mae
        from forecasts f
        join models m on m.id = f.model_id
        where f.scored_at is not null and f.member_id = 0 {since_clause}
        group by f.model_id, f.model, m.type, f.member_id, f.variable, f.lead_hours, f.issued_at
        order by f.issued_at
        """,
        {"since": since},
    ).fetchall()


def ensemble_skill_daily(
    conn: sqlite3.Connection,
    now: int,
    windows: tuple[int, ...] = (14, 90),
    snapshot_hour: int = 11,
    key_leads: tuple[int, ...] = (1, 6, 12, 18, 24),
    model_id: int = 100,
    variables: tuple[str, ...] = ("temperature", "dewpoint"),
    min_coverage: float = 0.5,
) -> dict:
    """Daily trailing-window forecast skill for one model vs climatological_mean (id 2).

    One point per day, snapshotted at snapshot_hour Central (DST-aware). Each point pools
    every scored run issued in the trailing N days up to that snapshot, then computes skill
    the same way the overall-skill table does: pooled MAE per (variable, lead) vs climo,
    skill per pair, averaged over key_leads x variables. A point only appears once its full
    window of history exists.

    The ensemble stopped forecasting pressure on 2026-09-09, so pressure is not a default
    variable. A pair is also skipped when the model has fewer than min_coverage x the climo
    sample count: a handful of stale samples would otherwise carry a full pair's weight in
    the average and make the series jump when they age out of the window.

    Returns {"days": ["YYYY-MM-DD", ...], "series": {window_days: [skill | None, ...]}}.
    """
    from collections import defaultdict
    from zoneinfo import ZoneInfo

    central = ZoneInfo("America/Chicago")
    lead_ph = ",".join("?" * len(key_leads))
    var_ph = ",".join("?" * len(variables))
    rows = conn.execute(
        f"""
        select issued_at, model_id, variable, lead_hours, sum(mae) as s, count(mae) as n
        from forecasts
        where scored_at is not null and member_id = 0
          and model_id in (2, ?)
          and variable in ({var_ph})
          and lead_hours in ({lead_ph})
        group by issued_at, model_id, variable, lead_hours
        """,
        (model_id, *variables, *key_leads),
    ).fetchall()
    if not rows:
        return {"days": [], "series": {w: [] for w in windows}}

    def snapshot(d: datetime.date) -> datetime.datetime:
        return datetime.datetime(d.year, d.month, d.day, snapshot_hour, tzinfo=central)

    now_dt = datetime.datetime.fromtimestamp(now, central)
    last_day = now_dt.date() if now_dt >= snapshot(now_dt.date()) else now_dt.date() - datetime.timedelta(days=1)

    # bucket d holds runs in (snapshot(d-1), snapshot(d)]
    buckets: dict = defaultdict(lambda: defaultdict(lambda: [0.0, 0]))
    for r in rows:
        t = datetime.datetime.fromtimestamp(r["issued_at"], central)
        d = t.date() if t <= snapshot(t.date()) else t.date() + datetime.timedelta(days=1)
        if d > last_day:
            continue
        slot = buckets[d][(r["model_id"], r["variable"], r["lead_hours"])]
        slot[0] += r["s"]
        slot[1] += r["n"]

    first_day = min(buckets)
    one = datetime.timedelta(days=1)

    def skill_for(day, w):
        tot: dict = defaultdict(lambda: [0.0, 0])
        for i in range(w):
            for k, (s, n) in buckets.get(day - i * one, {}).items():
                tot[k][0] += s
                tot[k][1] += n
        skills = []
        for (mid, var, lead), (s, n) in tot.items():
            if mid != model_id or n == 0:
                continue
            c = tot.get((2, var, lead))
            if not c or c[1] == 0 or c[0] == 0 or n < min_coverage * c[1]:
                continue
            skills.append((1.0 - (s / n) / (c[0] / c[1])) * 100.0)
        return sum(skills) / len(skills) if skills else None

    days, d = [], first_day
    while d <= last_day:
        days.append(d)
        d += one
    series = {
        w: [skill_for(day, w) if (day - first_day).days >= w - 1 else None for day in days]
        for w in windows
    }
    return {"days": [d.isoformat() for d in days], "series": series}


def bias_timeseries(conn: sqlite3.Connection, since: int | None = None) -> list:
    """Per-run average signed error by model/variable/lead for member_id=0, ordered by run time."""
    since_clause = "and f.issued_at >= :since" if since is not None else ""
    return conn.execute(
        f"""
        select f.model_id, f.model, m.type, f.member_id, f.variable, f.lead_hours, f.issued_at,
               avg(f.error) as avg_bias
        from forecasts f
        join models m on m.id = f.model_id
        where f.scored_at is not null and f.member_id = 0 {since_clause}
        group by f.model_id, f.model, m.type, f.member_id, f.variable, f.lead_hours, f.issued_at
        order by f.issued_at
        """,
        {"since": since},
    ).fetchall()


def diurnal_errors(conn: sqlite3.Connection) -> list:
    """Average bias and MAE by hour of valid_at (local time), model, and variable, member_id=0 only.

    Read from score_rollup_hour.
    """
    return conn.execute(
        """
        select r.hour, r.model_id, m.name as model, m.type, 0 as member_id, r.variable,
               r.n, r.sum_err / nullif(r.n_err, 0) as avg_bias,
               r.sum_mae / nullif(r.n_mae, 0) as avg_mae
        from score_rollup_hour r join models m on m.id = r.model_id
        where r.n > 0
        order by r.model_id, r.variable, r.hour
        """
    ).fetchall()


def _diurnal_errors_scan(conn: sqlite3.Connection) -> list:
    """Average bias and MAE by hour of valid_at (local time), model, and variable, member_id=0 only."""
    return conn.execute(
        """
        select
            cast(strftime('%H', datetime(f.valid_at, 'unixepoch', 'localtime')) as integer) as hour,
            f.model_id, f.model, m.type, f.member_id, f.variable,
            count(*) as n, avg(f.error) as avg_bias, avg(f.mae) as avg_mae
        from forecasts f
        join models m on m.id = f.model_id
        where f.scored_at is not null and f.member_id = 0
        group by hour, f.model_id, f.model, m.type, f.member_id, f.variable
        order by f.model_id, f.member_id, f.variable, hour
        """
    ).fetchall()


def error_distribution(conn: sqlite3.Connection) -> list:
    """Raw signed error values for member_id=0 rows, for histogram analysis."""
    return conn.execute(
        """
        select f.model_id, f.model, m.type, f.variable, f.lead_hours, f.error
        from forecasts f
        join models m on m.id = f.model_id
        where f.scored_at is not null
          and f.member_id = 0
          and f.error is not null
        order by f.model_id, f.variable, f.lead_hours
        """
    ).fetchall()


def latest_forecast_per_model(conn: sqlite3.Connection) -> list:
    """All rows from each model/member's most recent run, ordered by type then name.

    Drives from the members registry and uses cross join to pin that order, so each
    pair is one index seek instead of a scan of every forecast row.
    """
    return conn.execute(
        """
        select f.model_id, f.model, f.member_id, mem.name as member_name,
               m.type, f.issued_at, f.variable, f.lead_hours, f.value, f.spread, f.valid_at,
               f.confidence
        from members mem
        cross join models m on m.id = mem.model_id
        cross join forecasts f on f.model_id = mem.model_id and f.member_id = mem.member_id
         and f.issued_at = (select max(f2.issued_at) from forecasts f2
                            where f2.model_id = mem.model_id and f2.member_id = mem.member_id)
        order by m.type, f.model, f.member_id, f.variable, f.lead_hours
        """
    ).fetchall()


# models that keep history but emit no new rows (see sync_ensemble_members)
RETIRED_MODEL_IDS = frozenset({101})


def sync_ensemble_members(conn: sqlite3.Connection) -> None:
    """Ensure model_id=100 has a member row for every base model (type='base').

    Called at forecast time and dashboard generation so the members table stays
    current without requiring a migration every time a new base model is added.
    Deliberately not filtered by id < 100. Model 101 (ensemble_bias_correction,
    retired into the ensemble as its own self_correction member 101) keeps its
    type='base' row for its history, but it emits no new rows, so it never
    contributes an input and its existing member row is left as it is.
    """
    base_rows = conn.execute(
        "select id, name from models where type = 'base'"
    ).fetchall()
    for r in base_rows:
        conn.execute(
            "insert or ignore into members (model_id, member_id, name) values (100, ?, ?)",
            (r["id"], r["name"]),
        )


def find_orphan_members(conn: sqlite3.Connection) -> list[dict]:
    """(model_id, member_id) pairs scored in forecasts with no members table row.

    Diagnostic only -- reports orphans without inserting the missing member row,
    since a concurrent session may already be mid-fix on a specific one.
    """
    rows = conn.execute(
        """
        select f.model_id, f.model, f.member_id, count(*) as n
        from forecasts f
        left join members mem on mem.model_id = f.model_id and mem.member_id = f.member_id
        where mem.model_id is null
        group by f.model_id, f.model, f.member_id
        order by f.model_id, f.member_id
        """
    ).fetchall()
    return [dict(r) for r in rows]


def next_member_ids(conn: sqlite3.Connection) -> list[dict]:
    """Next free member_id per model that already has rows in members."""
    rows = conn.execute(
        """
        select mem.model_id, m.name, max(mem.member_id) as max_member_id
        from members mem
        join models m on m.id = mem.model_id
        group by mem.model_id, m.name
        order by mem.model_id
        """
    ).fetchall()
    return [
        {"model_id": r["model_id"], "model": r["name"], "next_member_id": r["max_member_id"] + 1}
        for r in rows
    ]


def ensemble_inputs(conn: sqlite3.Connection, issued_at: int) -> list:
    """Fetch member_id=0 rows from base models for a given forecast run.

    Excludes pressure: the ensemble doesn't combine or output pressure, even
    though base models keep predicting and scoring it individually.
    """
    return conn.execute(
        """
        select f.model_id, f.variable, f.lead_hours, f.value, f.valid_at, f.confidence
        from forecasts f
        join models m on m.id = f.model_id
        where f.issued_at = ? and f.member_id = 0 and m.type = 'base'
          and f.variable != 'pressure'
        """,
        (issued_at,),
    ).fetchall()


def base_model_forecasts(
    conn: sqlite3.Connection,
    issued_at: int,
    variables: list[str],
    member_id: int = 0,
    model_type: str = "base",
) -> list[dict]:
    """member_id rows for the given variables from this run's other base models.

    Lets a model consume another model's prediction as its own input (e.g. a
    consensus model reading several base models' predicted pressure), scoped to
    the current forecast run (issued_at) so a model only ever sees fresh input.
    """
    placeholders = ",".join("?" * len(variables))
    return [dict(r) for r in conn.execute(
        f"""
        select f.model_id, f.model, f.variable, f.lead_hours, f.value, f.valid_at
        from forecasts f
        join models m on m.id = f.model_id
        where f.issued_at = ? and f.member_id = ? and m.type = ?
          and f.variable in ({placeholders})
        """,
        (issued_at, member_id, model_type, *variables),
    ).fetchall()]


def meta_inputs(
    conn: sqlite3.Connection,
    issued_from: int,
    issued_to: int,
    model_ids: tuple = (),
    model_types: tuple = (),
) -> list:
    """member_id=0 rows issued in [issued_from, issued_to] from the given models,
    plus every model of the given types, with confidence and spread.

    Feeds meta_forecast: the current run (issued_from == issued_to) and the few
    earlier runs it looks back over. Either selector may be empty; with both
    empty nothing matches. The where clause is built from the non-empty arms so
    a model_ids-only call keeps the (model_id, member_id, issued_at) index.
    """
    arms = []
    params: list = [issued_from, issued_to]
    if model_ids:
        arms.append(f"f.model_id in ({','.join('?' * len(model_ids))})")
        params.extend(model_ids)
    if model_types:
        arms.append(f"m.type in ({','.join('?' * len(model_types))})")
        params.extend(model_types)
    if not arms:
        return []
    return conn.execute(
        f"""
        select f.model_id, m.name as model, f.variable, f.lead_hours, f.issued_at,
               f.value, f.valid_at, f.confidence, f.spread
        from forecasts f
        join models m on m.id = f.model_id
        where f.member_id = 0 and f.issued_at between ? and ?
          and ({' or '.join(arms)})
        """,
        params,
    ).fetchall()


def member_zero_history(conn: sqlite3.Connection, model_id: int, variable: str, since: int) -> list:
    """Scored member_id=0 rows of one model and variable whose valid_at is at or
    after `since`: issued_at, valid_at, lead_hours, error, spread.

    Error is never pruned, so this reaches back past the debugging window that
    nulls value and observed; spread is only present inside that window.
    """
    return conn.execute(
        """
        select issued_at, valid_at, lead_hours, error, spread
        from forecasts indexed by idx_forecasts_history_cover
        where model_id = ? and member_id = 0 and variable = ? and valid_at >= ?
          and error is not null and mae is not null and scored_at is not null
        """,
        (model_id, variable, since),
    ).fetchall()


def all_members_for_ensemble_models(conn: sqlite3.Connection) -> list:
    """Return all non-zero members for models that appear in the members table."""
    return conn.execute(
        """
        select mem.model_id, mo.name as model_name, mem.member_id, mem.name as member_name
        from members mem
        join models mo on mo.id = mem.model_id
        where mem.member_id > 0
        order by mem.model_id, mem.member_id
        """
    ).fetchall()


def external_corrected_source_mae(conn: sqlite3.Connection) -> list[dict]:
    """Return per-cell avg MAE for external_corrected's NWS and Tempest member groups.

    Rows are keyed by src ('nws' or 'tempest'), variable, lead_hours, hour_bucket.
    """
    return [dict(r) for r in conn.execute(
        """
        select
            case when member_id between 1 and 5 then 'nws' else 'tempest' end as src,
            variable,
            lead_hours,
            cast(strftime('%H', datetime(valid_at, 'unixepoch', 'localtime'))
                 as integer) / 6 as hour_bucket,
            avg(mae) as avg_mae,
            count(*) as n
        from forecasts
        where model_id = 202 and member_id between 1 and 10
          and scored_at is not null and mae is not null
        group by
            case when member_id between 1 and 5 then 'nws' else 'tempest' end,
            variable, lead_hours, hour_bucket
        order by variable, lead_hours, hour_bucket
        """
    ).fetchall()]


def multivariate_window_skill(conn: sqlite3.Connection) -> list[dict]:
    """Avg MAE per (member, variable, lead_hours) for multivariate_trend, joined with window_h."""
    return [dict(r) for r in conn.execute(
        """
        select f.member_id, m.window_h, f.variable, f.lead_hours,
               avg(f.mae) as avg_mae, count(*) as n
        from forecasts f
        join members m on m.model_id = f.model_id and m.member_id = f.member_id
        where f.model_id = 14 and f.member_id > 0
          and f.scored_at is not null and f.mae is not null
          and m.window_h is not null
        group by f.member_id, m.window_h, f.variable, f.lead_hours
        order by m.window_h, f.variable, f.lead_hours
        """
    ).fetchall()]


def all_weights_with_members(conn: sqlite3.Connection) -> list:
    return conn.execute(
        """
        select w.model_id, m.name as model_name, w.member_id,
               mem.name as member_name, w.variable, w.lead_hours, w.sector, w.weight
        from weights w
        join models m on m.id = w.model_id
        left join members mem on mem.model_id = w.model_id and mem.member_id = w.member_id
        order by w.model_id, w.member_id, w.variable, w.lead_hours, w.sector
        """
    ).fetchall()


def load_weights(conn: sqlite3.Connection, model_id: int) -> dict:
    rows = conn.execute(
        """
        select member_id, variable, lead_hours, sector, weight
        from weights
        where model_id = ?
        """,
        (model_id,),
    ).fetchall()
    return {(row["member_id"], row["variable"], row["lead_hours"], row["sector"]): row["weight"]
            for row in rows}


def save_weights(
    conn: sqlite3.Connection,
    model_id: int,
    weights_by_key: dict,
    updated_at: int,
) -> None:
    rows = [
        {
            "model_id": model_id,
            "member_id": member_id,
            "variable": variable,
            "lead_hours": lead_hours,
            "sector": sector,
            "weight": weight,
            "updated_at": updated_at,
        }
        for (member_id, variable, lead_hours, sector), weight in weights_by_key.items()
    ]
    conn.execute("begin")
    try:
        conn.executemany(
            """
            insert or replace into weights
                (model_id, member_id, variable, lead_hours, sector, weight, updated_at)
            values
                (:model_id, :member_id, :variable, :lead_hours, :sector, :weight, :updated_at)
            """,
            rows,
        )
        conn.execute("commit")
    except Exception:
        conn.execute("rollback")
        raise


def tempest_obs_in_range(conn: sqlite3.Connection, start_ts: int, end_ts: int) -> list[dict]:
    return [dict(r) for r in conn.execute(
        """
        select t.timestamp, t.air_temp, t.dew_point, t.station_pressure, t.wind_avg,
               t.wind_direction, t.solar_radiation, t.uv_index, t.wind_gust,
               t.lightning_count, t.precip_accum_day, t.precip_type,
               t.lightning_strike_count_last_3hr, t.relative_humidity,
               t.lightning_avg_distance, t.precip, t.wind_lull
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and t.timestamp >= ? and t.timestamp <= ?
        order by t.timestamp asc
        """,
        (start_ts, end_ts),
    ).fetchall()]


def tempest_solar_history(
    conn: sqlite3.Connection, start_ts: int, end_ts: int
) -> list:
    """Tempest obs with solar_radiation for the clearness index history chart."""
    return conn.execute(
        """
        select t.timestamp, t.solar_radiation
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and t.solar_radiation is not null
          and t.timestamp >= ? and t.timestamp <= ?
        order by t.timestamp asc
        """,
        (start_ts, end_ts),
    ).fetchall()


def tempest_delta_t_in_range(
    conn: sqlite3.Connection, start_ts: int, end_ts: int
) -> list[dict]:
    """Tempest obs with delta_t (wet-bulb depression, wxlog migration 004), for
    models that need this column's own trend. Not part of tempest_obs_in_range's
    shared row shape -- delta_t is station-derived with only partial coverage
    (populated when the Tempest firmware reports it), so it gets its own narrow
    query rather than widening the shared one for every NEEDS_ALL_OBS model.

    delta_t isn't in REQUIRED_COLUMNS (validate_schema doesn't demand it), so an
    older wxlog database predating its migration 004 -- or a test fixture with a
    trimmed tempest_obs schema -- won't have the column at all. Returns empty
    rather than raising in that case; callers already treat "no delta_t history"
    the same as "not enough of it yet"."""
    try:
        return [dict(r) for r in conn.execute(
            """
            select t.timestamp, t.delta_t
            from tempest_obs t
            join stations s on s.station_id = t.station_id
            where s.source = 'tempest'
              and t.delta_t is not null
              and t.timestamp >= ? and t.timestamp <= ?
            order by t.timestamp asc
            """,
            (start_ts, end_ts),
        ).fetchall()]
    except sqlite3.OperationalError:
        return []


def sky_cover_history(
    conn: sqlite3.Connection, start_ts: int, end_ts: int
) -> list:
    """NWS sky_cover observations for comparison with the clearness index."""
    return conn.execute(
        """
        select n.timestamp, n.sky_cover
        from nws_obs n
        join stations s on s.station_id = n.station_id
        where s.source = 'nws'
          and n.sky_cover is not null
          and n.timestamp >= ? and n.timestamp <= ?
        order by n.timestamp asc
        """,
        (start_ts, end_ts),
    ).fetchall()


def open_output_db(path: str) -> sqlite3.Connection:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(p), isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma journal_mode=WAL")
    conn.execute("pragma foreign_keys=on")
    return conn


def prune_old_forecast_details(conn: sqlite3.Connection, cutoff_ts: int) -> int:
    """Null out value/spread/observed/confidence on scored rows older than cutoff_ts.

    Keeps error/mae/scored_at forever for long-run accuracy trends; drops the
    raw forecast/observed pair, and the raw confidence value alongside them,
    once it's past its debugging usefulness (the longest actual consumer,
    recent_misses, only looks back 14 days). Never touches an unscored row —
    the scorer still needs value to compute error, and an unscored row this
    old is presumed still pending, not dead.
    """
    cur = conn.execute(
        """
        update forecasts
        set value = null, spread = null, observed = null, confidence = null
        where valid_at < ?
          and scored_at is not null
          and (value is not null or spread is not null or observed is not null
               or confidence is not null)
        """,
        (cutoff_ts,),
    )
    return cur.rowcount


def incremental_vacuum(conn: sqlite3.Connection, pages: int | None = None) -> None:
    """Reclaim freed pages left behind by prune_old_forecast_details.

    Requires auto_vacuum=incremental, set once via a one-time full VACUUM on
    the existing db (see docs/README.md) — this is a no-op otherwise.
    """
    if pages is None:
        conn.execute("pragma incremental_vacuum")
    else:
        conn.execute(f"pragma incremental_vacuum({int(pages)})")


def run_migrations(conn: sqlite3.Connection, migrations_dir: Path) -> None:
    # bootstrap tracking tables before checking what's applied
    conn.execute(
        "create table if not exists metadata (key text primary key, value text)"
    )
    conn.execute(
        "create table if not exists applied_migrations "
        "(filename text primary key, version integer, applied_at integer)"
    )

    migration_files = sorted(
        f for f in migrations_dir.glob("[0-9][0-9][0-9]_*.sql")
        if "sync-conflict" not in f.name
    )
    if not migration_files:
        return

    applied = {row[0] for row in conn.execute("select filename from applied_migrations")}

    # one-time backfill for a db that predates per-file tracking (a bare
    # schema_version watermark): trust it for files at or below it, so a
    # pre-existing install doesn't re-run everything from scratch. This does
    # NOT retroactively catch a file that already raced past the watermark
    # before this fix landed (repair that by hand) — it only closes the gap
    # going forward, where a lower-numbered file lands on disk after a
    # higher-numbered one already ran and advanced the watermark past it.
    if not applied:
        row = conn.execute(
            "select value from metadata where key = 'schema_version'"
        ).fetchone()
        if row is not None:
            watermark = int(row[0])
            now = int(datetime.datetime.now().timestamp())
            for f in migration_files:
                if int(f.name[:3]) <= watermark:
                    conn.execute(
                        "insert or ignore into applied_migrations "
                        "(filename, version, applied_at) values (?, ?, ?)",
                        (f.name, int(f.name[:3]), now),
                    )
                    applied.add(f.name)

    ran_any = False
    for f in migration_files:
        if f.name in applied:
            continue
        version = int(f.name[:3])
        # executescript issues an implicit commit before running; most DDL migrations
        # are idempotent via IF NOT EXISTS, but migrations using DROP TABLE are not
        # (020_sector_weights.sql). re-running on partial failure is only safe if the
        # migration does not destroy existing data
        conn.executescript(f.read_text())
        conn.execute(
            "insert or replace into applied_migrations "
            "(filename, version, applied_at) values (?, ?, ?)",
            (f.name, version, int(datetime.datetime.now().timestamp())),
        )
        applied.add(f.name)
        ran_any = True

    if ran_any:
        highest = max(int(f.name[:3]) for f in migration_files if f.name in applied)
        conn.execute(
            "insert or replace into metadata (key, value) values ('schema_version', ?)",
            (str(highest),),
        )


def next_migration_number(migrations_dir: Path) -> int:
    """Next free migration number, based on the highest-numbered file on disk."""
    migration_files = [
        f for f in migrations_dir.glob("[0-9][0-9][0-9]_*.sql")
        if "sync-conflict" not in f.name
    ]
    if not migration_files:
        return 1
    return max(int(f.name[:3]) for f in migration_files) + 1


def recent_misses(
    conn: sqlite3.Connection,
    since_ts: int,
    per_model: int = 10,
) -> list:
    """Top per_model largest errors per source within the lookback window.

    Ranks by mae/climo_mae so that variables on different scales compete fairly.
    """
    climo_rows = conn.execute(
        """
        select r.variable, r.lead_hours, r.sum_mae / r.n_mae as climo_mae
        from score_rollup r join models m on m.id = r.model_id
        where m.name = 'climatological_mean' and r.member_id = 0 and r.n_mae > 0
          and r.variable in ('temperature', 'dewpoint', 'pressure')
        """
    ).fetchall()
    climo_lookup: dict[tuple[str, int], float] = {
        (r["variable"], r["lead_hours"]): r["climo_mae"] for r in climo_rows
    }

    raw = conn.execute(
        """
        select f.model_id, f.model, m.type, f.variable, f.lead_hours,
               f.valid_at, f.value, f.observed, f.error, f.mae
        from forecasts f
        join models m on m.id = f.model_id
        where f.scored_at is not null
          and f.member_id = 0
          and f.valid_at >= ?
          and f.value is not null
        """,
        (since_ts,),
    ).fetchall()

    def rank_key(row) -> float:
        c = climo_lookup.get((row["variable"], row["lead_hours"]))
        return row["mae"] / c if c and c > 0 else row["mae"]

    by_model: dict[int, list] = {}
    model_type: dict[int, str] = {}
    for r in raw:
        by_model.setdefault(r["model_id"], []).append(r)
        model_type[r["model_id"]] = r["type"]

    # same ordering as the overall forecast skill table: ensemble first,
    # then external (newest model_id first), then base models by model_id
    def group_key(mid: int) -> tuple:
        t = model_type[mid]
        if t == "ensemble":
            return (0, mid)
        if t == "external":
            return (1, -mid)
        return (2, mid)

    out: list = []
    for mid in sorted(by_model, key=group_key):
        rows = sorted(by_model[mid], key=rank_key, reverse=True)[:per_model]
        rows.sort(key=lambda r: r["mae"], reverse=True)
        out.extend(rows)
    return out


def analog_candidates(
    conn: sqlite3.Connection,
    ts: int,
    lookback_sec: int = 365 * 86400,
) -> list:
    """One Tempest obs per historical day, each closest to ts's local time-of-day.

    Excludes the calendar day of ts. Uses circular time-of-day distance so that
    observations near midnight compare correctly across the day boundary.
    """
    dt = datetime.datetime.fromtimestamp(ts)
    tod_sec = dt.hour * 3600 + dt.minute * 60 + dt.second
    today_str = dt.strftime("%Y-%m-%d")
    since = ts - lookback_sec
    return conn.execute(
        """
        with
        raw as (
            select
                t.timestamp,
                t.air_temp,
                t.dew_point,
                t.station_pressure,
                t.wind_avg,
                t.precip_accum_day,
                date(t.timestamp, 'unixepoch', 'localtime') as obs_date,
                cast(strftime('%H', t.timestamp, 'unixepoch', 'localtime') as integer) * 3600
                + cast(strftime('%M', t.timestamp, 'unixepoch', 'localtime') as integer) * 60
                + cast(strftime('%S', t.timestamp, 'unixepoch', 'localtime') as integer)
                as local_tod
            from tempest_obs t
            join stations s on s.station_id = t.station_id
            where s.source = 'tempest'
              and t.timestamp >= :since
              and date(t.timestamp, 'unixepoch', 'localtime') != :today
        ),
        candidates as (
            select *,
                   min(abs(local_tod - :tod), 86400 - abs(local_tod - :tod)) as tod_diff
            from raw
        ),
        ranked as (
            select *,
                   row_number() over (partition by obs_date order by tod_diff) as rn
            from candidates
        )
        select timestamp, air_temp, dew_point, station_pressure, wind_avg, precip_accum_day, obs_date
        from ranked
        where rn = 1
        order by timestamp desc
        """,
        {"tod": tod_sec, "today": today_str, "since": since},
    ).fetchall()


def full_analog_candidates(
    conn: sqlite3.Connection,
    ts: int,
    lookback_sec: int | None = 365 * 86400,
    before_ts: int | None = None,
) -> list:
    """One Tempest obs per historical day, each closest to ts's local time-of-day.

    Like analog_candidates but returns all sensor columns for full-state similarity.
    Excludes the calendar day of ts. lookback_sec=None searches full history
    with no lower time bound. before_ts, when given, additionally excludes any
    observation at or after that timestamp -- the live system never needs this
    (ts is always "now", so nothing in the database is ever after it), but a
    walk-forward backtest simulating a past "current day" does: without this,
    a candidate pool built for a historical test day would leak in days that
    happen after it, which the live system could never have seen at the time.
    """
    dt = datetime.datetime.fromtimestamp(ts)
    tod_sec = dt.hour * 3600 + dt.minute * 60 + dt.second
    today_str = dt.strftime("%Y-%m-%d")
    since = ts - lookback_sec if lookback_sec is not None else 0
    before_clause = "and t.timestamp < :before_ts" if before_ts is not None else ""
    return conn.execute(
        f"""
        with
        raw as (
            select
                t.timestamp,
                t.air_temp,
                t.dew_point,
                t.station_pressure,
                t.wind_avg,
                t.wind_direction,
                t.wind_gust,
                t.solar_radiation,
                t.uv_index,
                t.precip_accum_day,
                t.lightning_count,
                t.precip,
                t.wind_lull,
                t.relative_humidity,
                t.battery,
                t.lightning_avg_distance,
                t.lightning_strike_last_distance,
                t.nc_rain,
                date(t.timestamp, 'unixepoch', 'localtime') as obs_date,
                cast(strftime('%H', t.timestamp, 'unixepoch', 'localtime') as integer) * 3600
                + cast(strftime('%M', t.timestamp, 'unixepoch', 'localtime') as integer) * 60
                + cast(strftime('%S', t.timestamp, 'unixepoch', 'localtime') as integer)
                as local_tod
            from tempest_obs t
            join stations s on s.station_id = t.station_id
            where s.source = 'tempest'
              and t.timestamp >= :since
              and date(t.timestamp, 'unixepoch', 'localtime') != :today
              {before_clause}
        ),
        candidates as (
            select *,
                   min(abs(local_tod - :tod), 86400 - abs(local_tod - :tod)) as tod_diff
            from raw
        ),
        ranked as (
            select *,
                   row_number() over (partition by obs_date order by tod_diff) as rn
            from candidates
        )
        select timestamp, air_temp, dew_point, station_pressure, wind_avg,
               wind_direction, wind_gust, solar_radiation, uv_index,
               precip_accum_day, lightning_count, precip, wind_lull,
               relative_humidity, battery, lightning_avg_distance,
               lightning_strike_last_distance, nc_rain, obs_date
        from ranked
        where rn = 1
        order by timestamp desc
        """,
        {"tod": tod_sec, "today": today_str, "since": since, "before_ts": before_ts},
    ).fetchall()


def list_models(conn: sqlite3.Connection) -> list[dict]:
    """Every registered model (id, name) — the full roster, independent of recent activity."""
    return [dict(r) for r in conn.execute("select id, name from models order by id")]


def run_browser_forecasts(conn: sqlite3.Connection, since_ts: int) -> list[dict]:
    """Per-run, per-model, per-lead temperature/dewpoint forecasts for the run browser.

    member_id=0 only (ensemble mean / single member) — every model is represented,
    not every ensemble member.
    """
    return [dict(r) for r in conn.execute(
        """
        select f.issued_at, f.model_id, m.name as model, f.variable, f.lead_hours,
               f.value, f.confidence, f.scored_at
        from forecasts f
        join models m on m.id = f.model_id
        where f.member_id = 0
          and f.variable in ('temperature', 'dewpoint')
          and f.issued_at >= ?
        order by f.issued_at, f.model_id, f.variable, f.lead_hours
        """,
        (since_ts,),
    ).fetchall()]


def run_browser_obs(conn: sqlite3.Connection, start_ts: int, end_ts: int) -> list[dict]:
    """Continuous Tempest temperature/dewpoint observations for the run browser's solid line."""
    return [dict(r) for r in conn.execute(
        """
        select t.timestamp, t.air_temp, t.dew_point
        from tempest_obs t
        join stations s on s.station_id = t.station_id
        where s.source = 'tempest'
          and t.timestamp >= ? and t.timestamp <= ?
        order by t.timestamp asc
        """,
        (start_ts, end_ts),
    ).fetchall()]


# nws (200) and tempest_forecast (201) are pure external forecasts we pass through
# unmodified — no correction applied, so no clamp either.
_DEWPOINT_CLAMP_EXCLUDED_MODEL_IDS = frozenset({200, 201})


def _clamp_dewpoint(rows: list[dict]) -> None:
    """dew point can never exceed air temperature; clamp in place."""
    temps = {}
    for row in rows:
        if row["variable"] == "temperature":
            key = (row["model_id"], row["member_id"], row["valid_at"], row["lead_hours"])
            temps[key] = row["value"]
    for row in rows:
        if row["variable"] != "dewpoint":
            continue
        if row["model_id"] in _DEWPOINT_CLAMP_EXCLUDED_MODEL_IDS:
            continue
        key = (row["model_id"], row["member_id"], row["valid_at"], row["lead_hours"])
        temp = temps.get(key)
        if temp is not None and row["value"] is not None and row["value"] > temp:
            row["value"] = temp


def insert_forecasts(conn: sqlite3.Connection, rows: list[dict]) -> None:
    normalized = [
        {
            **row,
            "member_id": row.get("member_id", 0),
            "spread": row.get("spread"),
            "confidence": row.get("confidence"),
        }
        for row in rows
    ]
    _clamp_dewpoint(normalized)
    conn.execute("begin")
    try:
        conn.executemany(
            """
            insert or ignore into forecasts
                (model_id, model, member_id, issued_at, valid_at, lead_hours, variable, value, spread, confidence)
            values
                (:model_id, :model, :member_id, :issued_at, :valid_at, :lead_hours, :variable, :value, :spread, :confidence)
            """,
            normalized,
        )
        conn.execute("commit")
    except Exception:
        conn.execute("rollback")
        raise
