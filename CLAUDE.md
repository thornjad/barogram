# Barogram

Personal weather forecast ensemble. Reads from wxlog's SQLite DB (read-only,
synced via Syncthing) and writes forecasts to a local barogram.db.

## Running commands

Always use `uv run barogram <command>`. Never invoke Python directly.

| Command      | Description                                          |
|--------------|------------------------------------------------------|
| `forecast`   | Run all models, write forecast rows                  |
| `score`      | Score past forecasts against observations            |
| `prune`      | Null out raw value/spread/observed/confidence past a debugging window (default 30 days) |
| `tune`       | Compute skill-score member weights from scoring history |
| `dashboard`  | Regenerate dashboard.html                            |
| `conditions` | Print latest Tempest and NWS observations            |
| `query`      | Run a SQL query against barogram.db or wxlog         |
| `insights`   | Emit forecast + accuracy summary as JSON (or `--format table`). `--calibration` adds a confidence-calibration section (slow, about a minute: scans every scored row): per 10-point band of stated confidence, row count, hit rate inside 2 °F / 2 °F / 1.5 hPa, mean error |
| `tune-similarity` | Backtest candidate analog-matching feature-weight vectors against held-out skill |
| `doctor` | Check for orphaned members and report next free migration/member_id |
| `runs` | Report scheduled-run timings from the metrics files: per-run and per-step durations, skipped or missed launchd slots (`--days N`, `--run ID` for per-model/span/slow-query detail, `--format json`) |

There is no `run` subcommand. `make run` composes the full cycle — `score`, then
`forecast`, then `dashboard`, then `prune` — as separate steps, and stops if `forecast`
exits non-zero, so a stale or empty forecast never reaches the dashboard or publish step.
`forecast` exits 1 if the input DB is missing/invalid, if the latest Tempest observation
is over an hour old (`_STALE_OBS_THRESHOLD_SEC`), or if zero forecast rows were written
overall — a single model raising an exception is caught, logged, and skipped, it does not
abort the run by itself. The scheduled run (`~/.local/bin/barogram-run`, fired every 3 hours
by launchd) runs `score`, `tune --if-due`, `forecast`, `dashboard`, then `prune --if-due`.
`--if-due` is a freshness guard: the step runs only if it has not run since the most recent
Monday 09:00 local, so the 09:00 run does the weekly work and a later run catches up if 09:00
was missed. The guard anchors to that calendar slot, not to the last run's time, so a late
catch-up never shifts later weeks off Monday 09:00. A `tune` or `prune` failure does not block
the forecast. `make tune` runs `score`, then the
skill-weight tuning step (`make tune-weights`, i.e. `barogram tune`) — the manual
equivalent. `make full` runs
`tune` then the full `run` cycle — use it when weights are stale and a forecast is due.
`make tune-similarity` is separate and not part of `tune`'s weekly cycle — it backtests
analog-matching weight vectors (see `similarity_tune.py`) and is run manually while that
work is still being decided.

`prune` only nulls `value`/`spread`/`observed`/`confidence` on already-scored rows older
than the cutoff — `error`/`mae`/`scored_at` and everything else stay forever for long-run
accuracy trends. It never deletes rows and never touches an unscored row. Freed pages
aren't reclaimed until `auto_vacuum=incremental` is enabled, which needs a one-time
full `VACUUM` on the existing db (`sqlite3 barogram.db "pragma auto_vacuum=incremental; vacuum;"`,
needs ~1.5GB free disk headroom and briefly locks the db) — `prune` runs
`pragma incremental_vacuum` every time regardless, but it's a no-op until that's done.

### Run metrics and logs

`metrics.py` appends JSONL events to `~/Library/Logs/barogram/metrics-YYYY-MM-DD.jsonl`
(never to barogram.db): `py_start`/`py_end` per command (wall, rusage, counts, db sizes),
`span`, `model` and `query` (dashboard db calls over 1 s) events. `scripts/barogram-run`
(symlinked from `~/.local/bin/barogram-run`) adds `run_start`/`step`/`run_end` with a
shared `BAROGRAM_RUN_ID`, and writes daily `barogram-DATE.log` / `barogram-error-DATE.log`
files with 30-day cleanup (log lines get timestamps when not a terminal). Metrics code
swallows its own errors; `BAROGRAM_METRICS=0` disables it (tests do). Skipped triggers
are inferred by `runs` from the plist schedule versus recorded runs. Never add metrics
writes to barogram.db or a call that can raise into a step.

### Data investigation with `query`

Use `query` to investigate patterns without writing custom Python. DB paths come from `barogram.toml` automatically.

```bash
# query barogram.db (default)
uv run barogram query "select model, variable, lead_hours, avg(mae) as avg_mae from forecasts where scored_at is not null group by model, variable, lead_hours order by avg_mae"

# query the wxlog input DB
uv run barogram query --input "select date(timestamp, 'unixepoch', 'localtime') as day, avg(air_temp) from tempest_obs group by day order by day desc limit 30"

# JSON output for richer analysis
uv run barogram query --format json "select * from forecasts where scored_at is not null order by issued_at desc limit 20"
```

Flags: `--input` targets wxlog; `--format json` emits JSON instead of a table.

## Adding a model

1. Create `models/<name>.py` with:
   - `MODEL_ID: int` — next unused ID
   - `MODEL_NAME: str`
   - `NEEDS_CONN_IN = True` if the model needs historical input DB access, else omit
   - `NEEDS_CONN_OUT = True` if the model needs output DB access, else omit. Needed by nearly every base model now (all but `persistence`, `climatological_mean`, `nws`, `tempest_forecast`), mainly to add a standard self-correction member via `models/_self_correction.py` — see [Standard self-correction member](docs/self_correction.md) and "Adding it to another model" there (registering a `raw_mix` member at id `-1` turns on the blend of that member into member 0)
   - `NEEDS_WEIGHTS = True` if the model accepts skill-score member weights, else omit
   - `NEEDS_CONF = True` if the model needs the barogram config (e.g. external API URLs), else omit
   - `NEEDS_ALL_OBS = True` if the model needs the full Tempest obs history for the run (shared/computed once, not per-model), else omit
   - `NEEDS_LOCATION = True` if the model needs the Tempest station's lat/lon/elevation, else omit
   - `NEEDS_MATCH_HISTORY = True` if the model feeds per-cell confidence — nearly every model does. Adds two kwargs: `member_history` (scored error history per member, for `models/_confidence.py`'s `confidence_for_cell`) and `default_matches` (shared analog-day matches computed once via `_confidence.find_default_matches`)
   - `run(obs, issued_at, *, conn_in=None, conn_out=None, weights=None, conf=None, all_obs=None, location=None, member_history=None, default_matches=None) -> list[dict]` returning forecast dicts — accept only the kwargs your `NEEDS_*` flags request

2. Add a new numbered migration file in `migrations/` (never edit `001_baseline.sql` —
   every model added since baseline landed as its own file, e.g.
   `migrations/067_trend_climo_blend.sql`) with an `insert or ignore` for the model row
   (models table) and a row for each member (members table). Single-member models need
   one members row: `(model_id, 0, null)`. A migration that permanently retires a model
   uses `delete from members where model_id = ...` / `delete from models where id = ...`
   (see `migrations/037_remove_precip.sql`) — a removed model's ID is gone from the live
   `models` table and should not reappear in the inventory below.

3. Add the model to `_MODELS` in `barogram.py`.

4. Add a doc page `docs/00N_<name>.md` and a row to `docs/README.md`.

### Forecast dict keys

Every dict returned by `run()` must have these keys:

```python
{
    "model_id": int,
    "model": str,
    "issued_at": int,    # unix epoch
    "valid_at": int,     # unix epoch
    "lead_hours": int,   # 1 through 24 (hourly); see models/_climo_weights.py's LEAD_HOURS
    "variable": str,     # "temperature" | "dewpoint" | "pressure"
    "value": float | None,
    # optional — single-member models may omit; insert_forecasts applies defaults
    "member_id": int,    # default 0; 1+ for named members of a multi-member model
    "spread": float | None,  # default None; non-None only on member_id=0 rows
                             # for multi-member models (ensemble spread)
    "confidence": float | None,  # default None; per-cell confidence from
                                  # models/_confidence.py's confidence_for_cell,
                                  # written on every row (member rows and the
                                  # member_id=0 row alike, each its own, never an average) — see docs/confidence.md
}
```

`value=None` is valid — the scoring engine skips those rows.

### Multi-member models

A multi-member model produces one batch of rows per member (member_id 1+), plus a
member_id=0 row per (lead_hours, variable) holding the ensemble mean as `value` and the
ensemble spread as `spread`. All members share the same `issued_at`.

Register each `(model_id, member_id, name)` pair in the members table via that model's
own numbered migration file (not `001_baseline.sql`). Member names should be short descriptive labels
(e.g. `"week-heavy"`, `"exponential"`). The member_id=0 row has `name=null`.

**What member_id=0 holds.** `run()` emits member 0 as the model's raw mix. For a model
that stores a raw mix (a `raw_mix` member at id `-1` in `members`, which also turns the
blend on), `sc_blend.apply` runs in `cmd_forecast` before the rows are inserted: it adds
a `raw_mix` row (member -1, a copy of the raw mix) and replaces member 0 with the raw
mix blended with the model's self-correction members at their stored tune weights. So
the stored member 0 is the model's final output, and `raw_mix` is its output without
self-correction. See [Standard self-correction member](docs/self_correction.md).

## SQL style

All SQL keywords must be lowercase — `select`, `insert`, `create table`, `where`, `join`,
`order by`, etc. This applies to both `.sql` migration files and inline SQL strings in
Python. Data types (`integer`, `text`, `real`) and functions (`avg`, `count`, `cast`) are
lowercase as well.

## Model inventory

| ID  | Name                         | Type     | Status |
|-----|------------------------------|----------|--------|
| 1   | persistence                  | base     | done   |
| 2   | climatological_mean          | base     | done   |
| 3   | weighted_climatological_mean | base     | done   |
| 4   | climo_deviation              | base     | done   |
| 5   | pressure_tendency            | base     | done   |
| 6   | diurnal_curve                | base     | done   |
| 7   | airmass_diurnal              | base     | done   |
| 8   | analog                       | base     | done   |
| 9   | surface_signs                | base     | done   |
| 10  | synoptic_state_machine       | base     | done   |
| 12  | bogo                         | base     | done   |
| 13  | full_state_analog            | base     | done   |
| 14  | multivariate_trend           | base     | done   |
| 15  | dry_airmass_diurnal          | base     | done   |
| 16  | pressure_trend_cascade       | base     | done   |
| 17  | pressure_damped_diurnal      | base     | done   |
| 18  | pressure_consensus_transfer  | base     | done   |
| 19  | inverse_pressure_transfer    | base     | done   |
| 20  | wind_veer_detector           | base     | done   |
| 21  | frontal_trigger              | base     | done   |
| 22  | dewpoint_tendency            | base     | done   |
| 23  | solar_ramp                   | base     | done   |
| 24  | regime_stability             | base     | done   |
| 25  | diurnal_rate_anomaly         | base     | done   |
| 26  | storm_trajectory             | base     | done   |
| 27  | pressure_trajectory          | base     | done   |
| 28  | radiational_cooling          | base     | done   |
| 29  | moisture_trajectory          | base     | done   |
| 30  | trend_climo_blend            | base     | done   |
| 31  | signatures                   | base     | done   |
| 100 | barogram_ensemble            | ensemble | done   |
| 101 | ensemble_bias_correction     | base     | retired: now barogram_ensemble's self_correction member 101 |
| 200 | nws                          | external | done   |
| 201 | tempest_forecast             | external | done   |
| 202 | external_corrected           | external | done   |
| 300 | meta_forecast                | meta     | done   |

ID 11 (`airmass_precip`) was a precip-probability model, fully removed along with the
`precip_prob` variable in `migrations/037_remove_precip.sql` — its ID is retired, not
gapped by accident, and should not be reused. Generated from the live `models` table
(`uv run barogram query "select id, name, type from models order by id"`), not from a raw
grep of `insert or ignore` lines across migrations, which misses later `delete`s.

## Database schemas

### barogram.db (output DB — read/write)

**`models`** — one row per model
| Column | Type | Notes |
|--------|------|-------|
| `id` | integer PK | model ID |
| `name` | text | unique model name |
| `type` | text | `'base'`, `'ensemble'`, `'external'`, or `'meta'` |

**`forecasts`** — one row per (model, member, variable, lead, run)
| Column | Type | Notes |
|--------|------|-------|
| `id` | integer PK autoincrement | |
| `model_id` | integer FK → models | |
| `model` | text | denormalized name |
| `member_id` | integer | 0 = single/ensemble mean; 1+ = named members |
| `issued_at` | integer | Unix epoch of forecast run |
| `valid_at` | integer | Unix epoch of forecast target time |
| `lead_hours` | integer | 1 through 24, hourly |
| `variable` | text | `temperature`, `dewpoint`, `pressure` |
| `value` | real | forecast value (NULL = model abstained) |
| `spread` | real | std dev across members; non-NULL only on member_id=0 for multi-member models |
| `confidence` | real | confidence from `models/_confidence.py` (0 to 1, never 1): quality of the member's record on its matched past moments times how much evidence there is. 0 with no evidence. Nulled by `prune` past the debugging window. See [docs/confidence.md](docs/confidence.md) |
| `observed` | real | filled by scorer; actual observed value |
| `error` | real | filled by scorer; signed error (forecast − observed) |
| `mae` | real | filled by scorer; absolute error |
| `scored_at` | integer | Unix epoch when scored; NULL = not yet scored |

**`members`** — registry of valid (model_id, member_id) pairs
| Column | Type | Notes |
|--------|------|-------|
| `model_id` | integer FK → models | |
| `member_id` | integer | 0 = ensemble mean / single member |
| `name` | text | short label (NULL for member_id=0) |

**`weights`** — skill-score weights computed by `tune`
| Column | Type | Notes |
|--------|------|-------|
| `model_id` | integer FK → models | |
| `member_id` | integer | 1+ only |
| `variable` | text | |
| `lead_hours` | integer | |
| `sector` | integer | 0=night(00-05), 1=morning(06-11), 2=afternoon(12-17), 3=evening(18-23) |
| `weight` | real | normalized so members in a group sum to 1 |
| `updated_at` | integer | Unix epoch of last `tune` run |

**`metadata`** — key/value store
| Key | Value |
|-----|-------|
| `schema_version` | current migration version (integer as string) |
| `last_forecast` | Unix epoch of most recent `forecast` or `run` |
| `last_prune` | Unix epoch of most recent `prune` |
| `last_tune` | Unix epoch of most recent `tune` |

### wxlog-read-only.db (input DB — read-only)

**`tempest_obs`** — Tempest PWS observations (~5 min cadence)
| Column | Type | Notes |
|--------|------|-------|
| `station_id` | text | Tempest device ID |
| `timestamp` | integer | Unix epoch |
| `air_temp` | real | °C |
| `dew_point` | real | °C |
| `station_pressure` | real | hPa (not sea-level adjusted) |
| `wind_avg` | real | m/s |
| `wind_gust` | real | m/s |
| `wind_direction` | real | degrees |
| `precip_accum_day` | real | mm since midnight local |
| `solar_radiation` | real | W/m² |
| `uv_index` | real | |
| `lightning_count` | integer | |

**`nws_obs`** — NWS ASOS observations (~hourly)
| Column | Type | Notes |
|--------|------|-------|
| `station_id` | text | ICAO station ID |
| `timestamp` | integer | Unix epoch |
| `air_temp` | real | °C |
| `dew_point` | real | °C |
| `wind_speed` | real | m/s |
| `wind_direction` | real | degrees |
| `sea_level_pressure` | real | hPa (SLP) |
| `sky_cover` | text | e.g. `'CLR'`, `'FEW'`, `'OVC'` |
| `raw_metar` | text | |

**`stations`** — station metadata
| Column | Type | Notes |
|--------|------|-------|
| `station_id` | text PK | |
| `source` | text | `'tempest'` or `'nws'` |
| `name` | text | human-readable name |
| `latitude` | real | |
| `longitude` | real | |
| `elevation` | real | m ASL (ground elevation) |
| `agl` | real | m above ground level (sensor height) |

All timestamps are Unix epoch integers (seconds since 1970-01-01 UTC). Use `datetime(timestamp, 'unixepoch', 'localtime')` in SQLite queries to convert to local time.

## Playwright / screenshots

When using Playwright (MCP tools or the scripts in `screenshots/`) always save screenshots
to `/tmp/barogram-screenshots/`. Never save PNGs inside the repo directory.

The `screenshots/` directory contains capture scripts (`capture.js`, `capture-states.js`,
`zoom-*.js`) that are gitignored along with the directory itself. Each script already
creates `/tmp/barogram-screenshots/` and writes there. Run them with:

```bash
node screenshots/capture.js
```

## Key files

- `barogram.py` — CLI entry point; `_MODELS` list controls which models run
- `db.py` — all database access; input DB is read-only, output DB is read-write
- `config.py` — loads `barogram.toml`
- `metrics.py` / `runs_report.py` — run metrics emitter and the `runs` report (see Run metrics and logs)
- `scripts/barogram-run` — the launchd wrapper (tracked here, symlinked to `~/.local/bin/`)
- `sc_blend.py` — blends a model's self-correction members into its member 0 (see docs/self_correction.md)
- `history_fill.py` — builds each member's confidence history, interpolating scored forecasts at the lead hours between 0/6/12/18/24 so hourly cells get the evidence the 6-hour leads have (see docs/confidence.md "Filled history")
- `score.py` — matches forecasts to observations within ±30 min
- `dashboard.py` — generates `dashboard.html`
- `fmt.py` — shared formatting helpers
- `sync.py` — Syncthing API integration; polls for idle state before each run
- `similarity_tune.py` — backtests candidate analog-matching feature-weight vectors, adjacent to but separate from `tune`'s ensemble skill-score weighting
- `migrations/` — numbered SQL files, run automatically at startup
- `models/` — one file per model, plus shared helpers `_confidence.py` (shared matching and per-cell confidence), `_similarity.py` (analog-day matching), `_climo_weights.py`, `_utils.py`, `_self_correction.py` (standard self-correction member template), `_pressure_sanity.py` (clamps predicted pressure to physical range), `_pressure_tide.py` (learns/removes the station's solar pressure tide)
- `docs/` — one Markdown doc per model plus `README.md` index, `database.md` (schema evolution rules), `confidence.md`, `tune.md`, `self_correction.md`; `docs/plans/` holds past implementation-plan writeups, reference only
- `tests/` — pytest suite; run with `make test` or `uv run pytest tests/`

## Config

`barogram.toml` is gitignored. Copy from `barogram.example.toml` and set:

```toml
[barogram]
input_db = "/path/to/wxlog-read-only.db"
output_db = "/path/to/barogram.db"

[tempest]
station_id = ""  # WeatherFlow station ID; required for the tempest_forecast model (201)
token = ""       # API token from swd.weatherflow.com; required for tempest_forecast
```

`tempest_forecast` silently abstains (no rows) if `station_id`/`token` are unset — the
`[tempest]` block is optional for every other command but required for that one model.

## Setup on a new machine

```bash
git clone https://github.com/thornjad/barogram
uv sync
cp barogram.example.toml barogram.toml            # then edit paths
cp barogram.example.local.toml barogram.local.toml  # then add Syncthing API key + folder ID
uv run barogram conditions                        # verify
```

`barogram.local.toml` is machine-specific and gitignored/stignored. The Syncthing API key
is at `~/Library/Application Support/Syncthing/config.xml` (`<apikey>`), or in the
Syncthing web UI under Actions > Settings. The folder ID for the thornlog folder is
visible next to the folder name in the web UI.
