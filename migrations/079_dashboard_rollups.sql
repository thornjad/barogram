-- three more exact rollups for dashboard queries that re-scanned the whole forecasts table
-- every run (130-300 s each once the page cache is cold):
--   score_rollup_day   member 0 mae by (utc issued day, model, variable, lead): accuracy_windows
--   score_rollup_hour  member 0 error/mae by (local valid hour, model, variable): diurnal_errors
--   scored_runs        scored-row count per issued_at: accuracy_run_count_multi
-- triggers keep them exact through scoring, rescoring and deletes, like score_rollup (076).
-- accuracy_windows reads whole utc days, so a window starts at the first day boundary on or
-- after its cutoff instead of mid-day.

create table if not exists score_rollup_day (
    day        integer not null,
    model_id   integer not null,
    variable   text    not null,
    lead_hours integer not null,
    n_mae      integer not null,
    sum_mae    real    not null,
    primary key (day, model_id, variable, lead_hours)
) without rowid;

create table if not exists score_rollup_hour (
    hour     integer not null,
    model_id integer not null,
    variable text    not null,
    n        integer not null,
    n_mae    integer not null,
    n_err    integer not null,
    sum_mae  real    not null,
    sum_err  real    not null,
    primary key (hour, model_id, variable)
) without rowid;

create table if not exists scored_runs (
    issued_at integer primary key,
    n         integer not null
) without rowid;

create trigger if not exists score_rollup_day_remove_old
after update of scored_at, error, mae on forecasts
when old.scored_at is not null and old.member_id = 0
begin
    update score_rollup_day
    set n_mae = n_mae - (old.mae is not null), sum_mae = sum_mae - coalesce(old.mae, 0)
    where day = cast(old.issued_at / 86400 as integer) and model_id = old.model_id
      and variable = old.variable and lead_hours = old.lead_hours;
end;

create trigger if not exists score_rollup_day_add_new
after update of scored_at, error, mae on forecasts
when new.scored_at is not null and new.member_id = 0
begin
    insert into score_rollup_day (day, model_id, variable, lead_hours, n_mae, sum_mae)
    values (cast(new.issued_at / 86400 as integer), new.model_id, new.variable, new.lead_hours,
            (new.mae is not null), coalesce(new.mae, 0))
    on conflict (day, model_id, variable, lead_hours) do update set
        n_mae = n_mae + (new.mae is not null), sum_mae = sum_mae + coalesce(new.mae, 0);
end;

create trigger if not exists score_rollup_day_remove_deleted
after delete on forecasts
when old.scored_at is not null and old.member_id = 0
begin
    update score_rollup_day
    set n_mae = n_mae - (old.mae is not null), sum_mae = sum_mae - coalesce(old.mae, 0)
    where day = cast(old.issued_at / 86400 as integer) and model_id = old.model_id
      and variable = old.variable and lead_hours = old.lead_hours;
end;

create trigger if not exists score_rollup_hour_remove_old
after update of scored_at, error, mae on forecasts
when old.scored_at is not null and old.member_id = 0
begin
    update score_rollup_hour
    set n = n - 1, n_mae = n_mae - (old.mae is not null), n_err = n_err - (old.error is not null),
        sum_mae = sum_mae - coalesce(old.mae, 0), sum_err = sum_err - coalesce(old.error, 0)
    where hour = cast(strftime('%H', datetime(old.valid_at, 'unixepoch', 'localtime')) as integer) and model_id = old.model_id and variable = old.variable;
end;

create trigger if not exists score_rollup_hour_add_new
after update of scored_at, error, mae on forecasts
when new.scored_at is not null and new.member_id = 0
begin
    insert into score_rollup_hour (hour, model_id, variable, n, n_mae, n_err, sum_mae, sum_err)
    values (cast(strftime('%H', datetime(new.valid_at, 'unixepoch', 'localtime')) as integer), new.model_id, new.variable, 1, (new.mae is not null),
            (new.error is not null), coalesce(new.mae, 0), coalesce(new.error, 0))
    on conflict (hour, model_id, variable) do update set
        n = n + 1, n_mae = n_mae + (new.mae is not null), n_err = n_err + (new.error is not null),
        sum_mae = sum_mae + coalesce(new.mae, 0), sum_err = sum_err + coalesce(new.error, 0);
end;

create trigger if not exists score_rollup_hour_remove_deleted
after delete on forecasts
when old.scored_at is not null and old.member_id = 0
begin
    update score_rollup_hour
    set n = n - 1, n_mae = n_mae - (old.mae is not null), n_err = n_err - (old.error is not null),
        sum_mae = sum_mae - coalesce(old.mae, 0), sum_err = sum_err - coalesce(old.error, 0)
    where hour = cast(strftime('%H', datetime(old.valid_at, 'unixepoch', 'localtime')) as integer) and model_id = old.model_id and variable = old.variable;
end;

create trigger if not exists scored_runs_remove_old
after update of scored_at, error, mae on forecasts
when old.scored_at is not null
begin
    update scored_runs set n = n - 1 where issued_at = old.issued_at;
end;

create trigger if not exists scored_runs_add_new
after update of scored_at, error, mae on forecasts
when new.scored_at is not null
begin
    insert into scored_runs (issued_at, n) values (new.issued_at, 1)
    on conflict (issued_at) do update set n = n + 1;
end;

create trigger if not exists scored_runs_remove_deleted
after delete on forecasts
when old.scored_at is not null
begin
    update scored_runs set n = n - 1 where issued_at = old.issued_at;
end;

delete from score_rollup_day;
insert into score_rollup_day (day, model_id, variable, lead_hours, n_mae, sum_mae)
select cast(issued_at / 86400 as integer), model_id, variable, lead_hours,
       count(mae), coalesce(sum(mae), 0)
from forecasts
where scored_at is not null and member_id = 0
group by 1, model_id, variable, lead_hours;

delete from score_rollup_hour;
insert into score_rollup_hour (hour, model_id, variable, n, n_mae, n_err, sum_mae, sum_err)
select cast(strftime('%H', datetime(valid_at, 'unixepoch', 'localtime')) as integer),
       model_id, variable, count(*), count(mae), count(error),
       coalesce(sum(mae), 0), coalesce(sum(error), 0)
from forecasts
where scored_at is not null and member_id = 0
group by 1, model_id, variable;

delete from scored_runs;
insert into scored_runs (issued_at, n)
select issued_at, count(*) from forecasts where scored_at is not null group by issued_at;
