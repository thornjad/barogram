-- score_rollup: running per-(model, member, variable, lead) totals over every scored forecast
-- row, so all-time summaries read a few thousand rows instead of scanning the whole forecasts
-- table (score_summary took ~500 s on 32M rows). sums and counts are kept separately for mae
-- and error so averages match `avg()` exactly, including rows where one of them is null.
--
-- triggers keep it exact through every path that touches scoring: the scorer setting
-- scored_at, a rescore migration nulling it again, and row deletes. `prune` only nulls
-- value/spread/observed/confidence, so it does not fire them.

create table if not exists score_rollup (
    model_id   integer not null,
    member_id  integer not null,
    variable   text    not null,
    lead_hours integer not null,
    n          integer not null,
    n_mae      integer not null,
    n_err      integer not null,
    sum_mae    real    not null,
    sum_err    real    not null,
    primary key (model_id, member_id, variable, lead_hours)
) without rowid;

-- triggers first, in the same transaction as the backfill, so no scored row is missed or
-- counted twice
create trigger if not exists score_rollup_remove_old
after update of scored_at, error, mae on forecasts
when old.scored_at is not null
begin
    update score_rollup
    set n       = n - 1,
        n_mae   = n_mae - (old.mae is not null),
        n_err   = n_err - (old.error is not null),
        sum_mae = sum_mae - coalesce(old.mae, 0),
        sum_err = sum_err - coalesce(old.error, 0)
    where model_id = old.model_id and member_id = old.member_id
      and variable = old.variable and lead_hours = old.lead_hours;
end;

create trigger if not exists score_rollup_add_new
after update of scored_at, error, mae on forecasts
when new.scored_at is not null
begin
    insert into score_rollup
        (model_id, member_id, variable, lead_hours, n, n_mae, n_err, sum_mae, sum_err)
    values
        (new.model_id, new.member_id, new.variable, new.lead_hours, 1,
         (new.mae is not null), (new.error is not null),
         coalesce(new.mae, 0), coalesce(new.error, 0))
    on conflict (model_id, member_id, variable, lead_hours) do update set
        n       = n + 1,
        n_mae   = n_mae + (new.mae is not null),
        n_err   = n_err + (new.error is not null),
        sum_mae = sum_mae + coalesce(new.mae, 0),
        sum_err = sum_err + coalesce(new.error, 0);
end;

create trigger if not exists score_rollup_remove_deleted
after delete on forecasts
when old.scored_at is not null
begin
    update score_rollup
    set n       = n - 1,
        n_mae   = n_mae - (old.mae is not null),
        n_err   = n_err - (old.error is not null),
        sum_mae = sum_mae - coalesce(old.mae, 0),
        sum_err = sum_err - coalesce(old.error, 0)
    where model_id = old.model_id and member_id = old.member_id
      and variable = old.variable and lead_hours = old.lead_hours;
end;

delete from score_rollup;

insert into score_rollup
    (model_id, member_id, variable, lead_hours, n, n_mae, n_err, sum_mae, sum_err)
select model_id, member_id, variable, lead_hours,
       count(*), count(mae), count(error),
       coalesce(sum(mae), 0), coalesce(sum(error), 0)
from forecasts
where scored_at is not null
group by model_id, member_id, variable, lead_hours;
