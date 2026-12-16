-- covering index for a member's scored history (db.model_error_history / model_history_rows).
-- forecast reads every scored row of each member, going through idx_forecasts_dedup and then
-- fetching mae, value and error from the table one row at a time: ~7 s for 79k rows, about
-- 3000 s of one run across all members. With the columns in the index the same read took
-- ~0.1 s in a measured clone. the where clause matches both queries' filters exactly, which
-- sqlite needs in order to use a partial index.

create index if not exists idx_forecasts_history_cover on forecasts
    (model_id, member_id, issued_at, variable, lead_hours, mae, value, error)
    where mae is not null and scored_at is not null;
