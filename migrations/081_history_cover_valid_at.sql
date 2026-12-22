-- idx_forecasts_history_cover gains valid_at and spread so two more cold full-history reads stop
-- fetching table rows one at a time: tune's raw_errors_by_sector / huber_delta_per_variable
-- (~85 min on 31M scored rows) and member_zero_history / external_corrected's error loads
-- (up to 40 min of a run). valid_at cannot be derived from issued_at + lead_hours (it is the
-- observation time plus the lead, a few minutes off), so it is stored. mae is the partial
-- index's condition and is set together with error on every scored row, so `mae is not null`
-- selects exactly the rows `error is not null` does.
drop index if exists idx_forecasts_history_cover;
create index idx_forecasts_history_cover on forecasts
    (model_id, member_id, issued_at, variable, lead_hours, mae, value, error, valid_at, spread)
    where mae is not null and scored_at is not null;
