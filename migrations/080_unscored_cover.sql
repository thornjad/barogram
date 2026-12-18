-- idx_forecasts_unscored now carries variable, value and scored_at, so the scorer's select reads
-- only this small index instead of one random table page per row (select_unscored took ~2 min
-- on a cold cache). scored_at is a key column because sqlite only treats the index as covering
-- when every column the query mentions, including the partial-index condition, is in it. rowid
-- (id) is implicit.
drop index if exists idx_forecasts_unscored;
create index idx_forecasts_unscored on forecasts (valid_at, variable, value, scored_at)
    where scored_at is null and value is not null;
