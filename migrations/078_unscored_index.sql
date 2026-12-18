-- score reads only forecasts that carry a value and are not yet scored. idx_forecasts_scoring
-- (valid_at, scored_at) made that a walk over every past valid_at plus a table lookup for the
-- ~3M abstained rows (value null) that never score; this stays small and exact.
create index if not exists idx_forecasts_unscored on forecasts (valid_at)
    where scored_at is null and value is not null;
