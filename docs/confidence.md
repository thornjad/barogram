# Confidence

## What it is

`weight` (see [tune.md](tune.md)) is a long-run skill score, how good a member has been on average. Confidence is a second, independent signal computed live at forecast time. It is the member's own claim about itself: *in situations like this one I have a lot of close evidence, and I did well on it.*

- **No evidence means 0.** A member with no matched past moments, or none with a scored run of its own, reports exactly 0.0, unless it has done well or badly over the last few hours (see Recent skill), which moves the number during the first 8 hours of lead.
- **One match means low.** A perfect record on a single match is low (about 16%) and well above the 0.1% combination floor.
- **High needs both.** A high confidence needs many close matches and good performance on them. It approaches 1 as evidence piles up, and never reaches it. Members spread across the whole range: some near 1% (unusual weather or a poor record), most mid-range, a few high.
- **No correction layer.** Nothing adjusts the number afterward. If it looks wrong, the formula has a bug and gets fixed, since there is nothing else to blame. Recent skill is part of the formula, not a patch on its result: it is a second piece of evidence, about today instead of days like it.

```
confidence = q * e(n_eff)
```

- `q` is how well the member did on its matches, a number from 0 to 1.
- `n_eff` is how much close evidence there is, a similarity-weighted match count.
- `e` turns that count into a number from 0 to 1.

Every value in this design that is marked *experimental* below is a first guess meant to change.

## Matching

Every run fingerprints its own current conditions and finds similar past moments (`find_default_matches` in `models/_confidence.py`, computed once per forecast run and shared by every model).

- **Candidates.** One Tempest snapshot per past day, the one nearest today's clock time. A future member that cares about a different time frame, for example a storm member that cares about what happened at 3 am, will bring its own matching.
- **Fingerprint.** 16 Tempest columns plus a 3 hour change in each, weighted by `FEATURE_WEIGHTS` and `TREND_FEATURE_WEIGHTS` and compared with sigma-normalized distance (`_similarity.distance`) divided by the root of the total weight (`distance_norm`), so distance is a root mean weighted squared z and editing a weight never moves the similarity cutoffs. Temperature, dewpoint and pressure carry the most weight. Noisy columns such as battery, lightning, gusts and UV stay in on purpose at low weight, because some members will want them. Relative humidity is out because it is a function of temperature and dewpoint and double counted them. On live data the noisy columns were about 14% of distance among the closest matches before the weights were lowered, and humidity 13%.
- **Pool.** The closest `match_pool(n)` candidates are kept (experimental: 200, or 25% of all candidate days when larger, so a multi-year history keeps its good matches), with no similarity gate at this stage. The pool exists only to bound computation.
- **Similarity** (`default_similarity`, experimental). A match is worth `exp(-(distance / _SIM_SCALE)²)` with `_SIM_SCALE = 0.8`, a number from 0 to 1, and exactly 0 in two cases. One is a distance beyond `_SIM_MAX_DISTANCE` (2.0). Both were widened from 0.6 and 1.1 on 2026-11-12, because live matches were few and each member's similarity mass (`n_eff`) too small, and the backtest scored the wider kernel best. The other is a difference in temperature, dewpoint or pressure from now of more than `_CRITICAL_LIMITS`, however close the rest of the fingerprint is. A past moment that is that different on a variable that defines the airmass says nothing about today. Zero-similarity matches are dropped, so conditions unlike anything recorded return no matches at all.
- **Same-day matches.** Each match is one snapshot of one calendar day, and a day matched more than once counts once.
- **Own matches.** A model with its own way of choosing and weighing matches passes its own list to `confidence_for_cell`. A match is a bare timestamp (similarity 1, which is what `analog` and `full_state_analog` hand in for the days their own forecasts selected) or a `(timestamp, similarity)` pair.

## The calculation

`confidence_for_cell` computes one `(model_id, member_id, variable, lead_hours)` cell from the member's scored history.

1. **Evidence per match.** For each match, average the member's scored runs within `_MATCH_HOUR_TOLERANCE_SEC` of that moment. Runs near the same moment become one piece of evidence, so back-to-back runs never count twice. Matches with no scored run nearby drop out.
2. **Performance per match.** `exp(-2 z²)` where `z` is the match's error divided by the spread (below). Small error against normal variation gives close to 1.
3. **Quantity.** `n_eff` is the sum of the similarities of the matches that have evidence.
4. **Quality.** `q` is the similarity-weighted average of the performances, so close matches count more and `q` says how good the member was, not how much data there is.
5. **Evidence curve** (experimental). `e(n) = n^p / (n^p + k^p)` with `p = 1.5`, a gentle saturating curve, so a typical member lands mid-range instead of bunched near 0 (the earlier cubic needed about 150 close matches and left every member under 1.1%). `e(0)` is exactly 0, `e(k)` is 50% and `e` stays below 1 forever. `k = _EVIDENCE_K0 · sqrt(candidate days / _EVIDENCE_REF_DAYS)`, with `_EVIDENCE_K0 = 3` against 245 days of history (the live measurement of 2026-11-12: median member `n_eff` about 3.75, 90th percentile about 6). `k` grows with the square root of history because `n_eff` itself grows about linearly with it, so the bar rises more slowly than the evidence and confidence still creeps up as data accumulates. It is about 16% at 1, 50% at 3, 74% at 6 and above 99% at 150 matches.

`q` does not grow with data and `e` does, so volume alone never makes a mediocre member confident and a perfect member still needs lots of close evidence.

**Spread.** `spread` is the natural variability of the value itself, lead hours out, on the matched days (`matched_day_spreads`, the population stdev of what the value actually was at the target time). It is the spread of the raw value and not of the change from now to then, because a change-based spread shrinks at short leads and grows at long ones purely from elapsed time, which made every model look unconfident at short leads and confident at long ones. The steep squared-exponential performance curve beat gentler alternatives in a real-data backtest of the ensemble.

**Zero.** The result is exactly 0.0 for a cell with no scored history, a history spanning 5 distinct days or fewer (`_MIN_HISTORY_DAYS`), a cell with no known spread, or no match that has a scored run near it. Every forecast row carries a real number and nothing returns `None`.

## Recent skill

The matched-day formula knows nothing about the last few hours. When the weather moves into something the history has few days like (the arrival of dry arctic air on 2026-12-14 left 3 of 277 candidate days within the critical limits, and every confidence fell about 100 times in one run), a model that has been right all morning still reports almost nothing. A human forecaster would trust that model a little more for the next few hours, and trust one that has been wrong a little less. Recent skill does that.

`CellHistory.recent_index(variable, now)` gives each member one number, `R`: the recency-weighted mean of its realized errors divided by its usual error in that cell. A realized error is a scored row of an earlier run whose valid time falls in the last 12 hours, weighted by `exp(-age / 3 h)`. `R` of about 1 is a typical stretch, below 1 a hot hand, above 1 a cold hand. It needs at least 2 realized rows, a cell with more than `_MIN_HISTORY_DAYS` distinct days for the usual error, and real scored rows only, never the filled ones. It is unknown (`None`) otherwise, and unknown means no change anywhere below. `set_run_time` (called by `cmd_forecast`) says what "now" is, and with it unset recent skill is off.

Everything fades with lead, `taper = max(0, 1 - lead / 8 h)`, because skill persistence fades: in the backtest the effect past +8 h was nil at best and hurt dewpoint at worst.

It is used in two places, and the two are deliberately different:

- **The stored confidence moves toward recent skill.** `lift_confidence` returns `(1 - w) * c + w * 0.6 / (1 + R^2)` with `w = 0.5 * taper`, in both directions. A hot hand lifts a collapsed confidence, a cold hand lowers a high one. This is the number on the dashboard, and `confidence_for_cell` applies it, so every row, member 0 included, gets it. On 20,914 test rows of every model's member 0 at leads 1 to 3, the rank correlation of stored confidence with the next normalized error was -0.24, with recent error alone +0.29, and with the lift -0.30. Where confidence was under 0.05 (4,845 rows) it was -0.09, +0.38 and -0.38.
- **A blend scales each member's influence against its peers.** `_inject` multiplies a member's influence by `exp(-4 * taper * (R - median R))`, the median taken over the members in that blend, after the 0.001 floor so a member at the floor can still move. A blend with fewer than 3 members that have an `R` is unchanged. A model passes nothing extra: `member_confidences` returns each confidence as a `Conf`, a float that also carries `R`, the taper, and `base`, the confidence before the lift. Any arithmetic on a `Conf` gives a plain float, which loses the recent skill and nothing else, so a model that rebuilds its confidences dict keeps working.
- **The blend uses `base`, not the lifted number.** In a replay of the real code on the ensemble's last 15 days, scaling influence alone cut temperature MAE at leads 1 to 3 by 7.5%, and scaling influence on top of the lifted confidences cut it by only 3.5%, because the lift evens out the differences the reweighting acts on. The ensemble reads base models' stored (lifted) confidences, so `blend_cells` undoes the lift with `unlift_confidence`, which is exact because a base model's member 0 and the ensemble's row for it share the same history and so the same `R`.

`meta_forecast` and `external_corrected` ask `member_confidences` for plain floats (`recent_in_blend=False`), and `sc_blend` strips the `Conf`, because the reweighting was not backtested on those blends. They still get the lifted stored confidence.

Backtest (2026-12-15 and 16, 30 days of stored rows, parameters chosen on Nov 14 to 29, results on Nov 30 to Dec 14, temperature and dewpoint only, pressure untested): ensemble leads 1 to 3, temperature MAE 0.974 to 0.900 °C (-7.5%, 208 wins to 161 losses), dewpoint 0.657 to 0.630 (-4.2%); leads 4 to 6, -3.9% and -1.4%; leads 7 to 12, about 0%. Feeding the same evidence 6 hours late lost most of the gain and 24 hours late reversed it, so the gain is recency and not stale tune weights. Inside 23 base models at leads 1 to 3 the same reweighting won 6,588 comparisons to 5,804 losses (-2.5% pooled MAE), but 7 models improved, 8 got worse and 8 were flat, and `diurnal_curve` got 13% worse. The gain is also uneven in time: in 7-day buckets from Nov 30 temperature MAE moved -0.6%, -6.0% and -15.2%, and the last bucket holds only Dec 14 and 15, the arctic air arrival, so a large part of the gain comes from one regime change. The parameters are experimental: window, time constant, taper, lift weight and level, beta and minimum peers (`_RECENT_*`).

## Filled history

The scheduled runs have always forecast leads 6, 12, 18 and 24. The hours between were added on 2026-09-10, so a cell such as +10 h had months less scored history than +12 h and almost no matched moments to learn from. `history_fill.filled_history` (used by `cmd_forecast` in place of the plain history load) adds the missing rows in memory:

- For each run with a scored forecast at both neighbouring anchors (0, 6, 12, 18, 24 hours), the forecast at an in-between lead is the straight line between them, scored against the observation nearest its own target time, the way `score.py` scores a real row.
- Lead 0 is the Tempest observation at issue time, so leads 1 to 5 lie on the line from now to the +6 h forecast.
- A run that has a real scored row at an hourly lead keeps it, and nothing synthetic is added there. Leads 6, 12, 18 and 24 are never synthesized.
- `prune` clears `value` and `observed` after 30 days but keeps `error`, so an older anchor's value is recovered as `error + observation at its valid time`.
- Nothing is written to the database. It affects confidence only. `tune` weights still read the stored rows.

Checked against 25 days of real hourly rows, the line reproduces the real error within about 0.1 degrees from +5 h up, and is too optimistic at +1 to +3 h for a model whose real short-lead shape is not linear (`diurnal_curve` dewpoint at +1 h: 0.48 on the line, 0.89 real). Filling lifts hourly cells from about 1 to 3% to the level of the 6/12/18/24 cells (dewpoint 12 to 25%, temperature 2 to 20%). Matches from before the first forecast (2026-04-10) stay uncovered, since there is nothing to interpolate. Recent skill never reads the synthetic rows, only the real scored ones.

## Member 0 has its own confidence

A multi-member model's member 0 is the model itself, one more member of whatever ensemble it belongs to, and its confidence is its own. It is never an average of its members' confidences. Members' confidences only weight how their values combine into member 0's value.

After the model runs and any self-correction blend, `_member_zero_confidence` in `barogram.py` gives every member 0 row a confidence by the same method any member uses, from member 0's own scored history (the past final values the model stored as member 0). This holds at every level, so the ensemble's headline is its own member 0 and a future model that has `barogram_ensemble` as a member would compute its own too. For single-member models whose member 0 already computed its own, the number is the same.

A model whose member 0 chooses its own evidence sets `STATES_OWN_MEMBER_ZERO_CONFIDENCE = True` and `cmd_forecast` leaves its member 0 alone. Only BOGO does.

## Models that choose their own evidence

Every model builds its members' confidences itself, and most call the shared `confidence_for_cell` with the shared matches. A model can instead hand in its own matches.

BOGO is the prototype. It picks a random subset of the shared matches, of random size (`_random_matches` in `models/bogo.py`), counts each as a perfect match, and states the confidence that follows from how it actually did on those days. That is the same calculation as every other model, with randomized inputs and no signature analysis. It is not seeded, so every call differs. A test that needs repeatability seeds `random` itself. BOGO's member 0 does the same from its own history.

**Own spread.** A model can also bring its own yardstick. `confidence_for_cell` and `member_confidences` take an optional `spread`: a float, or a callable `(variable, lead_hours) -> float | None`. When given, it replaces the shared spread for that call, with the same guards (a missing or non-positive value gives exactly 0.0). Omitted, the shared spread is read and nothing changes. `own_spread(conn_in, matches)` builds the callable from a model's own matches with the same calculation as `matched_day_spreads` (population stdev of the actual value lead hours out on those days, at least 2 days with a reading), so a specialist member that abstains except on a rare signature can scale z by how much the value varies on its own matched days. Compute it once per match list and reuse it across cells. BOGO does not use it and keeps the shared spread.

## Injecting confidence into a combination

Every weighted model shares one combination shape. `combine_pattern` in `models/_confidence.py` drops only the members missing a weight, multiplies each remaining member's weight by its confidence (floored at `_CONFIDENCE_FLOOR = 0.001`, so a member reporting 0% still counts for almost nothing without being fully excluded), uses the group's own average for a member whose confidence is unknown or 0.0 when no member's is known, renormalizes, and returns the combined value. It also returns an influence-weighted group confidence, which nothing stores as a model's confidence.

`external_corrected` blends two sources (NWS, Tempest) by inverse MAE, with each source's term also multiplied by its confidence. The four models with no combination step (`persistence`, `climatological_mean`, `nws`, `tempest_forecast`) compute confidence and attach it to the rows they emit.

## Confidence compounding through model chains

`pressure_consensus_transfer` and `inverse_pressure_transfer` read other base models' member 0 pressure values, already confidence-adjusted, and apply their own confidence on top, and their output flows into `barogram_ensemble`, which applies confidence a third time. This is an accepted consequence of leaving the models uniform. It also means their member rows carry a small share of confidence's effect into `tune`'s `huber_delta_per_variable` pool (see [database.md](database.md)), about 0.37% of that pool, which is not filtered because those rows are the two models' own predictions.

## Reading the report

`uv run barogram insights --calibration` adds a read-only calibration section (slow, about a minute, since it scans every scored row). For each 10-point band of stated confidence it reports the row count, the mean stated confidence, how often the forecasts landed inside a fixed band (2 °F for temperature and dewpoint, 1.5 hPa for pressure) and the mean error. Nothing in it feeds back into the number. Only rows whose confidence is still stored appear (`prune` clears it after 30 days). The band counts double as the spread histogram of confidence across runs.

## Limits

- Data is the limit today. The station has recorded since March 2026, so a member sees a handful of close matches (`n_eff` median about 3.75). The curve is scaled to that, so a typical good member sits around 30 to 50%. Unusual weather (few matches) or a poor record still gives low confidence, and the bar rises slowly with history (see the evidence curve).
- The fingerprint is still crude. Dewpoint trend alone is about 8 to 30% of the distance among close matches because its sigma is tight, and pressure similarity is weakly captured. The weights and cutoffs are experimental. The backtest (`make tune-similarity`, 245 test days, temperature, dewpoint and pressure at +3 h and +12 h, matches weighted by live similarity and each target scored against the no-matching baseline) shows matching beating the baseline at +12 h and roughly tying it at +3 h. The kernel width mattered more than the weight vector: scale 0.8 with cutoff 2.0 scored 0.984 against 1.023 for the old 0.6 and 1.1 (under 1 beats the baseline), and 1.0 scored 0.990. Weight vectors differ by about 0.01 to 0.02, so the choice between them is within noise. The live vector is the meteorologically tiered one (`guess-3`: pressure level 1.0 and its trend at full weight, temperature trend 0.8x, dewpoint trend 0.6x, wind direction 0.6), applied on meteorological grounds because the backtest scored it no better and no worse than the previous vector (`guess-2`).
- The shared spread is one yardstick per run, from the shared matches. A model whose matches differ a lot from them (a rare signature) should pass its own via `spread` (see Models that choose their own evidence), or its z is scaled by variability on days it does not use. Only the model's own members are affected; member 0 rebuilt by `_member_zero_confidence` in `barogram.py` still uses the shared spread unless the model sets `STATES_OWN_MEMBER_ZERO_CONFIDENCE` and computes it itself.
- A newly added model or member starts at 0.0 (too little history) and counts for almost nothing in any combination until it has scored history of its own.
- Recent skill was backtested on 30 days, one of which was a regime change, and only for temperature and dewpoint. Pressure uses the same code but was never tested. A combined forward test of the live pipeline has not been run.
- Long-lead and low-evidence confidences are tiny, which narrows the absolute differences between members. The ratios between them still weight the combination.
