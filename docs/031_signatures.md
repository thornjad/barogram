# signatures (model 31)

Specialist members that abstain almost always and speak only when a rare pattern shows in the
Tempest data. When one speaks, it states confidence from its own matches and its own spread,
the way `bogo` supplies its own matches (see [confidence.md](confidence.md), "Own-evidence
models"). The aim is to see over months whether confidence tracks accuracy for rare,
well-defined situations that the shared fingerprint matches poorly.

Temperature only. Tempest columns only, no outside data. Thresholds are station-relative where
the quantity depends on the site (the station is sheltered, so absolute wind gates mean nothing).

## Members

| id | name | fires when | forecast |
|----|------|-----------|----------|
| 1 | night_rebound_adv | run issued before 06:00 local, temperature at least 1.5 C above the lowest of the last 7h, and 3h pressure change at or below -1 hPa | now plus the mean change at each lead on past nights with the same signature |
| 2 | night_rebound_mix | same climb, 3h pressure change above -1 hPa | same, from the mixing nights |

A (group, lead) mean needs at least 3 distinct past nights, and a night counts once however long
its rebound lasts. Past nights are sampled at 00:00 to 05:00 local, hourly. Member 0 combines
whichever member fired, through the usual weight and confidence combination. Off signature every
row has a null value and a null confidence.

## Confidence

Each firing member passes its own matches to `confidence_for_cell`: one snapshot per past day at
the same clock time, similarity `exp(-(d / 1)^2)` over four scaled features (climb off the low
1.5 C, 3h pressure change 1.5 hPa, dewpoint depression 2 C, 3h temperature change 1.5 C), from
`models/_signatures.py` `kernel_matches`. Spread comes from the same matches
(`_confidence.own_spread`), not from the shared set. A member only earns evidence from matches
that have a scored run of the member, so the first weeks after a firing show confidence near 0.

## Why the registration is type base

A firing member feeds the ensemble through its tune weight times its confidence. A new member has
no tune weight until it has scored history, and `combine_pattern` drops members that lack a weight
whenever any other member in the cell has one, so it stays out of the ensemble until `tune` has
given it a weight. Off signature it adds
nothing.

## Backtest before building

Walk-forward over 255 nights of Tempest history, issue at 03:00 local, leads 1 to 6h, strictly
earlier nights only. Too few firings to resolve skill: 14 to 24 firings depending on the
threshold, forecast MAE about equal to the all-nights mean-change baseline (1.25 C against 1.21 C
at the 1.0 C threshold), and no stable rank correlation between confidence and error. That is why
the model ships as an observer: live firings are the only way to collect enough scored events.
Replaying the finished member over the same history fires on about 5% of nights.

The scripts are not in the repo. The grey day idea (damped midday rise under persistent cloud)
failed the same test, with a forecast worse than baseline, and is not included.

## Next signatures

Front passage with continuing cold advection, cold pool recovery after an outflow, and grey lock
with a persistent-cloud trigger. Each gets a numbered migration and its own member id, and none
is added without a backtest against the same baseline.
