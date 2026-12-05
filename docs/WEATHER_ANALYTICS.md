# Workstream B — Weather Analytics

## Scope and status

The existing `analytics.py`, ETL, scoring interfaces, and shared configuration are unchanged. This update adds reproducible analytical functions, Spark SQL queries, plots, a runner and tests. The 2024 NOAA pilot is a development dataset, not the final 2000–2025 experiment.

## Reproduce the pilot

Use the existing Python virtual environment and JDK 17. From the repository root:

```bash
python -m pytest -q
python scripts/run_weather_analytics.py --source-kind noaa
```

Default input: `data/processed/pilot_2024/clean_daily.parquet`. The CLI writes small aggregate CSVs and provenance metadata under `reports/experiments/weather_analytics_run_pilot_2024/`, figures under `reports/figures/weather_analytics_pilot_2024/`, and Parquet outputs under `data/processed/pilot_2024/analytics/`. Re-running overwrites those named outputs. No input data are modified. Use distinct output directories for each experiment.

The notebook reads the completed output without starting another Spark application. Set its paths to a different run if necessary. Use `python -m pip install ipykernel` if VS Code needs a notebook kernel.

## Methodology

- Baseline: retain the team's existing heat (>=35°C), cold (<=-10°C), rain (>=50 mm), annual (180 observations), seasonal (30 observations) settings. These are exploratory weather-exposure thresholds rather than livestock-specific validated risk limits.
- Rates: compute per-station event days divided by valid observations for the relevant variable; aggregate using equal-weight station rates. Retain counts and null values. Missing observations are not zero-event days.
- Coverage: report total stations, stations reporting each element, and stations meeting the observation minimum. A station with no valid measurement is distinct from a station with too few measurements.
- Coverage sensitivity: change annual eligibility (180, 270, 330 days) while holding event definitions constant.
- Event-threshold sensitivity: change one definition at a time (heat 32/35/38°C; cold -15/-10/-5°C; rain 40/50/60 mm with baseline configuration). Hold annual eligibility constant. Defaults use the three pilot candidate states; use `--all-state-sensitivity` to expand.
- Seasonal rates: preserve the original convention (DJF = January, February and December of the same calendar year). Seasonal statistics are equal-weight station-year-season means, not contiguous winters or equal-weight annual seasonal means. Interpret them alongside the earlier seasonal coverage audit.
- Trends: Spark SQL estimates descriptive OLS slopes for annual state rates using non-null state-year observations. Rates are fractions; slopes are percentage points per decade. At least 10 valid years are required by default; a one-year run must produce null slopes. Trend results are not significance tests and may reflect changes in the station network.
- Regional comparison: SQL dense ranks per year and hazard, with missing rates unranked. This is descriptive exposure comparison, not composite risk scoring. Composite scoring belongs to workstream C.

## Outputs and handoff

| Table | Grain | Purpose |
|---|---|---|
| state_annual | state/year | Baseline hazard rates and eligible station counts |
| state_summary | state | Equal-weight annual averages and valid year counts; compatible with scoring |
| state_seasonal | state/season | Seasonal rates and station-season counts |
| state_coverage | state/year | Reporting and eligibility counts |
| annual_trends | state/hazard | Valid years, time span and descriptive slope |
| regional_comparison | state/year/hazard | Hazard-specific relative exposure |
| coverage_sensitivity | state/year/minimum | Eligibility sensitivity |
| threshold_sensitivity | state/year/hazard/threshold | Event-definition sensitivity |

`run_metadata.json` records input path, observed record count and years, configuration, explicit source label, and Spark version. Rates in CSV and Parquet remain fractions. Figures display percentages. No composite ranking is produced by this runner.

For the final run use the validated shared Parquet from A and a new set of output directories. Confirm the agreed configuration and source provenance before reporting results. Share `state_summary` and `state_seasonal` with C; pilot results must not be substituted for the multi-year scoring input. Use the existing pilot audit for seasonal coverage checks and extend it to additional years as needed. Do not commit raw or cleaned station-level datasets.

## Remaining validation

Run the new tests and CLI in the project environment, compare the baseline results with the earlier audit, and inspect the plots and sensitivity tables. Evaluate station-network change, geographic representation, and coverage sensitivity across more years before changing shared thresholds or making long-term claims. Final report and slides remain dependent on validated historical results.
