# Project Implementation Plan

## Business use case and scope

Provide a reproducible historical weather-exposure comparison for a livestock operator screening potential U.S. operating locations. Compare heat, cold and heavy precipitation exposure, identify seasonal preparedness priorities, and explain trade-offs. The target is NOAA GHCN-Daily U.S. observations for 2000–2025, subject to documented data availability and computing constraints. TX, IA and WI are illustrative candidates, not a fixed or preselected recommendation. This is not a forecast, a financial risk estimate or a farm-level suitability assessment.

## Required deliverables

| Deliverable | Acceptance criteria |
|---|---|
| Source code | Reproducible PySpark workflow, configuration, tests, documented inputs and outputs |
| Business report | Executive summary, data and methods, actual evidence, engineering evaluation, interpretation, recommendations and limitations |
| Presentation slides | Executive-facing findings, charts, technology rationale and decision scenario |
| Live presentation | Integrated demonstration using reproducible outputs; all members explain their contributions |

The preliminary rubric allocates 125 points each to Technique/Execution, Technologies and Report, 40 to Innovation/Applicability and 20 to Source Code/Code Quality (435 total). Technologies must be justified by the data engineering problem.

## Workstreams (proposed; ownership pending team confirmation)

| Workstream | Implementation | Evidence and deliverables |
|---|---|---|
| A — Data Engineering | `etl.py`, `scripts/download_noaa.py`, `01_data_processing.ipynb` | NOAA ingestion, quality audit, partitioned Parquet, storage and execution measurements; data and architecture report/slides |
| B — Weather Analytics | `analytics.py`, `02_weather_analysis.ipynb`, analytics-specific tests and figures | Annual and seasonal event rates, coverage, long-term trends, Spark SQL queries and verified figures; methodology and findings report/slides |
| C — Risk Assessment and Decision Support | `scoring.py`, `visuals.py`, `03_risk_assessment.ipynb` | Eligibility, normalized scores, candidate comparison, weight sensitivity and recommendations; business case report/slides |
| Shared integration | `pipeline.py`, `final_demo.ipynb`, README, end-to-end checks | Review interfaces, combine report/slides, validate reproducibility and rehearse presentation |

Each workstream owns its code, tests, evidence and written contribution. Confirm individual owners before changing another workstream's implementation.

## Data contracts

- A to B: station-day Parquet (`clean_daily.parquet`) with `station_id`, `state`, `date`, `year`, `month`, `season` (DJF/MAM/JJA/SON), `tmax_c`, `tmin_c`, `prcp_mm`. Weather variables are nullable and use Celsius or millimeters. A station-date should be unique. Preserve missingness; document quality and geographic filters.
- B to C: `state_annual.parquet` with `state`, `year`, `heat_rate`, `cold_rate`, `rain_rate`, and eligible station counts (`heat_stations`, `cold_stations`, `rain_stations`); `state_summary.parquet` with `state`, rate columns, `heat_years`, `cold_years`, `rain_years`; `state_seasonal.parquet` with `state`, `season`, rate columns and station-season counts (`heat_station_seasons`, `cold_station_seasons`, `rain_station_seasons`). Rates are fractions in [0,1] or null. Additional fields may be added without removing existing fields.
- C to integration: `state_ranking.parquet` with state, normalized hazard scores, `overall_score` (0–100), `rank` and eligibility interpretation. Scores describe relative historical exposure under the chosen cohort and weights.

## Technical and methodological acceptance checks

1. Distinguish synthetic demo, limited-year real NOAA development data, and final analysis. Never report synthetic or partial data as full-period evidence.
2. Use valid observations of each variable as the denominator. Audit station-year and seasonal coverage; do not treat missing observations as non-events. Document threshold rationale and unequal spatial and temporal coverage.
3. Keep the initial `config/settings.json` thresholds provisional until reviewed; do not interpret them as validated livestock-specific biological limits.
4. Measure justified Spark optimizations, such as CSV versus Parquet, partition pruning, and broadcast joins where suitable. Use identical inputs/queries and document environment, caching and timing protocol.
5. Use actual measured findings in the report; avoid claims about future weather, financial loss or optimal farm locations unsupported by the dataset.

## Milestones (relative to project deadline)

- Confirm workstream owners, scope, interfaces and computing environment.
- Pass synthetic smoke tests and run a small real-data pilot; workstreams develop in parallel.
- Validate data quality, statistical semantics and performance; expand to the agreed final period.
- Freeze final datasets and configuration, review scoring sensitivity and assemble business evidence.
- Integrate report, slides and demo; rerun and review before submission.

## Evidence management

Use `reports/report_outline.md`, `reports/experiments/README.md` and `presentation/outline.md` as shared planning documents. Keep raw NOAA files, large Parquet outputs and temporary figures out of Git. Retain selected compact final charts, measured results and run metadata in the submitted materials. Record the source years, configuration, code version and run environment for every reported experiment.
