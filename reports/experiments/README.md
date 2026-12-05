# Experiment Evidence

Record actual runs here. Do not replace missing measurements with illustrative values.

| Experiment | Owner | Input scope | Metric | Status |
|---|---|---|---|---|
| Data quality audit | A | To be recorded | Raw/retained records, station and date coverage | Planned |
| CSV vs. Parquet | A | Same source and query | Storage bytes and query wall time | Planned |
| Partition pruning | A | Same Parquet records and year filter | Query time, plan | Planned |
| Spark SQL analytics | B | Same cleaned data | Query result agreement, execution plan, runtime | Planned |
| Annual and seasonal coverage | B | Agreed real NOAA period | Eligible station groups, event rates | Planned |
| Threshold/weight sensitivity | B/C | Agreed real NOAA period | Rate/rank changes | Planned |

For each experiment record the date, Git commit, data years, configuration, software versions, hardware/Spark settings, exact command/query, repetitions, caching policy, measured results and limitations. Spark is lazy: time an action that materializes the result, not just construction of a DataFrame. Keep synthetic, pilot and final results separately labeled. Save compact result tables here; do not commit large raw or intermediate datasets.
