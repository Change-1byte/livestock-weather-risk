# Business Report Outline

**Working title:** Livestock Weather Risk Assessment and Location Comparison Using Apache Spark

**Audience:** Livestock business executives evaluating candidate operating locations. All findings below are to be populated with verified results; no numerical conclusions are assumed.

| Section | Owner (workstream) | Evidence required |
|---|---|---|
| Executive Summary | Shared | Decision, strongest findings, major caveat |
| Business Problem and Decision Scenario | C | Candidate locations, decision criteria, scope |
| Data Sources and Quality | A | NOAA provenance, actual coverage, record counts, quality filters |
| Data Engineering and Technology Selection | A | Architecture, justified Spark/Parquet choices |
| Engineering Performance | A with B | Reproducible benchmark table and charts |
| Analytical Methodology | B | Thresholds, denominators, aggregation, coverage rules |
| Key Weather Findings | B | State comparisons, trends, seasonal patterns, coverage evidence |
| Risk Index and Location Comparison | C | Eligibility, normalization, weights, ranks, sensitivity |
| Business Recommendations | C | Conditional location screening and seasonal actions |
| Limitations and Next Steps | Shared | Data representativeness, thresholds, uncertainty, unsupported outcomes |
| References and Reproducibility | Each | Sources, configuration, years, code and run information |

## Figure and table plan

- Data coverage / quality summary (A)
- Engineering benchmark and storage comparison (A)
- State-level hazard frequency comparison (B)
- Annual trend and seasonal hazard profile (B)
- Candidate-state exposure scores and sensitivity comparison (C)

Every figure should include a clear period, units, eligibility criteria and an interpretation relevant to the business decision. The executive summary is written after the analysis is complete.
