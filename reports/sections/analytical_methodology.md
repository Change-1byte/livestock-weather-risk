# Analytical Methodology

## Analytical objective

The weather analysis provides a consistent basis for comparing historical extreme-weather exposure across U.S. states and identifying seasonal challenges relevant to livestock operations. Rather than forecasting future weather or estimating livestock losses, the workflow converts historical observations into comparable exposure indicators that support preliminary location screening and seasonal preparedness. The intended study period is 2000–2025, subject to the availability and validation of the historical dataset.

## Weather indicators

The analysis uses daily maximum temperature (TMAX), daily minimum temperature (TMIN), and daily precipitation (PRCP) from NOAA's Global Historical Climatology Network–Daily (GHCN-Daily). The input consists of cleaned station-day records with geographic identifiers, observation dates, temperature in degrees Celsius, and precipitation in millimeters.

| Exposure indicator | Variable | Baseline event definition |
| --- | --- | --- |
| Extreme heat | Daily maximum temperature | TMAX ≥ 35°C |
| Extreme cold | Daily minimum temperature | TMIN ≤ −10°C |
| Heavy precipitation | Daily precipitation | PRCP ≥ 50 mm |

These configurable thresholds provide a transparent baseline for historical weather comparison. They are exploratory meteorological screening criteria, not validated livestock-specific physiological or financial risk thresholds. Their influence on the results is evaluated through sensitivity analysis.

## Observation coverage and analytical reliability

Weather stations do not necessarily report all three variables on the same dates. Missing observations are therefore retained as null values rather than treated as days without extreme weather. Coverage is assessed separately for each variable at the station-year level. Before aggregation, the workflow checks that the input contains no duplicate station-date keys.

For each state and year, the analysis reports the total number of represented stations, the number with at least one valid observation for each variable, and the number meeting the minimum observation requirement. It also reports the percentage of reporting stations that satisfy that requirement. This distinguishes a station with no valid measurement of a variable from one with insufficient observations.

Under the baseline configuration, a station must have at least 180 valid daily observations of the relevant variable in a calendar year to contribute to the annual exposure estimate, or at least 30 valid daily observations in a year-season to contribute to the seasonal estimate. Eligibility is determined independently for each hazard. Insufficient coverage produces a missing estimate rather than an artificial zero.

These requirements balance temporal completeness with the retention of geographic coverage. Because a minimum annual observation count alone does not guarantee adequate representation of every season, seasonal coverage and the number of eligible stations are important when interpreting annual estimates. The baseline requirements remain subject to evaluation on the complete historical dataset.

## Station-level and regional exposure estimates

For station $s$, year $y$, and hazard $h$, the event rate is calculated as

$$
r_{s,y,h} = \frac{E_{s,y,h}}{N_{s,y,h}}, \qquad N_{s,y,h} \geq n_{\min},
$$

where $E_{s,y,h}$ is the number of observed days meeting the event definition, $N_{s,y,h}$ is the number of valid daily observations for that variable, and $n_{\min}$ is the applicable coverage requirement. A station below the requirement receives no rate for that hazard.

For each state $g$ and year $y$, the eligible station rates are aggregated using an equal-weight mean:

$$
R_{g,y,h} = \frac{1}{|S_{g,y,h}|}\sum_{s\in S_{g,y,h}}r_{s,y,h},
$$

where $S_{g,y,h}$ denotes the set of eligible stations. The estimate is missing when this set is empty. This approach prevents stations with more recorded days from automatically dominating the state-level estimate. It does not, however, correct for uneven spatial distribution or guarantee representativeness of livestock-producing areas.

For long-term regional comparison, the valid annual state estimates are averaged with equal weight across years. This prevents years with larger station networks from receiving greater weight solely because of their station counts. The number of valid years and eligible stations is retained to contextualize the estimates. Rates are stored as fractions between 0 and 1 and displayed as percentages in analytical figures. They represent average observed station-level event frequencies, not the probability of an event occurring anywhere within a state.

## Seasonal and temporal analysis

Seasonal exposure profiles distinguish four meteorological seasons: winter (DJF), spring (MAM), summer (JJA), and autumn (SON). Under the current calendar-year convention, DJF combines January, February, and December of the same year; it does not represent a contiguous winter spanning two calendar years.

Seasonal rates are calculated for eligible station-year-season groups using variable-specific valid-day denominators. For each state and season, those group rates are averaged with equal weight across eligible station-year-season observations. The resulting profiles highlight the timing of historical weather exposure and inform the discussion of seasonal operational preparedness. Seasonal and annual estimates can use different eligible station sets.

Long-term changes in annual exposure are evaluated using ordinary least squares (OLS) applied separately to each state and hazard. Spark SQL estimates the slope from the population covariance between year and annual exposure rate divided by the population variance of year. When rates are expressed as fractions, the conversion to percentage points per decade is

$$
\beta_{\mathrm{pp/decade}} = 1000\,\frac{\operatorname{Cov}(y,R_{g,y,h})}{\operatorname{Var}(y)}.
$$

Only years with non-null hazard rates contribute to the regression. At least ten valid years and nonzero year variance are required under the current implementation; otherwise, the trend is reported as unavailable. These slopes describe historical changes in the observed exposure indicators. They are not forecasts, significance tests, or evidence of causation, and may be influenced by changes in the observation network.

Regional comparison additionally uses a dense ranking of state-year rates for each individual hazard, with the lowest exposure ranked first and unavailable rates left unranked. These hazard-specific comparisons are distinct from the composite exposure score used in the downstream decision-support analysis.

## Sensitivity analysis

Two complementary experiments assess whether the findings depend strongly on analytical assumptions.

| Experiment | Alternative settings | Held constant |
| --- | --- | --- |
| Observation coverage | 180, 270, and 330 valid days per station-year | Weather event definitions |
| Extreme heat threshold | 32°C, 35°C, and 38°C | Observation eligibility |
| Extreme cold threshold | −15°C, −10°C, and −5°C | Observation eligibility |
| Heavy precipitation threshold | 40, 50, and 60 mm | Observation eligibility |

The observation-coverage experiment examines the trade-off between temporal completeness and station retention. The event-definition experiment varies one weather threshold at a time to evaluate changes in the corresponding exposure estimates. Both retain eligible station counts alongside the estimated rates. The default sensitivity comparison focuses on Texas, Iowa, and Wisconsin, the candidate locations in the business scenario; the implementation also supports an all-state comparison.

The analysis considers both changes in absolute event rates and the stability of relative regional comparisons. Robustness is assessed from the observed results rather than assumed from the choice of thresholds.

## Scalable implementation and analytical outputs

The workflow uses PySpark DataFrame aggregations to calculate station-level rates, coverage measures, and regional summaries from partitioned Parquet input. Spark SQL common table expressions organize trend calculations, while window functions support hazard-specific regional ranking. Intermediate station coverage and annual metrics are cached for reuse. Only the aggregated analytical tables are collected into pandas for CSV export, visualization, and notebook presentation.

The principal outputs are annual state exposure rates, long-term state summaries, seasonal profiles, observation coverage statistics, descriptive trend slopes, regional rankings, and sensitivity results. The workflow records the input period, analytical configuration, data-source label, and Spark runtime information to support reproducibility. The state summaries and seasonal profiles provide the analytical inputs for downstream location comparison and operational planning.

The methods were initially exercised on a single-year NOAA pilot to verify implementation behavior. That development exercise does not establish long-term findings; the final historical analysis and its interpretation require the validated multi-year dataset.

## Interpretation and limitations

The resulting indicators support relative weather-exposure comparison rather than comprehensive livestock risk assessment. Station density, reporting practices, missing observations, and the geographic distribution of livestock operations may affect the representativeness of the estimates. Equal weighting of stations does not remove these limitations. Furthermore, daily temperature and precipitation alone cannot capture all relevant factors, including humidity, wind, animal characteristics, housing, management practices, and economic consequences. Recommendations should therefore be framed as preliminary screening and preparedness insights rather than definitive investment decisions.

**Data source:** NOAA National Centers for Environmental Information, [Global Historical Climatology Network–Daily (GHCN-Daily)](https://www.ncei.noaa.gov/pub/data/ghcn/daily/).
