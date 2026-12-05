"""Additional weather analytics; existing scoring interfaces remain unchanged."""
from pyspark.sql import functions as F
from livestock_weather.analytics import state_year_metrics

METRICS = {'heat': 'tmax_c', 'cold': 'tmin_c', 'rain': 'prcp_mm'}


def station_year_coverage(daily):
    """Input grain must be one row per station and calendar date."""
    return daily.groupBy('state', 'year', 'station_id').agg(
        F.countDistinct('date').alias('recorded_days'),
        *[F.count(c).alias(f'{m}_obs_days') for m, c in METRICS.items()],
    )


def state_coverage(station, minimum):
    """Distinguish no valid observations from incomplete reporting."""
    if minimum < 1:
        raise ValueError('minimum must be positive')
    result = station.groupBy('state', 'year').agg(
        F.count('*').alias('total_stations'),
        *[F.sum(F.when(F.col(f'{m}_obs_days') > 0, 1).otherwise(0)).alias(f'{m}_reporting') for m in METRICS],
        *[F.sum(F.when(F.col(f'{m}_obs_days') >= minimum, 1).otherwise(0)).alias(f'{m}_eligible') for m in METRICS],
    )
    for m in METRICS:
        result = result.withColumn(f'{m}_eligible_among_reporting_pct', F.when(F.col(f'{m}_reporting') > 0, 100.0 * F.col(f'{m}_eligible') / F.col(f'{m}_reporting')))
    return result


def coverage_sensitivity(daily, cfg, minima=(180, 270, 330)):
    """Vary station eligibility only; preserve physical event thresholds."""
    result = None
    for minimum in sorted(set(minima) | {cfg['min_obs_per_year']}):
        scenario = state_year_metrics(daily, {**cfg, 'min_obs_per_year': minimum}).withColumn('minimum_observed_days', F.lit(minimum))
        result = scenario if result is None else result.unionByName(scenario)
    return result


def threshold_sensitivity(daily, cfg):
    """Vary one weather threshold at a time, holding observation coverage fixed.

    Alternatives are exploratory, not validated livestock health thresholds.
    Output rates are fractions and retain station counts for each hazard.
    """
    result = None
    for metric, key, delta in [('heat', 'heat_c', 3.0), ('cold', 'cold_c', 5.0), ('rain', 'heavy_rain_mm', 10.0)]:
        for value in sorted({cfg[key] - delta, cfg[key], cfg[key] + delta}):
            scenario = state_year_metrics(daily, {**cfg, key: value}).select(
                'state', 'year', F.lit(metric).alias('metric'), F.lit(float(value)).alias('event_threshold'),
                F.lit(value == cfg[key]).alias('is_baseline'), F.col(f'{metric}_rate').alias('rate'), F.col(f'{metric}_stations').alias('eligible_stations'))
            result = scenario if result is None else result.unionByName(scenario)
    return result


def annual_trends(annual, min_years=10):
    """OLS slope in percentage points/decade; one-year inputs are not estimable.

    SQL uses one state-year observation per hazard, without interpolation.
    A descriptive slope is not evidence of statistical significance or causality.
    """
    if min_years < 2:
        raise ValueError('min_years must be at least 2')
    annual.createOrReplaceTempView('weather_annual_for_trends')
    return annual.sparkSession.sql(f"""
        WITH long_rates AS (
          SELECT state, year, metric, rate, stations
          FROM weather_annual_for_trends
          LATERAL VIEW STACK(3, 'heat', heat_rate, heat_stations,
                                'cold', cold_rate, cold_stations,
                                'rain', rain_rate, rain_stations) s AS metric, rate, stations
        ), stats AS (
          SELECT state, metric, COUNT(rate) AS valid_years,
                 MIN(CASE WHEN rate IS NOT NULL THEN year END) AS first_year,
                 MAX(CASE WHEN rate IS NOT NULL THEN year END) AS last_year,
                 AVG(CASE WHEN rate IS NOT NULL THEN stations END) AS mean_eligible_stations,
                 COVAR_POP(CAST(year AS DOUBLE), rate) AS cov_xy,
                 VAR_POP(CASE WHEN rate IS NOT NULL THEN CAST(year AS DOUBLE) END) AS var_x
          FROM long_rates GROUP BY state, metric
        )
        SELECT state, metric, valid_years, first_year, last_year, mean_eligible_stations,
               CASE WHEN valid_years >= {int(min_years)} AND var_x > 0
                    THEN 1000.0 * cov_xy / var_x END AS slope_pp_per_decade,
               CASE WHEN valid_years >= {int(min_years)} AND var_x > 0
                    THEN 'estimable' ELSE 'insufficient_years' END AS trend_status
        FROM stats
    """)


def regional_comparison(annual):
    """SQL window ranks by individual hazard within year; no composite scoring."""
    annual.createOrReplaceTempView('weather_annual_for_comparison')
    return annual.sparkSession.sql("""
        WITH long_rates AS (
          SELECT state, year, metric, rate, stations
          FROM weather_annual_for_comparison
          LATERAL VIEW STACK(3, 'heat', heat_rate, heat_stations,
                                'cold', cold_rate, cold_stations,
                                'rain', rain_rate, rain_stations) s AS metric, rate, stations
        )
        SELECT state, year, metric, rate, stations,
               CASE WHEN rate IS NOT NULL THEN DENSE_RANK() OVER
                 (PARTITION BY year, metric ORDER BY rate ASC NULLS LAST) END AS exposure_rank
        FROM long_rates
    """)
