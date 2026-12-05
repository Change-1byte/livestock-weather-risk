"""Reproducible NOAA pilot diagnostics
Rates use equal-weight eligible station-year (or station-year-season) means.
Observation thresholds below are sensitivity scenarios, not livestock standards.
"""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from pyspark.sql import SparkSession, functions as F
from livestock_weather.analytics import state_year_metrics, state_seasonal_metrics

METRICS = {'heat': 'tmax_c', 'cold': 'tmin_c', 'rain': 'prcp_mm'}


def save_table(df, output, name, keys):
    table = df.orderBy(*keys).toPandas()
    table.to_csv(output / f'{name}.csv', index=False)
    return table


def station_counts(daily):
    return daily.groupBy('state', 'station_id', 'year').agg(
        F.countDistinct('date').alias('recorded_days'),
        *[F.count(c).alias(f'{m}_obs_days') for m, c in METRICS.items()],
    )


def coverage_by_state(station, minimum):
    result = station.groupBy('state', 'year').agg(
        F.count('*').alias('total_stations'),
        *[F.sum(F.when(F.col(f'{m}_obs_days') > 0, 1).otherwise(0)).alias(f'{m}_reporting_stations') for m in METRICS],
        *[F.sum(F.when(F.col(f'{m}_obs_days') >= minimum, 1).otherwise(0)).alias(f'{m}_eligible') for m in METRICS],
    )
    for m in METRICS:
        result = result.withColumn(f'{m}_eligible_among_reporting_pct', F.when(F.col(f'{m}_reporting_stations') > 0, 100.0 * F.col(f'{m}_eligible') / F.col(f'{m}_reporting_stations')))
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', default='data/processed/pilot_2024/clean_daily.parquet')
    p.add_argument('--output', default='reports/experiments/weather_analytics_pilot_2024')
    p.add_argument('--config', default='config/settings.json')
    p.add_argument('--states', nargs='+', default=['TX', 'IA', 'WI'])
    args = p.parse_args()
    cfg = json.loads((ROOT / args.config).read_text())
    output = ROOT / args.output
    output.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.master('local[2]').appName('WeatherAnalyticsAudit')
             .config('spark.sql.shuffle.partitions', '32').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    daily = spark.read.parquet(str(ROOT / args.input))
    station = None
    candidate = None
    try:
        # Check the expected grain before using count(column) as observed days.
        duplicates = daily.groupBy('station_id', 'date').count().filter(F.col('count') > 1).count()
        if duplicates:
            raise ValueError(f'{duplicates} duplicate station-date keys; review ETL before analysis')
        print('Duplicate station-date keys:', duplicates)
        station = station_counts(daily).cache()
        coverage = coverage_by_state(station, cfg['min_obs_per_year'])
        coverage_table = save_table(coverage, output, 'state_coverage', ['year', 'state'])
        print('\n=== Candidate state coverage (all vs. reporting stations) ===')
        print(coverage_table[coverage_table['state'].isin(args.states)].to_string(index=False))
        candidate = daily.filter(F.col('state').isin(*args.states)).cache()
        # Is a baseline annual-eligible station missing an entire season?
        # DJF here follows the existing calendar-year convention (Jan/Feb/Dec).
        season_counts = candidate.groupBy('state', 'station_id', 'year', 'season').agg(
            *[F.count(c).alias(f'{m}_season_days') for m,c in METRICS.items()])
        seasons = spark.createDataFrame([(s,) for s in ['DJF','MAM','JJA','SON']], ['season'])
        eligible = station.filter(F.col('state').isin(*args.states))
        complete = eligible.crossJoin(seasons).join(season_counts, ['state','station_id','year','season'], 'left')
        complete = complete.fillna(0, subset=[f'{m}_season_days' for m in METRICS])
        seasonal_coverage = complete.groupBy('state','year','season').agg(
            *[F.sum(F.when(F.col(f'{m}_obs_days') >= cfg['min_obs_per_year'], 1).otherwise(0)).alias(f'{m}_annual_eligible') for m in METRICS],
            *[F.sum(F.when((F.col(f'{m}_obs_days') >= cfg['min_obs_per_year']) & (F.col(f'{m}_season_days') < cfg['min_obs_per_season']), 1).otherwise(0)).alias(f'{m}_annual_eligible_but_low_season_coverage') for m in METRICS],
        )
        table = save_table(seasonal_coverage, output, 'candidate_season_coverage', ['year','state','season'])
        print('\n=== Annual-eligible stations with insufficient seasonal observations ===')
        print(table.to_string(index=False))
        # Hold weather-event definitions fixed while varying observation eligibility.
        sensitivity = None
        for minimum in sorted({180, 270, 330, cfg['min_obs_per_year']}):
            scenario = state_year_metrics(candidate, {**cfg, 'min_obs_per_year': minimum}).withColumn('minimum_observed_days', F.lit(minimum))
            sensitivity = scenario if sensitivity is None else sensitivity.unionByName(scenario)
        for m in METRICS:
            sensitivity = sensitivity.withColumn(f'{m}_pct', F.round(F.col(f'{m}_rate') * 100, 3))
        table = save_table(sensitivity.select('state','year','minimum_observed_days', *[f'{m}_pct' for m in METRICS], *[f'{m}_stations' for m in METRICS]), output, 'annual_coverage_sensitivity', ['year','state','minimum_observed_days'])
        print('\n=== Annual coverage sensitivity (% of valid observed days) ===')
        print(table.to_string(index=False))
        seasonal = state_seasonal_metrics(candidate, cfg)
        for m in METRICS:
            seasonal = seasonal.withColumn(f'{m}_pct', F.round(F.col(f'{m}_rate') * 100, 3))
        table = save_table(seasonal.select('state','season', *[f'{m}_pct' for m in METRICS], *[f'{m}_station_seasons' for m in METRICS]), output, 'candidate_seasonal_metrics', ['state','season'])
        print('\n=== Seasonal exposure (% of valid observed days) ===')
        print(table.to_string(index=False))
        print('\nCSV results:', output)
        print('Pilot diagnostics only. Do not interpret one-year results as long-term trends.')
    finally:
        if candidate is not None:
            candidate.unpersist()
        if station is not None:
            station.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
