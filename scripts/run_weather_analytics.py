"""Run workstream B from a cleaned station-day Parquet dataset."""
import argparse
import json
from pathlib import Path
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from pyspark.sql import SparkSession, functions as F
from livestock_weather.analytics import state_year_metrics, state_summary, state_seasonal_metrics
from livestock_weather.analytics_extended import (station_year_coverage, state_coverage, coverage_sensitivity, threshold_sensitivity, annual_trends, regional_comparison)
from livestock_weather.analytics_visuals import make_analytics_figures


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', default='data/processed/pilot_2024/clean_daily.parquet')
    p.add_argument('--config', default='config/settings.json')
    p.add_argument('--data-output', default='data/processed/pilot_2024/analytics')
    p.add_argument('--report-output', default='reports/experiments/weather_analytics_run_pilot_2024')
    p.add_argument('--figure-output', default='reports/figures/weather_analytics_pilot_2024')
    p.add_argument('--states', nargs='+', default=['TX', 'IA', 'WI'])
    p.add_argument('--master', default='local[2]')
    p.add_argument('--shuffle-partitions', type=int, default=32)
    p.add_argument('--min-trend-years', type=int, default=10)
    p.add_argument('--all-state-sensitivity', action='store_true')
    p.add_argument('--source-kind', choices=['noaa', 'synthetic', 'unspecified'], default='unspecified', help='Explicit provenance label; not inferred from weather values')
    args = p.parse_args()
    cfg = json.loads((ROOT / args.config).read_text())
    inp = (ROOT / args.input).resolve()
    data_out = (ROOT / args.data_output).resolve()
    report = (ROOT / args.report_output).resolve()
    figures = (ROOT / args.figure_output).resolve()
    if args.min_trend_years < 2 or args.shuffle_partitions < 1:
        p.error('Require at least 2 trend years and 1 shuffle partition')
    if not inp.exists():
        p.error(f'Input not found: {inp}')
    for out in (data_out, report, figures):
        if out == inp or out in inp.parents or inp in out.parents:
            p.error('Output must not overlap input')
    report.mkdir(parents=True, exist_ok=True)
    data_out.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.master(args.master).appName('WeatherAnalytics')
             .config('spark.sql.shuffle.partitions', str(args.shuffle_partitions)).getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    annual = station = None
    try:
        daily = spark.read.parquet(str(inp))
        stats = daily.agg(F.count('*').alias('records'), F.min('year').alias('first_year'), F.max('year').alias('last_year'), F.countDistinct('year').alias('years')).first().asDict()
        if not stats['records']:
            raise ValueError('Input has no rows')
        print('Input:', stats, flush=True)
        print('Checking station-date grain...', flush=True)
        if daily.groupBy('station_id', 'date').count().filter(F.col('count') > 1).limit(1).count():
            raise ValueError('Duplicate station-date keys detected')
        station = station_year_coverage(daily).cache()
        annual = state_year_metrics(daily, cfg).cache()
        seasonal = state_seasonal_metrics(daily, cfg)
        coverage = state_coverage(station, cfg['min_obs_per_year'])
        subset = daily if args.all_state_sensitivity else daily.filter(F.col('state').isin(*args.states))
        tables = [
            ('state_annual', annual, ['state','year']),
            ('state_summary', state_summary(annual), ['state']),
            ('state_seasonal', seasonal, ['state','season']),
            ('state_coverage', coverage, ['state','year']),
            ('annual_trends', annual_trends(annual, args.min_trend_years), ['state','metric']),
            ('regional_comparison', regional_comparison(annual), ['year','metric','state']),
            ('coverage_sensitivity', coverage_sensitivity(subset, cfg), ['state','year','minimum_observed_days']),
            ('threshold_sensitivity', threshold_sensitivity(subset, cfg), ['state','year','metric','event_threshold']),
        ]
        small = {}
        for name, df, keys in tables:
            print('Writing', name, flush=True)
            path = data_out / f'{name}.parquet'
            df.write.mode('overwrite').parquet(str(path))
            pdf = spark.read.parquet(str(path)).orderBy(*keys).toPandas()
            pdf.to_csv(report / f'{name}.csv', index=False)
            if name in ('state_annual','state_seasonal','state_coverage'):
                small[name] = pdf
        make_analytics_figures(small['state_annual'], small['state_seasonal'], small['state_coverage'], args.states, figures)
        metadata = {'generated_utc': datetime.now(timezone.utc).isoformat(), 'input': str(args.input), 'config': cfg, 'input_stats': stats, 'candidate_states': args.states, 'all_state_sensitivity': args.all_state_sensitivity, 'min_trend_years': args.min_trend_years, 'spark_version': spark.version, 'master': args.master, 'rate_unit': 'fraction (multiply by 100 for percent)', 'season_definition': 'DJF = January, February, December of same calendar year', 'source_kind': args.source_kind}
        (report / 'run_metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
        print('Results:', report, '\nParquet:', data_out, '\nFigures:', figures)
        if stats['years'] < args.min_trend_years:
            print('Trend slopes are intentionally unavailable: insufficient years.')
    finally:
        if annual is not None:
            annual.unpersist()
        if station is not None:
            station.unpersist()
        spark.stop()

if __name__ == '__main__':
    main()
