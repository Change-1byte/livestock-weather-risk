import pytest
from livestock_weather.analytics_extended import (state_coverage, station_year_coverage, annual_trends, regional_comparison, threshold_sensitivity)


def test_station_coverage(spark):
    daily = spark.createDataFrame([
        ('TX', 2024, 'A', '2024-01-01', 40., None, 0.),
        ('TX', 2024, 'A', '2024-01-02', 20., None, 50.),
        ('TX', 2024, 'B', '2024-01-01', None, -10., 0.),
    ], 'state string, year int, station_id string, date string, tmax_c double, tmin_c double, prcp_mm double')
    row = state_coverage(station_year_coverage(daily), 2).first()
    assert row.total_stations == 2
    assert row.heat_reporting == 1 and row.heat_eligible == 1
    assert row.cold_reporting == 1 and row.cold_eligible == 0
    assert row.rain_reporting == 2 and row.rain_eligible == 1
    assert row.heat_eligible_among_reporting_pct == 100


def annual_fixture(spark):
    return spark.createDataFrame([
        ('TX', 2020, .10, .02, None, 10, 10, 0),
        ('TX', 2021, .11, .02, None, 10, 10, 0),
        ('TX', 2022, .12, None, .05, 10, 0, 10),
        ('IA', 2022, .03, .08, .05, 5, 5, 5),
    ], 'state string, year int, heat_rate double, cold_rate double, rain_rate double, heat_stations long, cold_stations long, rain_stations long')


def test_trends_require_valid_years(spark):
    rows = {(r.state, r.metric): r for r in annual_trends(annual_fixture(spark), 3).collect()}
    assert rows['TX','heat'].slope_pp_per_decade == pytest.approx(10.)
    assert rows['TX','cold'].slope_pp_per_decade is None
    assert rows['TX','rain'].valid_years == 1
    assert rows['IA','heat'].trend_status == 'insufficient_years'


def test_regional_ranking_preserves_missing(spark):
    rows = {(r.state, r.year, r.metric): r for r in regional_comparison(annual_fixture(spark)).collect()}
    assert rows['IA',2022,'heat'].exposure_rank == 1
    assert rows['TX',2022,'heat'].exposure_rank == 2
    assert rows['TX',2022,'cold'].exposure_rank is None
    assert rows['TX',2022,'rain'].exposure_rank == rows['IA',2022,'rain'].exposure_rank == 1


def test_threshold_sensitivity(spark):
    daily = spark.createDataFrame([('TX',2024,'A',35.,-10.,50.), ('TX',2024,'A',38.,-5.,40.)], 'state string, year int, station_id string, tmax_c double, tmin_c double, prcp_mm double')
    cfg = {'heat_c':35., 'cold_c':-10., 'heavy_rain_mm':50., 'min_obs_per_year':2}
    rows = {(r.metric, r.event_threshold):r for r in threshold_sensitivity(daily,cfg).collect()}
    assert len(rows) == 9
    assert rows['heat',35.].rate == 1.
    assert rows['heat',38.].rate == .5
    assert rows['rain',50.].rate == .5
    assert rows['cold',-10.].rate == .5
    assert all(r.eligible_stations == 1 for r in rows.values())
