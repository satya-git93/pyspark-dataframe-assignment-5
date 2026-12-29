from datetime import datetime
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from src.etl.transform import (
    add_driver_window_metrics,
    apply_discount_udf,
    categorize_trips,
    clean_and_select_trips,
    deduplicate_trips,
    fill_trip_nulls,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("nyc-taxi-unit-tests")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_clean_and_select_trips(spark):
    rows = [
        (1, 10, datetime(2024, 1, 1, 8, 0), 25.0, 101),
        (2, 11, datetime(2024, 1, 1, 9, 0), -5.0, 102),
    ]
    df = spark.createDataFrame(
        rows, ["trip_id", "driver_id", "pickup_time", "fare_amount", "pickup_zone_id"]
    )
    out = clean_and_select_trips(df)
    assert out.count() == 1
    assert "fare" in out.columns


def test_fill_trip_nulls(spark):
    schema = StructType(
        [
            StructField("trip_id", IntegerType(), True),
            StructField("driver_id", IntegerType(), True),
            StructField("fare", DoubleType(), True),
            StructField("borough", StringType(), True),
        ]
    )
    rows = [(1, None, None, None)]
    df = spark.createDataFrame(rows, schema=schema)
    row = fill_trip_nulls(df).collect()[0]
    assert row["driver_id"] == -1
    assert row["fare"] == 0.0
    assert row["borough"] == "Unknown"


def test_deduplicate_trips(spark):
    rows = [
        (1, 10, datetime(2024, 1, 1, 8, 0), 12.5),
        (1, 10, datetime(2024, 1, 1, 8, 0), 12.5),
    ]
    df = spark.createDataFrame(rows, ["trip_id", "driver_id", "pickup_time", "fare"])
    assert deduplicate_trips(df).count() == 1


def test_categorize_and_discount(spark):
    rows = [(1, 10, 5.0), (2, 10, 20.0), (3, 10, 60.0)]
    df = spark.createDataFrame(rows, ["trip_id", "driver_id", "fare"])
    out = apply_discount_udf(categorize_trips(df)).orderBy("trip_id").collect()
    assert [r["trip_category"] for r in out] == ["Short", "Medium", "Long"]
    assert round(out[2]["discount"], 2) == 9.0


def test_add_driver_window_metrics(spark):
    rows = [
        (1, 10, datetime(2024, 1, 1, 8, 0), 10.0),
        (2, 10, datetime(2024, 1, 1, 8, 30), 20.0),
    ]
    df = spark.createDataFrame(rows, ["trip_id", "driver_id", "pickup_time", "fare"])
    out = add_driver_window_metrics(df).orderBy("trip_seq").collect()
    assert out[0]["trip_seq"] == 1
    assert out[1]["gap_minutes"] == 30.0
    assert out[1]["running_fare"] == 30.0