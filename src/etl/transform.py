from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def clean_and_select_trips(df: DataFrame) -> DataFrame:
    return (
        df.filter(F.col("fare_amount") > 0)
        .withColumn("pickup_date", F.to_date("pickup_time"))
        .withColumnRenamed("fare_amount", "fare")
        .select(
            "trip_id",
            "driver_id",
            "pickup_time",
            "pickup_date",
            "fare",
            "pickup_zone_id",
        )
    )


def fill_trip_nulls(df: DataFrame) -> DataFrame:
    fills = {}
    if "fare" in df.columns:
        fills["fare"] = 0.0
    if "driver_id" in df.columns:
        fills["driver_id"] = -1
    if "borough" in df.columns:
        fills["borough"] = "Unknown"
    return df.fillna(fills) if fills else df


def deduplicate_trips(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["trip_id", "driver_id", "pickup_time"])


def categorize_trips(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "trip_category",
        F.when(F.col("fare") < 10.0, "Short")
        .when(F.col("fare") < 40.0, "Medium")
        .otherwise("Long"),
    )


@F.udf(returnType=DoubleType())
def _discount_udf(fare: float | None) -> float:
    if fare is None:
        return 0.0
    if fare >= 50.0:
        return float(fare) * 0.15
    if fare >= 20.0:
        return float(fare) * 0.10
    return 0.0


def apply_discount_udf(df: DataFrame) -> DataFrame:
    return df.withColumn("discount", _discount_udf(F.col("fare")))


def add_driver_window_metrics(df: DataFrame) -> DataFrame:
    driver_window = Window.partitionBy("driver_id").orderBy("pickup_time", "trip_id")
    running_window = driver_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    prev_pickup = F.lag("pickup_time").over(driver_window)
    gap_seconds = F.unix_timestamp("pickup_time") - F.unix_timestamp(prev_pickup)

    return (
        df.withColumn("trip_seq", F.row_number().over(driver_window))
        .withColumn("gap_minutes", F.round(gap_seconds / 60.0, 2))
        .withColumn("running_fare", F.sum("fare").over(running_window))
    )