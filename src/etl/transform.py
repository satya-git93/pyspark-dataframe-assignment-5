from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


# Q7: select, filter, withColumn, withColumnRenamed, drop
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


# Q8: Handle nulls (numeric vs categorical)
def fill_trip_nulls(df: DataFrame) -> DataFrame:
    fills = {}
    if "fare" in df.columns:
        fills["fare"] = 0.0
    if "driver_id" in df.columns:
        fills["driver_id"] = -1
    if "borough" in df.columns:
        fills["borough"] = "Unknown"
    return df.fillna(fills) if fills else df


# Q9: Remove duplicates on specific columns
def deduplicate_trips(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["trip_id", "driver_id", "pickup_time"])


# Q10: groupBy with multiple aggregations in one call
def aggregate_trip_stats(df: DataFrame, group_col: str = "driver_id") -> DataFrame:
    return df.groupBy(group_col).agg(
        F.count("*").alias("trip_count"),
        F.sum("fare").alias("total_fare"),
        F.avg("fare").alias("avg_fare"),
        F.min("fare").alias("min_fare"),
        F.max("fare").alias("max_fare"),
    )


# Q11: explode array column
def explode_passengers(df: DataFrame, col_name: str = "passenger_ids") -> DataFrame:
    return df.withColumn("passenger_id", F.explode(F.col(col_name))).drop(col_name)


# Q12: when().otherwise() conditional logic
def categorize_trips(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "trip_category",
        F.when(F.col("fare") < 10.0, "Short")
        .when(F.col("fare") < 40.0, "Medium")
        .otherwise("Long"),
    )


# Q14: Custom UDF for fare discount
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


# Q15: Inner join trips with zones using alias
def inner_join_trips_zones(trips_df: DataFrame, zones_df: DataFrame) -> DataFrame:
    t = trips_df.alias("t")
    z = zones_df.alias("z")
    return t.join(z, F.col("t.pickup_zone_id") == F.col("z.zone_id"), "inner").select(
        F.col("t.*"),
        F.col("z.zone_name"),
        F.col("z.borough"),
    )


# Q16: Left outer join trips with payments (find trips without payments)
def find_unpaid_trips(trips_df: DataFrame, payments_df: DataFrame) -> DataFrame:
    return (
        trips_df.alias("t")
        .join(payments_df.alias("p"), F.col("t.trip_id") == F.col("p.trip_id"), "left")
        .filter(F.col("p.payment_id").isNull())
        .select("t.*")
    )


# Q17: Broadcast join for small lookup table
def broadcast_join_zones(trips_df: DataFrame, zones_df: DataFrame) -> DataFrame:
    return trips_df.join(
        F.broadcast(zones_df),
        trips_df["pickup_zone_id"] == zones_df["zone_id"],
        "left",
    )


# Q18: Anti join to find drivers with no trips
def find_drivers_with_no_trips(drivers_df: DataFrame, trips_df: DataFrame) -> DataFrame:
    return drivers_df.join(trips_df, on="driver_id", how="left_anti")


# Q19: 3-way join (trips, drivers, zones) for master report
def build_master_report(
    trips_df: DataFrame, drivers_df: DataFrame, zones_df: DataFrame
) -> DataFrame:
    return (
        trips_df.alias("t")
        .join(drivers_df.alias("d"), on="driver_id", how="inner")
        .join(
            F.broadcast(zones_df.alias("z")),
            F.col("t.pickup_zone_id") == F.col("z.zone_id"),
            how="left",
        )
        .select(
            "t.trip_id",
            "d.driver_id",
            "d.driver_name",
            "z.zone_name",
            "z.borough",
            "t.pickup_time",
            "t.fare",
        )
    )


# Q20, Q21, Q23, Q24: Window functions (row_number, lag, running sum, percent_rank)
def add_driver_window_metrics(df: DataFrame) -> DataFrame:
    driver_window = Window.partitionBy("driver_id").orderBy("pickup_time", "trip_id")
    running_window = driver_window.rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )

    prev_pickup = F.lag("pickup_time").over(driver_window)
    gap_seconds = F.unix_timestamp("pickup_time") - F.unix_timestamp(prev_pickup)

    return (
        df.withColumn("trip_seq", F.row_number().over(driver_window))
        .withColumn("gap_minutes", F.round(gap_seconds / 60.0, 2))
        .withColumn("running_fare", F.sum("fare").over(running_window))
        .withColumn("fare_percent_rank", F.percent_rank().over(driver_window))
    )


# Q22: rank() and dense_rank() drivers by revenue in each borough
def rank_drivers_by_borough(df: DataFrame) -> DataFrame:
    revenue_df = df.groupBy("borough", "driver_id").agg(
        F.sum("fare").alias("total_revenue")
    )
    borough_window = Window.partitionBy("borough").orderBy(F.desc("total_revenue"))
    return revenue_df.withColumn("rank", F.rank().over(borough_window)).withColumn(
        "dense_rank", F.dense_rank().over(borough_window)
    )
