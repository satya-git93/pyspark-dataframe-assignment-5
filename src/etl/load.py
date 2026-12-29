import time
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def benchmark_repartition_vs_coalesce(df: DataFrame, target_partitions: int = 10) -> dict:
    """Q26: Repartition (full shuffle) vs Coalesce (avoids shuffle) 100 -> 10."""
    base_df = df.repartition(100)

    t0 = time.perf_counter()
    repart_count = base_df.repartition(target_partitions).count()
    repart_time = time.perf_counter() - t0

    t1 = time.perf_counter()
    coalesce_count = base_df.coalesce(target_partitions).count()
    coalesce_time = time.perf_counter() - t1

    return {
        "repartition_rows": repart_count,
        "repartition_sec": round(repart_time, 4),
        "coalesce_rows": coalesce_count,
        "coalesce_sec": round(coalesce_time, 4),
    }


def benchmark_cache(df: DataFrame) -> dict:
    """Q27: Measure query time before and after caching an intermediate DataFrame."""
    t0 = time.perf_counter()
    _ = df.groupBy("driver_id").agg(F.sum("fare")).count()
    uncached_time = time.perf_counter() - t0

    cached_df = df.cache()
    _ = cached_df.count()  # cache ను materialize చేయడం

    t1 = time.perf_counter()
    _ = cached_df.groupBy("driver_id").agg(F.sum("fare")).count()
    cached_time = time.perf_counter() - t1

    cached_df.unpersist()
    return {
        "uncached_sec": round(uncached_time, 4),
        "cached_sec": round(cached_time, 4),
    }


def write_delta_partitioned(
    df: DataFrame, output_path: str, partition_col: str = "pickup_date"
) -> None:
    """Q28: Save DataFrame as a Delta table partitioned by date column."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy(partition_col)
        .save(output_path)
    )


def run_streaming_window_agg(
    spark: SparkSession,
    input_dir: str,
    checkpoint_dir: str,
    schema: StructType,
):
    """Q29: Simulate streaming with readStream and perform windowed aggregations."""
    stream_df = spark.readStream.schema(schema).json(input_dir)

    windowed_df = (
        stream_df.withWatermark("pickup_time", "10 minutes")
        .groupBy(
            F.window(F.col("pickup_time"), "5 minutes"),
            F.col("pickup_zone_id"),
        )
        .agg(
            F.count("trip_id").alias("trip_count"),
            F.sum("fare_amount").alias("total_fare"),
        )
    )

    return (
        windowed_df.writeStream.outputMode("update")
        .format("console")
        .option("checkpointLocation", checkpoint_dir)
        .start()
    )