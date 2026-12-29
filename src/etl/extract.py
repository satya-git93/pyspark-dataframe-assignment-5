from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StructField,
    StructType,
    TimestampType,
)

TRIP_SCHEMA = StructType(
    [
        StructField("trip_id", LongType(), True),
        StructField("driver_id", LongType(), True),
        StructField("pickup_time", TimestampType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("pickup_zone_id", LongType(), True),
    ]
)


def read_trips_parquet(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.schema(TRIP_SCHEMA).parquet(path)
