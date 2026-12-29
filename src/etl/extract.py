import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Q2: Explicit schema with StructType & StructField (LongType matches pandas int64 parquet)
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
    """Q2: Load Parquet with explicit schema."""
    return spark.read.schema(TRIP_SCHEMA).parquet(path)


def read_trips_csv(spark: SparkSession, path: str) -> DataFrame:
    """Q3: Load CSV with header=true, inferSchema=false, and manual schema."""
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .schema(TRIP_SCHEMA)
        .csv(path)
    )


def pandas_to_spark(spark: SparkSession, pdf: pd.DataFrame) -> DataFrame:
    """Q4: Convert pandas DataFrame to Spark DataFrame."""
    return spark.createDataFrame(pdf)


def spark_to_pandas(df: DataFrame) -> pd.DataFrame:
    """Q4: Convert Spark DataFrame to pandas DataFrame."""
    return df.toPandas()


def read_from_jdbc(
    spark: SparkSession,
    url: str,
    table: str,
    properties: dict,
    partition_column: str = "pickup_date",
    lower_bound: str = "2024-01-01",
    upper_bound: str = "2024-12-31",
    num_partitions: int = 4,
) -> DataFrame:
    """Q5: Read from PostgreSQL JDBC with 4 partitions on date column."""
    return spark.read.jdbc(
        url=url,
        table=table,
        column=partition_column,
        lowerBound=lower_bound,
        upperBound=upper_bound,
        numPartitions=num_partitions,
        properties=properties,
    )


def read_corrupt_json(spark: SparkSession, path: str) -> tuple[DataFrame, DataFrame]:
    """Q6: Handle corrupt JSON records using PERMISSIVE mode."""
    json_schema = TRIP_SCHEMA.add(StructField("_corrupt_record", StringType(), True))
    df = (
        spark.read.option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(json_schema)
        .json(path)
    )
    bad_records = df.filter(df["_corrupt_record"].isNotNull())
    good_records = df.filter(df["_corrupt_record"].isNull()).drop("_corrupt_record")
    return good_records, bad_records
