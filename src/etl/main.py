from src.etl.extract import read_trips_parquet
from src.etl.load import (
    benchmark_cache,
    benchmark_repartition_vs_coalesce,
    write_delta_partitioned,
)
from src.etl.spark_session import get_spark_session, load_config
from src.etl.transform import (
    add_driver_window_metrics,
    apply_discount_udf,
    categorize_trips,
    clean_and_select_trips,
    deduplicate_trips,
    fill_trip_nulls,
)


def extract(spark, config: dict):
    return read_trips_parquet(spark, config["paths"]["trips_parquet"])


def transform(trips_df):
    df = clean_and_select_trips(trips_df)
    df = fill_trip_nulls(df)
    df = deduplicate_trips(df)
    df = categorize_trips(df)
    df = apply_discount_udf(df)
    df = add_driver_window_metrics(df)
    return df


def load(spark, df, config: dict) -> None:
    # Q25: Register temp view, query with spark.sql(), convert back to DataFrame
    df.createOrReplaceTempView("trips_transformed")
    sql_df = spark.sql("SELECT * FROM trips_transformed WHERE fare >= 5.0")

    # Q26 & Q27: Benchmarks
    print("Repartition vs Coalesce:", benchmark_repartition_vs_coalesce(sql_df))
    print("Cache benchmark:", benchmark_cache(sql_df))

    # Q28: Write Delta partitioned by pickup_date
    write_delta_partitioned(sql_df, config["paths"]["delta_output"], partition_col="pickup_date")


def main() -> None:
    """Q30: Modular ETL tying extract, transform, and load together."""
    config = load_config("config/settings.yaml")
    spark = get_spark_session(config)
    try:
        raw_df = extract(spark, config)
        transformed_df = transform(raw_df)
        load(spark, transformed_df, config)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()