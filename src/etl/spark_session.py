import os
import sys
from pathlib import Path
import yaml
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# Windows లో Microsoft Store Python alias ఎర్రర్ రాకుండా
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def load_config(config_path: str = "config/settings.yaml") -> dict:
    with Path(config_path).open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def get_spark_session(config: dict) -> SparkSession:
    spark_cfg = config["spark"]
    builder = (
        SparkSession.builder.appName(spark_cfg["app_name"])
        .config("spark.executor.memory", spark_cfg["executor_memory"])
        .config("spark.sql.shuffle.partitions", str(spark_cfg["shuffle_partitions"]))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()