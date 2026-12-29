# NYC Taxi Trip Data - PySpark DataFrame API (Assignment 5)

This project converts Spark SQL queries from Assignment 4 into a modular PySpark DataFrame API ETL framework.

## Project Structure

- `config/settings.yaml` — Spark, input/output paths, and JDBC configurations.
- `src/etl/spark_session.py` — Custom `SparkSession` builder (4GB executor memory, 200 shuffle partitions, Delta setup).
- `src/etl/extract.py` — Parquet/CSV explicit schema loading, pandas↔Spark conversion, JDBC partitioned reads, and corrupt JSON handling.
- `src/etl/transform.py` — DataFrame transformations, null handling, deduplication, aggregations, explode, UDF, joins (inner, left, broadcast, anti, 3-way), and window functions.
- `src/etl/load.py` — `repartition` vs `coalesce` benchmark, cache benchmark, Delta partitioned writes, and streaming windowed aggregations.
- `src/etl/main.py` — Modular ETL pipeline (`extract` → `transform` → SQL temp view → `load`).
- `tests/test_transform.py` — PySpark unit tests using `pytest`.
- `benchmarks/sql_vs_df.py` — Performance benchmark comparing Spark SQL vs DataFrame API.

## Setup (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Required on Windows to avoid Microsoft Store Python alias issues
$env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$PWD\.venv\Scripts\python.exe"