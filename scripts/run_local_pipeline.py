#!/usr/bin/env python3
"""Run the StreamPro medallion pipeline locally on open-source Spark + Delta.

The production pipeline (``notebooks/00_setup`` .. ``notebooks/04_analytics``)
targets Databricks with Unity Catalog (``streampro.<schema>.<table>``) and
Databricks-only helpers (``dbutils``, Unity Catalog volumes, ``%sql``/``display``).

This script reproduces the exact same transformation logic on a local
SparkSession so the pipeline can be developed and validated without a Databricks
workspace. It:

  * ingests the raw files in ``data/`` into local Delta ``bronze`` tables
    (mirroring ``notebooks/01_bronze``),
  * executes the SQL from ``notebooks/02_silver`` and ``notebooks/03_gold``
    verbatim, only remapping the ``streampro.<schema>`` Unity Catalog namespace
    to local databases, and
  * runs the analytics queries from ``notebooks/04_analytics`` and prints the
    results.

Usage:
    python scripts/run_local_pipeline.py [--warehouse DIR]
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

REPO_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = REPO_ROOT / "data"
NOTEBOOKS_DIR = REPO_ROOT / "notebooks"

# Unity Catalog uses a 3-level namespace (catalog.schema.table); the local
# open-source session catalog uses schema.table. Map streampro.<schema> to the
# equivalent local database so the notebook SQL runs unchanged otherwise.
NAMESPACE_MAP = {
    "streampro.bronze": "bronze",
    "streampro.silver": "silver",
    "streampro.gold": "gold",
}


def build_spark(warehouse: Path) -> SparkSession:
    builder = (
        SparkSession.builder.appName("streampro-local-pipeline")
        .master("local[*]")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Databricks defaults new managed tables to Delta; match that so the
        # notebooks' CREATE OR REPLACE TABLE ... AS SELECT statements work.
        .config("spark.sql.sources.default", "delta")
        .config("spark.sql.shuffle.partitions", "8")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def remap_namespace(sql: str) -> str:
    for uc_name, local_name in NAMESPACE_MAP.items():
        sql = sql.replace(uc_name, local_name)
    return sql


def notebook_sql(name: str) -> str:
    """Concatenate all code-cell source from a notebook, stripping %sql magic."""
    nb = json.loads((NOTEBOOKS_DIR / f"{name}.ipynb").read_text())
    chunks = []
    for cell in nb["cells"]:
        if cell["cell_type"] != "code":
            continue
        src = "".join(cell["source"])
        src = re.sub(r"^\s*%sql\s*", "", src, flags=re.MULTILINE)
        chunks.append(src)
    return "\n".join(chunks)


def split_statements(sql: str) -> list[str]:
    statements = []
    for raw in sql.split(";"):
        # Drop standalone comment lines / blanks so we don't submit empty stmts.
        meaningful = [
            ln
            for ln in raw.splitlines()
            if ln.strip() and not ln.strip().startswith("--")
        ]
        if meaningful:
            statements.append(raw.strip())
    return statements


def run_sql_file(spark: SparkSession, name: str) -> None:
    sql = remap_namespace(notebook_sql(name))
    for stmt in split_statements(sql):
        spark.sql(stmt)


def build_bronze(spark: SparkSession) -> None:
    """Local equivalent of notebooks/01_bronze (reads data/ instead of a UC volume)."""
    for db in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")

    events_df = (
        spark.read.json(str(DATA_DIR / "events.jsonl"))
        .withColumn("ingestion_ts", current_timestamp())
        .withColumn("source_file", col("_metadata.file_path"))
    )
    events_df.write.format("delta").mode("overwrite").saveAsTable("bronze.bronze_events")

    def load_csv(fname: str) -> "SparkSession.DataFrame":
        return (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(str(DATA_DIR / fname))
            .withColumn("ingestion_ts", current_timestamp())
            .withColumn("source_file", col("_metadata.file_path"))
        )

    load_csv("users.csv").write.format("delta").mode("overwrite").saveAsTable(
        "bronze.bronze_users"
    )
    load_csv("videos.csv").write.format("delta").mode("overwrite").saveAsTable(
        "bronze.bronze_videos"
    )
    (
        load_csv("devices.csv")
        .withColumnRenamed("evice", "device")
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable("bronze.bronze_devices")
    )


def show_analytics(spark: SparkSession) -> None:
    sql = remap_namespace(notebook_sql("04_analytics"))
    titles = [
        "New-user 30s engagement rate",
        "Genre-driven second-session retention",
        "Device/app version drop-off (<10s)",
    ]
    for title, stmt in zip(titles, split_statements(sql)):
        print(f"\n=== {title} ===")
        spark.sql(stmt).show(50, truncate=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--warehouse",
        default="/tmp/streampro-warehouse",
        help="Local Spark/Delta warehouse directory (default: /tmp/streampro-warehouse)",
    )
    args = parser.parse_args()

    warehouse = Path(args.warehouse)
    warehouse.mkdir(parents=True, exist_ok=True)

    spark = build_spark(warehouse)
    try:
        print(f"Spark {spark.version} | warehouse={warehouse}")
        print("\n[1/4] Bronze ingestion ...")
        build_bronze(spark)
        print("[2/4] Silver transformations ...")
        run_sql_file(spark, "02_silver")
        print("[3/4] Gold dimensional models ...")
        run_sql_file(spark, "03_gold")
        print("[4/4] Analytics queries ...")
        show_analytics(spark)

        counts = {
            t: spark.table(t).count()
            for t in (
                "bronze.bronze_events",
                "silver.silver_events",
                "silver.silver_sessions_final",
                "gold.fact_sessions",
                "gold.fact_user_retention",
                "gold.fact_first_session_genres",
            )
        }
        print("\n=== Row counts ===")
        for t, c in counts.items():
            print(f"  {t:40s} {c}")
        print("\nPipeline completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
