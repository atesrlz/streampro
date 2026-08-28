#!/usr/bin/env python3
"""Pre-download the Spark/Delta Ivy jars so the first pipeline run is fast/offline.

``delta.configure_spark_with_delta_pip`` resolves the ``io.delta:delta-spark``
jars from Maven Central on first use. Running this once during environment
install caches them under ``~/.ivy2*`` so later runs (and offline agents) don't
need network access.
"""

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.appName("warm-cache")
    .master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.range(1).write.format("delta").mode("overwrite").save("/tmp/_delta_warm")
print(f"Warmed Spark {spark.version} + Delta jars")
spark.stop()
