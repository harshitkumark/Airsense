"""Shared SparkSession helper configured for Delta Lake."""

import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def configure_environment() -> None:
    """Point Spark to the venv Python and Homebrew OpenJDK if JAVA_HOME is unset."""
    # Ensure Spark workers run the same Python interpreter as the driver.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    # On Apple Silicon Macs, Homebrew installs OpenJDK outside /Library/Java.
    homebrew_java = Path("/opt/homebrew/opt/openjdk")
    if not os.environ.get("JAVA_HOME") and homebrew_java.exists():
        os.environ["JAVA_HOME"] = str(homebrew_java)


def get_spark_session(app_name: str) -> SparkSession:
    """Build a local SparkSession with Delta Lake extensions enabled."""
    configure_environment()

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Keep local runs in UTC internally so timestamps behave consistently.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        # PySpark 4.3 already bundles slf4j-api 2.0.17; excluding the older
        # transitive version avoids a broken POM-only entry in ~/.m2.
        .config("spark.jars.excludes", "org.slf4j:slf4j-api")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
