"""Smoke test to prove PySpark can write and read a Delta Lake table.

Run from the project root after activating .venv:
    python src/verify_delta.py
"""

import os
import sys
import tempfile
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def configure_environment() -> None:
    """Point Spark to the venv Python and Homebrew OpenJDK if JAVA_HOME is unset."""
    # Ensure Spark workers use the same Python interpreter as this script.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    # On Apple Silicon Macs, Homebrew installs OpenJDK outside /Library/Java.
    homebrew_java = Path("/opt/homebrew/opt/openjdk")
    if not os.environ.get("JAVA_HOME") and homebrew_java.exists():
        os.environ["JAVA_HOME"] = str(homebrew_java)


def build_spark_session() -> SparkSession:
    """Create a local SparkSession configured with Delta Lake extensions."""
    builder = (
        SparkSession.builder
        .appName("AirSense-Delta-Verify")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Keep console output readable for local runs.
        .config("spark.ui.enabled", "false")
        # PySpark 4.3 already bundles slf4j-api 2.0.17. Excluding the older
        # transitive version avoids a broken POM-only entry in ~/.m2.
        .config("spark.jars.excludes", "org.slf4j:slf4j-api")
    )
    # Automatically downloads and attaches the matching delta-spark JARs.
    return configure_spark_with_delta_pip(builder).getOrCreate()


def main() -> None:
    configure_environment()
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"PySpark version : {spark.version}")
        print(f"Java version    : {spark.sparkContext._jvm.System.getProperty('java.version')}")

        # Small sample covering the five AirSense cities.
        sample_cities = [
            (1, "Kolkata"),
            (2, "Delhi"),
            (3, "Mumbai"),
            (4, "Bengaluru"),
            (5, "Chennai"),
        ]
        df = spark.createDataFrame(sample_cities, ["city_id", "city"])

        # Write to a temporary folder so this check leaves no stray data files.
        with tempfile.TemporaryDirectory(prefix="airsense_delta_") as tmp_dir:
            table_path = str(Path(tmp_dir) / "cities_delta")

            # Write the DataFrame as a Delta table.
            df.write.format("delta").mode("overwrite").save(table_path)

            # Confirm Delta created its transaction log folder (_delta_log).
            delta_log_dir = Path(table_path) / "_delta_log"
            assert delta_log_dir.is_dir(), "Missing _delta_log directory!"

            # Read the Delta table back and check the contents.
            result_df = spark.read.format("delta").load(table_path)
            rows = sorted((r.city_id, r.city) for r in result_df.collect())
            assert rows == sample_cities, f"Unexpected rows read back: {rows}"

            print(f"\nDelta write/read check passed! (_delta_log found at {delta_log_dir.name}/)")
            result_df.orderBy("city_id").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
