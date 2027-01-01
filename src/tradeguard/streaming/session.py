"""The Spark session, configured for Delta on one machine."""

from pyspark.sql import SparkSession


def build_session(app_name: str, *, cores: int = 4, driver_memory: str = "1800m") -> SparkSession:
    return (
        SparkSession.builder.master(f"local[{cores}]")
        .appName(app_name)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Trade dates are UTC days, whatever the machine's own time zone.
        .config("spark.sql.session.timeZone", "UTC")
        # The default of 200 suits a cluster, and only adds overhead to small batches.
        .config("spark.sql.shuffle.partitions", cores)
        .config("spark.databricks.delta.snapshotPartitions", cores)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
