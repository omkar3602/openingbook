"""One Spark session with Delta Lake, the same locally and on Databricks (where a session already exists)."""
import os


def session(tuned: bool = True, cores: int = 4):
    from pyspark.sql import SparkSession
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        return SparkSession.builder.getOrCreate()
    import sys
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from delta import configure_spark_with_delta_pip
    b = (SparkSession.builder.master(f"local[{cores}]").appName("openingbook")
         .config("spark.driver.memory", "3g")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.ui.showConsoleProgress", "false"))
    s = configure_spark_with_delta_pip(b).getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s


def settings(s, tuned: bool):
    """The knobs the comparison turns. Baseline is Spark with adaptive execution and auto-broadcast switched off."""
    s.conf.set("spark.sql.adaptive.enabled", str(tuned).lower())
    s.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 << 20) if tuned else "-1")
    s.conf.set("spark.sql.shuffle.partitions", "200")       # AQE coalesces these when it's on
    s.conf.set("spark.databricks.delta.optimizeWrite.enabled", "false")   # it squeezes the write into one task here; OPTIMIZE compacts afterwards
