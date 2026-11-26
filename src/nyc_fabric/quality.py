from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from nyc_fabric.run import Run
from nyc_fabric.tables import TABLE_FORMAT

CHECK_VIEWS = ("silver.checks", "gold.checks")
BRONZE_LOADS = "silver.bronze_loads"
FLAGS, FLAG_HISTORY = "gold.quality_flags", "ops.quality_flag_history"
REFRESHED_VIEWS = (
    "silver.checks",
    "gold.checks",
    "gold.dim_date",
    "gold.dim_zone",
    "gold.dim_borough",
    "gold.dim_fx",
    "gold.dim_gdp",
    "gold.fact_taxi_daily",
    "gold.fact_taxi_hourly",
    "gold.fact_taxi_trip_class",
    "gold.fact_air_quality_daily",
    "gold.fact_air_quality_city_daily",
    "gold.fact_air_quality_area",
    "gold.city_daily",
)


class RunVerification:
    def __init__(self, spark: SparkSession, run: Run) -> None:
        self.spark, self.run = spark, run

    def failed_checks(self) -> list[str]:
        rows = [row for view in CHECK_VIEWS for row in self.spark.table(view).filter("NOT passed").collect()]
        return [f"{row.check_name}: {row.subject}" for row in rows]

    def run_ids(self, view: str) -> set[str]:
        return {row[0] for row in self.spark.table(view).select("_run_id").distinct().collect()}

    def stale_views(self) -> list[str]:
        return [view for view in REFRESHED_VIEWS if self.run_ids(view) != {self.run.run_id}]

    def log_bronze_loads(self) -> None:
        for row in self.spark.table(BRONZE_LOADS).collect():
            self.run.log.info(f"load {row.table_name}: _loaded_at={row.newest_loaded_at}, rows={row.newest_rows}")

    def verify(self) -> None:
        self.log_bronze_loads()
        self.run.require(not self.failed_checks(), f"Checks failed: {self.failed_checks()}")
        self.run.require(not self.stale_views(), f"Not refreshed in run {self.run.run_id}: {self.stale_views()}")


class QualityFlagHistory:
    def __init__(self, spark: SparkSession, run: Run) -> None:
        self.spark, self.run = spark, run

    def append(self) -> None:
        flags = self.spark.table(FLAGS).withColumn("flagged_at", F.current_timestamp())
        flags.write.format(TABLE_FORMAT).mode("append").saveAsTable(FLAG_HISTORY)
        for flag in flags.orderBy("check_name", "subject").collect():
            self.run.log.warning(f"{flag.check_name} – {flag.subject}: {flag.detail}")
