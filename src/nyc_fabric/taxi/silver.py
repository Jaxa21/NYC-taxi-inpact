from pyspark.sql import Column, DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from nyc_fabric.guard import DataChecks
from nyc_fabric.run import Run
from nyc_fabric.tables import StagedTables
from nyc_fabric.taxi.files import TaxiFiles
from nyc_fabric.taxi.labels import REGULAR_CLASSES, TaxiLabeler
from nyc_fabric.taxi.schema import TaxiSchema, period

ZONE_LOOKUP = "Files/reference/taxi_zone_lookup.csv"
TRIPS, HOURLY, ZONES = "silver.taxi_trips", "silver.taxi_hourly", "silver.taxi_zones"
ZONE_TEXT_COLUMNS = {"borough": "Borough", "zone": "Zone", "service_zone": "service_zone"}
HOURLY_GRAIN = ["period", "pickup_date", "pickup_hour", "pu_location_id", "record_status", "trip_class"]
HOURLY_MEASURES = {
    "records": "COUNT(*)",
    "revenue_usd": "SUM(total_amount)",
    "fare_usd": "SUM(fare_amount)",
    "distance_mi": "SUM(trip_distance)",
    "duration_min": "SUM(duration_min)",
}


class TaxiZones:
    def __init__(self, spark: SparkSession, staging: StagedTables, checks: DataChecks) -> None:
        self.spark, self.staging, self.checks = spark, staging, checks

    def read(self, path: str = ZONE_LOOKUP) -> DataFrame:
        raw = self.spark.read.option("header", True).csv(path)
        texts = [F.trim(source).alias(target) for target, source in ZONE_TEXT_COLUMNS.items()]
        return raw.select(F.col("LocationID").cast("int").alias("location_id"), *texts)

    def load(self, path: str = ZONE_LOOKUP) -> None:
        self.checks.check_grain(self.staging.stage(self.read(path), ZONES), "location_id")
        self.staging.publish(ZONES)
        self.staging.drop_stages([ZONES])


def totals(df: DataFrame, rows: Column, amount: Column, place: str) -> DataFrame:
    return df.groupBy("period").agg(rows.alias(f"rows_{place}"), amount.alias(f"amount_{place}"))


def is_reconciled(month: Row, tolerance: float) -> bool:
    amounts = [month.amount_files, month.amount_trips, month.amount_hourly]
    same_amount = None not in amounts and max(amounts) - min(amounts) <= tolerance
    return bool(month.rows_files == month.rows_trips == month.rows_hourly and same_amount)


class TaxiBatchLoader:
    def __init__(self, run: Run, staging: StagedTables, labeler: TaxiLabeler, files: TaxiFiles) -> None:
        self.run, self.staging, self.labeler, self.files = run, staging, labeler, files
        self.spark, self.schema, self.checks = staging.spark, TaxiSchema(), DataChecks(staging.spark, run)

    def read(self, batch: list[Row]) -> DataFrame:
        reader = self.spark.read.option("basePath", batch[0].path.split("/year=")[0])
        return reader.parquet(*[file.path for file in batch]).withColumn("_source_file", F.col("_metadata.file_name"))

    def hourly(self, trips_table: str) -> DataFrame:
        is_regular = F.col("trip_class").isin(REGULAR_CLASSES).alias("is_regular")
        measures = [F.expr(sql).alias(name) for name, sql in HOURLY_MEASURES.items()]
        return self.spark.table(trips_table).groupBy(*HOURLY_GRAIN, is_regular).agg(*measures)

    def to_stage(self, batch: list[Row]) -> None:
        trips = self.read(batch).transform(self.schema.unify).transform(self.schema.with_trip_columns)
        self.staging.stage(trips.transform(self.labeler.classify), TRIPS)
        self.staging.stage(self.hourly(self.staging.stage_name(TRIPS)), HOURLY)

    def batch_totals(self, batch: list[Row]) -> list[Row]:
        places = self.place_totals(batch)
        return places[0].join(places[1], "period", "full").join(places[2], "period", "full").orderBy("period").collect()

    def place_totals(self, batch: list[Row]) -> list[DataFrame]:
        trips, hourly = [self.spark.table(self.staging.stage_name(table)) for table in (TRIPS, HOURLY)]
        in_files = totals(self.read(batch).withColumn("period", period()), F.count("*"), F.sum("total_amount"), "files")
        in_trips = totals(trips, F.count("*"), F.sum("total_amount"), "trips")
        return [in_files, in_trips, totals(hourly, F.sum("records"), F.sum("revenue_usd"), "hourly")]

    def reconcile(self, batch: list[Row], tolerance: float) -> None:
        months = self.batch_totals(batch)
        same_months = sorted(m.period for m in months) == sorted(f.period for f in batch)
        self.run.require(same_months, f"Staged months differ: {months}")
        self.run.require(all(is_reconciled(month, tolerance) for month in months), f"Rows or amounts differ: {months}")

    def check_stage(self, batch: list[Row], tolerance: float) -> None:
        self.reconcile(batch, tolerance)
        self.checks.check_grain(self.staging.stage_name(HOURLY), *HOURLY_GRAIN)

    def publish(self, batch: list[Row]) -> None:
        self.staging.publish_partitions(TRIPS, "period")
        self.staging.publish_partitions(HOURLY, "period")
        self.files.mark(batch, self.run.run_id)

    def process(self, batch: list[Row], tolerance: float) -> None:
        self.to_stage(batch)
        self.check_stage(batch, tolerance)
        self.publish(batch)
        self.run.log.info(f"{batch[0].period}–{batch[-1].period}: rows and amounts match, months published")


class TaxiSilverJob:
    def __init__(self, spark: SparkSession, run: Run, loader: TaxiBatchLoader, files: TaxiFiles) -> None:
        self.spark, self.run, self.loader, self.files = spark, run, loader, files

    def markers(self) -> dict[str, Row]:
        tables = [self.spark.catalog.tableExists(table) for table in (TRIPS, HOURLY)]
        self.run.require(tables[1] or not tables[0], f"{HOURLY} is missing, {TRIPS} exists – rebuild both tables.")
        return self.files.markers() if tables[0] else {}

    def todo(self, reprocess_all: bool) -> list[Row]:
        files, markers = self.files.bronze_files(), self.markers()
        for changed in [file for file in files if self.files.is_changed(file, markers)]:
            self.run.log.warning(f"{changed.path} changed since it was processed – month {changed.period} again")
        return self.files.to_process(files, markers, reprocess_all)

    def batches(self, reprocess_all: bool, batch_size: int) -> list[list[Row]]:
        batches = self.files.batches(self.todo(reprocess_all), batch_size)
        self.run.log.info(f"Batches to process: {len(batches)}")
        return batches

    def run_all(self, reprocess_all: bool, batch_size: int, tolerance: float) -> None:
        for batch in self.batches(reprocess_all, batch_size):
            self.loader.process(batch, tolerance)
        self.loader.staging.drop_stages([TRIPS, HOURLY])
