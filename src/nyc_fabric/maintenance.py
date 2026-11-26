import datetime as dt

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from nyc_fabric.run import Run
from nyc_fabric.taxi.silver import HOURLY, TRIPS, ZONES

LISTED_SCHEMAS = ("bronze", "ops", "config")
TAXI_SILVER = (TRIPS, HOURLY, ZONES)


class TableMaintenance:
    def __init__(self, spark: SparkSession, run: Run, keep_loads: int, vacuum_hours: float) -> None:
        self.spark, self.run, self.keep_loads, self.vacuum_hours = spark, run, keep_loads, vacuum_hours

    def tables(self) -> list[str]:
        listed = [(schema, table) for schema in LISTED_SCHEMAS for table in self.spark.catalog.listTables(schema)]
        return [f"{schema}.{table.name}" for schema, table in listed if not table.isTemporary] + list(TAXI_SILVER)

    def oldest_kept_load(self, table: str) -> dt.datetime | None:
        loads = self.spark.table(table).select("_loaded_at").distinct().orderBy(F.desc("_loaded_at"))
        newest = [row["_loaded_at"] for row in loads.limit(self.keep_loads + 1).collect()]
        return newest[self.keep_loads - 1] if len(newest) > self.keep_loads else None

    def apply_retention(self, table: str) -> None:
        cutoff = self.oldest_kept_load(table)
        if cutoff is not None:
            DeltaTable.forName(self.spark, table).delete(F.col("_loaded_at") < F.lit(cutoff))
        self.run.log.info(f"{table}: retention – loads before {cutoff} deleted (None = nothing to delete)")

    def compact_and_vacuum(self, table: str) -> None:
        metrics = DeltaTable.forName(self.spark, table).optimize().executeCompaction().first()["metrics"]
        DeltaTable.forName(self.spark, table).vacuum(self.vacuum_hours)
        self.run.log.info(f"{table}: {metrics['numFilesRemoved']} files into {metrics['numFilesAdded']}, vacuumed")

    def run_all(self) -> None:
        for table in self.tables():
            if table.startswith("bronze.") and "_loaded_at" in self.spark.table(table).columns:
                self.apply_retention(table)
            self.compact_and_vacuum(table)
