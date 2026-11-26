from typing import Any

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from nyc_fabric.tables import TABLE_FORMAT
from nyc_fabric.taxi.schema import period

TAXI_FILES = "Files/taxi/yellow"
MARKERS = "ops.taxi_processed_periods"
MARKER_SCHEMA = "period int, path string, length long, modification_time timestamp, run_id string"
FileSchema = tuple[tuple[str, str], ...]


class TaxiFiles:
    def __init__(self, spark: SparkSession, folder: str = TAXI_FILES) -> None:
        self.spark, self.folder = spark, folder

    def bronze_files(self) -> list[Row]:
        files = self.spark.read.format("binaryFile").option("pathGlobFilter", "*.parquet").load(self.folder)
        return files.select("path", "length", "modificationTime", period()).orderBy("period").collect()

    def markers(self) -> dict[str, Row]:
        if not self.spark.catalog.tableExists(MARKERS):
            return {}
        newest = F.max_by(F.struct("length", "modification_time"), "processed_at").alias("marker")
        return {row.path: row.marker for row in self.spark.table(MARKERS).groupBy("path").agg(newest).collect()}

    @staticmethod
    def is_changed(file: Row, markers: dict[str, Row]) -> bool:
        marker = markers.get(file.path)
        return marker is not None and (marker.length, marker.modification_time) != (file.length, file.modificationTime)

    def to_process(self, files: list[Row], markers: dict[str, Row], reprocess_all: bool) -> list[Row]:
        return [file for file in files if reprocess_all or file.path not in markers or self.is_changed(file, markers)]

    def schema_of(self, file: Row) -> FileSchema:
        return tuple(self.spark.read.parquet(file.path).dtypes)

    def batches(self, files: list[Row], batch_size: int) -> list[list[Row]]:
        groups: dict[FileSchema, list[Row]] = {}
        for file in files:
            groups.setdefault(self.schema_of(file), []).append(file)
        return [group[i : i + batch_size] for group in groups.values() for i in range(0, len(group), batch_size)]

    def mark(self, files: list[Row], run_id: str) -> None:
        rows = [(file.period, file.path, file.length, file.modificationTime, run_id) for file in files]
        self.marker_rows(rows).write.format(TABLE_FORMAT).mode("append").saveAsTable(MARKERS)

    def marker_rows(self, rows: list[tuple[Any, ...]]) -> DataFrame:
        return self.spark.createDataFrame(rows, MARKER_SCHEMA).withColumn("processed_at", F.current_timestamp())
