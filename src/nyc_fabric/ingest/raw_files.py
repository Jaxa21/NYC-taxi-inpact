import datetime as dt
import pathlib

import requests
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from nyc_fabric.tables import TABLE_FORMAT

MANIFEST = "ops.raw_files"
MANIFEST_SCHEMA = "source string, path string, size long, last_modified string, load_date date, run_id string"
RAW_SPARK = "Files/raw"
LAKEHOUSE_LOCAL = "/lakehouse/default"


class RawFileManifest:
    def __init__(self, spark: SparkSession, run_id: str, load_date: dt.date) -> None:
        self.spark, self.run_id, self.load_date = spark, run_id, load_date

    def record(self, source: str, path: str, response: requests.Response) -> None:
        size = int(response.headers.get("Content-Length", len(response.content)))
        row = (source, path, size, response.headers.get("Last-Modified"), self.load_date, self.run_id)
        recorded = self.spark.createDataFrame([row], MANIFEST_SCHEMA).withColumn("recorded_at", F.current_timestamp())
        recorded.write.format(TABLE_FORMAT).mode("append").saveAsTable(MANIFEST)

    def files(self, source: str) -> DataFrame:
        if not self.spark.catalog.tableExists(MANIFEST):
            return self.spark.createDataFrame([], f"{MANIFEST_SCHEMA}, recorded_at timestamp, name string")
        files = self.spark.table(MANIFEST).filter(F.col("source") == source)
        return files.withColumn("name", F.element_at(F.split("path", "/"), -1))

    def newest_versions(self, source: str) -> dict[str, Row]:
        newest = F.max_by(F.struct("path", "size", "last_modified"), "recorded_at").alias("file")
        return {row["name"]: row["file"] for row in self.files(source).groupBy("name").agg(newest).collect()}

    def newest_paths(self, source: str, names: list[str]) -> list[str]:
        known = self.newest_versions(source)
        return [known[name]["path"] for name in names if name in known]


class RawFileStore:
    def __init__(self, manifest: RawFileManifest, lakehouse_root: str = LAKEHOUSE_LOCAL) -> None:
        self.manifest, self.lakehouse_root = manifest, lakehouse_root

    def path(self, source: str, file_name: str) -> str:
        return f"{RAW_SPARK}/{source}/load_date={self.manifest.load_date}/{self.manifest.run_id}/{file_name}"

    def write_new(self, spark_path: str, content: bytes) -> None:
        local_file = pathlib.Path(f"{self.lakehouse_root}/{spark_path}")
        local_file.parent.mkdir(parents=True, exist_ok=True)
        with local_file.open("xb") as file:
            file.write(content)

    def keep(self, source: str, file_name: str, content: bytes, response: requests.Response) -> str:
        path = self.path(source, file_name)
        self.write_new(path, content)
        self.manifest.record(source, path, response)
        return path
