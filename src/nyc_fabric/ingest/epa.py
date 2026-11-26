import io
import zipfile

import requests
from pyspark.sql import Column, DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from nyc_fabric.ingest.bronze import BronzeWriter, snake_case
from nyc_fabric.ingest.http import NOT_FOUND, HttpClient
from nyc_fabric.ingest.raw_files import RawFileManifest, RawFileStore
from nyc_fabric.names import NY_STATE
from nyc_fabric.run import Run

DAILY_SOURCE, MONITORS_SOURCE = "epa_aqs", "epa_aqs_monitors"
DAILY_TABLE, MONITORS_TABLE = "bronze.epa_aqs_daily", "bronze.epa_aqs_monitors"


def csv_name(url: str) -> str:
    return url.rsplit("/", 1)[1].replace(".zip", ".csv")


def daily_urls(template: str, codes: list[str], years: range) -> list[str]:
    return [template.format(code=code, year=year) for code in codes for year in years]


def is_unchanged(head: requests.Response, known: Row | None) -> bool:
    reported = (head.headers.get("Content-Length"), head.headers.get("Last-Modified"))
    return known is not None and reported[1] is not None and reported == (str(known["size"]), known["last_modified"])


class EpaDownloads:
    def __init__(self, http: HttpClient, store: RawFileStore, manifest: RawFileManifest) -> None:
        self.http, self.store, self.manifest = http, store, manifest

    def state(self, url: str, known: dict[str, Row], refresh_all: bool) -> str:
        head = self.http.request("HEAD", url)
        if head.status_code == NOT_FOUND:
            return "not published"
        return "unchanged" if not refresh_all and is_unchanged(head, known.get(csv_name(url))) else "changed"

    def fetch_zip(self, url: str, source: str) -> list[str]:
        response = self.http.request("GET", url)
        archive = zipfile.ZipFile(io.BytesIO(response.content))
        return [self.store.keep(source, name, archive.read(name), response) for name in archive.namelist()]

    def update(self, url: str, source: str, refresh_all: bool) -> str:
        state = self.state(url, self.manifest.newest_versions(source), refresh_all)
        if state == "changed":
            self.fetch_zip(url, source)
        return state


class EpaIngest:
    def __init__(self, spark: SparkSession, run: Run, downloads: EpaDownloads, bronze: BronzeWriter) -> None:
        self.spark, self.run, self.downloads, self.bronze = spark, run, downloads, bronze

    @staticmethod
    def in_nyc(counties: list[str]) -> Column:
        return (F.lpad("State Code", 2, "0") == NY_STATE) & F.lpad("County Code", 3, "0").isin(counties)

    def read_nyc_rows(self, paths: list[str], counties: list[str]) -> DataFrame:
        raw = self.spark.read.option("header", True).csv(paths)
        return raw.filter(self.in_nyc(counties)).withColumn("source_file", F.col("_metadata.file_name"))

    def update_all(self, urls: list[str], source: str, refresh_all: bool) -> None:
        for url in urls:
            self.run.log.info(f"EPA {csv_name(url)}: {self.downloads.update(url, source, refresh_all)}")

    def load(self, urls: list[str], source: str, table: str, counties: list[str], refresh_all: bool) -> None:
        self.update_all(urls, source, refresh_all)
        paths = self.downloads.manifest.newest_paths(source, [csv_name(url) for url in urls])
        self.run.require(bool(paths), f"EPA AQS: no file of {source} has been downloaded (check the address).")
        self.bronze.append(snake_case(self.read_nyc_rows(paths, counties)), table, urls[0].rsplit("/", 1)[0])
