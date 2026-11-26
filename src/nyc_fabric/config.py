import datetime as dt
import json
import pathlib
from typing import Any

from pyspark.sql import DataFrame, SparkSession

REFERENCE_NAMES = ("openaq_sensors", "air_panel", "rate_codes")
REFERENCE_SCHEMAS = {
    "openaq_sensors": "sensor_id long, site_name string, borough string, site_type string, latitude double, "
    "longitude double, pollutant string",
    "air_panel": "source string, site_id string, pollutant string, valid_from date, valid_to date, note string",
    "rate_codes": "ratecode_id int, rate_code string",
}


class ProjectConfig:
    def __init__(self, settings: dict[str, Any]) -> None:
        self.settings = settings

    @classmethod
    def from_file(cls, path: str) -> "ProjectConfig":
        return cls(json.loads(pathlib.Path(path).read_text(encoding="utf-8")))

    def section(self, name: str) -> dict[str, Any]:
        return dict(self.settings[name])

    def value(self, section: str, key: str) -> Any:
        return self.settings[section][key]

    @property
    def version(self) -> str:
        return str(self.settings["config_version"])

    @property
    def project_start(self) -> dt.date:
        return dt.date.fromisoformat(self.settings["project"]["start_date"])

    @property
    def nyc_counties(self) -> dict[str, str]:
        return dict(self.settings["nyc_counties"]["codes"])

    @property
    def epa_parameters(self) -> dict[str, str]:
        return dict(self.settings["epa"]["parameters"])


class ReferenceData:
    def __init__(self, spark: SparkSession, folder: str) -> None:
        self.spark, self.folder = spark, folder

    def table(self, name: str) -> DataFrame:
        reader = self.spark.read.schema(REFERENCE_SCHEMAS[name]).option("header", True).option("enforceSchema", False)
        return reader.option("mode", "FAILFAST").csv(f"{self.folder}/{name}.csv")

    def rows(self, name: str) -> list[dict[str, Any]]:
        return [row.asDict() for row in self.table(name).collect()]
