import datetime as dt
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_fabric.config import REFERENCE_NAMES, ProjectConfig, ReferenceData
from nyc_fabric.names import EPA_AQS, NEAR_ROAD, NEIGHBORHOOD, NO2, NY_STATE, O3, OPENAQ, PM25
from nyc_fabric.run import Run
from nyc_fabric.tables import replace_table
from nyc_fabric.taxi.labels import label_row

EPA_RULE_KEYS = ("pollutant", "unit", "standard_like", "has_hourly_max")
RUN_PARAMETERS = "ops.run_parameters"
RUN_PARAMETERS_SCHEMA = "run_id string, as_of_date date, config_version string"
LIST_SCHEMAS = {
    "nyc_counties": "state_code string, county_code string, borough string",
    "epa_pollutants": "parameter_code string, pollutant string, unit string, standard_like string, "
    "has_hourly_max boolean",
    "air_sources": "source string, priority int",
    "taxi_data_gaps": "gap_start date, gap_end date, note string",
    "value_ranges": "measure string, min_value double, max_value double, note string",
    "freshness_limits": "domain string, max_age_days int",
}


def as_date(text: str) -> dt.date:
    return dt.date.fromisoformat(text)


class ConfigRows:
    def __init__(self, config: ProjectConfig) -> None:
        self.config = config

    def settings(self) -> dict[str, Any]:
        return {**self.period(), **self.thresholds(), **self.windows(), **self.config.section("epa")["time_zones"]}

    def period(self) -> dict[str, Any]:
        calendar = self.config.section("calendar")
        covid = {"covid_start": as_date(calendar["covid_start"]), "covid_end": as_date(calendar["covid_end"])}
        return {"project_start": self.config.project_start, **covid}

    def thresholds(self) -> dict[str, Any]:
        value = self.config.value
        shares = {"min_load_ratio": value("bronze", "min_load_ratio"), "low_day_share": value("taxi", "low_day_share")}
        levels = {name: float(level) for name, level in value("air_quality", "epa_levels").items()}
        return {"min_coverage_pct": int(value("project", "min_coverage_pct")), **shares, **levels}

    def windows(self) -> dict[str, Any]:
        return {"gap_candidate_days": int(self.config.value("taxi", "gap_candidate_days"))}

    def names(self) -> dict[str, str]:
        pollutants = {"pm25": PM25, "no2": NO2, "o3": O3}
        return {"neighborhood": NEIGHBORHOOD, "near_road": NEAR_ROAD, "openaq": OPENAQ, "epa": EPA_AQS, **pollutants}

    def lists(self) -> dict[str, list[tuple[Any, ...]]]:
        return {name: getattr(self, name)() for name in LIST_SCHEMAS}

    def nyc_counties(self) -> list[tuple[Any, ...]]:
        return [(NY_STATE, county, borough) for county, borough in self.config.nyc_counties.items()]

    def epa_pollutants(self) -> list[tuple[Any, ...]]:
        codes, rules = self.config.epa_parameters, self.config.value("epa", "rules")
        return [(codes[r["pollutant"]], *[r[key] for key in EPA_RULE_KEYS]) for r in rules]

    def air_sources(self) -> list[tuple[Any, ...]]:
        return [(source["source"], source["priority"]) for source in self.config.section("air_quality")["sources"]]

    def taxi_data_gaps(self) -> list[tuple[Any, ...]]:
        gaps = self.config.value("taxi", "data_gaps")
        return [(as_date(gap["start"]), as_date(gap["end"]), gap["note"]) for gap in gaps]

    def value_ranges(self) -> list[tuple[Any, ...]]:
        ranges = self.config.section("taxi")["value_ranges"]
        return [(r["measure"], float(r["min_value"]), float(r["max_value"]), r["note"]) for r in ranges]

    def freshness_limits(self) -> list[tuple[Any, ...]]:
        return [(limit["domain"], limit["max_age_days"]) for limit in self.config.section("freshness")["limits"]]


class ConfigTables:
    def __init__(self, spark: SparkSession, config: ProjectConfig, reference: ReferenceData) -> None:
        self.spark, self.rows, self.reference = spark, ConfigRows(config), reference

    def tables(self) -> dict[str, DataFrame]:
        single = {"settings": self.rows.settings(), "names": self.rows.names(), "taxi_labels": label_row()}
        tables = {name: self.spark.createDataFrame([row]) for name, row in single.items()}
        lists = {name: self.spark.createDataFrame(rows, LIST_SCHEMAS[name]) for name, rows in self.rows.lists().items()}
        return {**tables, **lists, **{name: self.reference.table(name) for name in REFERENCE_NAMES}}

    def publish(self) -> list[str]:
        tables = self.tables()
        for name, content in tables.items():
            replace_table(content, f"config.{name}")
        return sorted(tables)


class RunParameters:
    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark

    def write(self, run: Run, config_version: str) -> None:
        row = self.spark.createDataFrame([(run.run_id, run.as_of_date, config_version)], RUN_PARAMETERS_SCHEMA)
        replace_table(row.withColumn("prepared_at", F.current_timestamp()), RUN_PARAMETERS)
