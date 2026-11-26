from typing import Any

from pyspark.sql import SparkSession

from nyc_fabric.config import ProjectConfig

CONFIG_VIEWS = {"site_types": "config.names", "taxi_labels": "config.taxi_labels", "rate_codes": "config.rate_codes"}


class SqlViews:
    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark

    def one_row(self, name: str, values: dict[str, Any]) -> None:
        self.spark.createDataFrame([values]).createOrReplaceTempView(name)

    def rows(self, name: str, rows: list[tuple[Any, ...]] | list[dict[str, Any]], columns: str) -> None:
        self.spark.createDataFrame(rows, columns).createOrReplaceTempView(name)


class AnalysisViews:
    def __init__(self, spark: SparkSession, config: ProjectConfig) -> None:
        self.spark, self.config = spark, config

    def settings(self) -> dict[str, Any]:
        base = {"min_coverage_pct": self.config.value("project", "min_coverage_pct")}
        return {**base, "base_year": self.config.project_start.year, **self.config.value("analysis", "settings")}

    def create(self) -> None:
        SqlViews(self.spark).one_row("settings", self.settings())
        for view, table in CONFIG_VIEWS.items():
            self.spark.table(table).createOrReplaceTempView(view)
