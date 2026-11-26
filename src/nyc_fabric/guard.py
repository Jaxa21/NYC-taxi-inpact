from typing import Protocol

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from nyc_fabric.errors import DataQualityError


class Requirement(Protocol):
    def require(self, condition: bool, message: str) -> None:
        pass


class Guard:
    def require(self, condition: bool, message: str) -> None:
        if not condition:
            raise DataQualityError(message)


class DataChecks:
    def __init__(self, spark: SparkSession, requirement: Requirement) -> None:
        self.spark, self.requirement = spark, requirement

    def check_grain(self, table: str, *key: str) -> None:
        duplicates = self.spark.table(table).groupBy(*key).count().filter("count > 1").limit(1).count()
        self.requirement.require(duplicates == 0, f"{table}: columns {key} are not unique – duplicated rows.")

    def require_in_data(self, table: str, expression: str, values: list[str], setting: str) -> None:
        found = {row[0] for row in self.spark.table(table).select(F.expr(expression)).distinct().collect()}
        missing = sorted(set(values) - found)
        self.requirement.require(not missing, f"{setting}: {missing} do not occur in {table} ({expression}).")
