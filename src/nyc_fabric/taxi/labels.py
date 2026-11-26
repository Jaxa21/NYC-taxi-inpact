import datetime as dt
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import Window as W
from pyspark.sql import functions as F

TRIP, REVERSAL, DUPLICATE, WRONG_PERIOD = "trip", "reversal", "duplicate", "wrong_period"
TYPICAL, ZERO_DISTANCE, NEGATIVE_FARE = "typical", "zero_distance", "negative_fare"
COST_OUTLIER, TIME_OUTLIER, DISTANCE_OUTLIER = "cost_outlier", "time_outlier", "distance_outlier"
REGULAR_CLASSES = [TYPICAL, ZERO_DISTANCE]
OUTLIER_CLASSES = [COST_OUTLIER, TIME_OUTLIER, DISTANCE_OUTLIER]
ALL_LABELS = [TRIP, REVERSAL, DUPLICATE, WRONG_PERIOD, TYPICAL, ZERO_DISTANCE, NEGATIVE_FARE, *OUTLIER_CLASSES]

RECORD_STATUS_RULES = {
    DUPLICATE: "copy_number > 1",
    WRONG_PERIOD: "pickup_ts IS NULL OR NOT in_project OR days_outside_period > max_days_outside_period",
    REVERSAL: "total_amount < 0",
}
TRIP_CLASS_RULES = {
    COST_OUTLIER: "abs(total_amount) > max_amount_usd OR abs(fare_amount) > max_amount_usd",
    NEGATIVE_FARE: "fare_amount < 0 AND total_amount >= 0",
    TIME_OUTLIER: "duration_min < 0 OR duration_min > max_duration_min",
    DISTANCE_OUTLIER: "trip_distance < 0 OR trip_distance > max_distance_mi",
    ZERO_DISTANCE: "trip_distance = 0",
}
DEDUP_KEY = [
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pu_location_id",
    "do_location_id",
    "trip_distance",
    "total_amount",
]
RULE_HELPERS = ["copy_number", "in_project", "days_outside_period"]


def label_row() -> dict[str, Any]:
    classes = {"regular_classes": REGULAR_CLASSES, "outlier_classes": OUTLIER_CLASSES}
    return {**{label: label for label in ALL_LABELS}, **classes}


def first_match(rules: dict[str, str], default: str) -> Column:
    result = F.lit(default)
    for name, condition in reversed(rules.items()):
        result = F.when(F.expr(condition), name).otherwise(result)
    return result


def days_outside_period() -> Column:
    month_start = F.to_date(F.col("period").cast("string"), "yyyyMM")
    days_before, days_after = F.datediff(month_start, "pickup_date"), F.datediff("pickup_date", F.last_day(month_start))
    return F.greatest(days_before, days_after, F.lit(0))


def copy_number() -> Column:
    unknown_payment_last = F.when(F.col("payment_type") == 0, 1).otherwise(0)
    return F.row_number().over(W.partitionBy("period", *DEDUP_KEY).orderBy(unknown_payment_last, "payment_type"))


class TaxiLabeler:
    def __init__(self, spark: SparkSession, limits: dict[str, float], project_start: dt.date) -> None:
        self.limits, self.limit_names = spark.createDataFrame([limits]), list(limits)
        self.project_start = project_start

    def with_rule_inputs(self, trips: DataFrame) -> DataFrame:
        in_project = F.col("pickup_date") >= F.lit(self.project_start)
        inputs = {"copy_number": copy_number(), "in_project": in_project, "days_outside_period": days_outside_period()}
        return trips.withColumns(inputs).crossJoin(F.broadcast(self.limits))

    def classify(self, trips: DataFrame) -> DataFrame:
        status, trip_class = first_match(RECORD_STATUS_RULES, TRIP), first_match(TRIP_CLASS_RULES, TYPICAL)
        labels = {"record_status": status, "trip_class": trip_class}
        return self.with_rule_inputs(trips).withColumns(labels).drop(*RULE_HELPERS, *self.limit_names)
