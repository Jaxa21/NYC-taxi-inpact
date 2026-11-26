from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

NANOS_PER_SECOND = 1_000_000_000
TARGET_SCHEMA = [
    ("vendor_id", "VendorID", "int"),
    ("pickup_ts", "tpep_pickup_datetime", "timestamp"),
    ("dropoff_ts", "tpep_dropoff_datetime", "timestamp"),
    ("passenger_count", "passenger_count", "int"),
    ("trip_distance", "trip_distance", "double"),
    ("ratecode_id", "RatecodeID", "int"),
    ("pu_location_id", "PULocationID", "int"),
    ("do_location_id", "DOLocationID", "int"),
    ("payment_type", "payment_type", "int"),
    ("fare_amount", "fare_amount", "double"),
    ("extra", "extra", "double"),
    ("mta_tax", "mta_tax", "double"),
    ("tip_amount", "tip_amount", "double"),
    ("tolls_amount", "tolls_amount", "double"),
    ("improvement_surcharge", "improvement_surcharge", "double"),
    ("congestion_surcharge", "congestion_surcharge", "double"),
    ("airport_fee", "airport_fee", "double"),
    ("cbd_congestion_fee", "cbd_congestion_fee", "double"),
    ("total_amount", "total_amount", "double"),
]


def period() -> Column:
    return (F.col("year") * 100 + F.col("month")).alias("period")


def trip_columns() -> dict[str, Column]:
    duration = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60
    dates = {"pickup_date": F.to_date("pickup_ts"), "pickup_hour": F.hour("pickup_ts")}
    return {"duration_min": duration, **dates, "pickup_dow": F.weekday("pickup_ts") + 1}


class TaxiSchema:
    def with_missing_columns(self, raw: DataFrame) -> DataFrame:
        present = {name.lower() for name in raw.columns}
        missing = [source for _, source, _ in TARGET_SCHEMA if source.lower() not in present]
        return raw.withColumns({source: F.lit(None) for source in missing})

    def with_timestamps(self, raw: DataFrame) -> DataFrame:
        timestamps = {source.lower() for _, source, dtype in TARGET_SCHEMA if dtype == "timestamp"}
        nanos = [name for name, dtype in raw.dtypes if name.lower() in timestamps and dtype == "bigint"]
        return raw.withColumns({name: F.timestamp_seconds(F.col(name) / NANOS_PER_SECOND) for name in nanos})

    def unify(self, raw: DataFrame) -> DataFrame:
        columns = [F.col(source).cast(dtype).alias(target) for target, source, dtype in TARGET_SCHEMA]
        return self.with_timestamps(self.with_missing_columns(raw)).select(*columns, period(), "_source_file")

    def with_trip_columns(self, trips: DataFrame) -> DataFrame:
        return trips.withColumns(trip_columns())
