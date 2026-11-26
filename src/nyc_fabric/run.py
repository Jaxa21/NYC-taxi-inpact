import builtins
import datetime as dt
from typing import Any

from pyspark.sql import SparkSession

from nyc_fabric.errors import DataQualityError
from nyc_fabric.log import RunLog

ErrorType = type[BaseException]


def new_run_id(run_id: str) -> str:
    return run_id or f"manual-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"


def utc_today() -> dt.date:
    return dt.datetime.now(dt.timezone.utc).date()


def as_of(as_of_date: str) -> dt.date:
    return dt.date.fromisoformat(as_of_date) if as_of_date else utc_today()


class CrashLog:
    def __init__(self, log: RunLog) -> None:
        self.log = log

    def handle(self, shell: Any, etype: ErrorType, value: BaseException, tb: Any, tb_offset: int | None = None) -> None:
        if not isinstance(value, DataQualityError):
            self.log.error(f"Unexpected error {etype.__name__}: {value}")
            self.log.save()
        shell.showtraceback((etype, value, tb), tb_offset=tb_offset)

    def register(self) -> None:
        shell = getattr(builtins, "get_ipython", lambda: None)()
        if shell is not None:
            shell.set_custom_exc((Exception,), self.handle)


class Run:
    def __init__(self, log: RunLog, as_of_date: dt.date) -> None:
        self.log, self.as_of_date = log, as_of_date

    @classmethod
    def start(cls, spark: SparkSession, run_id: str, notebook: str, as_of_date: str, config_version: str) -> "Run":
        run = cls(RunLog(spark, new_run_id(run_id), notebook), as_of(as_of_date))
        run.log.info(f"{notebook} started, run {run.run_id}, as_of_date {run.as_of_date}, config {config_version}")
        CrashLog(run.log).register()
        return run

    @property
    def run_id(self) -> str:
        return self.log.run_id

    def require(self, condition: bool, message: str) -> None:
        if not condition:
            self.log.error(message)
            self.log.save()
            raise DataQualityError(message)

    def finish(self) -> None:
        self.log.info(f"{self.log.notebook} finished")
        self.log.save()
