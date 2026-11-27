from nyc_fabric.ingest.bronze import BronzeWriter, snake_case
from nyc_fabric.ingest.http import HttpClient
from nyc_fabric.ingest.raw_files import RawFileStore
from nyc_fabric.run import Run
from nyc_fabric.tables import read_text_csv

NYCCAS_SOURCE, NYCCAS_TABLE, NYCCAS_FILE = "nyccas", "bronze.nyccas_air_quality_raw", "air_quality.csv"


class NyccasIngest:
    def __init__(self, run: Run, http: HttpClient, store: RawFileStore, bronze: BronzeWriter) -> None:
        self.spark, self.run, self.http, self.store, self.bronze = run.log.spark, run, http, store, bronze

    def download(self, url: str, limit: int) -> str:
        response = self.http.request("GET", url, params={"$limit": limit})
        response.raise_for_status()
        return self.store.keep(NYCCAS_SOURCE, NYCCAS_FILE, response.content, response)

    def load(self, url: str, limit: int) -> None:
        rows = read_text_csv(self.spark, self.download(url, limit))
        count = rows.count()
        self.run.require(count < limit, "NYCCAS: the download limit was reached – the dataset was cut off.")
        self.bronze.append(snake_case(rows), NYCCAS_TABLE, url)
        self.run.log.info(f"{NYCCAS_TABLE}: new load of {count:,} rows")
