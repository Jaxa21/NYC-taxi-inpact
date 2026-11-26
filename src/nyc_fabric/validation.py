from collections.abc import Callable
from typing import Any

from nyc_fabric.config import REFERENCE_NAMES, ProjectConfig, ReferenceData
from nyc_fabric.guard import Guard
from nyc_fabric.names import NEW_JERSEY, POLLUTANTS, STATION_TYPES


def is_unique(values: list[Any]) -> bool:
    return len(values) == len(set(values))


class ConfigFacts:
    def __init__(self, config: ProjectConfig, reference: ReferenceData) -> None:
        self.config = config
        self.sensors, self.panel, self.rate_codes = [reference.rows(name) for name in REFERENCE_NAMES]

    @property
    def taxi(self) -> dict[str, Any]:
        return self.config.section("taxi")

    @property
    def analysis(self) -> dict[str, Any]:
        return self.config.section("analysis")

    @property
    def air_priorities(self) -> dict[str, int]:
        return {source["source"]: source["priority"] for source in self.config.section("air_quality")["sources"]}

    @property
    def freshness(self) -> list[dict[str, Any]]:
        return list(self.config.section("freshness")["limits"])

    @property
    def known_boroughs(self) -> set[str]:
        return set(self.config.nyc_counties.values()) | {NEW_JERSEY}


CONFIG_CHECKS: list[tuple[str, Callable[[ConfigFacts], bool]]] = [
    ("sensor ids are unique", lambda f: is_unique([s["sensor_id"] for s in f.sensors])),
    ("every sensor has a known borough or NJ", lambda f: all(s["borough"] in f.known_boroughs for s in f.sensors)),
    ("every sensor has a known station type", lambda f: all(s["site_type"] in STATION_TYPES for s in f.sensors)),
    ("every sensor has a known pollutant", lambda f: all(s["pollutant"] in POLLUTANTS for s in f.sensors)),
    ("every sensor has coordinates", lambda f: all(None not in (s["latitude"], s["longitude"]) for s in f.sensors)),
    ("rate codes are unique", lambda f: is_unique([r["ratecode_id"] for r in f.rate_codes])),
    ("panel: known source", lambda f: all(r["source"] in f.air_priorities for r in f.panel)),
    ("panel: known pollutant", lambda f: all(r["pollutant"] in POLLUTANTS for r in f.panel)),
    (
        "panel: valid_from is set, before valid_to",
        lambda f: all(r["valid_from"] and (r["valid_to"] is None or r["valid_from"] <= r["valid_to"]) for r in f.panel),
    ),
    ("every EPA parameter is a known pollutant", lambda f: set(f.config.epa_parameters) <= set(POLLUTANTS)),
    (
        "every EPA rule has a parameter code",
        lambda f: all(r["pollutant"] in f.config.epa_parameters for r in f.config.section("epa")["rules"]),
    ),
    (
        "COVID start is before its end",
        lambda f: f.config.section("calendar")["covid_start"] < f.config.section("calendar")["covid_end"],
    ),
    (
        "project starts before COVID",
        lambda f: str(f.config.project_start) < f.config.section("calendar")["covid_start"],
    ),
    ("taxi limits are positive numbers", lambda f: all(value > 0 for value in f.taxi["limits"].values())),
    ("amount tolerance is positive", lambda f: f.taxi["amount_tolerance_usd"] > 0),
    ("taxi data gaps: start <= end", lambda f: all(g["start"] <= g["end"] for g in f.taxi["data_gaps"])),
    ("value ranges: min < max", lambda f: all(r["min_value"] < r["max_value"] for r in f.taxi["value_ranges"])),
    ("value-range measures are unique", lambda f: is_unique([r["measure"] for r in f.taxi["value_ranges"]])),
    ("low day share is a share (0–1)", lambda f: 0 < f.taxi["low_day_share"] < 1),
    ("gap-candidate window is positive", lambda f: f.taxi["gap_candidate_days"] > 0),
    ("air source priorities are unique", lambda f: is_unique(list(f.air_priorities.values()))),
    (
        "primary air source has priority 1",
        lambda f: f.air_priorities.get(f.analysis["settings"]["primary_air_source"]) == 1,
    ),
    ("trend source is a configured source", lambda f: f.analysis["settings"]["trend_source"] in f.air_priorities),
    (
        "pair sources are configured sources",
        lambda f: all(pair["source"] in f.air_priorities for pair in f.analysis["pair_sources"]),
    ),
    (
        "pair pollutants are known pollutants",
        lambda f: all(pair["pollutant"] in POLLUTANTS for pair in f.analysis["pair_sources"]),
    ),
    ("high-NO2 percentile is a share (0–1)", lambda f: 0 < f.analysis["settings"]["high_no2_percentile"] < 1),
    (
        "lockdown months are in order",
        lambda f: f.analysis["settings"]["lockdown_first_month"] <= f.analysis["settings"]["lockdown_last_month"],
    ),
    ("min load ratio is a share (0–1]", lambda f: 0 < f.config.section("bronze")["min_load_ratio"] <= 1),
    ("kept loads are positive", lambda f: f.config.section("bronze")["keep_loads"] > 0),
    ("freshness domains are unique", lambda f: is_unique([limit["domain"] for limit in f.freshness])),
    ("freshness limits are positive", lambda f: all(limit["max_age_days"] > 0 for limit in f.freshness)),
]


class ConfigValidator:
    def __init__(self, facts: ConfigFacts) -> None:
        self.facts = facts

    def failed(self) -> list[str]:
        return [name for name, check in CONFIG_CHECKS if not check(self.facts)]

    def validate(self) -> None:
        failed = self.failed()
        Guard().require(not failed, f"Configuration check failed: {failed} – fix config/ or config/reference/.")
