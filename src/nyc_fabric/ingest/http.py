from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

HEADERS = {"User-Agent": "Mozilla/5.0 (nyc-mobility-fabric-project)"}
TIMEOUT_S = 300
NOT_FOUND = 404
RETRY = Retry(total=5, backoff_factor=10, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET", "HEAD"])


class HttpClient:
    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.mount("https://", HTTPAdapter(max_retries=RETRY))
        self.session.headers.update(HEADERS)

    def request(self, method: str, url: str, params: dict[str, Any] | None = None) -> requests.Response:
        response = self.session.request(method, url, params=params, timeout=TIMEOUT_S, allow_redirects=True)
        if response.status_code != NOT_FOUND:
            response.raise_for_status()
        return response
