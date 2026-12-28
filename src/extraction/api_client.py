from __future__ import annotations
import random, time
from typing import Any
import requests

class ApiClient:
    """Cliente HTTP com timeout, rate limit simples, retry e backoff."""
    def __init__(self, timeout: int = 30, retries: int = 4, min_interval: float = 1.0):
        self.timeout, self.retries, self.min_interval = timeout, retries, min_interval
        self.last_request = 0.0
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "OpenWaterAnalytics/1.0"

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        delay = self.min_interval - (time.monotonic() - self.last_request)
        if delay > 0: time.sleep(delay)
        for attempt in range(self.retries + 1):
            try:
                response = self.session.get(url, params=params, timeout=self.timeout)
                self.last_request = time.monotonic()
                if response.status_code in (429,500,502,503,504):
                    if attempt == self.retries: response.raise_for_status()
                    retry = response.headers.get("Retry-After")
                    time.sleep(float(retry) if retry and retry.isdigit() else min(2**attempt,30))
                    continue
                response.raise_for_status()
                data = response.json()
                if not isinstance(data,dict): raise ValueError("JSON retornou tipo inesperado.")
                return data
            except (requests.Timeout, requests.ConnectionError):
                if attempt == self.retries: raise
                time.sleep(min(2**attempt,30)+random.random()/4)
        raise RuntimeError(f"Falha HTTP: {url}")
