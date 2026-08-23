"""Environment-driven configuration for the extraction/loading tasks.

Every setting is read from an environment variable so the same code runs
identically whether it's invoked from an Airflow task, a pytest run, or a
one-off script -- only the environment changes. Defaults mirror
`.env.example` and are safe for local development, never for production
credentials.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _split_csv(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


@dataclass(frozen=True)
class ArxivConfig:
    base_url: str = field(default_factory=lambda: os.environ.get(
        "ARXIV_API_BASE_URL", "http://export.arxiv.org/api/query"
    ))
    categories: tuple[str, ...] = field(default_factory=lambda: tuple(
        _split_csv(os.environ.get("ARXIV_CATEGORIES", "cs.CL,cs.AI,cs.LG,cs.IR"))
    ))
    backfill_lookback_months: int = field(default_factory=lambda: int(
        os.environ.get("ARXIV_BACKFILL_LOOKBACK_MONTHS", "6")
    ))
    page_size: int = field(default_factory=lambda: int(
        os.environ.get("ARXIV_PAGE_SIZE", "1000")
    ))
    request_delay_seconds: float = field(default_factory=lambda: float(
        os.environ.get("ARXIV_REQUEST_DELAY_SECONDS", "3")
    ))
    # Hard cap documented by the arXiv API: a single search_query cannot be
    # paginated past start + max_results = 30000.
    max_results_per_query: int = 30_000
    # NOT a documented limit -- discovered by hand while building this
    # extractor: a broad combined-category OR query reliably returns HTTP 500
    # once `start` gets near ~10,000, well under the documented 30,000 cap.
    # Any date window whose total result count exceeds this is bisected
    # further (see arxiv_client.safe_windows) so no single query's pagination
    # ever has to reach that depth.
    safe_max_results_per_window: int = field(default_factory=lambda: int(
        os.environ.get("ARXIV_SAFE_MAX_RESULTS_PER_WINDOW", "5000")
    ))


@dataclass(frozen=True)
class OpenAlexConfig:
    base_url: str = field(default_factory=lambda: os.environ.get(
        "OPENALEX_API_BASE_URL", "https://api.openalex.org"
    ))
    mailto: str = field(default_factory=lambda: os.environ.get("OPENALEX_MAILTO", ""))
    batch_size: int = field(default_factory=lambda: int(
        os.environ.get("OPENALEX_BATCH_SIZE", "50")
    ))
    requests_per_second: float = field(default_factory=lambda: float(
        os.environ.get("OPENALEX_REQUESTS_PER_SECOND", "8")
    ))


@dataclass(frozen=True)
class WarehouseConfig:
    host: str = field(default_factory=lambda: os.environ.get("WAREHOUSE_PG_HOST", "localhost"))
    port: int = field(default_factory=lambda: int(os.environ.get("WAREHOUSE_PG_PORT", "5433")))
    user: str = field(default_factory=lambda: os.environ.get("WAREHOUSE_PG_USER", "warehouse"))
    password: str = field(default_factory=lambda: os.environ.get("WAREHOUSE_PG_PASSWORD", "warehouse"))
    dbname: str = field(default_factory=lambda: os.environ.get("WAREHOUSE_PG_DB", "warehouse"))

    def as_dsn_kwargs(self) -> dict:
        return {
            "host": self.host,
            "port": self.port,
            "user": self.user,
            "password": self.password,
            "dbname": self.dbname,
        }


@dataclass(frozen=True)
class PipelineConfig:
    raw_data_dir: str = field(default_factory=lambda: os.environ.get(
        "RAW_DATA_DIR", "./data/raw"
    ))
    arxiv: ArxivConfig = field(default_factory=ArxivConfig)
    openalex: OpenAlexConfig = field(default_factory=OpenAlexConfig)
    warehouse: WarehouseConfig = field(default_factory=WarehouseConfig)


def load_config() -> PipelineConfig:
    return PipelineConfig()
