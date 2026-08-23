"""Landing-zone writer: newline-delimited JSON files on disk.

This is the immutable "bronze" layer, separate from (and written before)
the `raw` Postgres schema -- see ARCHITECTURE.md for why both exist. Losing
or truncating the Postgres tables is recoverable by replaying these files
without re-hitting either API; losing these files is not catastrophic since
Postgres already has the same data, but they're what you'd reach for first
to debug "what exactly did the API return on run X".
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Iterable
from uuid import uuid4

from elt.arxiv_client import ArxivPaper
from elt.openalex_client import OpenAlexMatch


def _write_jsonl(directory: Path, filename_prefix: str, records: Iterable[dict]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{filename_prefix}_{uuid4().hex}.jsonl"
    with path.open("w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record) + "\n")
    return path


def land_arxiv_papers(raw_data_dir: str, run_date: date, papers: list[ArxivPaper]) -> Path:
    directory = Path(raw_data_dir) / "arxiv" / f"dt={run_date.isoformat()}"
    return _write_jsonl(directory, "arxiv", (p.to_payload() for p in papers))


def land_openalex_matches(raw_data_dir: str, run_date: date, matches: list[OpenAlexMatch]) -> Path:
    directory = Path(raw_data_dir) / "openalex" / f"dt={run_date.isoformat()}"
    records = (
        {"arxiv_id": m.arxiv_id, "openalex_id": m.openalex_id, "payload": m.payload}
        for m in matches
    )
    return _write_jsonl(directory, "openalex", records)


def read_jsonl(path: Path) -> list[dict]:
    with path.open("r", encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]
