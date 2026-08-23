"""Thin data-access layer over the warehouse's `raw` schema.

Kept deliberately dumb (no ORM, no query builder) -- these are the only
handful of statements the pipeline ever issues against `raw`, and plain SQL
+ psycopg2's `execute_values` is both faster and easier to reason about than
an abstraction that would only ever be used once.
"""

from __future__ import annotations

import json
from typing import Iterable

import psycopg2
import psycopg2.extras

from elt.arxiv_client import ArxivPaper
from elt.config import WarehouseConfig
from elt.openalex_client import OpenAlexMatch


def get_connection(config: WarehouseConfig):
    return psycopg2.connect(**config.as_dsn_kwargs())


def upsert_arxiv_papers(conn, papers: Iterable[ArxivPaper]) -> int:
    rows = [
        (p.arxiv_id, p.submitted_date, json.dumps(p.to_payload()))
        for p in papers
    ]
    if not rows:
        return 0
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO raw.arxiv_papers (arxiv_id, submitted_date, payload)
            VALUES %s
            ON CONFLICT (arxiv_id) DO UPDATE
                SET submitted_date = EXCLUDED.submitted_date,
                    payload = EXCLUDED.payload,
                    ingested_at = now()
            """,
            rows,
            template="(%s, %s, %s::jsonb)",
        )
    conn.commit()
    return len(rows)


def upsert_openalex_works(conn, matches: Iterable[OpenAlexMatch]) -> int:
    rows = [
        (m.arxiv_id, m.openalex_id, json.dumps(m.payload))
        for m in matches
    ]
    if not rows:
        return 0
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            """
            INSERT INTO raw.openalex_works (arxiv_id, openalex_id, payload)
            VALUES %s
            ON CONFLICT (arxiv_id) DO UPDATE
                SET openalex_id = EXCLUDED.openalex_id,
                    payload = EXCLUDED.payload,
                    ingested_at = now()
            """,
            rows,
            template="(%s, %s, %s::jsonb)",
        )
    conn.commit()
    return len(rows)


def get_watermark(conn, source: str) -> str | None:
    with conn.cursor() as cur:
        cur.execute("SELECT last_value FROM raw.etl_watermark WHERE source = %s", (source,))
        row = cur.fetchone()
    return row[0] if row else None


def set_watermark(conn, source: str, value: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw.etl_watermark (source, last_value, updated_at)
            VALUES (%s, %s, now())
            ON CONFLICT (source) DO UPDATE
                SET last_value = EXCLUDED.last_value,
                    updated_at = now()
            """,
            (source, value),
        )
    conn.commit()


def get_arxiv_ids_missing_openalex(conn, arxiv_ids: list[str] | None = None) -> list[str]:
    """arXiv IDs that have no corresponding row in raw.openalex_works yet.

    Pass a specific `arxiv_ids` list to scope the check to the current run's
    batch; pass None to sweep the whole raw.arxiv_papers table (useful for a
    manual backfill of enrichment after extending the arXiv history).
    """
    with conn.cursor() as cur:
        if arxiv_ids is None:
            cur.execute(
                """
                SELECT p.arxiv_id
                FROM raw.arxiv_papers p
                LEFT JOIN raw.openalex_works o USING (arxiv_id)
                WHERE o.arxiv_id IS NULL
                """
            )
        else:
            cur.execute(
                """
                SELECT p.arxiv_id
                FROM raw.arxiv_papers p
                LEFT JOIN raw.openalex_works o USING (arxiv_id)
                WHERE o.arxiv_id IS NULL AND p.arxiv_id = ANY(%s)
                """,
                (arxiv_ids,),
            )
        return [row[0] for row in cur.fetchall()]
