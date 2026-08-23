"""arXiv -> OpenAlex -> Postgres/dbt ELT pipeline.

Extract (arXiv, then OpenAlex enrichment for the same papers) -> load into
the warehouse's `raw` schema -> `dbt run` -> `dbt test` -> `dbt docs
generate`. See ARCHITECTURE.md for the full design write-up; this
docstring only covers what's specific to reading the DAG itself.

Backfill vs. incremental, one code path: `resolve_window` reads
raw.etl_watermark for a stored bookmark and extends it forward to today.
On the very first run (no watermark yet) it falls back to a fixed lookback
window (ARXIV_BACKFILL_LOOKBACK_MONTHS). A manual run can override both
dates explicitly via `dag_run.conf = {"start_date": "...", "end_date":
"..."}` -- that's how this project's initial historical load was done
(see README for the exact command and the real row counts it produced).

Failure handling: every extraction/load task has retries with backoff, and
`_log_task_failure` (wired as `on_failure_callback` for the whole DAG)
guarantees a failure is always logged with full context instead of just
disappearing into a red box in the UI. Default trigger rules mean a
failure anywhere upstream blocks `dbt run`/`dbt test` rather than letting
the warehouse silently drift out of sync with `raw`.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, get_current_context, task

logger = logging.getLogger(__name__)


def _log_task_failure(context: dict) -> None:
    task_instance = context.get("task_instance")
    exception = context.get("exception")
    logger.error(
        "Task failed: dag=%s task=%s run_id=%s -- %s",
        getattr(task_instance, "dag_id", "?"),
        getattr(task_instance, "task_id", "?"),
        context.get("run_id", "?"),
        exception,
    )


default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": _log_task_failure,
}

DBT_PROJECT_DIR = "/opt/airflow/dbt/arxiv_dw"
DBT_CMD = f"dbt {{cmd}} --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}"


@dag(
    dag_id="arxiv_openalex_elt",
    description="Extract arXiv papers, enrich via OpenAlex, load raw, run dbt.",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 8, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["elt", "arxiv", "openalex", "dbt"],
)
def arxiv_openalex_elt():

    @task(retries=1)
    def resolve_window() -> dict:
        """[start_date, end_date] to extract, as ISO strings.

        Reads dag_run.conf for an explicit override (manual backfill runs);
        otherwise extends the stored watermark forward to today, or falls
        back to a fixed lookback window on the very first run.
        """
        from elt.config import load_config
        from elt.db import get_connection, get_watermark
        from elt.window import resolve_window as compute_window

        context = get_current_context()
        conf = (context.get("dag_run").conf if context.get("dag_run") else None) or {}
        if "start_date" in conf and "end_date" in conf:
            logger.info("Using dag_run.conf override: %s..%s", conf["start_date"], conf["end_date"])
            return {"start_date": conf["start_date"], "end_date": conf["end_date"]}

        config = load_config()
        conn = get_connection(config.warehouse)
        try:
            watermark = get_watermark(conn, "arxiv")
        finally:
            conn.close()

        today = datetime.now(tz=pendulum.UTC).date()
        start_date, end_date = compute_window(watermark, config.arxiv.backfill_lookback_months, today)
        logger.info("Resolved extraction window: %s..%s (watermark=%s)", start_date, end_date, watermark)
        return {"start_date": start_date.isoformat(), "end_date": end_date.isoformat()}

    @task(retries=3, retry_delay=timedelta(minutes=5))
    def extract_and_load_arxiv(window: dict) -> dict:
        from datetime import date

        from elt.arxiv_client import fetch_papers
        from elt.config import load_config
        from elt.db import get_connection, upsert_arxiv_papers
        from elt.raw_storage import land_arxiv_papers

        config = load_config()
        start_date = date.fromisoformat(window["start_date"])
        end_date = date.fromisoformat(window["end_date"])

        conn = get_connection(config.warehouse)
        total = 0
        try:
            # Flush in bounded batches rather than materializing the whole
            # window in memory -- the historical backfill window can be
            # tens of thousands of papers.
            batch: list = []
            batch_size = 2000
            run_date = datetime.now(tz=pendulum.UTC).date()

            def flush():
                nonlocal total, batch
                if not batch:
                    return
                land_arxiv_papers(config.raw_data_dir, run_date, batch)
                upsert_arxiv_papers(conn, batch)
                total += len(batch)
                batch = []

            for paper in fetch_papers(config.arxiv, start_date, end_date):
                batch.append(paper)
                if len(batch) >= batch_size:
                    flush()
            flush()
        finally:
            conn.close()

        logger.info("arXiv extraction complete: %d papers loaded for %s..%s", total, start_date, end_date)
        return {"papers_loaded": total, "end_date": window["end_date"]}

    @task(retries=1)
    def update_arxiv_watermark(extract_result: dict) -> None:
        from elt.config import load_config
        from elt.db import get_connection, set_watermark

        config = load_config()
        conn = get_connection(config.warehouse)
        try:
            set_watermark(conn, "arxiv", extract_result["end_date"])
        finally:
            conn.close()

    @task(retries=3, retry_delay=timedelta(minutes=5))
    def extract_and_load_openalex(extract_result: dict) -> dict:
        from elt.config import load_config
        from elt.db import get_arxiv_ids_missing_openalex, get_connection, upsert_openalex_works
        from elt.openalex_client import fetch_all
        from elt.raw_storage import land_openalex_matches

        config = load_config()
        conn = get_connection(config.warehouse)
        total = 0
        try:
            # Sweep every paper still missing enrichment, not just this
            # run's batch -- a paper too new for OpenAlex on a previous run
            # may be indexed by now.
            pending_ids = get_arxiv_ids_missing_openalex(conn)
            logger.info("%d papers pending OpenAlex enrichment", len(pending_ids))

            batch: list = []
            batch_size = 2000
            run_date = datetime.now(tz=pendulum.UTC).date()

            def flush():
                nonlocal total, batch
                if not batch:
                    return
                land_openalex_matches(config.raw_data_dir, run_date, batch)
                upsert_openalex_works(conn, batch)
                total += len(batch)
                batch = []

            for match in fetch_all(config.openalex, pending_ids):
                batch.append(match)
                if len(batch) >= batch_size:
                    flush()
            flush()
        finally:
            conn.close()

        logger.info("OpenAlex enrichment complete: %d papers matched", total)
        return {"papers_enriched": total}

    window = resolve_window()
    arxiv_result = extract_and_load_arxiv(window)
    watermark_done = update_arxiv_watermark(arxiv_result)
    openalex_result = extract_and_load_openalex(arxiv_result)

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=DBT_CMD.format(cmd="deps"),
        retries=1,
    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=DBT_CMD.format(cmd="run"),
        retries=1,
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=DBT_CMD.format(cmd="test"),
        retries=0,  # a failing data-quality test is a signal, not a transient fault -- don't mask it with a retry
    )
    dbt_docs_generate = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=DBT_CMD.format(cmd="docs generate"),
        retries=1,
    )

    [watermark_done, openalex_result] >> dbt_deps >> dbt_run >> dbt_test >> dbt_docs_generate


arxiv_openalex_elt()
