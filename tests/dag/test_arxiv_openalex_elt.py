"""DAG-structure tests for arxiv_openalex_elt.

These require a real Airflow runtime (DagBag needs Airflow's models/config
machinery), so unlike tests/unit and tests/integration they run inside the
Airflow container, not the host venv:

    docker compose exec airflow-scheduler pytest tests/dag -v

Covers what the pytest suite in tests/unit deliberately can't: that the DAG
file actually parses, that the task graph is wired the way the pipeline
depends on (dbt only runs after both the watermark update and the OpenAlex
load complete), and that the failure-handling described in the DAG's
docstring is actually attached to every task rather than just claimed.
"""

from __future__ import annotations

import logging
from datetime import timedelta

import pytest
from airflow.models import DagBag

DAG_ID = "arxiv_openalex_elt"
DAGS_FOLDER = "/opt/airflow/dags"

EXPECTED_TASK_IDS = {
    "resolve_window",
    "extract_and_load_arxiv",
    "update_arxiv_watermark",
    "extract_and_load_openalex",
    "dbt_deps",
    "dbt_run",
    "dbt_test",
    "dbt_docs_generate",
}


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    # No `include_examples` kwarg in Airflow 3's DagBag -- example DAGs are
    # already excluded globally via AIRFLOW__CORE__LOAD_EXAMPLES=false.
    return DagBag(dag_folder=DAGS_FOLDER)


def test_dag_has_no_import_errors(dagbag: DagBag):
    assert dagbag.import_errors == {}


def test_dag_is_registered(dagbag: DagBag):
    assert DAG_ID in dagbag.dags


@pytest.fixture(scope="module")
def dag(dagbag: DagBag):
    return dagbag.dags[DAG_ID]


def test_expected_tasks_are_present(dag):
    assert set(dag.task_ids) == EXPECTED_TASK_IDS


def test_dbt_pipeline_waits_for_both_load_branches(dag):
    dbt_deps_upstream = {t.task_id for t in dag.get_task("dbt_deps").upstream_list}
    assert dbt_deps_upstream == {"update_arxiv_watermark", "extract_and_load_openalex"}


def test_dbt_tasks_run_in_sequence(dag):
    assert [t.task_id for t in dag.get_task("dbt_run").upstream_list] == ["dbt_deps"]
    assert [t.task_id for t in dag.get_task("dbt_test").upstream_list] == ["dbt_run"]
    assert [t.task_id for t in dag.get_task("dbt_docs_generate").upstream_list] == ["dbt_test"]


def test_network_tasks_retry_with_backoff(dag):
    for task_id in ("extract_and_load_arxiv", "extract_and_load_openalex"):
        task = dag.get_task(task_id)
        assert task.retries == 3
        assert task.retry_delay == timedelta(minutes=5)


def test_dbt_test_task_does_not_retry(dag):
    # A failing data-quality test is a signal, not a transient fault --
    # retrying it would just delay surfacing a real problem.
    assert dag.get_task("dbt_test").retries == 0


def test_every_task_has_a_failure_callback(dag):
    for task in dag.tasks:
        assert task.on_failure_callback is not None, f"{task.task_id} has no on_failure_callback"


def test_failure_callback_logs_dag_task_and_exception(dag, caplog):
    callbacks = dag.get_task("extract_and_load_arxiv").on_failure_callback
    # Airflow normalizes on_failure_callback to a list internally even when
    # a single callable was passed via default_args.
    callback = callbacks[0] if isinstance(callbacks, list) else callbacks

    class FakeTaskInstance:
        dag_id = DAG_ID
        task_id = "extract_and_load_arxiv"

    context = {
        "task_instance": FakeTaskInstance(),
        "exception": ValueError("simulated failure"),
        "run_id": "manual__test",
    }
    with caplog.at_level(logging.ERROR):
        callback(context)

    assert "extract_and_load_arxiv" in caplog.text
    assert "simulated failure" in caplog.text
