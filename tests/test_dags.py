"""The quickstart Dags import cleanly. Run inside the Airflow image; see README.md."""

from __future__ import annotations

from pathlib import Path

from airflow.models import DagBag

DAGS = Path(__file__).parents[1] / "dags"


def test_quickstart_dags_import():
    dagbag = DagBag(dag_folder=DAGS)
    assert dagbag.import_errors == {}
    assert sorted(dagbag.dag_ids) == [
        "polaris_quickstart_access",
        "polaris_quickstart_create_catalog",
        "polaris_quickstart_table_maintenance",
        "polaris_quickstart_tables",
        "polaris_quickstart_user_can",
        "polaris_quickstart_user_cannot",
    ]
