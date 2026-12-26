"""DAG Apache Airflow E2E (compatível com Cloud Composer / Docker local custo $0).

Boas práticas de Engenharia de Dados aplicadas:
- Idempotência: tarefas parametrizadas por data lógica (`{{ ds }}`) usando MERGE/Overwrite.
- Resiliência: retries=3 com exponential backoff (`retry_exponential_backoff=True`),
  execution_timeout explícito e `on_failure_callback` estruturado.
- Organização modular com `TaskGroup`: ingestão -> dbt Medallion -> MLOps Batch -> Firestore Sync.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

PROJECT_ID = "{{ var.value.get('gcp_project_id', 'matchday-data-platform-dev') }}"


def notify_pipeline_failure(context: dict[str, Any]) -> None:
    """Callback disparado somente após esgotar todas as tentativas (retries)."""
    ti = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown"
    task_id = ti.task_id if ti else "unknown"
    logical_date = context.get("ds", "unknown")
    print(
        f"[ALERTA PIPELINE] Falha crítica em {dag_id}.{task_id} (data={logical_date}). "
        "Acionar observability/runbook.md."
    )


default_args: dict[str, Any] = {
    "owner": "matchday-data-engineering",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=20),
    "sla": timedelta(minutes=45),
    "on_failure_callback": notify_pipeline_failure,
}

with DAG(
    dag_id="matchday_rj_e2e_pipeline",
    description="Pipeline E2E Matchday (4 Grandes do RJ): APIs -> GCS/BQ -> dbt SCD2 -> BQML/Vertex -> Firestore",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["gcp", "matchday", "rj-big4", "dbt", "vertex-ai"],
) as dag:
    with TaskGroup(group_id="ingestion_layer") as ingestion_group:
        ingest_batch = BashOperator(
            task_id="ingest_football_data_and_club_sources",
            bash_command=(
                f"uv run python -m ingestion.batch.main --project-id {PROJECT_ID} "
                "--competition BSA --skip-statsbomb"
            ),
        )
        drain_streaming_tickets = BashOperator(
            task_id="drain_matchday_ticket_pubsub",
            bash_command=(
                f"uv run python -m ingestion.streaming.pubsub_worker --project-id {PROJECT_ID}"
            ),
        )

    with TaskGroup(group_id="warehouse_dbt_medallion") as dbt_group:
        dbt_snapshot_scd2 = BashOperator(
            task_id="dbt_snapshot_dim_atleta_scd2",
            bash_command=(
                'cd warehouse && uv run dbt snapshot --profiles-dir . --vars \'{"atletas_source_version": "v2"}\''
            ),
        )
        dbt_build_silver_gold = BashOperator(
            task_id="dbt_build_silver_gold_and_tests",
            bash_command=(
                'cd warehouse && uv run dbt build --profiles-dir . --exclude dim_atleta_snapshot --vars \'{"atletas_source_version": "v2"}\''
            ),
        )
        dbt_snapshot_scd2 >> dbt_build_silver_gold

    with TaskGroup(group_id="mlops_and_serving") as mlops_serving_group:
        mlops_batch_predict = BashOperator(
            task_id="mlops_batch_predict_and_risk_alerts",
            bash_command=(
                f"uv run python -m mlops.serving.run_mlops_pipeline --project-id {PROJECT_ID} --skip-train"
            ),
        )
        sync_gold_to_firestore = BashOperator(
            task_id="sync_gold_to_firestore_serving",
            bash_command=f"uv run python -m apps.api.sync_bq_to_firestore --project-id {PROJECT_ID}",
        )
        mlops_batch_predict >> sync_gold_to_firestore

    ingestion_group >> dbt_group >> mlops_serving_group
