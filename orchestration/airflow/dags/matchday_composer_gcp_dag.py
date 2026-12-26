"""DAG nativa Google Cloud Composer 3 — Orquestração E2E dos serviços gerenciados GCP.

Orquestra exclusivamente operadores nativos do provider oficial `apache-airflow-providers-google`:
  1. CloudRunExecuteJobOperator   -> dispara o Cloud Run Job `matchday-batch-ingestion`
  2. WorkflowsCreateExecutionOperator -> executa `matchday-daily-etl` (auditoria Gold)
  3. WorkflowsCreateExecutionOperator -> executa `matchday-weekly-injury-mlops` (Vertex AI @champion Shapley)
  4. BigQueryCheckOperator        -> valida SLO final na `gold.fct_previsao_risco_lesao` (>= 40 atletas RJ)
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.providers.google.cloud.operators.workflows import (
    WorkflowsCreateExecutionOperator,
)

PROJECT_ID = "matchday-data-platform-dev"
REGION = "us-central1"

default_args = {
    "owner": "matchday-data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=15),
}

with DAG(
    dag_id="matchday_composer_gcp_native",
    description="Orquestração Cloud Composer 3 nativa GCP: Cloud Run Job -> Cloud Workflows (ETL & Vertex AI MLOps) -> BigQuery SLO Check",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule=None,  # Execução sob demanda para demo FinOps controlada
    catchup=False,
    max_active_runs=1,
    tags=["gcp", "composer-3", "cloud-run", "workflows", "vertex-ai", "rj-big4"],
) as dag:
    run_batch_ingestion_job = CloudRunExecuteJobOperator(
        task_id="execute_cloud_run_batch_ingestion",
        project_id=PROJECT_ID,
        region=REGION,
        job_name="matchday-batch-ingestion",
    )

    run_daily_etl_audit = WorkflowsCreateExecutionOperator(
        task_id="run_workflow_daily_etl_audit",
        project_id=PROJECT_ID,
        location=REGION,
        workflow_id="matchday-daily-etl",
        execution={"argument": json.dumps({"project_id": PROJECT_ID})},
    )

    run_weekly_mlops_shapley = WorkflowsCreateExecutionOperator(
        task_id="run_workflow_weekly_injury_mlops",
        project_id=PROJECT_ID,
        location=REGION,
        workflow_id="matchday-weekly-injury-mlops",
        execution={"argument": json.dumps({"project_id": PROJECT_ID})},
    )

    verify_gold_mlops_slo = BigQueryCheckOperator(
        task_id="verify_gold_injury_predictions_slo",
        sql=f"""
            SELECT COUNT(*) >= 40
            FROM `{PROJECT_ID}.gold.fct_previsao_risco_lesao`
            WHERE nome_clube IN ('CR Flamengo', 'CR Vasco da Gama', 'Fluminense FC', 'Botafogo FR')
        """,
        use_legacy_sql=False,
        location="US",
    )

    (
        run_batch_ingestion_job
        >> run_daily_etl_audit
        >> run_weekly_mlops_shapley
        >> verify_gold_mlops_slo
    )
