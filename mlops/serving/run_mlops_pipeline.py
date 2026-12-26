"""Orquestrador da Fase 4 — BigQuery ML + Vertex AI Model Registry + Inferência Batch + Alerta.

Executa os 3 estágios SQL nativos no BigQuery (sem pagar VM/Endpoint 24/7) e dispara
o boletim automático dos atletas em risco ALTO.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from google.cloud import bigquery

from mlops.serving.risk_alert_notifier import dispatch_risk_alerts

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
SQL_STEPS = [
    "01_build_features.sql",
    "02_train_and_register_models.sql",
    "03_evaluate_and_batch_predict.sql",
]


def run_sql_file(client: bigquery.Client, sql_path: Path, project_id: str) -> None:
    """Executa um script SQL multi-statement no BigQuery com labels FinOps."""
    sql_text = sql_path.read_text(encoding="utf-8").replace(
        "matchday-data-platform-dev", project_id
    )
    print(f"\n[BQML] Executando {sql_path.name}...")
    job = client.query(
        sql_text,
        job_config=bigquery.QueryJobConfig(
            labels={"platform": "matchday", "layer": "mlops", "datacloud": "antigravity"}
        ),
    )
    job.result()
    print(f"  -> {sql_path.name} concluído (job_id={job.job_id})")


def run_mlops_pipeline(
    project_id: str,
    dry_run_alert: bool = False,
    skip_train: bool = False,
) -> None:
    """Executa Feature Engineering, Treino/Registro Vertex AI (opcional), Batch Predict e Alerta."""
    client = bigquery.Client(project=project_id)

    steps = [s for s in SQL_STEPS if not (skip_train and s.startswith("02_"))]
    for filename in steps:
        run_sql_file(client, SQL_DIR / filename, project_id)

    print("\n=== Comparação de Modelos (Holdout Cronológico 20%) ===")
    metrics_job = client.query(
        f"SELECT modelo, registry, precision, recall, f1_score, roc_auc, log_loss "
        f"FROM `{project_id}.ml.model_comparison_metrics` ORDER BY roc_auc DESC",
        job_config=bigquery.QueryJobConfig(
            labels={"platform": "matchday", "layer": "mlops", "datacloud": "antigravity"}
        ),
    )
    for row in metrics_job.result():
        print(
            f"  - {row['modelo']:24s} | ROC-AUC={row['roc_auc']} | Recall={row['recall']} | "
            f"Precision={row['precision']} | F1={row['f1_score']} | ({row['registry']})"
        )

    dispatch_risk_alerts(project_id=project_id, dry_run=dry_run_alert)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Pipeline MLOps Matchday (BQML + Vertex AI Registry)"
    )
    parser.add_argument("--project-id", default="matchday-data-platform-dev")
    parser.add_argument("--dry-run-alert", action="store_true")
    parser.add_argument(
        "--skip-train",
        action="store_true",
        help="Executa apenas features + inferência batch + alertas usando o modelo @champion já treinado",
    )
    args = parser.parse_args()
    run_mlops_pipeline(
        project_id=args.project_id,
        dry_run_alert=args.dry_run_alert,
        skip_train=args.skip_train,
    )


if __name__ == "__main__":
    main()
