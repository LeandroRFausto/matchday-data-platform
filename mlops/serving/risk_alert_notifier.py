"""Notificador automático de risco ALTO de lesão (substitui o CSV manual no WhatsApp).

Fluxo Serverless:
  BigQuery `gold.fct_previsao_risco_lesao` (faixa_risco = 'ALTO')
    -> Formata boletim executivo por clube carioca com os Top 2 fatores Shapley
    -> Dispara alerta via Webhook (Discord/Slack/WhatsApp Business API via Secret Manager)
       e persiste auditoria JSON no bucket `artifacts`.
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
from typing import Any

import httpx
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from ingestion.batch.gcp_io import get_secret, upload_json_to_gcs


def classify_injury_risk(probability: float) -> str:
    """Classifica probabilidade de lesão em faixas operacionais para a comissão técnica."""
    if probability >= 0.65:
        return "ALTO"
    if probability >= 0.40:
        return "MODERADO"
    return "BAIXO"


def format_high_risk_alert_message(high_risk_rows: list[dict[str, Any]]) -> str:
    """Formata boletim legível para Comissão Técnica / Departamento Médico agrupado por clube."""
    if not high_risk_rows:
        return (
            "[Matchday MLOps] Boletim Semanal de Risco de Lesão: "
            "Nenhum atleta dos 4 grandes do RJ em faixa ALTO nesta rodada."
        )

    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in high_risk_rows:
        grouped.setdefault(str(row["nome_clube"]), []).append(row)

    lines = [
        f"[Matchday MLOps — Risco ALTO de Lesão] {len(high_risk_rows)} atleta(s) sinalizado(s)",
        "Modelo: matchday-injury-risk-model@champion (Vertex AI Model Registry | Batch Semanal)",
        "",
    ]

    for clube, atletas in sorted(grouped.items()):
        lines.append(f"• {clube} ({len(atletas)}):")
        for a in atletas:
            prob_pct = round(float(a["probabilidade_lesao"]) * 100, 1)
            f1 = a.get("top_fator_risco_1") or "n/a"
            i1 = a.get("impacto_fator_1")
            f2 = a.get("top_fator_risco_2") or "n/a"
            i2 = a.get("impacto_fator_2")
            lines.append(
                f"  - {a['nome_atleta']} ({a.get('posicao', 'N/A')}): {prob_pct}% risco | "
                f"ACWR={a.get('acwr_carga_aguda_cronica')} | "
                f"Shapley: {f1} ({i1:+.3f}), {f2} ({i2:+.3f})"
                if isinstance(i1, (int, float)) and isinstance(i2, (int, float))
                else f"  - {a['nome_atleta']}: {prob_pct}% risco"
            )
    lines.append("")
    lines.append(
        "Ação sugerida: reduzir carga de sprints / protocolo regenerativo no próximo treino."
    )
    return "\n".join(lines)


def fetch_high_risk_athletes(project_id: str, limit: int = 20) -> list[dict[str, Any]]:
    """Consulta apenas atletas em faixa ALTO na tabela Gold de previsões batch."""
    client = bigquery.Client(project=project_id)
    query = f"""
        SELECT
            id_atleta,
            nome_atleta,
            posicao,
            nome_clube,
            data_ultima_partida,
            probabilidade_lesao,
            faixa_risco,
            acwr_carga_aguda_cronica,
            top_fator_risco_1,
            impacto_fator_1,
            top_fator_risco_2,
            impacto_fator_2,
            modelo_versao
        FROM `{project_id}.gold.fct_previsao_risco_lesao`
        WHERE faixa_risco = 'ALTO'
        ORDER BY probabilidade_lesao DESC
        LIMIT {int(limit)}
    """
    job = client.query(
        query,
        job_config=bigquery.QueryJobConfig(
            labels={"platform": "matchday", "layer": "mlops", "datacloud": "antigravity"}
        ),
    )
    return [dict(row.items()) for row in job.result()]


def dispatch_risk_alerts(project_id: str, dry_run: bool = False) -> dict[str, Any]:
    """Consulta previsões ALTO, salva auditoria no GCS e dispara webhook se configurado."""
    rows = fetch_high_risk_athletes(project_id)
    message = format_high_risk_alert_message(rows)
    print("\n" + message + "\n")

    run_ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    audit_payload = {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "total_high_risk": len(rows),
        "message": message,
        "athletes": [
            {k: str(v) if hasattr(v, "isoformat") else v for k, v in r.items()} for r in rows
        ],
    }
    audit_uri = upload_json_to_gcs(
        f"{project_id}-artifacts",
        f"mlops/alerts/injury_risk_alert_{run_ts}.json",
        audit_payload,
    )
    print(f"[AUDITORIA] Boletim salvo no GCS: {audit_uri}")

    webhook_sent = False
    if not dry_run:
        try:
            webhook_url = get_secret(
                project_id, "alert-webhook-url", env_fallback="ALERT_WEBHOOK_URL"
            )
            if webhook_url.startswith("http"):
                with httpx.Client(timeout=15.0) as client:
                    resp = client.post(webhook_url, json={"content": message, "text": message})
                    resp.raise_for_status()
                webhook_sent = True
                print("[WEBHOOK] Alerta entregue com sucesso no canal configurado!")
        except (NotFound, Exception) as exc:
            print(
                f"[INFO] Webhook opcional não configurado no Secret Manager ({type(exc).__name__}); alerta mantido em log + GCS."
            )

    return {"high_risk_count": len(rows), "audit_uri": audit_uri, "webhook_sent": webhook_sent}


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Notificador de Risco ALTO de Lesão (Matchday MLOps)"
    )
    parser.add_argument("--project-id", default="matchday-data-platform-dev")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    dispatch_risk_alerts(project_id=args.project_id, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
