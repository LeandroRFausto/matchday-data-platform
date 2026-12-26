"""Consumidor controlado da subscription Pub/Sub `matchday-ticket-events-sub` com roteamento DLQ.

Permite drenar e validar a fila Pub/Sub em segundos (ótimo para demos/dev com custo ~$0),
enquanto `beam_pipeline.py` oferece a mesma lógica de validação empacotada para Apache Beam /
Dataflow em escala de produção (milhares de eventos/segundo em dias de final).
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from typing import Any

from google.api_core.exceptions import DeadlineExceeded
from google.cloud import bigquery, pubsub_v1

from contracts import validate_records
from ingestion.batch.gcp_io import load_gcs_jsonl_to_bigquery, upload_jsonl_to_gcs


def drain_pubsub_subscription(
    *,
    project_id: str,
    subscription_id: str = "matchday-ticket-events-sub",
    max_messages: int = 500,
    truncate: bool = False,
) -> dict[str, Any]:
    """Lê mensagens pendentes do Pub/Sub, aplica Data Contract e grava no BQ Raw + GCS DLQ."""
    subscriber = pubsub_v1.SubscriberClient()
    sub_path = subscriber.subscription_path(project_id, subscription_id)

    raw_records: list[dict[str, Any]] = []
    malformed_dlq: list[dict[str, Any]] = []
    ack_ids: list[str] = []

    # Pull controlado em lotes até a fila esvaziar (DeadlineExceeded = sem novas mensagens)
    while len(ack_ids) < max_messages:
        wait_timeout = 3.0 if ack_ids else 10.0
        try:
            response = subscriber.pull(
                request={
                    "subscription": sub_path,
                    "max_messages": min(100, max_messages - len(ack_ids)),
                },
                timeout=wait_timeout,
            )
        except DeadlineExceeded:
            break
        if not response.received_messages:
            break
        for received in response.received_messages:
            ack_ids.append(received.ack_id)
            raw_text = received.message.data.decode("utf-8", errors="replace")
            try:
                raw_records.append(json.loads(raw_text))
            except json.JSONDecodeError as exc:
                malformed_dlq.append(
                    {"payload_original": raw_text, "motivo": f"JSON inválido: {exc}"}
                )

    if not ack_ids:
        print("[PUB/SUB] Nenhuma mensagem pendente na subscription.")
        return {"received": 0, "valid": 0, "dlq": 0}

    report = validate_records("bilheteria_eventos", raw_records, raise_on_schema_drift=False)
    all_dlq = malformed_dlq + report.invalid_records

    run_ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    run_date = datetime.now(UTC).strftime("%Y-%m-%d")
    raw_bucket = f"{project_id}-raw"
    dlq_bucket = f"{project_id}-dlq"

    rows_loaded = 0
    if report.valid_records:
        raw_uri = upload_jsonl_to_gcs(
            raw_bucket,
            f"bilheteria_streaming/dt={run_date}/batch_{run_ts}.jsonl",
            report.valid_records,
        )
        rows_loaded = load_gcs_jsonl_to_bigquery(
            project_id=project_id,
            dataset_id="raw",
            table_id="bilheteria_eventos",
            gcs_uri=raw_uri,
            write_disposition="WRITE_TRUNCATE" if truncate else "WRITE_APPEND",
            time_partitioning_field="event_timestamp",
            clustering_fields=["id_partida", "id_setor", "tipo_movimento"],
            schema=[
                bigquery.SchemaField("id_evento", "STRING"),
                bigquery.SchemaField("id_partida", "INT64"),
                bigquery.SchemaField("id_setor", "STRING"),
                bigquery.SchemaField("id_socio", "STRING"),
                bigquery.SchemaField("tipo_movimento", "STRING"),
                bigquery.SchemaField("valor_ingresso_brl", "FLOAT64"),
                bigquery.SchemaField("event_timestamp", "TIMESTAMP"),
            ],
        )

    dlq_uri = None
    if all_dlq:
        dlq_uri = upload_jsonl_to_gcs(
            dlq_bucket,
            f"bilheteria_streaming/dt={run_date}/dlq_{run_ts}.jsonl",
            all_dlq,
        )

    # Confirma (ACK) em blocos somente após persistência garantida (At-Least-Once seguro)
    for start in range(0, len(ack_ids), 100):
        subscriber.acknowledge(
            request={"subscription": sub_path, "ack_ids": ack_ids[start : start + 100]}
        )

    print(
        f"[STREAMING OK] Recebidas: {len(ack_ids)} | Válidas no BQ (`raw.bilheteria_eventos` total={rows_loaded}): "
        f"{len(report.valid_records)} | Isoladas na DLQ: {len(all_dlq)}"
    )
    if dlq_uri:
        print(f"  -> DLQ salva em: {dlq_uri}")

    return {"received": len(ack_ids), "valid": len(report.valid_records), "dlq": len(all_dlq)}


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumidor controlado do Pub/Sub de Bilheteria")
    parser.add_argument("--project-id", default="matchday-data-platform-dev")
    parser.add_argument("--subscription-id", default="matchday-ticket-events-sub")
    parser.add_argument("--max-messages", type=int, default=500)
    parser.add_argument("--truncate", action="store_true")
    args = parser.parse_args()

    drain_pubsub_subscription(
        project_id=args.project_id,
        subscription_id=args.subscription_id,
        max_messages=args.max_messages,
        truncate=args.truncate,
    )


if __name__ == "__main__":
    main()
