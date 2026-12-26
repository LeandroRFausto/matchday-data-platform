"""Utilitários de I/O para GCP (Secret Manager, GCS Raw/DLQ e BigQuery Load Jobs)."""

from __future__ import annotations

import json
import os
from typing import Any

from google.cloud import bigquery, secretmanager, storage


def get_secret(project_id: str, secret_id: str, env_fallback: str | None = None) -> str:
    """Lê segredo do Google Secret Manager (ou variável de ambiente local em testes).

    Nunca imprime nem loga o valor retornado.
    """
    if env_fallback and os.getenv(env_fallback):
        return os.environ[env_fallback].strip()

    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("utf-8").strip()


def upload_json_to_gcs(bucket_name: str, blob_path: str, payload: Any) -> str:
    """Persiste JSON bruto na camada Raw do GCS para auditoria e backfill."""
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)
    blob.upload_from_string(
        json.dumps(payload, ensure_ascii=False),
        content_type="application/json",
    )
    return f"gs://{bucket_name}/{blob_path}"


def upload_jsonl_to_gcs(
    bucket_name: str,
    blob_path: str,
    records: list[dict[str, Any]],
) -> str:
    """Persiste registros em Newline-Delimited JSON (JSONL) no GCS (Raw ou DLQ)."""
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)
    body = "\n".join(json.dumps(rec, ensure_ascii=False, default=str) for rec in records)
    blob.upload_from_string(body, content_type="application/x-ndjson")
    return f"gs://{bucket_name}/{blob_path}"


def load_gcs_jsonl_to_bigquery(
    *,
    project_id: str,
    dataset_id: str,
    table_id: str,
    gcs_uri: str,
    write_disposition: str = "WRITE_TRUNCATE",
    time_partitioning_field: str | None = None,
    clustering_fields: list[str] | None = None,
    schema: list[bigquery.SchemaField] | None = None,
) -> int:
    """Carrega JSONL do GCS para o BigQuery usando Load Job (custo $0 de carga batch)."""
    client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=write_disposition,
        autodetect=schema is None,
        schema=schema,
        labels={"platform": "matchday", "datacloud": "antigravity"},
    )

    if time_partitioning_field:
        job_config.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field=time_partitioning_field,
        )

    if clustering_fields:
        job_config.clustering_fields = clustering_fields

    load_job = client.load_table_from_uri(gcs_uri, table_ref, job_config=job_config)
    load_job.result()

    dest_table = client.get_table(table_ref)
    return int(dest_table.num_rows)
