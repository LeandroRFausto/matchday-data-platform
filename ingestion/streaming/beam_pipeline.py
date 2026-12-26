"""Pipeline Apache Beam (Dataflow / DirectRunner) para Streaming de Bilheteria Matchday.

Arquitetura:
  Pub/Sub Subscription (`matchday-ticket-events-sub`)
    -> FixedWindows(60s) + ValidateTicketDoFn (Data Contract Pydantic)
    -> Side Output `valid` -> BigQuery (`raw.bilheteria_eventos`)
    -> Side Output `dlq`   -> GCS DLQ (`gs://<project>-dlq/dataflow/bilheteria/`)

Execução no Dataflow (quando houver alto volume em dia de jogo):
  python -m ingestion.streaming.beam_pipeline \
    --runner=DataflowRunner \
    --project=matchday-data-platform-dev \
    --region=us-central1 \
    --temp_location=gs://matchday-data-platform-dev-artifacts/dataflow/temp \
    --staging_location=gs://matchday-data-platform-dev-artifacts/dataflow/staging \
    --streaming
"""

from __future__ import annotations

import argparse
import json
from typing import Any

from pydantic import ValidationError

from contracts.validator import BilheteriaEventoContract

DLQ_TAG = "dlq"

BQ_TICKET_SCHEMA = {
    "fields": [
        {"name": "id_evento", "type": "STRING", "mode": "REQUIRED"},
        {"name": "id_partida", "type": "INT64", "mode": "REQUIRED"},
        {"name": "id_setor", "type": "STRING", "mode": "REQUIRED"},
        {"name": "id_socio", "type": "STRING", "mode": "NULLABLE"},
        {"name": "tipo_movimento", "type": "STRING", "mode": "REQUIRED"},
        {"name": "valor_ingresso_brl", "type": "FLOAT64", "mode": "REQUIRED"},
        {"name": "event_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"},
    ]
}


def parse_and_validate_ticket_message(raw_payload: bytes | str) -> tuple[bool, dict[str, Any]]:
    """Valida mensagem individual do Pub/Sub contra `BilheteriaEventoContract`."""
    text = (
        raw_payload.decode("utf-8", errors="replace")
        if isinstance(raw_payload, bytes)
        else raw_payload
    )
    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        return False, {"payload_original": text, "motivo": f"JSON malformado: {exc}"}

    try:
        valid = BilheteriaEventoContract.model_validate(obj)
        return True, valid.model_dump(mode="json")
    except ValidationError as exc:
        return False, {
            "payload_original": obj,
            "motivo": exc.errors(include_url=False, include_context=False),
        }


def run_beam_pipeline(argv: list[str] | None = None) -> None:
    """Constrói e executa o grafo Apache Beam (import lazy para não exigir Beam em testes leves)."""
    import apache_beam as beam
    from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
    from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

    class ValidateTicketDoFn(beam.DoFn):
        def process(self, element: bytes | str):
            ok, payload = parse_and_validate_ticket_message(element)
            if ok:
                yield payload
            else:
                yield beam.pvalue.TaggedOutput(DLQ_TAG, json.dumps(payload, ensure_ascii=False))

    parser = argparse.ArgumentParser()
    parser.add_argument("--project_id", default="matchday-data-platform-dev")
    parser.add_argument("--input_subscription", default="")
    parser.add_argument("--dlq_prefix", default="")
    known_args, pipeline_args = parser.parse_known_args(argv)

    project_id = known_args.project_id
    subscription = (
        known_args.input_subscription
        or f"projects/{project_id}/subscriptions/matchday-ticket-events-sub"
    )
    dlq_prefix = known_args.dlq_prefix or f"gs://{project_id}-dlq/dataflow/bilheteria/invalid"

    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        results = (
            p
            | "ReadPubSubTickets" >> beam.io.ReadFromPubSub(subscription=subscription)
            | "ValidateContract"
            >> beam.ParDo(ValidateTicketDoFn()).with_outputs(DLQ_TAG, main="valid")
        )

        (
            results.valid
            | "WriteValidToBigQuery"
            >> WriteToBigQuery(
                table=f"{project_id}:raw.bilheteria_eventos",
                schema=BQ_TICKET_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                method="STORAGE_WRITE_API",
            )
        )

        (
            results[DLQ_TAG]
            | "WindowDLQ60s" >> beam.WindowInto(beam.window.FixedWindows(60))
            | "WriteDLQToGCS" >> beam.io.WriteToText(dlq_prefix, file_name_suffix=".jsonl")
        )


if __name__ == "__main__":
    run_beam_pipeline()
