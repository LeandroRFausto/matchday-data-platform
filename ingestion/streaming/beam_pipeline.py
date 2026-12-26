"""Pipeline Apache Beam (Dataflow / DirectRunner) para Streaming de Bilheteria Matchday.

Arquitetura Streaming Real na GCP:
  Pub/Sub Subscription (`matchday-ticket-events-sub`)
    -> ValidateTicketDoFn (validação autocontida equivalente ao `BilheteriaEventoContract`)
    -> Branch `valid` -> BigQuery (`raw.bilheteria_eventos` via STREAMING_INSERTS)
    -> Branch `dlq`   -> Pub/Sub Dead-Letter Topic (`matchday-ticket-events-dlq`)

Por que validação autocontida no DoFn?
- Evita empacotar/compilar wheels customizadas nos workers do Dataflow (startup mais rápido e estável),
  mantendo 100% de paridade com as regras de `contracts/schemas/bilheteria_eventos.yaml`.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from typing import Any

DLQ_TAG = "dlq"
ALLOWED_MOVEMENTS = {"COMPRA", "CHECKIN_CATRACA", "CANCELAMENTO"}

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
    """Valida mensagem individual do Pub/Sub contra as regras do contrato `bilheteria_eventos`."""
    text = (
        raw_payload.decode("utf-8", errors="replace")
        if isinstance(raw_payload, bytes)
        else raw_payload
    )
    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        return False, {"payload_original": text, "motivo": f"JSON malformado: {exc}"}

    if not isinstance(obj, dict):
        return False, {"payload_original": obj, "motivo": "Payload não é um objeto JSON"}

    id_evento = obj.get("id_evento")
    id_partida = obj.get("id_partida")
    id_setor = obj.get("id_setor")
    id_socio = obj.get("id_socio")
    tipo_movimento = obj.get("tipo_movimento")
    valor = obj.get("valor_ingresso_brl")
    event_ts = obj.get("event_timestamp")

    errors: list[str] = []
    if not isinstance(id_evento, str) or not id_evento.strip():
        errors.append("id_evento inválido")
    if isinstance(id_partida, bool) or not isinstance(id_partida, int) or id_partida <= 0:
        errors.append("id_partida inválido")
    if not isinstance(id_setor, str) or not id_setor.strip():
        errors.append("id_setor inválido")
    if tipo_movimento not in ALLOWED_MOVEMENTS:
        errors.append(f"tipo_movimento fora do permitido: {tipo_movimento}")
    if (
        isinstance(valor, bool)
        or not isinstance(valor, (int, float))
        or not (0.0 <= float(valor) <= 50000.0)
    ):
        errors.append(f"valor_ingresso_brl inválido: {valor}")

    parsed_ts: str | None = None
    if isinstance(event_ts, str):
        try:
            dt = datetime.fromisoformat(event_ts.replace("Z", "+00:00"))
            parsed_ts = dt.isoformat()
        except ValueError:
            errors.append(f"event_timestamp inválido: {event_ts}")
    else:
        errors.append("event_timestamp ausente")

    if errors:
        return False, {"payload_original": obj, "motivo": "; ".join(errors)}

    return True, {
        "id_evento": id_evento.strip(),
        "id_partida": int(id_partida),
        "id_setor": id_setor.strip(),
        "id_socio": str(id_socio).strip() if id_socio is not None else None,
        "tipo_movimento": tipo_movimento,
        "valor_ingresso_brl": float(valor),
        "event_timestamp": parsed_ts,
    }


def run_beam_pipeline(argv: list[str] | None = None) -> None:
    """Constrói e submete o grafo Apache Beam (DataflowRunner ou DirectRunner)."""
    import apache_beam as beam
    from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
    from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions

    class ValidateTicketDoFn(beam.DoFn):
        def process(self, element: bytes | str):
            ok, payload = parse_and_validate_ticket_message(element)
            if ok:
                yield payload
            else:
                yield beam.pvalue.TaggedOutput(
                    DLQ_TAG, json.dumps(payload, ensure_ascii=False).encode("utf-8")
                )

    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--project_id", default="matchday-data-platform-dev")
    parser.add_argument("--input_subscription", default="")
    parser.add_argument("--dlq_topic", default="")
    known_args, pipeline_args = parser.parse_known_args(argv)

    project_id = known_args.project_id
    subscription = (
        known_args.input_subscription
        or f"projects/{project_id}/subscriptions/matchday-ticket-events-sub"
    )
    dlq_topic = known_args.dlq_topic or f"projects/{project_id}/topics/matchday-ticket-events-dlq"

    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True
    options.view_as(SetupOptions).save_main_session = True

    p = beam.Pipeline(options=options)
    results = (
        p
        | "ReadPubSubTickets" >> beam.io.ReadFromPubSub(subscription=subscription)
        | "ValidateContract" >> beam.ParDo(ValidateTicketDoFn()).with_outputs(DLQ_TAG, main="valid")
    )

    (
        results.valid
        | "WriteValidToBigQuery"
        >> WriteToBigQuery(
            table=f"{project_id}:raw.bilheteria_eventos",
            schema=BQ_TICKET_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
            method="STREAMING_INSERTS",
        )
    )

    (results[DLQ_TAG] | "PublishInvalidToDLQTopic" >> beam.io.WriteToPubSub(topic=dlq_topic))

    result = p.run()
    job_id = getattr(result, "job_id", lambda: "local")()
    print(f"[DATAFLOW SUBMITTED] job_id={job_id}")


if __name__ == "__main__":
    run_beam_pipeline()
