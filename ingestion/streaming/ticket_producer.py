"""Produtor de eventos de Bilheteria e Catraca Matchday (simula pico 2h antes da partida).

Injeta ~4% de payloads propositalmente corrompidos (valor negativo, movimento desconhecido ou
JSON malformado) para validar o roteamento automático para a Dead-Letter Queue (DLQ).
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from google.cloud import pubsub_v1

SETORES = [
    ("NORTE_INFERIOR", 80.0),
    ("NORTE_SUPERIOR", 60.0),
    ("SUL_VISITANTE", 90.0),
    ("LESTE_INFERIOR", 140.0),
    ("LESTE_SUPERIOR", 110.0),
    ("OESTE_VIP", 280.0),
]


def generate_ticket_burst(
    match_ids: list[int],
    total_events: int = 250,
    corrupted_ratio: float = 0.04,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """Gera rajada determinística de eventos de bilheteria e acesso em catraca."""
    rng = random.Random(seed)
    base_time = datetime.now(UTC) - timedelta(hours=2)
    events: list[dict[str, Any]] = []

    num_corrupted = max(1, int(total_events * corrupted_ratio))

    for i in range(1, total_events + 1):
        match_id = rng.choice(match_ids)
        setor, preco_base = rng.choice(SETORES)
        movimento = rng.choices(
            ["COMPRA", "CHECKIN_CATRACA", "CANCELAMENTO"],
            weights=[0.48, 0.46, 0.06],
            k=1,
        )[0]
        id_socio = f"SOC_{rng.randint(1, 500):05d}" if rng.random() < 0.55 else None
        # Sócio-torcedor tem desconto médio de 30% no ingresso
        valor = round(preco_base * (0.7 if id_socio else 1.0), 2)
        if movimento == "CHECKIN_CATRACA":
            valor = 0.0

        ts = (
            (base_time + timedelta(seconds=rng.randint(0, 7200))).isoformat().replace("+00:00", "Z")
        )
        event: dict[str, Any] = {
            "id_evento": f"tkt_{match_id}_{i:05d}",
            "id_partida": int(match_id),
            "id_setor": setor,
            "id_socio": id_socio,
            "tipo_movimento": movimento,
            "valor_ingresso_brl": valor,
            "event_timestamp": ts,
        }

        # Injeta anomalias controladas nos últimos registros do lote
        if i > total_events - num_corrupted:
            if i % 2 == 0:
                event["valor_ingresso_brl"] = -99.90  # Inválido: valor negativo
            else:
                event["tipo_movimento"] = "INVASAO_SEM_INGRESSO"  # Fora do Literal permitido

        events.append(event)

    return events


def publish_to_pubsub(project_id: str, topic_id: str, events: list[dict[str, Any]]) -> int:
    """Publica eventos no tópico Pub/Sub `matchday-ticket-events`."""
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project_id, topic_id)
    futures = []
    for ev in events:
        data = json.dumps(ev, ensure_ascii=False).encode("utf-8")
        futures.append(publisher.publish(topic_path, data=data))
    for fut in futures:
        fut.result(timeout=30)
    return len(futures)


def main() -> None:
    parser = argparse.ArgumentParser(description="Produtor de eventos de Bilheteria Matchday")
    parser.add_argument("--project-id", default="matchday-data-platform-dev")
    parser.add_argument("--topic-id", default="matchday-ticket-events")
    parser.add_argument("--count", type=int, default=250)
    parser.add_argument("--match-ids", default="5001,5002,5003")
    parser.add_argument(
        "--local-output", default="", help="Se informado, grava JSONL local em vez de Pub/Sub"
    )
    args = parser.parse_args()

    match_ids = [int(x.strip()) for x in args.match_ids.split(",") if x.strip()]
    events = generate_ticket_burst(match_ids=match_ids, total_events=args.count)

    if args.local_output:
        out_path = Path(args.local_output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text("\n".join(json.dumps(e) for e in events), encoding="utf-8")
        print(f"[LOCAL] {len(events)} eventos salvos em {out_path}")
    else:
        published = publish_to_pubsub(args.project_id, args.topic_id, events)
        print(
            f"[PUB/SUB] {published} eventos publicados em projects/{args.project_id}/topics/{args.topic_id}"
        )


if __name__ == "__main__":
    main()
