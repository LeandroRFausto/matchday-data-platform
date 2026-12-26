"""Testes unitários offline para os pipelines de ingestão batch e streaming (Fase 2)."""

from ingestion.batch.club_simulator import (
    build_athletes_and_transfers,
    build_socio_torcedor_crm,
    build_telemetry_and_medical_data,
)
from ingestion.batch.football_data_client import (
    normalize_matches,
    normalize_standings,
    normalize_teams,
)
from ingestion.batch.statsbomb_loader import flatten_statsbomb_events
from ingestion.streaming.beam_pipeline import parse_and_validate_ticket_message
from ingestion.streaming.ticket_producer import generate_ticket_burst


def test_normalize_football_data_teams_matches_standings() -> None:
    raw_teams = {
        "competition": {"code": "BSA"},
        "season": {"startDate": "2026-04-12"},
        "teams": [
            {
                "id": 1783,
                "name": "CR Flamengo",
                "shortName": "Flamengo",
                "tla": "FLA",
                "venue": "Maracanã",
                "founded": 1895,
                "squad": [
                    {
                        "id": 1001,
                        "name": "Pedro Guilherme",
                        "position": "Offence",
                        "nationality": "Brazil",
                    }
                ],
            }
        ],
    }
    clubs, players = normalize_teams(raw_teams)
    assert len(clubs) == 1
    assert clubs[0]["sigla"] == "FLA"
    assert len(players) == 1
    assert players[0]["id_clube"] == 1783

    raw_matches = {
        "competition": {"code": "BSA"},
        "matches": [
            {
                "id": 50001,
                "season": {"startDate": "2026-04-12"},
                "matchday": 1,
                "status": "FINISHED",
                "utcDate": "2026-04-12T19:00:00Z",
                "homeTeam": {"id": 1783, "name": "CR Flamengo"},
                "awayTeam": {"id": 1765, "name": "Fluminense FC"},
                "score": {"fullTime": {"home": 2, "away": 1}},
            }
        ],
    }
    matches = normalize_matches(raw_matches)
    assert len(matches) == 1
    assert matches[0]["gols_mandante"] == 2

    raw_standings = {
        "competition": {"code": "BSA"},
        "season": {"startDate": "2026-04-12"},
        "standings": [
            {
                "type": "TOTAL",
                "table": [
                    {
                        "position": 1,
                        "team": {"id": 1783, "name": "CR Flamengo"},
                        "playedGames": 10,
                        "won": 7,
                        "draw": 2,
                        "lost": 1,
                        "points": 23,
                        "goalsFor": 20,
                        "goalsAgainst": 8,
                        "goalDifference": 12,
                    }
                ],
            }
        ],
    }
    standings = normalize_standings(raw_standings)
    assert len(standings) == 1
    assert standings[0]["pontos"] == 23


def test_flatten_statsbomb_events_nested_json_safely() -> None:
    """Garante achatamento seguro de eventos com e sem bloco `shot`/`location`."""
    raw = [
        {
            "id": "sb-1",
            "minute": 42,
            "second": 15,
            "type": {"id": 16, "name": "Shot"},
            "team": {"id": 781, "name": "Brazil"},
            "player": {"id": 5201, "name": "Richarlison"},
            "location": [108.5, 40.2],
            "shot": {"statsbomb_xg": 0.34, "outcome": {"name": "Goal"}},
        },
        {
            "id": "sb-2",
            "minute": 43,
            "second": 0,
            "type": {"id": 35, "name": "Starting XI"},
            "team": {"id": 781, "name": "Brazil"},
            # Sem player, sem location, sem shot
        },
    ]

    flat = flatten_statsbomb_events(match_id=3857256, raw_events=raw)
    assert len(flat) == 2
    assert flat[0]["statsbomb_xg"] == 0.34
    assert flat[0]["resultado_finalizacao"] == "Goal"
    assert flat[1]["pos_x"] is None
    assert flat[1]["nome_atleta"] is None


def test_club_simulator_transfers_telemetry_and_socios() -> None:
    clubs = [
        {"id_clube": 1783, "nome_clube": "CR Flamengo"},
        {"id_clube": 1780, "nome_clube": "CR Vasco da Gama"},
        {"id_clube": 1765, "nome_clube": "Fluminense FC"},
        {"id_clube": 1770, "nome_clube": "Botafogo FR"},
        {"id_clube": 1769, "nome_clube": "SE Palmeiras"},  # Deve ser filtrado fora!
    ]
    v1, v2 = build_athletes_and_transfers(real_players=[], real_clubs=clubs, seed=7)
    assert len(v1) == 80
    assert len(v2) == 80
    assert {a["nome_clube"] for a in v1} == {
        "CR Flamengo",
        "CR Vasco da Gama",
        "Fluminense FC",
        "Botafogo FR",
    }
    assert {a["nome_clube"] for a in v2} == {
        "CR Flamengo",
        "CR Vasco da Gama",
        "Fluminense FC",
        "Botafogo FR",
    }
    # 4 renovações contratuais + 4 transferências simuladas de linha (0 goleiros alterados!)
    renovados = [b for b in v2 if b["status_contrato"] == "RENOVADO_FAIXA_A"]
    transferidos = [a for a, b in zip(v1, v2, strict=True) if a["id_clube"] != b["id_clube"]]
    assert len(renovados) == 4
    assert len(transferidos) == 4
    assert all(b["posicao"] != "Goalkeeper" for b in renovados)
    assert all(a["posicao"] != "Goalkeeper" for a in transferidos)

    tel, med = build_telemetry_and_medical_data(v1, v2, real_matches=[], seed=7)
    assert len(tel) > 400
    assert len(med) > 400
    assert any(r["distancia_metros"] is None or r["distancia_metros"] < 0 for r in tel)

    socios = build_socio_torcedor_crm(real_clubs=clubs, total_members=50, seed=7)
    assert len(socios) == 50
    assert len(socios[0]["cpf"]) == 14  # XXX.XXX.XXX-XX
    assert {s["nome_clube"] for s in socios}.issubset(
        {"CR Flamengo", "CR Vasco da Gama", "Fluminense FC", "Botafogo FR"}
    )


def test_ticket_streaming_validation_splits_valid_and_dlq() -> None:
    burst = generate_ticket_burst(match_ids=[101, 102], total_events=50, corrupted_ratio=0.1)
    assert len(burst) == 50

    ok_count = 0
    dlq_count = 0
    for item in burst:
        ok, _ = parse_and_validate_ticket_message(str(item).replace("'", '"'))
        if ok:
            ok_count += 1
        else:
            dlq_count += 1

    # Testa payload explicitamente JSON válido e inválido
    ok_valid, parsed = parse_and_validate_ticket_message(
        b'{"id_evento":"t1","id_partida":101,"id_setor":"NORTE","tipo_movimento":"COMPRA","valor_ingresso_brl":100,"event_timestamp":"2026-12-24T17:00:00Z"}'
    )
    assert ok_valid is True
    assert parsed["valor_ingresso_brl"] == 100.0

    ok_bad_json, err = parse_and_validate_ticket_message(b"{json-quebrado")
    assert ok_bad_json is False
    assert "JSON malformado" in err["motivo"]
    assert ok_count + dlq_count == 50
