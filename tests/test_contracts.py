"""Testes unitários para Data Contracts, DLQ e bloqueio de Schema Drift."""

import pytest

from contracts import SchemaDriftError, validate_records


def test_telemetria_separa_validos_e_dlq() -> None:
    """Registros negativos, booleanos ou sem campos obrigatórios vão para DLQ sem quebrar o lote."""
    lote = [
        {
            "id_evento": "evt_01",
            "id_atleta": 10,
            "id_partida": 101,
            "distancia_metros": 1650.5,
            "sprints_alta_intensidade": 18,
            "minutos_jogados": 90,
            "updated_at": "2026-12-20T16:15:00Z",
        },
        {
            "id_evento": "evt_02",
            "id_atleta": 7,
            "id_partida": 101,
            "distancia_metros": -50.0,  # Inválido: negativo
            "updated_at": "2026-12-20T16:20:00Z",
        },
        {
            "id_evento": "evt_03",
            "id_atleta": 9,
            "id_partida": 101,
            "distancia_metros": True,  # Inválido: booleano disfarçado de int
            "updated_at": "2026-12-20T16:25:00Z",
        },
    ]

    report = validate_records("telemetria_partidas", lote)

    assert report.total_records == 3
    assert len(report.valid_records) == 1
    assert len(report.invalid_records) == 2
    assert report.valid_records[0]["id_evento"] == "evt_01"
    assert report.valid_records[0]["distancia_metros"] == 1650.5
    assert report.dlq_rate_pct == pytest.approx(66.6667, rel=1e-3)


def test_telemetria_bloqueia_schema_drift_fail_fast() -> None:
    """Simula a API de scouting renomeando `distancia_metros` -> `dist_m` (cenário da Rodada 2)."""
    lote_com_drift = [
        {
            "id_evento": "evt_10",
            "id_atleta": 10,
            "id_partida": 102,
            "dist_m": 9800.0,  # Coluna renomeada pela API externa!
            "updated_at": "2026-12-23T19:00:00Z",
        },
        {
            "id_evento": "evt_11",
            "id_atleta": 7,
            "id_partida": 102,
            "dist_m": 10450.0,
            "updated_at": "2026-12-23T19:05:00Z",
        },
    ]

    with pytest.raises(SchemaDriftError) as exc_info:
        validate_records("telemetria_partidas", lote_com_drift)

    assert "distancia_metros" in exc_info.value.missing_columns
    assert exc_info.value.contract_name == "telemetria_partidas"


def test_bilheteria_streaming_roteia_invalidos_sem_abortar() -> None:
    """No streaming (route_to_dlq), eventos malformados vão para DLQ sem derrubar o fluxo."""
    eventos = [
        {
            "id_evento": "tkt_001",
            "id_partida": 5001,
            "id_setor": "NORTE_INFERIOR",
            "tipo_movimento": "CHECKIN_CATRACA",
            "valor_ingresso_brl": 120.0,
            "event_timestamp": "2026-12-24T17:30:00Z",
        },
        {
            "id_evento": "tkt_002",
            "id_partida": 5001,
            "id_setor": "LESTE",
            "tipo_movimento": "TIPO_DESCONHECIDO",  # Fora do Literal permitido
            "valor_ingresso_brl": 180.0,
            "event_timestamp": "2026-12-24T17:31:00Z",
        },
    ]

    report = validate_records("bilheteria_eventos", eventos)

    assert len(report.valid_records) == 1
    assert len(report.invalid_records) == 1
    assert report.valid_records[0]["id_setor"] == "NORTE_INFERIOR"


def test_football_data_matches_contrato_valido() -> None:
    """Valida registro normalizado da API football-data.org (Brasileirão Série A)."""
    partidas = [
        {
            "id_partida": 498123,
            "codigo_competicao": "BSA",
            "temporada": 2026,
            "rodada": 38,
            "status": "FINISHED",
            "data_partida_utc": "2026-12-06T19:00:00Z",
            "id_clube_mandante": 1783,
            "nome_clube_mandante": "CR Flamengo",
            "id_clube_visitante": 1765,
            "nome_clube_visitante": "Fluminense FC",
            "gols_mandante": 2,
            "gols_visitante": 1,
        }
    ]

    report = validate_records("football_data_matches", partidas)

    assert len(report.valid_records) == 1
    assert len(report.invalid_records) == 0
    assert report.valid_records[0]["codigo_competicao"] == "BSA"
