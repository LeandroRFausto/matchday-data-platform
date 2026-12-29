"""Testes unitários offline para os endpoints da FastAPI (Cloud Run + Firestore Serving Layer)."""

from typing import Any

from fastapi.testclient import TestClient

from apps.api.main import app, get_repository


class FakeServingRepository:
    backend_name = "memory-test"

    def list_clubs(self) -> list[dict[str, Any]]:
        return [
            {
                "id_clube": 1783,
                "nome_clube": "CR Flamengo",
                "sigla": "FLA",
                "estadio": "Maracanã",
                "posicao_brasileirao": 1,
                "jogos": 38,
                "vitorias": 24,
                "empates": 8,
                "derrotas": 6,
                "pontos": 80,
                "saldo_gols": 35,
            }
        ]

    def get_athlete(self, athlete_id: int) -> dict[str, Any] | None:
        if athlete_id == 10:
            return {
                "id_atleta": 10,
                "nome_atleta": "Léo Pereira",
                "posicao": "Defence",
                "nome_clube": "CR Flamengo",
                "status_contrato": "ATIVO",
                "jogos_temporada": 16,
                "distancia_acumulada_metros": 152400.0,
                "media_distancia_metros": 9525.0,
                "sprints_acumulados": 310,
                "velocidade_max_kmh": 33.4,
                "acwr_medio": 1.12,
                "probabilidade_lesao": 0.705,
                "faixa_risco": "ALTO",
                "top_fator_risco_1": "nivel_fadiga_ck",
                "impacto_fator_1": 0.29,
                "top_fator_risco_2": "lesoes_previas_sem_leakage",
                "impacto_fator_2": 0.105,
                "modelo_versao": "matchday-injury-risk-model@champion",
            }
        return None

    def list_athletes(
        self, clube: str | None = None, faixa_risco: str | None = None
    ) -> list[dict[str, Any]]:
        item = self.get_athlete(10)
        assert item is not None
        rows = [item]
        if clube:
            rows = [r for r in rows if r["nome_clube"].lower() == clube.lower()]
        if faixa_risco:
            rows = [r for r in rows if str(r["faixa_risco"]).upper() == faixa_risco.upper()]
        return rows

    def get_match_occupancy(self, match_id: int) -> dict[str, Any] | None:
        if match_id == 554764:
            return {
                "id_partida": 554764,
                "confronto": "CR Flamengo x Fluminense FC",
                "data_partida": "2026-04-19",
                "is_classico_rj": True,
                "total_ingressos_comprados": 30,
                "total_checkins_catraca": 28,
                "receita_total_brl": 3120.0,
                "setores": [
                    {
                        "id_setor": "NORTE_INFERIOR",
                        "ingressos_comprados": 30,
                        "checkins_catraca": 28,
                        "cancelamentos": 1,
                        "pct_participacao_socio": 60.0,
                        "receita_liquida_brl": 3120.0,
                    }
                ],
            }
        return None

    def list_matches_occupancy(self) -> list[dict[str, Any]]:
        m = self.get_match_occupancy(554764)
        return [m] if m else []

    def get_club_financials(self, club_id: int) -> dict[str, Any] | None:
        if club_id == 1783:
            return {
                "id_clube": 1783,
                "nome_clube": "CR Flamengo",
                "sigla": "FLA",
                "faturas_ativas_cdc": 430,
                "faturas_pagas_cdc": 360,
                "faturas_pendentes_cdc": 30,
                "faturas_atrasadas_cdc": 28,
                "faturas_estornadas_cdc": 12,
                "receita_socio_cobrada_brl": 54932.50,
                "receita_socio_liquidada_brl": 46120.10,
                "estornos_chargeback_brl": 1438.80,
                "inadimplencia_socio_brl": 3512.00,
                "a_receber_pendente_brl": 3861.60,
                "taxa_inadimplencia_pct": 13.42,
                "receita_patrocinio_prevista_brl": 78900000.00,
                "receita_patrocinio_recebida_brl": 76800000.00,
                "receita_bilheteria_matchday_brl": 14500.00,
                "receita_bruta_consolidada_brl": 78969432.50,
                "receita_liquida_realizada_brl": 76860620.10,
                "ultima_captura_cdc_utc": "2026-12-29T12:30:00+00:00",
            }
        return None

    def list_club_financials(self) -> list[dict[str, Any]]:
        item = self.get_club_financials(1783)
        return [item] if item else []


app.dependency_overrides[get_repository] = lambda: FakeServingRepository()
client = TestClient(app)


def test_health_and_clubs_endpoints() -> None:
    r_health = client.get("/v1/health")
    assert r_health.status_code == 200
    assert r_health.json()["backend"] == "memory-test"

    r_clubs = client.get("/v1/clubes")
    assert r_clubs.status_code == 200
    assert r_clubs.json()[0]["sigla"] == "FLA"


def test_athlete_stats_and_404() -> None:
    r_ok = client.get("/v1/atletas/10/estatisticas")
    assert r_ok.status_code == 200
    body = r_ok.json()
    assert body["nome_atleta"] == "Léo Pereira"
    assert body["faixa_risco"] == "ALTO"

    r_404 = client.get("/v1/atletas/999999/estatisticas")
    assert r_404.status_code == 404


def test_athletes_filter_and_match_occupancy() -> None:
    r_high = client.get("/v1/atletas", params={"clube": "CR Flamengo", "faixa_risco": "ALTO"})
    assert r_high.status_code == 200
    assert len(r_high.json()) == 1

    r_empty = client.get("/v1/atletas", params={"faixa_risco": "BAIXO"})
    assert r_empty.status_code == 200
    assert r_empty.json() == []

    r_match = client.get("/v1/partidas/554764/ocupacao")
    assert r_match.status_code == 200
    assert r_match.json()["is_classico_rj"] is True

    r_match_404 = client.get("/v1/partidas/1/ocupacao")
    assert r_match_404.status_code == 404


def test_club_financials_cdc_endpoints() -> None:
    r_list = client.get("/v1/clubes/financeiro")
    assert r_list.status_code == 200
    assert len(r_list.json()) == 1
    assert r_list.json()[0]["faturas_atrasadas_cdc"] == 28

    r_ok = client.get("/v1/clubes/1783/financeiro")
    assert r_ok.status_code == 200
    assert r_ok.json()["sigla"] == "FLA"
    assert r_ok.json()["receita_liquida_realizada_brl"] > 0

    r_404 = client.get("/v1/clubes/9999/financeiro")
    assert r_404.status_code == 404
