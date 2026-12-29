"""FastAPI de baixa latência para o App Oficial do Clube (Cloud Run + Firestore Native).

Lê documentos pré-materializados no Firestore (sincronizados a partir da camada Gold do BigQuery)
para entregar respostas em milissegundos, com validação Pydantic e documentação Swagger (`/docs`).
"""

from __future__ import annotations

import os
from typing import Annotated, Any, Protocol

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field


class ClubStandingResponse(BaseModel):
    id_clube: int
    nome_clube: str
    sigla: str
    estadio: str | None = None
    posicao_brasileirao: int | None = None
    jogos: int | None = None
    vitorias: int | None = None
    empates: int | None = None
    derrotas: int | None = None
    pontos: int | None = None
    saldo_gols: int | None = None


class AthleteStatsResponse(BaseModel):
    id_atleta: int
    nome_atleta: str
    posicao: str
    nome_clube: str
    status_contrato: str
    jogos_temporada: int = Field(default=0, ge=0)
    distancia_acumulada_metros: float = Field(default=0.0, ge=0.0)
    media_distancia_metros: float = Field(default=0.0, ge=0.0)
    sprints_acumulados: int = Field(default=0, ge=0)
    velocidade_max_kmh: float | None = None
    acwr_medio: float | None = None
    probabilidade_lesao: float | None = None
    faixa_risco: str | None = None
    top_fator_risco_1: str | None = None
    impacto_fator_1: float | None = None
    top_fator_risco_2: str | None = None
    impacto_fator_2: float | None = None
    modelo_versao: str | None = None


class SectorOccupancy(BaseModel):
    id_setor: str
    ingressos_comprados: int
    checkins_catraca: int
    cancelamentos: int
    pct_participacao_socio: float | None = None
    receita_liquida_brl: float


class MatchOccupancyResponse(BaseModel):
    id_partida: int
    confronto: str
    data_partida: str
    is_classico_rj: bool
    total_ingressos_comprados: int
    total_checkins_catraca: int
    receita_total_brl: float
    setores: list[SectorOccupancy]


class ClubFinancialsResponse(BaseModel):
    id_clube: int
    nome_clube: str
    sigla: str
    faturas_ativas_cdc: int
    faturas_pagas_cdc: int
    faturas_pendentes_cdc: int = 0
    faturas_atrasadas_cdc: int
    faturas_estornadas_cdc: int
    receita_socio_cobrada_brl: float
    receita_socio_liquidada_brl: float
    estornos_chargeback_brl: float
    inadimplencia_socio_brl: float
    a_receber_pendente_brl: float = 0.0
    taxa_inadimplencia_pct: float
    receita_patrocinio_prevista_brl: float
    receita_patrocinio_recebida_brl: float
    receita_bilheteria_matchday_brl: float
    receita_bruta_consolidada_brl: float
    receita_liquida_realizada_brl: float
    ultima_captura_cdc_utc: str | None = None


class ServingRepository(Protocol):
    backend_name: str

    def list_clubs(self) -> list[dict[str, Any]]: ...

    def get_athlete(self, athlete_id: int) -> dict[str, Any] | None: ...

    def list_athletes(
        self, clube: str | None = None, faixa_risco: str | None = None
    ) -> list[dict[str, Any]]: ...

    def get_match_occupancy(self, match_id: int) -> dict[str, Any] | None: ...

    def list_matches_occupancy(self) -> list[dict[str, Any]]: ...

    def get_club_financials(self, club_id: int) -> dict[str, Any] | None: ...

    def list_club_financials(self) -> list[dict[str, Any]]: ...


class FirestoreServingRepository:
    """Repositório de produção lendo direto do Google Cloud Firestore Native."""

    backend_name = "firestore"

    def __init__(self, project_id: str) -> None:
        from google.cloud import firestore

        self._db = firestore.Client(project=project_id)

    def list_clubs(self) -> list[dict[str, Any]]:
        docs = [d.to_dict() for d in self._db.collection("rj_clubs_standings").stream()]
        return sorted(docs, key=lambda x: x.get("posicao_brasileirao") or 99)

    def get_athlete(self, athlete_id: int) -> dict[str, Any] | None:
        snap = self._db.collection("athletes_stats").document(str(athlete_id)).get()
        return snap.to_dict() if snap.exists else None

    def list_athletes(
        self, clube: str | None = None, faixa_risco: str | None = None
    ) -> list[dict[str, Any]]:
        docs = [d.to_dict() for d in self._db.collection("athletes_stats").stream()]
        if clube:
            docs = [d for d in docs if str(d.get("nome_clube", "")).lower() == clube.lower()]
        if faixa_risco:
            docs = [d for d in docs if str(d.get("faixa_risco", "")).upper() == faixa_risco.upper()]
        return sorted(docs, key=lambda x: float(x.get("probabilidade_lesao") or 0.0), reverse=True)

    def get_match_occupancy(self, match_id: int) -> dict[str, Any] | None:
        snap = self._db.collection("matchday_occupancy").document(str(match_id)).get()
        return snap.to_dict() if snap.exists else None

    def list_matches_occupancy(self) -> list[dict[str, Any]]:
        docs = [d.to_dict() for d in self._db.collection("matchday_occupancy").stream()]
        return sorted(docs, key=lambda x: str(x.get("data_partida", "")))

    def get_club_financials(self, club_id: int) -> dict[str, Any] | None:
        snap = self._db.collection("club_financials").document(str(club_id)).get()
        return snap.to_dict() if snap.exists else None

    def list_club_financials(self) -> list[dict[str, Any]]:
        docs = [d.to_dict() for d in self._db.collection("club_financials").stream()]
        return sorted(
            docs,
            key=lambda x: float(x.get("receita_liquida_realizada_brl") or 0.0),
            reverse=True,
        )


_repo_singleton: ServingRepository | None = None


def get_repository() -> ServingRepository:
    """Injeção de dependência do repositório (permite override em testes unitários)."""
    global _repo_singleton
    if _repo_singleton is None:
        project_id = os.getenv("GCP_PROJECT_ID", "matchday-data-platform-dev")
        _repo_singleton = FirestoreServingRepository(project_id=project_id)
    return _repo_singleton


app = FastAPI(
    title="Matchday Club API (4 Grandes do RJ)",
    description=(
        "API REST serverless de baixa latência (Cloud Run + Firestore Native) para o App Oficial "
        "do Clube: estatísticas de atletas, risco de lesão (Vertex AI @champion + Shapley) e "
        "ocupação de clássicos cariocas em tempo real."
    ),
    version="1.0.0",
)


RepoDep = Annotated[ServingRepository, Depends(get_repository)]


@app.get("/v1/health", tags=["Operação"])
def healthcheck(repo: RepoDep) -> dict[str, str]:
    return {"status": "ok", "service": "matchday-club-api", "backend": repo.backend_name}


@app.get("/v1/clubes", response_model=list[ClubStandingResponse], tags=["Esportivo"])
def list_rj_clubs(repo: RepoDep) -> list[dict[str, Any]]:
    return repo.list_clubs()


@app.get("/v1/atletas", response_model=list[AthleteStatsResponse], tags=["Esportivo & MLOps"])
def list_athletes(
    repo: RepoDep,
    clube: str | None = Query(default=None, description="Filtrar por nome do clube RJ"),
    faixa_risco: str | None = Query(
        default=None, description="Filtrar por faixa de risco (ALTO, MODERADO, BAIXO)"
    ),
) -> list[dict[str, Any]]:
    return repo.list_athletes(clube=clube, faixa_risco=faixa_risco)


@app.get(
    "/v1/atletas/{id_atleta}/estatisticas",
    response_model=AthleteStatsResponse,
    tags=["Esportivo & MLOps"],
)
def get_athlete_stats(
    id_atleta: int,
    repo: RepoDep,
) -> dict[str, Any]:
    doc = repo.get_athlete(id_atleta)
    if not doc:
        raise HTTPException(status_code=404, detail=f"Atleta {id_atleta} não encontrado.")
    return doc


@app.get("/v1/partidas/ocupacao", response_model=list[MatchOccupancyResponse], tags=["Negócios"])
def list_matches_occupancy(repo: RepoDep) -> list[dict[str, Any]]:
    return repo.list_matches_occupancy()


@app.get(
    "/v1/partidas/{id_partida}/ocupacao",
    response_model=MatchOccupancyResponse,
    tags=["Negócios"],
)
def get_match_occupancy(
    id_partida: int,
    repo: RepoDep,
) -> dict[str, Any]:
    doc = repo.get_match_occupancy(id_partida)
    if not doc:
        raise HTTPException(
            status_code=404,
            detail=f"Dados de ocupação não encontrados para a partida {id_partida}.",
        )
    return doc


@app.get(
    "/v1/clubes/financeiro",
    response_model=list[ClubFinancialsResponse],
    tags=["Financeiro & CDC"],
)
def list_clubs_financials(repo: RepoDep) -> list[dict[str, Any]]:
    return repo.list_club_financials()


@app.get(
    "/v1/clubes/{id_clube}/financeiro",
    response_model=ClubFinancialsResponse,
    tags=["Financeiro & CDC"],
)
def get_club_financials(
    id_clube: int,
    repo: RepoDep,
) -> dict[str, Any]:
    doc = repo.get_club_financials(id_clube)
    if not doc:
        raise HTTPException(
            status_code=404,
            detail=f"Fluxo de caixa CDC não encontrado para o clube {id_clube}.",
        )
    return doc
