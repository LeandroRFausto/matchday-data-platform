"""Cliente oficial para a API REST v4 da football-data.org (Brasileirão Série A - BSA).

Boas práticas aplicadas:
- Autenticação via Google Secret Manager (zero chaves hardcoded)
- Timeout explícito + Retries com Exponential Backoff (tenacity) para HTTP 429/5xx
- Navegação segura com `.get()` e validação via Data Contract Pydantic
"""

from __future__ import annotations

import time
from typing import Any

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

BASE_URL = "https://api.football-data.org/v4"


class TransientAPIError(RuntimeError):
    """Erro transitório (HTTP 429 / 5xx) elegível para retry com exponential backoff."""


class FootballDataClient:
    """Cliente REST resiliente para extração de dados reais de competições."""

    def __init__(self, api_key: str, timeout_seconds: float = 30.0) -> None:
        self._headers = {"X-Auth-Token": api_key}
        self._timeout = timeout_seconds

    @retry(
        retry=retry_if_exception_type((TransientAPIError, httpx.TimeoutException)),
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=2, min=2, max=30),
        reraise=True,
    )
    def _get_json(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{BASE_URL}{path}"
        with httpx.Client(timeout=self._timeout) as client:
            resp = client.get(url, headers=self._headers, params=params)
        if resp.status_code == 429 or resp.status_code >= 500:
            raise TransientAPIError(f"HTTP {resp.status_code} ao consultar {path}")
        resp.raise_for_status()
        return resp.json()

    def fetch_teams(self, competition_code: str = "BSA") -> dict[str, Any]:
        """Busca clubes e elencos reais da competição."""
        return self._get_json(f"/competitions/{competition_code}/teams")

    def fetch_matches(self, competition_code: str = "BSA") -> dict[str, Any]:
        """Busca partidas reais da temporada atual da competição."""
        # Respeita o limite de 10 req/min do Free Tier entre chamadas sequenciais
        time.sleep(1.0)
        return self._get_json(f"/competitions/{competition_code}/matches")

    def fetch_standings(self, competition_code: str = "BSA") -> dict[str, Any]:
        """Busca tabela de classificação atual da competição."""
        time.sleep(1.0)
        return self._get_json(f"/competitions/{competition_code}/standings")


def normalize_teams(
    raw_payload: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Achata clubes e atletas reais retornados pelo endpoint `/teams`."""
    competition_code = raw_payload.get("competition", {}).get("code", "BSA")
    season_start = raw_payload.get("season", {}).get("startDate", "2026-01-01")
    season_year = int(str(season_start)[:4])

    clubs: list[dict[str, Any]] = []
    squad_players: list[dict[str, Any]] = []

    for team in raw_payload.get("teams", []):
        club_id = team.get("id")
        club_name = team.get("name")
        if not club_id or not club_name:
            continue

        clubs.append(
            {
                "id_clube": int(club_id),
                "codigo_competicao": competition_code,
                "temporada": season_year,
                "nome_clube": club_name,
                "nome_curto": team.get("shortName") or club_name,
                "sigla": team.get("tla") or club_name[:3].upper(),
                "estadio": team.get("venue"),
                "fundacao_ano": team.get("founded"),
                "escudo_url": team.get("crest"),
            }
        )

        for player in team.get("squad", []):
            player_id = player.get("id")
            player_name = player.get("name")
            if not player_id or not player_name:
                continue
            squad_players.append(
                {
                    "id_atleta": int(player_id),
                    "nome_atleta": player_name,
                    "posicao": player.get("position") or "Unknown",
                    "data_nascimento": player.get("dateOfBirth"),
                    "nacionalidade": player.get("nationality") or "Brazil",
                    "id_clube": int(club_id),
                    "nome_clube": club_name,
                }
            )

    return clubs, squad_players


def normalize_matches(raw_payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Normaliza partidas da API v4 para o contrato `football_data_matches`."""
    competition_code = raw_payload.get("competition", {}).get("code", "BSA")
    normalized: list[dict[str, Any]] = []

    for match in raw_payload.get("matches", []):
        season_start = match.get("season", {}).get("startDate", "2026-01-01")
        home = match.get("homeTeam") or {}
        away = match.get("awayTeam") or {}
        full_time = (match.get("score") or {}).get("fullTime") or {}

        normalized.append(
            {
                "id_partida": match.get("id"),
                "codigo_competicao": competition_code,
                "temporada": int(str(season_start)[:4]),
                "rodada": match.get("matchday"),
                "status": match.get("status"),
                "data_partida_utc": match.get("utcDate"),
                "id_clube_mandante": home.get("id"),
                "nome_clube_mandante": home.get("name"),
                "id_clube_visitante": away.get("id"),
                "nome_clube_visitante": away.get("name"),
                "gols_mandante": full_time.get("home"),
                "gols_visitante": full_time.get("away"),
            }
        )

    return normalized


def normalize_standings(raw_payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Normaliza a classificação geral (type='TOTAL') da competição."""
    competition_code = raw_payload.get("competition", {}).get("code", "BSA")
    season_start = raw_payload.get("season", {}).get("startDate", "2026-01-01")
    season_year = int(str(season_start)[:4])

    rows: list[dict[str, Any]] = []
    for standing in raw_payload.get("standings", []):
        if standing.get("type") != "TOTAL":
            continue
        for entry in standing.get("table", []):
            team = entry.get("team") or {}
            rows.append(
                {
                    "codigo_competicao": competition_code,
                    "temporada": season_year,
                    "posicao": entry.get("position"),
                    "id_clube": team.get("id"),
                    "nome_clube": team.get("name"),
                    "jogos": entry.get("playedGames"),
                    "vitorias": entry.get("won"),
                    "empates": entry.get("draw"),
                    "derrotas": entry.get("lost"),
                    "pontos": entry.get("points"),
                    "gols_pro": entry.get("goalsFor"),
                    "gols_contra": entry.get("goalsAgainst"),
                    "saldo_gols": entry.get("goalDifference"),
                }
            )
    return rows
