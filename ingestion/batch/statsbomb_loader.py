"""Loader oficial de Event Data real do StatsBomb Open Data (JSONs profundamente aninhados).

Usa o repositório público oficial da StatsBomb no GitHub (100% gratuito e sem bloqueio Cloudflare)
para demonstrar ingestão de JSONs pesados de scouting (coordenadas x/y, passes, finalizações e xG).
"""

from __future__ import annotations

from typing import Any

import httpx

STATSBOMB_BASE_URL = "https://raw.githubusercontent.com/statsbomb/open-data/master/data"

# Copa do Mundo FIFA 2022 (competition_id=43, season_id=106) — inclui jogos do Brasil e a final.
DEFAULT_COMPETITION_ID = 43
DEFAULT_SEASON_ID = 106


def fetch_statsbomb_matches(
    competition_id: int = DEFAULT_COMPETITION_ID,
    season_id: int = DEFAULT_SEASON_ID,
    max_matches: int = 5,
) -> list[dict[str, Any]]:
    """Busca metadados de partidas reais do StatsBomb priorizando jogos do Brasil e a final."""
    url = f"{STATSBOMB_BASE_URL}/matches/{competition_id}/{season_id}.json"
    with httpx.Client(timeout=30.0) as client:
        resp = client.get(url)
        resp.raise_for_status()
        matches: list[dict[str, Any]] = resp.json()

    # Prioriza partidas com o Brasil e a Final para enriquecer a narrativa da entrevista
    brazil_or_final = [
        m
        for m in matches
        if "Brazil"
        in (
            m.get("home_team", {}).get("home_team_name", ""),
            m.get("away_team", {}).get("away_team_name", ""),
        )
        or m.get("competition_stage", {}).get("name") == "Final"
    ]
    selected = brazil_or_final[:max_matches]
    if len(selected) < max_matches:
        seen = {m["match_id"] for m in selected}
        for m in matches:
            if m["match_id"] not in seen:
                selected.append(m)
                seen.add(m["match_id"])
            if len(selected) >= max_matches:
                break
    return selected


def fetch_statsbomb_match_events(match_id: int) -> list[dict[str, Any]]:
    """Baixa o JSON bruto de eventos táticos de uma partida oficial do StatsBomb."""
    url = f"{STATSBOMB_BASE_URL}/events/{match_id}.json"
    with httpx.Client(timeout=45.0) as client:
        resp = client.get(url)
        resp.raise_for_status()
        return resp.json()


def flatten_statsbomb_events(
    match_id: int, raw_events: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Achata com segurança (`.get()`) eventos JSON aninhados do StatsBomb para tabela analítica."""
    flattened: list[dict[str, Any]] = []

    for ev in raw_events:
        location = ev.get("location")
        pos_x = float(location[0]) if isinstance(location, list) and len(location) >= 2 else None
        pos_y = float(location[1]) if isinstance(location, list) and len(location) >= 2 else None

        shot = ev.get("shot") or {}
        shot_outcome = (shot.get("outcome") or {}).get("name") if isinstance(shot, dict) else None
        xg_value = shot.get("statsbomb_xg") if isinstance(shot, dict) else None

        flattened.append(
            {
                "id_evento": ev.get("id"),
                "id_partida": int(match_id),
                "minuto": ev.get("minute"),
                "segundo": ev.get("second"),
                "tipo_evento": (ev.get("type") or {}).get("name"),
                "id_clube": (ev.get("team") or {}).get("id"),
                "nome_clube": (ev.get("team") or {}).get("name"),
                "id_atleta": (ev.get("player") or {}).get("id"),
                "nome_atleta": (ev.get("player") or {}).get("name"),
                "pos_x": pos_x,
                "pos_y": pos_y,
                "statsbomb_xg": float(xg_value) if xg_value is not None else None,
                "resultado_finalizacao": shot_outcome,
            }
        )

    return flattened
