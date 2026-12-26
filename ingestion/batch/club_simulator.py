"""Gerador determinístico de dados proprietários de um clube de futebol, ancorado em dados reais.

Escopo focado nos 4 grandes clubes do Rio de Janeiro (Flamengo, Vasco, Fluminense e Botafogo),
ancorado nos elencos e partidas reais da `football-data.org` (`BSA`) para viabilizar na prática:
1. Deduplicação (`QUALIFY ROW_NUMBER()`) e DLQ em telemetria GPS;
2. `dbt snapshot` SCD Type 2 em transferências intra-temporada entre os 4 grandes do RJ;
3. Modelo de Risco de Lesão (BigQuery ML + Vertex AI Registry) baseado em carga física (ACWR)
   sem data leakage;
4. Governança LGPD (Policy Tags + DDM) em Sócio-Torcedor e Dados Médicos.
"""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from typing import Any

# IDs oficiais na football-data.org (Brasileirão Série A - BSA)
RJ_BIG4_CLUB_IDS: set[int] = {
    1783,  # CR Flamengo
    1780,  # CR Vasco da Gama
    1765,  # Fluminense FC
    1770,  # Botafogo FR
}

RJ_BIG4_DEFAULT_CLUBS: list[dict[str, Any]] = [
    {"id_clube": 1783, "nome_clube": "CR Flamengo", "sigla": "FLA"},
    {"id_clube": 1780, "nome_clube": "CR Vasco da Gama", "sigla": "VAS"},
    {"id_clube": 1765, "nome_clube": "Fluminense FC", "sigla": "FLU"},
    {"id_clube": 1770, "nome_clube": "Botafogo FR", "sigla": "BOT"},
]


def filter_rj_big4_clubs(clubs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Retorna apenas os 4 grandes clubes do Rio de Janeiro."""
    filtered = [c for c in clubs if int(c["id_clube"]) in RJ_BIG4_CLUB_IDS]
    return filtered if filtered else clubs


def filter_rj_big4_matches(matches: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Retorna partidas que envolvem pelo menos um dos 4 grandes clubes do RJ."""
    return [
        m
        for m in matches
        if int(m.get("id_clube_mandante") or 0) in RJ_BIG4_CLUB_IDS
        or int(m.get("id_clube_visitante") or 0) in RJ_BIG4_CLUB_IDS
    ]


def _generate_synthetic_cpf(rng: random.Random) -> str:
    digits = [rng.randint(0, 9) for _ in range(11)]
    raw = "".join(str(d) for d in digits)
    return f"{raw[:3]}.{raw[3:6]}.{raw[6:9]}-{raw[9:]}"


def build_athletes_and_transfers(
    real_players: list[dict[str, Any]],
    real_clubs: list[dict[str, Any]],
    players_per_club: int = 20,
    seed: int = 42,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Constrói dois estados temporais do elenco (pré e pós-janela) apenas dos 4 grandes do RJ.

    Retorna:
    - `snapshot_v1`: 20 atletas reais por clube carioca (80 atletas no 1º semestre)
    - `snapshot_v2`: 2º semestre com 8 atletas (2 por clube) transferidos exclusivamente
      entre Flamengo, Vasco, Fluminense e Botafogo (para `dbt snapshot` SCD Type 2).
    """
    rng = random.Random(seed)
    target_clubs = filter_rj_big4_clubs(real_clubs) or RJ_BIG4_DEFAULT_CLUBS
    club_ids = [int(c["id_clube"]) for c in target_clubs]
    club_names = {int(c["id_clube"]): c["nome_clube"] for c in target_clubs}

    # Seleciona até `players_per_club` atletas reais balanceados por posição em CADA clube do RJ
    base_players: list[dict[str, Any]] = []
    for cid in club_ids:
        club_roster = [p for p in real_players if int(p.get("id_clube") or 0) == cid]
        if club_roster:
            gks = [p for p in club_roster if p.get("posicao") == "Goalkeeper"][:2]
            outfield = [p for p in club_roster if p.get("posicao") != "Goalkeeper"]
            # Prioriza atletas de linha para a maioria das vagas e mantém no máximo 2 goleiros
            selected = outfield[: max(0, players_per_club - len(gks))] + gks
            base_players.extend(selected[:players_per_club])
        else:
            posicoes = ["Defence", "Midfield", "Offence", "Goalkeeper"]
            for i in range(1, players_per_club + 1):
                base_players.append(
                    {
                        "id_atleta": cid * 100 + i,
                        "nome_atleta": f"Atleta {club_names[cid][:3].upper()} {i:02d}",
                        "posicao": posicoes[i % len(posicoes)],
                        "nacionalidade": "Brazil",
                        "id_clube": cid,
                        "nome_clube": club_names[cid],
                    }
                )

    snapshot_v1: list[dict[str, Any]] = []
    for p in base_players:
        salario_mensal = round(rng.uniform(80_000.0, 850_000.0), 2)
        snapshot_v1.append(
            {
                "id_atleta": int(p["id_atleta"]),
                "nome_atleta": p["nome_atleta"],
                "posicao": p.get("posicao") or "Midfield",
                "nacionalidade": p.get("nacionalidade") or "Brazil",
                "id_clube": int(p["id_clube"]),
                "nome_clube": club_names[int(p["id_clube"])],
                "salario_mensal_brl": salario_mensal,
                "status_contrato": "ATIVO",
                "updated_at": "2026-01-15T10:00:00Z",
            }
        )

    # Versão pós-janela (Julho/2026) — SCD Type 2 realista (nunca mexe em goleiros!):
    # - 1 atleta de linha por clube renova contrato no mesmo clube (`RENOVADO_FAIXA_A`, +20% salário)
    # - 1 atleta de linha por clube muda de clube (`TRANSFERENCIA_SIMULADA_SCD2`)
    snapshot_v2 = [dict(row) for row in snapshot_v1]
    if len(club_ids) >= 2:
        renewed_per_club: dict[int, int] = {cid: 0 for cid in club_ids}
        transferred_per_club: dict[int, int] = {cid: 0 for cid in club_ids}
        for atleta in snapshot_v2:
            if atleta["posicao"] == "Goalkeeper":
                continue
            origem = atleta["id_clube"]
            if renewed_per_club[origem] < 1:
                atleta["salario_mensal_brl"] = round(atleta["salario_mensal_brl"] * 1.20, 2)
                atleta["status_contrato"] = "RENOVADO_FAIXA_A"
                atleta["updated_at"] = "2026-07-15T10:00:00Z"
                renewed_per_club[origem] += 1
            elif transferred_per_club[origem] < 1:
                destinos = [cid for cid in club_ids if cid != origem]
                novo_clube_id = rng.choice(destinos)
                atleta["id_clube"] = int(novo_clube_id)
                atleta["nome_clube"] = club_names[novo_clube_id]
                atleta["salario_mensal_brl"] = round(atleta["salario_mensal_brl"] * 1.25, 2)
                atleta["status_contrato"] = "TRANSFERENCIA_SIMULADA_SCD2"
                atleta["updated_at"] = "2026-07-15T10:00:00Z"
                transferred_per_club[origem] += 1

    return snapshot_v1, snapshot_v2


def build_telemetry_and_medical_data(
    athletes_v1: list[dict[str, Any]],
    athletes_v2: list[dict[str, Any]],
    real_matches: list[dict[str, Any]],
    seed: int = 42,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Gera telemetria GPS (com duplicatas e ~1% inválidos para DLQ) e histórico médico/lesões.

    Vincula cada atleta às partidas reais em que o seu clube (naquela data — respeitando
    transferências de julho!) efetivamente entrou em campo.
    """
    rng = random.Random(seed)
    transfer_cutoff = datetime(2026, 7, 15, tzinfo=UTC)

    v1_by_club: dict[int, list[dict[str, Any]]] = {}
    for a in athletes_v1:
        v1_by_club.setdefault(int(a["id_clube"]), []).append(a)

    v2_by_club: dict[int, list[dict[str, Any]]] = {}
    for a in athletes_v2:
        v2_by_club.setdefault(int(a["id_clube"]), []).append(a)

    rj_matches = filter_rj_big4_matches(real_matches)
    valid_dated = sorted(
        [m for m in rj_matches if m.get("id_partida") and m.get("data_partida_utc")],
        key=lambda x: str(x["data_partida_utc"]),
    )
    # Seleciona jogos equilibrados antes e depois da janela de julho (SCD Type 2 em ambos semestres)
    first_half = [
        m
        for m in valid_dated
        if datetime.fromisoformat(str(m["data_partida_utc"]).replace("Z", "+00:00"))
        < transfer_cutoff
    ][:30]
    second_half = [
        m
        for m in valid_dated
        if datetime.fromisoformat(str(m["data_partida_utc"]).replace("Z", "+00:00"))
        >= transfer_cutoff
    ][:30]
    matches_sorted = first_half + second_half

    if not matches_sorted:
        club_ids = list(v1_by_club.keys()) or [1783, 1780, 1765, 1770]
        base_dt = datetime(2026, 4, 15, 19, 0, tzinfo=UTC)
        matches_sorted = [
            {
                "id_partida": 5000 + i,
                "id_clube_mandante": club_ids[i % len(club_ids)],
                "id_clube_visitante": club_ids[(i + 1) % len(club_ids)],
                "data_partida_utc": (base_dt + timedelta(days=7 * i))
                .isoformat()
                .replace("+00:00", "Z"),
            }
            for i in range(24)
        ]

    telemetry_rows: list[dict[str, Any]] = []
    medical_rows: list[dict[str, Any]] = []

    athlete_recent_load: dict[int, list[float]] = {a["id_atleta"]: [] for a in athletes_v1}
    athlete_injury_count: dict[int, int] = {a["id_atleta"]: rng.randint(0, 2) for a in athletes_v1}

    event_seq = 1
    for m_idx, match in enumerate(matches_sorted):
        match_id = int(match["id_partida"])
        dt_str = str(match["data_partida_utc"]).replace("Z", "+00:00")
        match_dt = datetime.fromisoformat(dt_str)
        rosters_by_club = v2_by_club if match_dt >= transfer_cutoff else v1_by_club

        participating_clubs = [
            cid
            for cid in (
                int(match.get("id_clube_mandante") or 0),
                int(match.get("id_clube_visitante") or 0),
            )
            if cid in rosters_by_club
        ]

        selected_athletes: list[dict[str, Any]] = []
        for cid in participating_clubs:
            roster = rosters_by_club[cid]
            # Garante presença frequente dos titulares (incluindo os atletas que se transferem)
            selected_athletes.extend(roster[:11])

        for atleta in selected_athletes:
            athlete_id = int(atleta["id_atleta"])
            posicao = atleta["posicao"]

            base_dist = 4800.0 if posicao == "Goalkeeper" else rng.uniform(7800.0, 11800.0)
            minutos = rng.choice([45, 65, 78, 90, 90, 90])
            distancia = round(base_dist * (minutos / 90.0) + rng.uniform(-350, 450), 1)
            sprints = int(max(0, round((distancia / 420.0) + rng.uniform(-5, 10))))
            vel_max = round(rng.uniform(26.5, 35.8), 1)

            evt_id = f"tel_{match_id}_{athlete_id}_{event_seq:05d}"
            event_seq += 1
            updated_ts = (match_dt + timedelta(hours=2)).isoformat().replace("+00:00", "Z")

            row = {
                "id_evento": evt_id,
                "id_atleta": athlete_id,
                "id_partida": match_id,
                "distancia_metros": max(0.0, distancia),
                "sprints_alta_intensidade": sprints,
                "minutos_jogados": minutos,
                "velocidade_max_kmh": vel_max,
                "updated_at": updated_ts,
            }
            telemetry_rows.append(row)

            # Injeta 12% de eventos duplicados (reenvio tardio da API GPS) para QUALIFY ROW_NUMBER()
            if rng.random() < 0.12:
                corrected = dict(row)
                corrected["distancia_metros"] = round(
                    row["distancia_metros"] + rng.uniform(40.0, 220.0), 1
                )
                corrected["updated_at"] = (
                    (match_dt + timedelta(hours=4)).isoformat().replace("+00:00", "Z")
                )
                telemetry_rows.append(corrected)

            # Sinal físico honesto (ACWR) sem leakage futuro para o modelo de Risco de Lesão
            hist = athlete_recent_load[athlete_id]
            chronic_avg = sum(hist[-4:]) / len(hist[-4:]) if hist else distancia
            acwr = distancia / max(chronic_avg, 1.0)
            hist.append(distancia)

            risk_score = (
                0.03
                + (0.28 if acwr > 1.22 else 0.0)
                + (0.20 if sprints >= 26 else 0.0)
                + (0.14 if minutos == 90 and m_idx % 2 == 1 else 0.0)
                + (0.09 * min(athlete_injury_count[athlete_id], 3))
            )
            lesionado = 1 if rng.random() < min(risk_score, 0.85) else 0
            if lesionado:
                athlete_injury_count[athlete_id] += 1

            medical_rows.append(
                {
                    "id_avaliacao": f"med_{match_id}_{athlete_id}",
                    "id_atleta": athlete_id,
                    "id_partida": match_id,
                    "data_avaliacao": match_dt.date().isoformat(),
                    "nivel_fadiga_ck": round(
                        rng.uniform(180.0, 950.0) * (1.25 if acwr > 1.2 else 1.0), 1
                    ),
                    "qualidade_sono_score": round(rng.uniform(4.5, 9.5), 1),
                    "lesoes_anteriores_12m": athlete_injury_count[athlete_id],
                    "lesao_proxima_semana": lesionado,
                    "observacao_medica_restrita": (
                        "Protocolo preventivo de sobrecarga muscular"
                        if lesionado
                        else "Apto para treino integral"
                    ),
                }
            )

    # Injeta 12 registros corrompidos (~1%) para comprovar roteamento para DLQ no Data Contract
    for bad_idx in range(12):
        telemetry_rows.append(
            {
                "id_evento": f"tel_corrompido_{bad_idx:03d}",
                "id_atleta": athletes_v1[bad_idx % len(athletes_v1)]["id_atleta"],
                "id_partida": int(matches_sorted[0]["id_partida"]),
                "distancia_metros": -150.0 if bad_idx % 2 == 0 else None,
                "sprints_alta_intensidade": -3,
                "minutos_jogados": 90,
                "updated_at": "2026-12-20T18:00:00Z",
            }
        )

    return telemetry_rows, medical_rows


def build_socio_torcedor_crm(
    real_clubs: list[dict[str, Any]] | None = None,
    total_members: int = 500,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """Gera base sintética de Sócio-Torcedor dos 4 grandes do RJ com PII (CPF/e-mail) para LGPD."""
    rng = random.Random(seed)
    target_clubs = filter_rj_big4_clubs(real_clubs or []) or RJ_BIG4_DEFAULT_CLUBS
    planos = [
        ("BRONZE", 49.90),
        ("PRATA", 99.90),
        ("OURO", 189.90),
        ("DIAMANTE", 349.90),
    ]
    bairros_rj = [
        "Tijuca",
        "Botafogo",
        "Copacabana",
        "Barra da Tijuca",
        "Flamengo",
        "Méier",
        "Niterói",
        "Recreio",
        "Vila Isabel",
        "São Cristóvão",
    ]
    nomes = [
        "Lucas",
        "Gabriel",
        "Rafael",
        "Mariana",
        "Juliana",
        "Pedro",
        "Thiago",
        "Camila",
        "Bruno",
        "Fernanda",
    ]
    sobrenomes = [
        "Silva",
        "Santos",
        "Oliveira",
        "Souza",
        "Costa",
        "Pereira",
        "Almeida",
        "Ferreira",
        "Ribeiro",
        "Carvalho",
    ]

    rows: list[dict[str, Any]] = []
    base_date = datetime(2024, 1, 10, tzinfo=UTC)

    for i in range(1, total_members + 1):
        clube = rng.choice(target_clubs)
        plano_nome, mensalidade = rng.choices(planos, weights=[0.40, 0.32, 0.20, 0.08], k=1)[0]
        nome = f"{rng.choice(nomes)} {rng.choice(sobrenomes)}"
        jogos_90d = rng.randint(0, 9)
        meses_atraso = rng.choices([0, 1, 2, 3], weights=[0.78, 0.12, 0.06, 0.04], k=1)[0]
        status_ativo = meses_atraso < 3
        risco_churn = 1 if (meses_atraso >= 2 or (jogos_90d == 0 and rng.random() < 0.35)) else 0

        rows.append(
            {
                "id_socio": f"SOC_{i:05d}",
                "id_clube": int(clube["id_clube"]),
                "nome_clube": clube["nome_clube"],
                "nome_completo": nome,
                "cpf": _generate_synthetic_cpf(rng),
                "email": f"socio.{i:05d}@exemplo-clube-rj.com.br",
                "bairro_cidade": rng.choice(bairros_rj),
                "plano": plano_nome,
                "valor_mensalidade_brl": mensalidade,
                "data_adesao": (base_date + timedelta(days=rng.randint(0, 900))).date().isoformat(),
                "jogos_comparecidos_90d": jogos_90d,
                "meses_inadimplente": meses_atraso,
                "status_ativo": status_ativo,
                "churn_flag": risco_churn,
            }
        )

    return rows
