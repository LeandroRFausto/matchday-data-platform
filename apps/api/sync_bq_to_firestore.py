"""Sincroniza tabelas Gold do BigQuery para o Firestore Native (Serving Layer OLTP).

Por que existe este job (ponto-chave da entrevista)?
- BigQuery é OLAP (analítico, ~1-2s de latência e custo por volume escaneado).
- Um App Mobile com milhares de torcedores abrindo estatísticas no dia do jogo NÃO deve
  consultar o BigQuery diretamente a cada clique.
- Este job exporta pós-rodada/pós-jogo as visões consolidadas da Gold para o Firestore Native,
  onde a FastAPI no Cloud Run lê documentos por chave em milissegundos com custo previsível.
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
from typing import Any

from google.cloud import bigquery, firestore


def _serialize_value(value: Any) -> Any:
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _serialize_row(row: Any) -> dict[str, Any]:
    return {k: _serialize_value(v) for k, v in dict(row.items()).items()}


def _write_collection_batch(
    db: firestore.Client,
    collection_name: str,
    docs: dict[str, dict[str, Any]],
) -> int:
    """Grava documentos no Firestore em lotes de até 400 operações (limite batch = 500)."""
    items = list(docs.items())
    for start in range(0, len(items), 400):
        batch = db.batch()
        for doc_id, payload in items[start : start + 400]:
            ref = db.collection(collection_name).document(str(doc_id))
            batch.set(ref, payload)
        batch.commit()
    return len(items)


def sync_gold_to_firestore(project_id: str) -> dict[str, int]:
    """Exporta 3 coleções prontas da Gold (Clubes RJ, Atletas+Risco ML e Ocupação Matchday)."""
    bq = bigquery.Client(project=project_id)
    db = firestore.Client(project=project_id)
    synced_at = datetime.now(UTC).isoformat()
    job_cfg = bigquery.QueryJobConfig(
        labels={"platform": "matchday", "layer": "serving", "datacloud": "antigravity"}
    )

    # 1. Clubes RJ + Classificação Real (4 documentos)
    clubs_query = f"""
        SELECT
            id_clube, nome_clube, nome_curto, sigla, estadio,
            posicao_brasileirao, jogos, vitorias, empates, derrotas,
            pontos, gols_pro, gols_contra, saldo_gols
        FROM `{project_id}.gold.dim_clube`
        ORDER BY posicao_brasileirao ASC
    """
    clubs_docs: dict[str, dict[str, Any]] = {}
    for row in bq.query(clubs_query, job_config=job_cfg).result():
        data = _serialize_row(row)
        data["synced_at_utc"] = synced_at
        clubs_docs[str(data["id_clube"])] = data
    n_clubs = _write_collection_batch(db, "rj_clubs_standings", clubs_docs)

    # 2. Estatísticas da Temporada por Atleta + Risco de Lesão + Shapley (80 documentos)
    athletes_query = f"""
        WITH agg_temporada AS (
            SELECT
                id_atleta,
                COUNT(DISTINCT id_partida) AS jogos_temporada,
                ROUND(SUM(distancia_total_metros), 1) AS distancia_acumulada_metros,
                ROUND(AVG(distancia_total_metros), 1) AS media_distancia_metros,
                SUM(sprints_totais) AS sprints_acumulados,
                ROUND(MAX(velocidade_max_kmh), 1) AS velocidade_max_kmh,
                ROUND(AVG(acwr_carga_aguda_cronica), 3) AS acwr_medio
            FROM `{project_id}.gold.fct_desempenho_partidas`
            GROUP BY 1
        )
        SELECT
            a.id_atleta,
            a.nome_atleta,
            a.posicao,
            a.nacionalidade,
            a.id_clube,
            a.nome_clube,
            a.status_contrato,
            COALESCE(t.jogos_temporada, 0) AS jogos_temporada,
            COALESCE(t.distancia_acumulada_metros, 0.0) AS distancia_acumulada_metros,
            COALESCE(t.media_distancia_metros, 0.0) AS media_distancia_metros,
            COALESCE(t.sprints_acumulados, 0) AS sprints_acumulados,
            t.velocidade_max_kmh,
            t.acwr_medio,
            p.probabilidade_lesao,
            p.faixa_risco,
            p.top_fator_risco_1,
            p.impacto_fator_1,
            p.top_fator_risco_2,
            p.impacto_fator_2,
            p.modelo_versao
        FROM `{project_id}.gold.dim_atleta` AS a
        LEFT JOIN agg_temporada AS t
            ON a.id_atleta = t.id_atleta
        LEFT JOIN `{project_id}.gold.fct_previsao_risco_lesao` AS p
            ON a.id_atleta = p.id_atleta
        WHERE a.is_current = TRUE
    """
    athletes_docs: dict[str, dict[str, Any]] = {}
    for row in bq.query(athletes_query, job_config=job_cfg).result():
        data = _serialize_row(row)
        data["synced_at_utc"] = synced_at
        athletes_docs[str(data["id_atleta"])] = data
    n_athletes = _write_collection_batch(db, "athletes_stats", athletes_docs)

    # 3. Ocupação e Receita de Clássicos Cariocas (agrupado por id_partida)
    matchday_query = f"""
        SELECT
            id_partida, confronto, data_partida, is_classico_rj,
            nome_clube_mandante, nome_clube_visitante, id_setor,
            ingressos_comprados, checkins_catraca, cancelamentos,
            pct_participacao_socio, taxa_comparecimento_pct, receita_liquida_brl
        FROM `{project_id}.gold.fct_bilheteria_matchday`
        ORDER BY id_partida, id_setor
    """
    matchday_grouped: dict[str, dict[str, Any]] = {}
    for row in bq.query(matchday_query, job_config=job_cfg).result():
        r = _serialize_row(row)
        mid = str(r["id_partida"])
        if mid not in matchday_grouped:
            matchday_grouped[mid] = {
                "id_partida": int(r["id_partida"]),
                "confronto": r["confronto"],
                "data_partida": r["data_partida"],
                "is_classico_rj": r["is_classico_rj"],
                "nome_clube_mandante": r["nome_clube_mandante"],
                "nome_clube_visitante": r["nome_clube_visitante"],
                "total_ingressos_comprados": 0,
                "total_checkins_catraca": 0,
                "receita_total_brl": 0.0,
                "setores": [],
                "synced_at_utc": synced_at,
            }
        entry = matchday_grouped[mid]
        entry["total_ingressos_comprados"] += int(r["ingressos_comprados"] or 0)
        entry["total_checkins_catraca"] += int(r["checkins_catraca"] or 0)
        entry["receita_total_brl"] = round(
            entry["receita_total_brl"] + float(r["receita_liquida_brl"] or 0.0), 2
        )
        entry["setores"].append(
            {
                "id_setor": r["id_setor"],
                "ingressos_comprados": r["ingressos_comprados"],
                "checkins_catraca": r["checkins_catraca"],
                "cancelamentos": r["cancelamentos"],
                "pct_participacao_socio": r["pct_participacao_socio"],
                "receita_liquida_brl": r["receita_liquida_brl"],
            }
        )
    n_matches = _write_collection_batch(db, "matchday_occupancy", matchday_grouped)

    # 4. Fluxo de Caixa Consolidado por Clube RJ (Cloud SQL CDC + Bilheteria Streaming -> 4 docs)
    financials_query = f"""
        SELECT
            id_clube,
            nome_clube,
            sigla,
            faturas_ativas_cdc,
            faturas_pagas_cdc,
            faturas_pendentes_cdc,
            faturas_atrasadas_cdc,
            faturas_estornadas_cdc,
            receita_socio_cobrada_brl,
            receita_socio_liquidada_brl,
            estornos_chargeback_brl,
            inadimplencia_socio_brl,
            a_receber_pendente_brl,
            taxa_inadimplencia_pct,
            receita_patrocinio_prevista_brl,
            receita_patrocinio_recebida_brl,
            receita_bilheteria_matchday_brl,
            receita_bruta_consolidada_brl,
            receita_liquida_realizada_brl,
            ultima_captura_cdc_utc
        FROM `{project_id}.gold.fct_fluxo_caixa_clubes_rj`
        ORDER BY receita_liquida_realizada_brl DESC
    """
    financials_docs: dict[str, dict[str, Any]] = {}
    for row in bq.query(financials_query, job_config=job_cfg).result():
        data = _serialize_row(row)
        data["synced_at_utc"] = synced_at
        financials_docs[str(data["id_clube"])] = data
    n_financials = _write_collection_batch(db, "club_financials", financials_docs)

    summary = {
        "rj_clubs_standings": n_clubs,
        "athletes_stats": n_athletes,
        "matchday_occupancy": n_matches,
        "club_financials": n_financials,
    }
    print(f"[FIRESTORE SYNC OK] Coleções atualizadas em `{project_id}`: {summary}")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync BigQuery Gold -> Firestore Native")
    parser.add_argument("--project-id", default="matchday-data-platform-dev")
    args = parser.parse_args()
    sync_gold_to_firestore(project_id=args.project_id)


if __name__ == "__main__":
    main()
