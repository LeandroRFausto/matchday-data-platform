{{
    config(
        materialized = "table",
        cluster_by = ["nome_clube", "nome_atleta"]
    )
}}

{#
  Scouting Tático (StatsBomb Open Data Real):
  - Predicate Pushdown filtrando apenas eventos de finalização ('Shot') antes da agregação.
  - Mede Expected Goals (xG) vs. Gols Reais (overperformance/underperformance ofensiva).
#}

SELECT
    id_partida,
    id_clube,
    nome_clube,
    id_atleta,
    nome_atleta,
    COUNT(*) AS total_finalizacoes,
    COUNTIF(resultado_finalizacao = "Goal") AS gols_marcados,
    COUNTIF(resultado_finalizacao IN ("Goal", "Saved", "Saved to Post")) AS finalizacoes_no_alvo,
    ROUND(SUM(COALESCE(statsbomb_xg, 0.0)), 4) AS total_xg,
    ROUND(SAFE_DIVIDE(SUM(COALESCE(statsbomb_xg, 0.0)), COUNT(*)), 4) AS xg_medio_por_chute,
    ROUND(COUNTIF(resultado_finalizacao = "Goal") - SUM(COALESCE(statsbomb_xg, 0.0)), 4) AS gols_acima_do_xg
FROM {{ ref("stg_statsbomb_eventos") }}
WHERE tipo_evento = "Shot"
  AND nome_atleta IS NOT NULL
GROUP BY 1, 2, 3, 4, 5
