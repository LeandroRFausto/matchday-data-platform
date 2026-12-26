{{
    config(
        materialized = "table",
        partition_by = {
            "field": "data_partida",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by = ["is_classico_rj", "id_clube_mandante"]
    )
}}

SELECT
    id_partida,
    codigo_competicao,
    temporada,
    rodada,
    status,
    data_partida,
    data_partida_utc,
    id_clube_mandante,
    nome_clube_mandante,
    id_clube_visitante,
    nome_clube_visitante,
    gols_mandante,
    gols_visitante,
    is_classico_rj,
    CONCAT(nome_clube_mandante, " x ", nome_clube_visitante) AS confronto,
    CASE
        WHEN status != "FINISHED" OR gols_mandante IS NULL OR gols_visitante IS NULL THEN "AGENDADA"
        WHEN gols_mandante > gols_visitante THEN "VITORIA_MANDANTE"
        WHEN gols_mandante < gols_visitante THEN "VITORIA_VISITANTE"
        ELSE "EMPATE"
    END AS resultado_partida
FROM {{ ref("stg_partidas_bsa") }}
