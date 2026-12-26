{{
    config(
        materialized = "table",
        partition_by = {
            "field": "data_partida",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by = ["is_classico_rj", "id_clube_mandante", "status"]
    )
}}

WITH base AS (
    SELECT
        CAST(id_partida AS INT64) AS id_partida,
        TRIM(codigo_competicao) AS codigo_competicao,
        CAST(temporada AS INT64) AS temporada,
        CAST(rodada AS INT64) AS rodada,
        UPPER(TRIM(status)) AS status,
        CAST(data_partida_utc AS TIMESTAMP) AS data_partida_utc,
        DATE(CAST(data_partida_utc AS TIMESTAMP)) AS data_partida,
        CAST(id_clube_mandante AS INT64) AS id_clube_mandante,
        TRIM(nome_clube_mandante) AS nome_clube_mandante,
        CAST(id_clube_visitante AS INT64) AS id_clube_visitante,
        TRIM(nome_clube_visitante) AS nome_clube_visitante,
        CAST(gols_mandante AS INT64) AS gols_mandante,
        CAST(gols_visitante AS INT64) AS gols_visitante
    FROM {{ source("matchday_raw", "partidas_bsa") }}
    WHERE id_partida IS NOT NULL
      AND data_partida_utc IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id_partida ORDER BY data_partida_utc DESC) = 1
)

SELECT
    id_partida,
    codigo_competicao,
    temporada,
    rodada,
    status,
    data_partida_utc,
    data_partida,
    id_clube_mandante,
    nome_clube_mandante,
    id_clube_visitante,
    nome_clube_visitante,
    gols_mandante,
    gols_visitante,
    (
        id_clube_mandante IN (1783, 1780, 1765, 1770)
        AND id_clube_visitante IN (1783, 1780, 1765, 1770)
    ) AS is_classico_rj
FROM base
