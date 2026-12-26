{{
    config(
        materialized = "table",
        partition_by = {
            "field": "data_avaliacao",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by = ["id_atleta", "id_partida"]
    )
}}

SELECT
    TRIM(id_avaliacao) AS id_avaliacao,
    CAST(id_atleta AS INT64) AS id_atleta,
    CAST(id_partida AS INT64) AS id_partida,
    CAST(data_avaliacao AS DATE) AS data_avaliacao,
    CAST(nivel_fadiga_ck AS FLOAT64) AS nivel_fadiga_ck,
    CAST(qualidade_sono_score AS FLOAT64) AS qualidade_sono_score,
    COALESCE(CAST(lesoes_anteriores_12m AS INT64), 0) AS lesoes_anteriores_12m,
    CAST(lesao_proxima_semana AS INT64) AS lesao_proxima_semana,
    TRIM(observacao_medica_restrita) AS observacao_medica_restrita
FROM {{ source("matchday_raw", "atletas_historico_medico") }}
WHERE id_avaliacao IS NOT NULL
  AND id_atleta IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY id_avaliacao ORDER BY data_avaliacao DESC) = 1
