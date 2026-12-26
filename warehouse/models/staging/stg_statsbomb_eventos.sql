{{
    config(
        materialized = "table",
        cluster_by = ["id_partida", "tipo_evento", "nome_clube"]
    )
}}

SELECT
    TRIM(id_evento) AS id_evento,
    CAST(id_partida AS INT64) AS id_partida,
    CAST(minuto AS INT64) AS minuto,
    CAST(segundo AS INT64) AS segundo,
    TRIM(tipo_evento) AS tipo_evento,
    CAST(id_clube AS INT64) AS id_clube,
    TRIM(nome_clube) AS nome_clube,
    CAST(id_atleta AS INT64) AS id_atleta,
    TRIM(nome_atleta) AS nome_atleta,
    CAST(pos_x AS FLOAT64) AS pos_x,
    CAST(pos_y AS FLOAT64) AS pos_y,
    CAST(statsbomb_xg AS FLOAT64) AS statsbomb_xg,
    TRIM(resultado_finalizacao) AS resultado_finalizacao
FROM {{ source("matchday_raw", "statsbomb_eventos") }}
WHERE id_evento IS NOT NULL
  AND id_partida IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY id_evento ORDER BY minuto DESC, segundo DESC) = 1
