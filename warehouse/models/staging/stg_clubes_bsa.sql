{{
    config(
        materialized = "view"
    )
}}

SELECT
    CAST(id_clube AS INT64) AS id_clube,
    TRIM(codigo_competicao) AS codigo_competicao,
    CAST(temporada AS INT64) AS temporada,
    TRIM(nome_clube) AS nome_clube,
    TRIM(nome_curto) AS nome_curto,
    UPPER(TRIM(sigla)) AS sigla,
    TRIM(estadio) AS estadio,
    CAST(fundacao_ano AS INT64) AS fundacao_ano,
    TRIM(escudo_url) AS escudo_url
FROM {{ source("matchday_raw", "clubes_bsa") }}
WHERE id_clube IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY id_clube ORDER BY temporada DESC) = 1
