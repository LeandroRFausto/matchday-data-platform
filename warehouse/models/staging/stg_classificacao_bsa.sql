{{
    config(
        materialized = "view"
    )
}}

SELECT
    TRIM(codigo_competicao) AS codigo_competicao,
    CAST(temporada AS INT64) AS temporada,
    CAST(posicao AS INT64) AS posicao,
    CAST(id_clube AS INT64) AS id_clube,
    TRIM(nome_clube) AS nome_clube,
    CAST(jogos AS INT64) AS jogos,
    CAST(vitorias AS INT64) AS vitorias,
    CAST(empates AS INT64) AS empates,
    CAST(derrotas AS INT64) AS derrotas,
    CAST(pontos AS INT64) AS pontos,
    CAST(gols_pro AS INT64) AS gols_pro,
    CAST(gols_contra AS INT64) AS gols_contra,
    CAST(saldo_gols AS INT64) AS saldo_gols
FROM {{ source("matchday_raw", "classificacao_bsa") }}
WHERE id_clube IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY id_clube ORDER BY temporada DESC) = 1
