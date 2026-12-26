{{
    config(
        materialized = "ephemeral"
    )
}}

{#
  Abstrai a versão de origem do cadastro de atletas para permitir a demonstração determinística
  do `dbt snapshot` SCD Type 2:
    1) `dbt snapshot --vars '{"atletas_source_version": "v1"}'` (1º semestre)
    2) `dbt snapshot --vars '{"atletas_source_version": "v2"}'` (pós-janela de julho — 8 transferências RJ)
#}

{% if var("atletas_source_version", "v1") == "v2" %}
    {% set source_table = source("matchday_raw", "atletas_cadastro_v2") %}
{% else %}
    {% set source_table = source("matchday_raw", "atletas_cadastro_v1") %}
{% endif %}

SELECT
    CAST(id_atleta AS INT64) AS id_atleta,
    TRIM(nome_atleta) AS nome_atleta,
    TRIM(posicao) AS posicao,
    TRIM(nacionalidade) AS nacionalidade,
    CAST(id_clube AS INT64) AS id_clube,
    TRIM(nome_clube) AS nome_clube,
    CAST(salario_mensal_brl AS FLOAT64) AS salario_mensal_brl,
    UPPER(TRIM(status_contrato)) AS status_contrato,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source_table }}
WHERE id_atleta IS NOT NULL
  AND id_clube IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY id_atleta ORDER BY updated_at DESC) = 1
