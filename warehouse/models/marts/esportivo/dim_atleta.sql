{{
    config(
        materialized = "table",
        cluster_by = ["id_clube", "id_atleta", "is_current"]
    )
}}

{#
  Dimensão SCD Type 2 de Atletas:
  - `sk_atleta` (Surrogate Key) identifica exclusivamente cada vínculo do jogador com um clube.
  - Um jogador transferido na janela de julho possui 2 linhas:
      * 1º semestre (Clube A): valid_from = 2026-01-15, valid_to = 2026-07-15, is_current = FALSE
      * 2º semestre (Clube B): valid_from = 2026-07-15, valid_to = 9999-12-31, is_current = TRUE
#}

SELECT
    dbt_scd_id AS sk_atleta,
    id_atleta,
    nome_atleta,
    posicao,
    nacionalidade,
    id_clube,
    nome_clube,
    salario_mensal_brl,
    status_contrato,
    dbt_valid_from AS valid_from,
    COALESCE(dbt_valid_to, TIMESTAMP("9999-12-31 23:59:59 UTC")) AS valid_to,
    dbt_valid_to IS NULL AS is_current
FROM {{ ref("dim_atleta_snapshot") }}
