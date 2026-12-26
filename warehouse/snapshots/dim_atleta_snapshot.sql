{% snapshot dim_atleta_snapshot %}

{{
    config(
        target_schema = "silver",
        unique_key = "id_atleta",
        strategy = "timestamp",
        updated_at = "updated_at",
        invalidate_hard_deletes = True
    )
}}

{#
  SCD Type 2 de Atletas (Transferências entre Flamengo, Vasco, Fluminense e Botafogo):
  - Mantém `dbt_scd_id` (Surrogate Key única por versão), `dbt_valid_from` e `dbt_valid_to`.
  - Quando o atleta se transfere na janela de julho (`updated_at = 2026-07-15`), o dbt fecha o
    registro do Clube A e abre um novo registro no Clube B preservando 100% do histórico.
#}

SELECT
    id_atleta,
    nome_atleta,
    posicao,
    nacionalidade,
    id_clube,
    nome_clube,
    salario_mensal_brl,
    status_contrato,
    updated_at
FROM {{ ref("stg_atletas_cadastro_atual") }}

{% endsnapshot %}
