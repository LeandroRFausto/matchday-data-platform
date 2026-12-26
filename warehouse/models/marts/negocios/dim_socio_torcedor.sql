{{
    config(
        materialized = "table",
        cluster_by = ["id_clube", "plano", "status_ativo"]
    )
}}

{#
  Dimensão de Sócio-Torcedor com governança LGPD via Policy Tags (Dynamic Data Masking):
  - `cpf` -> Policy Tag PII_CPF (SHA-256 para analistas, preservando COUNT(DISTINCT cpf))
  - `email` -> Policy Tag PII_EMAIL (EMAIL_MASK)
#}

SELECT
    id_socio,
    id_clube,
    nome_clube,
    nome_completo,
    cpf,
    email,
    bairro_cidade,
    plano,
    valor_mensalidade_brl,
    data_adesao,
    jogos_comparecidos_90d,
    meses_inadimplente,
    status_ativo,
    churn_flag
FROM {{ ref("stg_socio_torcedor_crm") }}
