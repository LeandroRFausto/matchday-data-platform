{{
    config(
        materialized = "view"
    )
}}

{#
  View explicitamente mascarada (defesa em profundidade LGPD):
  Garante anonimização consistente mesmo para dashboards / apps consumidos por contas privilegiadas.
#}

SELECT
    id_socio,
    id_clube,
    nome_clube,
    CONCAT(SPLIT(nome_completo, " ")[SAFE_OFFSET(0)], " ***") AS nome_mascarado,
    TO_HEX(SHA256(cpf)) AS cpf_hash_sha256,
    REGEXP_REPLACE(email, r"^[^@]+", "*****") AS email_mascarado,
    bairro_cidade,
    plano,
    valor_mensalidade_brl,
    data_adesao,
    jogos_comparecidos_90d,
    meses_inadimplente,
    status_ativo,
    churn_flag
FROM {{ ref("dim_socio_torcedor") }}
