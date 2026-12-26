{{
    config(
        materialized = "table",
        cluster_by = ["id_clube", "plano"]
    )
}}

{#
  Tabela mascarada (defesa em profundidade LGPD):
  Materializada sob `sa-matchday-transform` (Fine-Grained Reader) contendo APENAS hash SHA-256
  e e-mail mascarado — permite que Data Apps (`sa-matchday-apps`, sem acesso a PII bruto)
  consumam a camada Gold com segurança enquanto `gold.dim_socio_torcedor` segue blindada por Policy Tags.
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
