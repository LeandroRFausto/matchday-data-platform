{{
    config(
        materialized = "table",
        cluster_by = ["id_clube", "plano", "status_ativo"]
    )
}}

SELECT
    TRIM(id_socio) AS id_socio,
    CAST(id_clube AS INT64) AS id_clube,
    TRIM(nome_clube) AS nome_clube,
    TRIM(nome_completo) AS nome_completo,
    TRIM(cpf) AS cpf,
    LOWER(TRIM(email)) AS email,
    TRIM(bairro_cidade) AS bairro_cidade,
    UPPER(TRIM(plano)) AS plano,
    CAST(valor_mensalidade_brl AS FLOAT64) AS valor_mensalidade_brl,
    CAST(data_adesao AS DATE) AS data_adesao,
    COALESCE(CAST(jogos_comparecidos_90d AS INT64), 0) AS jogos_comparecidos_90d,
    COALESCE(CAST(meses_inadimplente AS INT64), 0) AS meses_inadimplente,
    CAST(status_ativo AS BOOL) AS status_ativo,
    CAST(churn_flag AS INT64) AS churn_flag
FROM {{ source("matchday_raw", "socio_torcedor_crm") }}
WHERE id_socio IS NOT NULL
  AND valor_mensalidade_brl >= 0
QUALIFY ROW_NUMBER() OVER (PARTITION BY id_socio ORDER BY data_adesao DESC) = 1
