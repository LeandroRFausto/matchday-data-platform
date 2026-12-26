{{
    config(
        materialized = "table",
        cluster_by = ["id_clube", "plano"]
    )
}}

SELECT
    id_clube,
    nome_clube,
    plano,
    COUNT(DISTINCT id_socio) AS total_socios,
    COUNTIF(status_ativo) AS socios_ativos,
    COUNTIF(meses_inadimplente > 0) AS socios_inadimplentes,
    COUNTIF(churn_flag = 1) AS socios_em_risco_churn,
    ROUND(SAFE_DIVIDE(COUNTIF(churn_flag = 1), COUNT(*)) * 100, 2) AS taxa_risco_churn_pct,
    ROUND(SUM(CASE WHEN status_ativo THEN valor_mensalidade_brl ELSE 0.0 END), 2) AS mrr_ativo_brl,
    ROUND(SUM(CASE WHEN churn_flag = 1 THEN valor_mensalidade_brl ELSE 0.0 END), 2) AS mrr_em_risco_brl,
    ROUND(AVG(jogos_comparecidos_90d), 2) AS media_jogos_90d
FROM {{ ref("dim_socio_torcedor") }}
GROUP BY 1, 2, 3
