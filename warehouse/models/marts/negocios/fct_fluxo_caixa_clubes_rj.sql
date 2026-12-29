{{
    config(
        materialized = "table",
        cluster_by = ["id_clube"]
    )
}}

-- Consolida o fluxo de caixa multicanal dos 4 grandes do RJ:
-- 1) Faturas de Sócio-Torcedor (CDC Cloud SQL PostgreSQL 16 -> Datastream -> BigQuery Merge)
-- 2) Patrocínio, TV e Licenciamento (CDC Cloud SQL PostgreSQL 16 -> Datastream -> BigQuery Merge)
-- 3) Bilheteria Matchday em Clássicos Cariocas (Streaming Pub/Sub -> Dataflow)
WITH agg_faturas_cdc AS (
    SELECT
        id_clube,
        COUNT(*) AS faturas_ativas_cdc,
        COUNTIF(status_fatura = 'PAGO') AS faturas_pagas_cdc,
        COUNTIF(status_fatura = 'PENDENTE') AS faturas_pendentes_cdc,
        COUNTIF(status_fatura = 'ATRASADO') AS faturas_atrasadas_cdc,
        COUNTIF(status_fatura = 'ESTORNADO') AS faturas_estornadas_cdc,
        ROUND(SUM(valor_cobrado_brl), 2) AS receita_socio_cobrada_brl,
        ROUND(SUM(valor_liquidado_brl), 2) AS receita_socio_liquidada_brl,
        ROUND(
            SUM(CASE WHEN status_fatura = 'ESTORNADO' THEN valor_cobrado_brl ELSE 0.0 END),
            2
        ) AS estornos_chargeback_brl,
        ROUND(
            SUM(CASE WHEN status_fatura = 'ATRASADO' THEN valor_cobrado_brl ELSE 0.0 END),
            2
        ) AS inadimplencia_socio_brl,
        ROUND(
            SUM(CASE WHEN status_fatura = 'PENDENTE' THEN valor_cobrado_brl ELSE 0.0 END),
            2
        ) AS a_receber_pendente_brl,
        MAX(cdc_source_ts) AS max_cdc_faturas_ts
    FROM {{ ref("stg_cdc_faturas_socio_torcedor") }}
    GROUP BY 1
),

agg_patrocinio_cdc AS (
    SELECT
        id_clube,
        ROUND(SUM(valor_previsto_brl), 2) AS receita_patrocinio_prevista_brl,
        ROUND(SUM(valor_recebido_brl), 2) AS receita_patrocinio_recebida_brl,
        ROUND(
            SUM(CASE WHEN categoria_receita = 'PATROCINIO_MASTER' THEN valor_recebido_brl ELSE 0.0 END),
            2
        ) AS receita_patrocinio_master_brl,
        ROUND(
            SUM(CASE WHEN categoria_receita = 'FORNECEDOR_ESPORTIVO' THEN valor_recebido_brl ELSE 0.0 END),
            2
        ) AS receita_fornecedor_brl,
        ROUND(
            SUM(CASE WHEN categoria_receita = 'DIREITOS_TV' THEN valor_recebido_brl ELSE 0.0 END),
            2
        ) AS receita_tv_brl,
        ROUND(
            SUM(CASE WHEN categoria_receita = 'LICENCIAMENTO_LOJAS' THEN valor_recebido_brl ELSE 0.0 END),
            2
        ) AS receita_licenciamento_brl,
        MAX(cdc_source_ts) AS max_cdc_patrocinio_ts
    FROM {{ ref("stg_cdc_receitas_patrocinio") }}
    GROUP BY 1
),

agg_bilheteria_streaming AS (
    SELECT
        c.id_clube,
        ROUND(SUM(b.receita_liquida_brl), 2) AS receita_bilheteria_matchday_brl
    FROM {{ ref("fct_bilheteria_matchday") }} AS b
    INNER JOIN {{ ref("dim_clube") }} AS c
        ON b.nome_clube_mandante = c.nome_clube
    GROUP BY 1
)

SELECT
    c.id_clube,
    c.nome_clube,
    c.sigla,
    COALESCE(f.faturas_ativas_cdc, 0) AS faturas_ativas_cdc,
    COALESCE(f.faturas_pagas_cdc, 0) AS faturas_pagas_cdc,
    COALESCE(f.faturas_pendentes_cdc, 0) AS faturas_pendentes_cdc,
    COALESCE(f.faturas_atrasadas_cdc, 0) AS faturas_atrasadas_cdc,
    COALESCE(f.faturas_estornadas_cdc, 0) AS faturas_estornadas_cdc,
    COALESCE(f.receita_socio_cobrada_brl, 0.0) AS receita_socio_cobrada_brl,
    COALESCE(f.receita_socio_liquidada_brl, 0.0) AS receita_socio_liquidada_brl,
    COALESCE(f.estornos_chargeback_brl, 0.0) AS estornos_chargeback_brl,
    COALESCE(f.inadimplencia_socio_brl, 0.0) AS inadimplencia_socio_brl,
    COALESCE(f.a_receber_pendente_brl, 0.0) AS a_receber_pendente_brl,
    ROUND(
        SAFE_DIVIDE(
            COALESCE(f.inadimplencia_socio_brl, 0.0),
            COALESCE(f.receita_socio_cobrada_brl, 0.0)
        ) * 100,
        2
    ) AS taxa_inadimplencia_pct,
    COALESCE(p.receita_patrocinio_prevista_brl, 0.0) AS receita_patrocinio_prevista_brl,
    COALESCE(p.receita_patrocinio_recebida_brl, 0.0) AS receita_patrocinio_recebida_brl,
    COALESCE(p.receita_patrocinio_master_brl, 0.0) AS receita_patrocinio_master_brl,
    COALESCE(p.receita_fornecedor_brl, 0.0) AS receita_fornecedor_brl,
    COALESCE(p.receita_tv_brl, 0.0) AS receita_tv_brl,
    COALESCE(p.receita_licenciamento_brl, 0.0) AS receita_licenciamento_brl,
    COALESCE(b.receita_bilheteria_matchday_brl, 0.0) AS receita_bilheteria_matchday_brl,
    ROUND(
        COALESCE(f.receita_socio_cobrada_brl, 0.0)
        + COALESCE(p.receita_patrocinio_prevista_brl, 0.0)
        + COALESCE(b.receita_bilheteria_matchday_brl, 0.0),
        2
    ) AS receita_bruta_consolidada_brl,
    ROUND(
        COALESCE(f.receita_socio_liquidada_brl, 0.0)
        + COALESCE(p.receita_patrocinio_recebida_brl, 0.0)
        + COALESCE(b.receita_bilheteria_matchday_brl, 0.0),
        2
    ) AS receita_liquida_realizada_brl,
    GREATEST(
        COALESCE(f.max_cdc_faturas_ts, TIMESTAMP('1970-01-01 00:00:00+00')),
        COALESCE(p.max_cdc_patrocinio_ts, TIMESTAMP('1970-01-01 00:00:00+00'))
    ) AS ultima_captura_cdc_utc
FROM {{ ref("dim_clube") }} AS c
LEFT JOIN agg_faturas_cdc AS f
    ON c.id_clube = f.id_clube
LEFT JOIN agg_patrocinio_cdc AS p
    ON c.id_clube = p.id_clube
LEFT JOIN agg_bilheteria_streaming AS b
    ON c.id_clube = b.id_clube
