{{
    config(
        materialized = "table",
        partition_by = {
            "field": "data_prevista",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by = ["id_clube", "categoria_receita"]
    )
}}

WITH source_cdc AS (
    SELECT
        TRIM(id_lancamento) AS id_lancamento,
        CAST(id_clube AS INT64) AS id_clube,
        UPPER(TRIM(categoria_receita)) AS categoria_receita,
        TRIM(parceiro) AS parceiro,
        TRIM(competencia) AS competencia,
        CAST(COALESCE(valor_previsto_brl, 0) AS FLOAT64) AS valor_previsto_brl,
        CAST(COALESCE(valor_recebido_brl, 0) AS FLOAT64) AS valor_recebido_brl,
        UPPER(TRIM(status_parcela)) AS status_parcela,
        data_prevista,
        data_recebimento,
        updated_at,
        datastream_metadata.uuid AS cdc_event_uuid,
        TIMESTAMP_MILLIS(datastream_metadata.source_timestamp) AS cdc_source_ts
    FROM {{ source("matchday_raw_cdc", "public_receitas_patrocinio_licenciamento") }}
    WHERE id_lancamento IS NOT NULL
      AND id_clube IN (1783, 1780, 1765, 1770)
      AND valor_previsto_brl >= 0
)

SELECT
    id_lancamento,
    id_clube,
    categoria_receita,
    parceiro,
    competencia,
    ROUND(valor_previsto_brl, 2) AS valor_previsto_brl,
    ROUND(
        CASE
            WHEN status_parcela = 'LIQUIDADO' THEN valor_recebido_brl
            ELSE 0.0
        END,
        2
    ) AS valor_recebido_brl,
    status_parcela,
    data_prevista,
    data_recebimento,
    updated_at,
    cdc_event_uuid,
    cdc_source_ts
FROM source_cdc
