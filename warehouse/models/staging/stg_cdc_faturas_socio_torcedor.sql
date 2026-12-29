{{
    config(
        materialized = "table",
        partition_by = {
            "field": "data_vencimento",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by = ["id_clube", "status_fatura"]
    )
}}

WITH source_cdc AS (
    SELECT
        TRIM(id_fatura) AS id_fatura,
        TRIM(id_socio) AS id_socio,
        CAST(id_clube AS INT64) AS id_clube,
        TRIM(competencia) AS competencia,
        UPPER(TRIM(plano)) AS plano,
        CAST(COALESCE(valor_cobrado_brl, 0) AS FLOAT64) AS valor_cobrado_brl,
        CAST(COALESCE(valor_liquidado_brl, 0) AS FLOAT64) AS valor_liquidado_brl,
        UPPER(TRIM(meio_pagamento)) AS meio_pagamento,
        UPPER(TRIM(status_fatura)) AS status_fatura,
        data_vencimento,
        data_liquidacao,
        updated_at,
        datastream_metadata.uuid AS cdc_event_uuid,
        TIMESTAMP_MILLIS(datastream_metadata.source_timestamp) AS cdc_source_ts
    FROM {{ source("matchday_raw_cdc", "public_faturas_socio_torcedor") }}
    WHERE id_fatura IS NOT NULL
      AND id_clube IN (1783, 1780, 1765, 1770)
      AND valor_cobrado_brl >= 0
)

SELECT
    id_fatura,
    id_socio,
    id_clube,
    competencia,
    plano,
    ROUND(valor_cobrado_brl, 2) AS valor_cobrado_brl,
    ROUND(
        CASE
            WHEN status_fatura = 'PAGO' THEN valor_liquidado_brl
            ELSE 0.0
        END,
        2
    ) AS valor_liquidado_brl,
    meio_pagamento,
    status_fatura,
    data_vencimento,
    data_liquidacao,
    updated_at,
    cdc_event_uuid,
    cdc_source_ts
FROM source_cdc
