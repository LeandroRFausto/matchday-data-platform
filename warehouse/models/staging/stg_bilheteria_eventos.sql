{{
    config(
        materialized = "incremental",
        incremental_strategy = "merge",
        unique_key = "id_evento",
        partition_by = {
            "field": "event_timestamp",
            "data_type": "timestamp",
            "granularity": "day"
        },
        cluster_by = ["id_partida", "id_setor", "tipo_movimento"]
    )
}}

{# Protege contra duplicações inerentes à entrega At-Least-Once do Pub/Sub #}

SELECT
    TRIM(id_evento) AS id_evento,
    CAST(id_partida AS INT64) AS id_partida,
    UPPER(TRIM(id_setor)) AS id_setor,
    NULLIF(TRIM(id_socio), "") AS id_socio,
    UPPER(TRIM(tipo_movimento)) AS tipo_movimento,
    CAST(valor_ingresso_brl AS FLOAT64) AS valor_ingresso_brl,
    CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,
    DATE(CAST(event_timestamp AS TIMESTAMP)) AS data_evento
FROM {{ source("matchday_raw", "bilheteria_eventos") }}
WHERE id_evento IS NOT NULL
  AND id_partida IS NOT NULL
  AND valor_ingresso_brl >= 0
{% if is_incremental() %}
  AND CAST(event_timestamp AS TIMESTAMP) >= TIMESTAMP_SUB(
      (SELECT COALESCE(MAX(event_timestamp), TIMESTAMP("2020-01-01 00:00:00 UTC")) FROM {{ this }}),
      INTERVAL 1 DAY
  )
{% endif %}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(id_evento)
    ORDER BY CAST(event_timestamp AS TIMESTAMP) DESC
) = 1
