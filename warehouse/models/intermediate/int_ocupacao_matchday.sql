{{
    config(
        materialized = "view"
    )
}}

{# Early Aggregation de eventos de bilheteria deduplicados por (id_partida, id_setor) #}

SELECT
    id_partida,
    id_setor,
    COUNT(*) AS total_eventos,
    COUNTIF(tipo_movimento = "COMPRA") AS ingressos_comprados,
    COUNTIF(tipo_movimento = "CHECKIN_CATRACA") AS checkins_catraca,
    COUNTIF(tipo_movimento = "CANCELAMENTO") AS cancelamentos,
    COUNTIF(id_socio IS NOT NULL) AS eventos_socio_torcedor,
    ROUND(
        SUM(
            CASE
                WHEN tipo_movimento = "COMPRA" THEN valor_ingresso_brl
                WHEN tipo_movimento = "CANCELAMENTO" THEN -valor_ingresso_brl
                ELSE 0.0
            END
        ),
        2
    ) AS receita_liquida_brl,
    MIN(event_timestamp) AS primeiro_evento_utc,
    MAX(event_timestamp) AS ultimo_evento_utc
FROM {{ ref("stg_bilheteria_eventos") }}
GROUP BY 1, 2
