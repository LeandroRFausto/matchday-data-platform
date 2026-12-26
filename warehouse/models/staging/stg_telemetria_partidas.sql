{{
    config(
        materialized = "incremental",
        incremental_strategy = "merge",
        unique_key = "id_evento",
        partition_by = {
            "field": "updated_at",
            "data_type": "timestamp",
            "granularity": "day"
        },
        cluster_by = ["id_partida", "id_atleta"]
    )
}}

{#
  Deduplicação idempotente (padrão MERGE + QUALIFY ROW_NUMBER()):
  - Resolve reenvios da API de telemetria mantendo apenas a versão mais recente por `id_evento`.
  - Em execuções incrementais (ou backfill 2x), aplica MERGE por `id_evento` com janela D-3 para
    absorver chegadas tardias sem duplicar registros.
#}

SELECT
    TRIM(id_evento) AS id_evento,
    CAST(id_atleta AS INT64) AS id_atleta,
    CAST(id_partida AS INT64) AS id_partida,
    CAST(distancia_metros AS FLOAT64) AS distancia_metros,
    COALESCE(CAST(sprints_alta_intensidade AS INT64), 0) AS sprints_alta_intensidade,
    COALESCE(CAST(minutos_jogados AS INT64), 0) AS minutos_jogados,
    CAST(velocidade_max_kmh AS FLOAT64) AS velocidade_max_kmh,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source("matchday_raw", "telemetria_partidas") }}
WHERE id_evento IS NOT NULL
  AND id_atleta IS NOT NULL
  AND id_partida IS NOT NULL
  AND distancia_metros >= 0
  AND distancia_metros <= 20000
{% if is_incremental() %}
  AND CAST(updated_at AS TIMESTAMP) >= TIMESTAMP_SUB(
      (SELECT COALESCE(MAX(updated_at), TIMESTAMP("2020-01-01 00:00:00 UTC")) FROM {{ this }}),
      INTERVAL 3 DAY
  )
{% endif %}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(id_evento)
    ORDER BY CAST(updated_at AS TIMESTAMP) DESC
) = 1
