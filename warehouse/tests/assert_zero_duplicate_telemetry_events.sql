{# Teste singular: garante 0 duplicatas de id_evento após deduplicação QUALIFY + MERGE #}

SELECT
    id_evento,
    COUNT(*) AS ocorrencias
FROM {{ ref("stg_telemetria_partidas") }}
GROUP BY 1
HAVING COUNT(*) > 1
