{{
    config(
        materialized = "table",
        partition_by = {
            "field": "data_partida",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by = ["id_atleta", "id_partida"]
    )
}}

{#
  Camada Intermediate de Performance Física (Early Aggregation + Window Functions):
  - Agrega telemetria deduplicada por (id_atleta, id_partida) ANTES do join com dimensões.
  - Calcula variação jogo a jogo com LAG() e cláusula WINDOW (padrão DRY).
  - Calcula média crônica (4 partidas anteriores) e ACWR sem data leakage para o modelo de ML.
#}

WITH telemetria_por_partida AS (
    SELECT
        t.id_atleta,
        t.id_partida,
        p.data_partida,
        p.data_partida_utc,
        SUM(t.distancia_metros) AS distancia_total_metros,
        SUM(t.sprints_alta_intensidade) AS sprints_totais,
        MAX(t.minutos_jogados) AS minutos_jogados,
        MAX(t.velocidade_max_kmh) AS velocidade_max_kmh
    FROM {{ ref("stg_telemetria_partidas") }} AS t
    INNER JOIN {{ ref("stg_partidas_bsa") }} AS p
        ON t.id_partida = p.id_partida
    GROUP BY 1, 2, 3, 4
),

metricas_temporais AS (
    SELECT
        id_atleta,
        id_partida,
        data_partida,
        data_partida_utc,
        distancia_total_metros,
        sprints_totais,
        minutos_jogados,
        velocidade_max_kmh,
        LAG(distancia_total_metros) OVER w_atleta AS distancia_partida_anterior,
        distancia_total_metros - LAG(distancia_total_metros) OVER w_atleta AS variacao_distancia_metros,
        AVG(distancia_total_metros) OVER (
            PARTITION BY id_atleta
            ORDER BY data_partida_utc ASC, id_partida ASC
            ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING
        ) AS media_cronica_4_jogos,
        DATE_DIFF(
            data_partida,
            LAG(data_partida) OVER w_atleta,
            DAY
        ) AS dias_descanso_desde_ultimo_jogo,
        DENSE_RANK() OVER (
            PARTITION BY id_partida
            ORDER BY distancia_total_metros DESC
        ) AS ranking_distancia_partida,
        ROUND(
            SAFE_DIVIDE(
                distancia_total_metros,
                SUM(distancia_total_metros) OVER (PARTITION BY id_partida)
            ) * 100,
            2
        ) AS pct_distancia_da_partida
    FROM telemetria_por_partida
    WINDOW w_atleta AS (PARTITION BY id_atleta ORDER BY data_partida_utc ASC, id_partida ASC)
)

SELECT
    id_atleta,
    id_partida,
    data_partida,
    data_partida_utc,
    distancia_total_metros,
    sprints_totais,
    minutos_jogados,
    velocidade_max_kmh,
    distancia_partida_anterior,
    variacao_distancia_metros,
    ROUND(COALESCE(media_cronica_4_jogos, distancia_total_metros), 2) AS media_cronica_4_jogos,
    ROUND(
        SAFE_DIVIDE(
            distancia_total_metros,
            COALESCE(media_cronica_4_jogos, distancia_total_metros)
        ),
        3
    ) AS acwr_carga_aguda_cronica,
    COALESCE(dias_descanso_desde_ultimo_jogo, 7) AS dias_descanso_desde_ultimo_jogo,
    ranking_distancia_partida,
    pct_distancia_da_partida
FROM metricas_temporais
