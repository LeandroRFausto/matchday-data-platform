-- =============================================================================
-- Fase 4A: Feature Engineering sem Data Leakage (BigQuery ML -> Vertex AI)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS `matchday-data-platform-dev.ml`
OPTIONS (location = "US");

-- 1. Tabela de Features Supervisionadas (apenas sinais disponíveis em D+0, ZERO leakage)
CREATE OR REPLACE TABLE `matchday-data-platform-dev.ml.features_risco_lesao`
PARTITION BY DATE_TRUNC(data_partida, MONTH)
CLUSTER BY nome_clube_na_partida, id_atleta
AS
WITH base_ordenada AS (
    SELECT
        sk_atleta,
        id_atleta,
        nome_atleta,
        posicao,
        nome_clube_na_partida,
        id_partida,
        data_partida,
        data_partida_utc,
        distancia_total_metros,
        sprints_totais,
        minutos_jogados,
        velocidade_max_kmh,
        COALESCE(variacao_distancia_metros, 0.0) AS variacao_distancia_metros,
        acwr_carga_aguda_cronica,
        dias_descanso_desde_ultimo_jogo,
        nivel_fadiga_ck,
        qualidade_sono_score,
        -- ANTI-LEAKAGE: usa estritamente o histórico de lesões ANTERIOR a esta partida
        COALESCE(
            LAG(lesoes_anteriores_12m) OVER (
                PARTITION BY id_atleta
                ORDER BY data_partida_utc ASC, id_partida ASC
            ),
            0
        ) AS lesoes_previas_sem_leakage,
        lesao_proxima_semana
    FROM `matchday-data-platform-dev.gold.fct_desempenho_partidas`
    WHERE lesao_proxima_semana IS NOT NULL
)
SELECT
    sk_atleta,
    id_atleta,
    nome_atleta,
    posicao,
    nome_clube_na_partida,
    id_partida,
    data_partida,
    distancia_total_metros,
    sprints_totais,
    minutos_jogados,
    velocidade_max_kmh,
    variacao_distancia_metros,
    acwr_carga_aguda_cronica,
    dias_descanso_desde_ultimo_jogo,
    nivel_fadiga_ck,
    qualidade_sono_score,
    lesoes_previas_sem_leakage,
    lesao_proxima_semana
FROM base_ordenada;

-- 2. Snapshot Semanal para Inferência Batch (último jogo registrado de cada atleta dos 4 grandes do RJ)
CREATE OR REPLACE TABLE `matchday-data-platform-dev.ml.input_inferencia_semanal`
CLUSTER BY nome_clube_na_partida, id_atleta
AS
SELECT
    sk_atleta,
    id_atleta,
    nome_atleta,
    posicao,
    nome_clube_na_partida,
    id_partida,
    data_partida,
    distancia_total_metros,
    sprints_totais,
    minutos_jogados,
    velocidade_max_kmh,
    variacao_distancia_metros,
    acwr_carga_aguda_cronica,
    dias_descanso_desde_ultimo_jogo,
    nivel_fadiga_ck,
    qualidade_sono_score,
    lesoes_previas_sem_leakage
FROM `matchday-data-platform-dev.ml.features_risco_lesao`
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id_atleta
    ORDER BY data_partida DESC, id_partida DESC
) = 1;
