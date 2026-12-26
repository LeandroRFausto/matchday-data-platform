-- =============================================================================
-- Fase 4A: Feature Store -> Separação Limpa entre Treino e Inferência (Zero Leakage)
--
-- Arquitetura correta de MLOps:
--   1. `ml.features_base_atleta_partida`: TODAS as partidas dos 4 grandes do RJ
--      (Flamengo, Vasco, Fluminense, Botafogo), com ou sem target futuro (`lesao_proxima_semana`).
--   2. `ml.features_risco_lesao`: Dataset SUPERVISIONADO de treino/avaliação
--      (`WHERE lesao_proxima_semana IS NOT NULL`, somente jogos cujo período de 7d já fechou).
--   3. `ml.input_inferencia_semanal`: Dataset de PRODUÇÃO (lê direto da base completa,
--      permitindo prever sobre partidas recém-disputadas cujo target ainda é NULL!).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS `matchday-data-platform-dev.ml`
OPTIONS (location = "US");

-- 1. Feature Table Completa (defesa em profundidade: filtro explícito para os 4 grandes do RJ)
CREATE OR REPLACE TABLE `matchday-data-platform-dev.ml.features_base_atleta_partida`
PARTITION BY DATE_TRUNC(data_partida, MONTH)
CLUSTER BY nome_clube_na_partida, id_atleta
AS
SELECT
    f.sk_atleta,
    f.id_atleta,
    f.nome_atleta,
    f.posicao,
    f.id_clube_na_partida,
    f.nome_clube_na_partida,
    f.id_partida,
    f.data_partida,
    f.data_partida_utc,
    f.distancia_total_metros,
    f.sprints_totais,
    f.minutos_jogados,
    f.velocidade_max_kmh,
    COALESCE(f.variacao_distancia_metros, 0.0) AS variacao_distancia_metros,
    f.acwr_carga_aguda_cronica,
    f.dias_descanso_desde_ultimo_jogo,
    f.nivel_fadiga_ck,
    f.qualidade_sono_score,
    -- ANTI-LEAKAGE: usa estritamente o último histórico de lesões ANTERIOR a esta partida
    COALESCE(
        LAST_VALUE(f.lesoes_anteriores_12m IGNORE NULLS) OVER (
            PARTITION BY f.id_atleta
            ORDER BY f.data_partida_utc ASC, f.id_partida ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ),
        0
    ) AS lesoes_previas_sem_leakage,
    f.lesao_proxima_semana
FROM `matchday-data-platform-dev.gold.fct_desempenho_partidas` AS f
INNER JOIN `matchday-data-platform-dev.gold.dim_clube` AS c
    ON f.id_clube_na_partida = c.id_clube
WHERE f.id_clube_na_partida IN (1783, 1780, 1765, 1770);

-- 2. Dataset de Treino & Avaliação Supervisionada (apenas partidas já rotuladas após 7 dias)
CREATE OR REPLACE TABLE `matchday-data-platform-dev.ml.features_risco_lesao`
PARTITION BY DATE_TRUNC(data_partida, MONTH)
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
    lesoes_previas_sem_leakage,
    lesao_proxima_semana
FROM `matchday-data-platform-dev.ml.features_base_atleta_partida`
WHERE lesao_proxima_semana IS NOT NULL;

-- 3. Snapshot Semanal para Inferência Batch (lê da base completa — inclui jogos sem target ainda!)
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
FROM `matchday-data-platform-dev.ml.features_base_atleta_partida`
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id_atleta
    ORDER BY data_partida_utc DESC, id_partida DESC
) = 1;
