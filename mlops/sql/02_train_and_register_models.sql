-- =============================================================================
-- Fase 4B: Treinamento Comparativo (Baseline vs XGBoost) + Vertex AI Registry
-- - Split cronológico rigoroso (DATA_SPLIT_METHOD = 'SEQ' por data_partida)
-- - 0 Online Endpoints 24/7 (FinOps estrito; inferência em lote semanal)
-- =============================================================================

-- 1. Modelo Baseline: Regressão Logística (rápida, linear, interpretável)
CREATE OR REPLACE MODEL `matchday-data-platform-dev.ml.injury_risk_baseline_logreg`
OPTIONS (
    MODEL_TYPE = "LOGISTIC_REG",
    INPUT_LABEL_COLS = ["lesao_proxima_semana"],
    AUTO_CLASS_WEIGHTS = TRUE,
    DATA_SPLIT_METHOD = "SEQ",
    DATA_SPLIT_COL = "data_partida",
    DATA_SPLIT_EVAL_FRACTION = 0.2
) AS
SELECT
    data_partida,
    posicao,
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
FROM `matchday-data-platform-dev.ml.features_risco_lesao`;

-- 2. Modelo Principal (@champion): XGBoost (BOOSTED_TREE_CLASSIFIER) registrado no Vertex AI Model Registry
-- Justificativa de MAX_TREE_DEPTH = 4 e L2_REG = 2.0: regularização para evitar overfitting em ~505 linhas.
CREATE OR REPLACE MODEL `matchday-data-platform-dev.ml.injury_risk_xgb`
OPTIONS (
    MODEL_TYPE = "BOOSTED_TREE_CLASSIFIER",
    INPUT_LABEL_COLS = ["lesao_proxima_semana"],
    AUTO_CLASS_WEIGHTS = TRUE,
    MAX_TREE_DEPTH = 4,
    L2_REG = 2.0,
    DATA_SPLIT_METHOD = "SEQ",
    DATA_SPLIT_COL = "data_partida",
    DATA_SPLIT_EVAL_FRACTION = 0.2,
    ENABLE_GLOBAL_EXPLAIN = TRUE,
    MODEL_REGISTRY = "VERTEX_AI",
    VERTEX_AI_MODEL_ID = "matchday-injury-risk-model",
    VERTEX_AI_MODEL_VERSION_ALIASES = ["champion"]
) AS
SELECT
    data_partida,
    posicao,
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
FROM `matchday-data-platform-dev.ml.features_risco_lesao`;
