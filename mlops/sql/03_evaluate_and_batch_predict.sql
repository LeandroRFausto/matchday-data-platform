-- =============================================================================
-- Fase 4C: Avaliação Comparativa, Explicabilidade Shapley e Inferência Batch
-- =============================================================================

-- 1. Comparação lado a lado no mesmo Holdout Cronológico (20% jogos mais recentes)
CREATE OR REPLACE TABLE `matchday-data-platform-dev.ml.model_comparison_metrics` AS
SELECT
    "baseline_logistic_reg" AS modelo,
    "BigQuery ML" AS registry,
    ROUND(precision, 4) AS precision,
    ROUND(recall, 4) AS recall,
    ROUND(accuracy, 4) AS accuracy,
    ROUND(f1_score, 4) AS f1_score,
    ROUND(log_loss, 4) AS log_loss,
    ROUND(roc_auc, 4) AS roc_auc,
    CURRENT_TIMESTAMP() AS avaliado_em_utc
FROM ML.EVALUATE(MODEL `matchday-data-platform-dev.ml.injury_risk_baseline_logreg`)
UNION ALL
SELECT
    "xgb_champion_vertex" AS modelo,
    "Vertex AI Model Registry (@champion)" AS registry,
    ROUND(precision, 4) AS precision,
    ROUND(recall, 4) AS recall,
    ROUND(accuracy, 4) AS accuracy,
    ROUND(f1_score, 4) AS f1_score,
    ROUND(log_loss, 4) AS log_loss,
    ROUND(roc_auc, 4) AS roc_auc,
    CURRENT_TIMESTAMP() AS avaliado_em_utc
FROM ML.EVALUATE(MODEL `matchday-data-platform-dev.ml.injury_risk_xgb`);

-- 2. Matriz de Confusão do modelo @champion (útil para analisar Falsos Negativos em lesões)
CREATE OR REPLACE TABLE `matchday-data-platform-dev.ml.champion_confusion_matrix` AS
SELECT *
FROM ML.CONFUSION_MATRIX(MODEL `matchday-data-platform-dev.ml.injury_risk_xgb`);

-- 3. Inferência Batch Serverless + Shapley (ML.EXPLAIN_PREDICT) gravada na camada Gold
-- Zero Online Endpoints 24/7: roda em lote toda segunda-feira e alimenta Streamlit, FastAPI e Alertas.
CREATE OR REPLACE TABLE `matchday-data-platform-dev.gold.fct_previsao_risco_lesao`
CLUSTER BY faixa_risco, nome_clube
AS
WITH predicoes_shap AS (
    SELECT
        sk_atleta,
        id_atleta,
        nome_atleta,
        posicao,
        nome_clube_na_partida,
        id_partida AS ultima_partida_id,
        data_partida AS data_ultima_partida,
        distancia_total_metros,
        sprints_totais,
        acwr_carga_aguda_cronica,
        nivel_fadiga_ck,
        lesoes_previas_sem_leakage,
        predicted_lesao_proxima_semana,
        ROUND(
            CASE
                WHEN predicted_lesao_proxima_semana = 1 THEN probability
                ELSE 1.0 - probability
            END,
            4
        ) AS probabilidade_lesao,
        top_feature_attributions
    FROM ML.EXPLAIN_PREDICT(
        MODEL `matchday-data-platform-dev.ml.injury_risk_xgb`,
        TABLE `matchday-data-platform-dev.ml.input_inferencia_semanal`,
        STRUCT(3 AS top_k_features)
    )
)
SELECT
    sk_atleta,
    id_atleta,
    nome_atleta,
    posicao,
    nome_clube_na_partida AS nome_clube,
    ultima_partida_id,
    data_ultima_partida,
    distancia_total_metros,
    sprints_totais,
    acwr_carga_aguda_cronica,
    nivel_fadiga_ck,
    lesoes_previas_sem_leakage,
    predicted_lesao_proxima_semana,
    probabilidade_lesao,
    CASE
        WHEN probabilidade_lesao >= 0.65 THEN "ALTO"
        WHEN probabilidade_lesao >= 0.40 THEN "MODERADO"
        ELSE "BAIXO"
    END AS faixa_risco,
    top_feature_attributions[SAFE_OFFSET(0)].feature AS top_fator_risco_1,
    ROUND(top_feature_attributions[SAFE_OFFSET(0)].attribution, 4) AS impacto_fator_1,
    top_feature_attributions[SAFE_OFFSET(1)].feature AS top_fator_risco_2,
    ROUND(top_feature_attributions[SAFE_OFFSET(1)].attribution, 4) AS impacto_fator_2,
    "matchday-injury-risk-model@champion" AS modelo_versao,
    CURRENT_TIMESTAMP() AS gerado_em_utc
FROM predicoes_shap;
