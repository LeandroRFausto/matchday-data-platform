{{
    config(
        materialized = "view"
    )
}}

{#
  Observabilidade FinOps no BigQuery:
  Audita bytes faturados, slot-ms e custo estimado on-demand ($6.25/TiB) dos últimos 30 dias
  para os jobs da plataforma Matchday.
  Exclui `statement_type = 'SCRIPT'` para evitar dupla contagem entre o job-pai multi-statement
  e seus sub-jobs filhos (ex.: CREATE_MODEL / SELECT dentro de scripts BQML).
#}

SELECT
    DATE(creation_time) AS data_execucao,
    user_email,
    job_type,
    statement_type,
    COUNT(*) AS total_jobs,
    ROUND(SUM(COALESCE(total_bytes_billed, 0)) / POW(1024, 2), 2) AS total_mib_faturados,
    ROUND(SUM(COALESCE(total_bytes_billed, 0)) / POW(1024, 4) * 6.25, 6) AS custo_estimado_usd,
    SUM(COALESCE(total_slot_ms, 0)) AS total_slot_ms,
    COUNTIF(error_result IS NOT NULL) AS jobs_com_erro
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  AND state = "DONE"
  AND COALESCE(statement_type, "") != "SCRIPT"
GROUP BY 1, 2, 3, 4
ORDER BY data_execucao DESC, total_mib_faturados DESC
