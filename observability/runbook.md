# Runbook Operacional — Matchday Data Platform (Triagem em 5 Minutos)

Protocolo prático para incidentes em dias de jogo (clássicos cariocas) ou falhas nas rotinas diárias/semanais.

---

## 1. Alerta de Schema Drift na Ingestão Batch (`SchemaDriftError`)
- **Sintoma:** Job `ingestion.batch.main` falha com `SchemaDriftError` antes de carregar o BigQuery.
- **Impacto:** Camadas `silver` e `gold` permanecem íntegras com os dados do último lote válido (zero dashboard zerado!).
- **Diagnóstico (2 min):**
  1. Inspecionar a evidência salva no bucket DLQ: `gs://matchday-data-platform-dev-dlq/schema_drift/dt=<YYYY-MM-DD>/`.
  2. Comparar o campo alterado pela fonte externa com `contracts/schemas/<contrato>.yaml`.
- **Remediação:** Ajustar o mapeamento no cliente de ingestão (`ingestion/batch/`), atualizar o teste unitário em `tests/test_contracts.py`, abrir PR (CI verde) e reprocessar lendo do **GCS Raw** (`--skip-statsbomb` se aplicável).

## 2. Pico de Mensagens na DLQ ou Backlog no Pub/Sub em Dia de Clássico
- **Sintoma:** Aumento repentino na fila `matchday-ticket-events-sub` ou objetos crescendo em `gs://matchday-data-platform-dev-dlq/bilheteria_streaming/`.
- **Diagnóstico (2 min):**
  1. Verificar backlog no Pub/Sub: `gcloud pubsub subscriptions describe matchday-ticket-events-sub --project=matchday-data-platform-dev`.
  2. Inspecionar motivo de rejeição nos JSONLs da DLQ (ex.: `valor_ingresso_brl < 0` ou novo `tipo_movimento` introduzido pela bilheteria).
- **Remediação:**
  - Se for pico legítimo de acesso: acionar o pipeline distribuído em Dataflow (`ingestion/streaming/beam_pipeline.py --runner=DataflowRunner`).
  - Se for contrato novo legítimo: atualizar `BilheteriaEventoContract` e reprocessar os arquivos da DLQ de forma idempotente (o `MERGE` em `silver.stg_bilheteria_eventos` garante zero duplicatas).

## 3. Falha no `dbt build` ou Teste de Integridade SCD Type 2
- **Sintoma:** `assert_zero_duplicate_telemetry_events` ou `assert_scd2_no_overlapping_intervals` falha no CI/CD ou rotina diária.
- **Remediação:**
  1. Rodar `make dbt-backfill-drill` para isolar se houve duplicidade no `MERGE` incremental.
  2. Verificar `silver.dim_atleta_snapshot` quanto a timestamps `updated_at` fora de ordem antes de promover para `gold.dim_atleta`.

## 4. Queda de Qualidade ou Alerta Vazio no MLOps Semanal
- **Sintoma:** Workflow `matchday-weekly-injury-mlops` conclui com erro ou `gold.fct_previsao_risco_lesao` está desatualizada.
- **Remediação:**
  1. Verificar último status da execução do Workflow: `gcloud workflows executions list matchday-weekly-injury-mlops --location=us-central1`.
  2. Validar drift nas features com `ML.DESCRIBE_DATA` sobre `ml.features_risco_lesao`.
  3. Re-executar inferência batch sem retreinar: `make mlops-predict` (custo ~centavos, ~15s).
