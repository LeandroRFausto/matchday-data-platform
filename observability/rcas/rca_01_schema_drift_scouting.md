# RCA-01 — Bloqueio Preventivo de Schema Drift na API de Telemetria (`distancia_metros` → `dist_m`)

- **Data:** 24/12/2026
- **Severidade:** Alta (mitigada automaticamente em `< 1s` antes de afetar a camada Gold)
- **Componente:** `contracts/validator.py` + `ingestion/batch/main.py` (`--simulate-schema-drift`)

## 1. Cenário / Sintoma
Simulação real de quebra silenciosa de contrato na fonte externa de telemetria física: a API renomeou a coluna obrigatória `distancia_metros` para `dist_m` sem aviso prévio. Em arquiteturas sem contrato, o BigQuery `autodetect` criaria uma coluna nova deixando `distancia_metros` inteiramente `NULL` e zerando os painéis da comissão técnica.

## 2. Detecção & Evidência Real na GCP
- O motor de Data Contracts (`contracts/schemas/telemetria_partidas.yaml`, política `schema_drift_policy: fail_fast`) detectou ausência de `distancia_metros` em `100%` dos registros do lote e disparou `SchemaDriftError` antes de iniciar o BigQuery Load Job.
- A amostra do lote corrompido e o diagnóstico foram persistidos automaticamente na DLQ:
  `gs://matchday-data-platform-dev-dlq/schema_drift/dt=2026-12-24/telemetria_drift.jsonl`
- As tabelas `silver.stg_telemetria_partidas` e `gold.fct_desempenho_partidas` permaneceram intactas (0 linhas corrompidas).

## 3. Ações Preventivas Implantadas
- Política `fail_fast` obrigatória em todos os contratos batch (`football_data_matches`, `statsbomb_events`, `telemetria_partidas`).
- Teste automatizado de regressão `test_telemetria_bloqueia_schema_drift_fail_fast` integrado ao CI no GitHub Actions.
