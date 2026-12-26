# Matchday Data Platform (GCP — 4 Grandes do RJ)

Plataforma end-to-end de **Engenharia de Dados, MLOps Serverless e Data Apps na Google Cloud Platform (GCP)** construída para o ecossistema dos **4 grandes clubes do Rio de Janeiro** (Flamengo, Vasco, Fluminense e Botafogo), unificando:

- **Frente Esportiva (Performance, Scouting & Saúde do Atleta):** API REST oficial `football-data.org` (Brasileirão Série A `BSA`), event data real de alta granularidade (`StatsBomb Open Data` — `21.040` eventos com `xG`), telemetria GPS deduplicada (`QUALIFY ROW_NUMBER()` + `MERGE`), histórico de contratos e transferências em **SCD Type 2 (`dbt snapshot`)** e modelo de **Risco de Lesão Semanal** (`BigQuery ML` → **Vertex AI Model Registry `@champion`** + explicabilidade **Shapley**, `0` Online Endpoints 24/7).
- **Frente de Negócios (Matchday, Bilheteria & Sócio-Torcedor):** ingestão streaming em tempo real via **Pub/Sub + Dead-Letter Topic + Apache Beam / Dataflow**, governança **LGPD (Policy Tags no Data Catalog + View Mascarada SHA-256)**, camada OLTP de baixa latência (**Firestore Native + FastAPI**) e painel executivo (**Streamlit** com `@st.cache_data(ttl=3600)`).

---

## Status das 6 Fases (100% Executadas e Validadas na GCP)

- [x] **Fase 1 — Fundação, IaC & Data Contracts:** Projeto GCP `matchday-data-platform-dev`, Terraform 100% IaC (5 Service Accounts Least Privilege, 0 chaves JSON, GCS com UBLA + lifecycle `30d Nearline -> 90d Delete`, Pub/Sub + DLT, BigQuery Medallion, Secret Manager, Artifact Registry, Budget Alert R\$ 50/mês) e motor YAML/Pydantic bloqueando Schema Drift (`fail_fast`).
- [x] **Fase 2 — Ingestão Real (Batch & Streaming):** `football-data.org` (`4` clubes RJ, `145` atletas, `140` partidas, `4` linhas de classificação), `StatsBomb Open Data` (`5` partidas / `21.040` eventos `xG`), telemetria/médico/sócio-torcedor (`500` sócios RJ) + streaming Pub/Sub de **5 clássicos cariocas reais** (`250` recebidas → `240` válidas + `10` isoladas na DLQ) + drill real de Schema Drift (`distancia_metros -> dist_m`).
- [x] **Fase 3 — Modelagem Medallion (`dbt-bigquery`), SCD Type 2 & LGPD:** `dbt build` (`PASS=63 WARN=0 ERROR=0`, `42` data tests + `1` unit test), backfill idempotente 2× (`PASS=8`, `0` duplicatas), **SCD Type 2** preservando jogos do 1º e 2º semestres (`4` renovações `RENOVADO_FAIXA_A` + `4` transferências simuladas de atletas de linha, goleiros intactos) e **3 Policy Tags LGPD** (`PII_CPF`, `PII_EMAIL`, `MEDICO_RESTRITO`) aplicadas no esquema do BigQuery + view mascarada `SHA-256`.
- [x] **Fase 4 — MLOps Serverless (BigQuery ML + Vertex AI Model Registry):** Feature engineering anti-leakage (`LAG()` + split cronológico `SEQ`), comparativo honesto Baseline `LOGISTIC_REG` (`Recall 0.794`) vs. `BOOSTED_TREE_CLASSIFIER` (`Precision 0.329`, `F1 0.442`) registrado no **Vertex AI Model Registry (`matchday-injury-risk-model`)**, `0` Online Endpoints 24/7, explicabilidade **Shapley (`ML.EXPLAIN_PREDICT`)** em `gold.fct_previsao_risco_lesao` e notificador automático de risco ALTO.
- [x] **Fase 5 — Data Apps & Serving Layer:** **Firestore Native** sincronizado da Gold (`4` clubes, `80` atletas, `5` clássicos), **FastAPI** com Swagger (`/docs`) lendo do Firestore em ms e **Streamlit** (`Matchday Intelligence Hub`) com 4 abas e toggle Dark/Light.
- [x] **Fase 6 — Orquestração, CI/CD & Observabilidade:** **2 Cloud Workflows** (`matchday-daily-etl` e `matchday-weekly-injury-mlops`) + Cloud Schedulers (`PAUSED` em dev por FinOps), DAG **Apache Airflow** em Docker local (custo \$0), **GitHub Actions CI/CD** (com *manual gate* para `prod`), ADRs, Runbook e 2 RCAs reais.

---

## Documentação & Operação

- Arquitetura, Diagrama, ADRs e Matriz IAM: [docs/architecture.md](docs/architecture.md)
- Guia Didático de Vertex AI & MLOps (Entrevista): [docs/mlops_vertex_walkthrough.md](docs/mlops_vertex_walkthrough.md)
- Runbook Operacional (Triagem em 5 min): [observability/runbook.md](observability/runbook.md)
- RCAs Reais Documentados: [rca_01_schema_drift_scouting.md](observability/rcas/rca_01_schema_drift_scouting.md) | [rca_02_matchday_spike_dlq.md](observability/rcas/rca_02_matchday_spike_dlq.md)

## Comandos Rápidos (`Makefile`)

```bash
make setup                    # Instala dependências Python 3.12 via uv (dev + dbt + apps)
make lint && make test        # Ruff + 17 testes unitários offline (contracts, ingestion, mlops, api, orchestration)
make tf-validate && make tf-apply
make secret-set-football-data # Salva API Key football-data.org no Secret Manager
make ingest-batch-drift       # Ingestão real (BSA + StatsBomb + dados RJ) + drill Schema Drift
make ingest-streaming-demo    # Rajada Pub/Sub de bilheteria + drenagem BQ/DLQ
make dbt-build-scd2           # Snapshot SCD2 (v1 -> v2) + dbt build Silver/Gold + 43 testes
make dbt-backfill-drill       # Prova de backfill idempotente 2x (0 duplicatas)
make mlops-predict            # Inferência batch Shapley (Vertex AI @champion) + boletim risco ALTO
make sync-firestore           # Exporta Gold -> Firestore Native (Serving OLTP)
make run-api                  # FastAPI local em http://127.0.0.1:8000/docs
make run-dashboard            # Streamlit local em http://127.0.0.1:8501
make wf-run-daily             # Executa Cloud Workflow diário na GCP
make wf-run-mlops             # Executa Cloud Workflow semanal de MLOps na GCP
make airflow-up               # Sobe Apache Airflow local (Docker, custo $0)
```
