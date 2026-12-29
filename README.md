# Matchday Data Platform — Engenharia de Dados, MLOps & Data Apps (GCP · Futebol RJ)

Como um bom brasileiro apaixonado por futebol, uni o interesse genuíno pelo esporte à minha prática em nuvem para projetar esta arquitetura end-to-end de **Engenharia de Dados, MLOps Serverless e Data Apps na Google Cloud Platform (GCP)** voltada ao ecossistema dos **4 grandes clubes do Rio de Janeiro** (**CR Flamengo**, **CR Vasco da Gama**, **Fluminense FC** e **Botafogo FR**), integrando **APIs oficiais reais** (`football-data.org` + `StatsBomb Open Data`) a domínios proprietários de um clube profissional:

- **Frente Esportiva (Performance, Scouting & Saúde do Atleta):** calendário/classificação oficial do Brasileirão Série A (`BSA`), `21.040` eventos táticos reais (`xG`, coordenadas `x/y`), telemetria GPS deduplicada (`QUALIFY ROW_NUMBER()` + `MERGE` incremental idempotente), histórico de contratos e transferências em **SCD Type 2 (`dbt snapshot`)** e modelo de **Risco de Lesão Semanal** (`BigQuery ML` → **Vertex AI Model Registry `@champion`** + explicabilidade **Shapley**, `0` Online Endpoints 24/7).
- **Frente de Negócios (Matchday, Bilheteria, Sócio-Torcedor & ERP Financeiro CDC):** streaming em tempo real de bilheteria e catraca em clássicos cariocas (**Pub/Sub + Dead-Letter Topic + Apache Beam / Dataflow**), captura contínua de mudanças **CDC em banco relacional OLTP (Cloud SQL PostgreSQL 16 + Google Cloud Datastream WAL `pgoutput` → BigQuery Merge `raw_cdc`)** unificando faturas de sócios e contratos de patrocínio/TV em `gold.fct_fluxo_caixa_clubes_rj`, governança **LGPD (Policy Tags no Data Catalog + Tabela Mascarada SHA-256)**, camada OLTP de baixa latência (**Firestore Native + FastAPI**) e painel executivo (**Streamlit** com `@st.cache_data(ttl=3600)`).

---

## 1. Visão Arquitetural End-to-End

```mermaid
flowchart LR
  subgraph Sources["Fontes (APIs Reais + OLTP + Dominios RJ)"]
    FD["football-data.org API v4\n(Brasileirao BSA Real)"]
    SB["StatsBomb Open Data\n(21.040 Eventos Reais / xG)"]
    CLUB["Telemetria GPS, Medico\n& Socio-Torcedor (4 Grandes RJ)"]
    TKT["Bilheteria & Catraca\n(5 Classicos Cariocas Streaming)"]
    ERP["Cloud SQL PostgreSQL 16\n(ERP Financeiro OLTP / WAL)"]
  end

  subgraph Ingestion["Ingestao, Contratos, Streaming & CDC"]
    CRJ["Batch Python + Pydantic\n(Schema Drift Fail-Fast)"]
    GCS_RAW["GCS Raw / Landing\n(UBLA + Lifecycle 30d/90d)"]
    GCS_DLQ["GCS DLQ\n(Quarentena & Auditoria)"]
    PS["Pub/Sub Topic +\nDead-Letter Topic"]
    BEAM["Pub/Sub Worker /\nDataflow Apache Beam"]
    DS["Google Cloud Datastream\n(CDC pgoutput / Merge 60s)"]
  end

  subgraph Warehouse["BigQuery Medallion + dbt + Governanca LGPD"]
    RAW["BQ raw (10 tabelas)\n+ raw_cdc (2 tabelas CDC)"]
    SLV["BQ silver (QUALIFY + MERGE +\nCDC Silver + dbt snapshot SCD2)"]
    GLD["BQ gold (Star Schema + Fluxo\nCaixa RJ + Policy Tags LGPD)"]
  end

  subgraph MLOps["MLOps Serverless (Vertex AI - Zero Endpoint 24/7)"]
    FEAT["BQ ml (Features D+0\nLAG anti-leakage + Split SEQ)"]
    BQML["BigQuery ML\n(Baseline LogReg vs XGBoost)"]
    VAI["Vertex AI Model Registry\n(matchday-injury-risk-model @champion)"]
    ALERT["Notificador Risco ALTO\n(Webhook / Auditoria GCS)"]
  end

  subgraph Serving["Data Apps, Serving OLTP & Orquestracao"]
    FS["Firestore Native\n(Serving OLTP em ms)"]
    API["FastAPI (Cloud Run)\n(App Oficial do Clube)"]
    ST["Streamlit (Cloud Run · IAP em Prod)\n(Comissao Tecnica & Diretoria)"]
    WF["Cloud Workflows + Scheduler\n(+ Apache Airflow Docker Local)"]
  end

  FD --> CRJ
  SB --> CRJ
  CLUB --> CRJ
  CRJ -->|"Valido"| GCS_RAW --> RAW
  CRJ -->|"Invalido / Schema Drift"| GCS_DLQ
  TKT --> PS --> BEAM --> RAW
  BEAM -->|"Payload Invalido"| GCS_DLQ
  ERP -->|"WAL pgoutput"| DS -->|"UPSERT + DELETE"| RAW

  RAW -->|"dbt-bigquery"| SLV -->|"dbt-bigquery + SCD2"| GLD
  GLD --> FEAT --> BQML --> VAI
  VAI -->|"ML.EXPLAIN_PREDICT Batch"| GLD --> ALERT
  GLD -->|"Sync Pos-Jogo"| FS --> API
  GLD -->|"st.cache_data(3600)"| ST
  WF -.->|"Orquestracao Serverless"| GLD
```

Documentação arquitetural completa (6 ADRs — incluindo decisão *Sofascore vs. APIs oficiais*, *Cloud SQL + Datastream CDC efêmero*, FinOps e Matriz IAM de Privilégio Mínimo): [docs/architecture.md](docs/architecture.md).

---

## 2. Stack Tecnológica & Features GCP Aplicadas

### Google Cloud Platform (GCP)

| Serviço GCP | Features & Recursos Aplicados no Projeto |
| :--- | :--- |
| **BigQuery & BigQuery ML** | Arquitetura Medallion (`raw`, `raw_cdc`, `silver`, `gold`, `ml`), particionamento por data (`DATE`/`TIMESTAMP`), clusterização multi-coluna, `MERGE` incremental idempotente (janela D-3), deduplicação `QUALIFY ROW_NUMBER()`, funções analíticas (`LAG()`, `WINDOW`, `DENSE_RANK()`, `SAFE_DIVIDE`), `ML.DESCRIBE_DATA`, `LOGISTIC_REG` vs. `BOOSTED_TREE_CLASSIFIER` com split cronológico `SEQ`, `ML.EVALUATE`, `ML.CONFUSION_MATRIX`, `ML.EXPLAIN_PREDICT` (Shapley) e auditoria FinOps via `` `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT ``. |
| **Cloud SQL (PostgreSQL 16) & Datastream (CDC)** | Banco transacional OLTP (`matchday-erp-pg-dev`, `db-custom-1-3840`, `ENTERPRISE`, `cloudsql.logical_decoding=on`, PITR, `max_replication_slots=10`), publication `matchday_cdc_pub` e slot lógico `matchday_cdc_slot` (`pgoutput`), replicado pelo **Google Cloud Datastream** (`matchday-erp-cdc-stream`, IP allowlist oficial `us-central1`, `data_freshness=60s`, modo **BigQuery Merge UPSERT + DELETE**) para o dataset permanente `raw_cdc`. Provisionado atrás de toggle Terraform FinOps (`enable_cdc_stack`) para validação ao vivo e desligamento sem custo por hora ocioso. |
| **Vertex AI** | Registro nativo via `MODEL_REGISTRY = 'VERTEX_AI'` no **Vertex AI Model Registry** (`matchday-injury-risk-model`, região `us-central1`, alias `@champion`), inferência batch serverless semanal e **0 Online Endpoints 24/7** (FinOps estrito). |
| **Cloud Storage (GCS)** | 3 buckets dedicados (`raw`, `dlq`, `artifacts`) com **Uniform Bucket-Level Access (UBLA)**, `public_access_prevention = "enforced"` e **Lifecycle FinOps** (`30d -> NEARLINE`, `90d -> DELETE` em `raw`; `60d -> DELETE` em `dlq`). |
| **Pub/Sub & Dataflow (Apache Beam)** | Tópico `matchday-ticket-events` + **Dead-Letter Topic (DLT)** nativo (`matchday-ticket-events-dlq`, `max_delivery_attempts = 5`), retry exponencial, consumidor **At-Least-Once** e **job streaming real executado no Dataflow (`matchday-ticket-streaming-rj`, `DataflowRunner` + Streaming Engine + `sa-matchday-ingestion`)** com `TaggedOutput` DLQ (`WriteToPubSub`) e `WriteToBigQuery(STREAMING_INSERTS)` + `drain` controlado. |
| **Firestore Native** | Camada de **Serving OLTP de baixa latência** (`(default)` em `us-central1`) sincronizada a partir da Gold (`rj_clubs_standings`, `athletes_stats`, `matchday_occupancy`, `club_financials`), desacoplando o tráfego de milhares de torcedores do App Mobile das consultas OLAP do BigQuery. |
| **Cloud Run & Artifact Registry** | **Cloud Run Job `matchday-batch-ingestion`** (`matchday-batch-ingestion-jc8n2`) + **2 serviços Cloud Run reais (`min-instances = 0`, `sa-matchday-apps`)**: **FastAPI** (`matchday-club-api`, `/docs` lendo Firestore — incluindo `/v1/clubes/{id_clube}/financeiro`) e **Streamlit** (`matchday-dashboard`, 4 abas 100% focadas nos 4 grandes do RJ em 2026: *Brasileirão 2026 - Clubes RJ*, *Risco de Lesão*, *Matchday/LGPD/FinOps* e *Financeiro & CDC*), empacotados via **Cloud Build** no Artifact Registry `matchday-apps` (*cleanup policy* mantendo 3 versões). |
| **Cloud Workflows, Scheduler & Composer 3** | 2 Workflows serverless (`matchday-daily-etl` e `matchday-weekly-injury-mlops`) + 2 Cloud Schedulers (`PAUSED` em dev por FinOps) + **validação real em Cloud Composer 3 (`composer-3-airflow-2.11.1`)** executando a DAG nativa GCP `matchday_composer_gcp_native` (`CloudRunExecuteJobOperator` → `WorkflowsCreateExecutionOperator` → `BigQueryCheckOperator`, `4/4 tasks success` em `2m13s`, ambiente efêmero removido pós-validação por FinOps). |
| **Data Catalog / Dataplex (LGPD)** | Taxonomia `Matchday LGPD Saude dev` (`FINE_GRAINED_ACCESS_CONTROL`) com **3 Policy Tags** (`PII_CPF`, `PII_EMAIL`, `MEDICO_RESTRITO`) aplicadas diretamente nas colunas do BigQuery via `dbt` (`persist_docs`), bloco IaC parametrizado para **BigQuery Data Policies (DDM)** sob GCP Organization + projeção mascarada `gold.vw_socio_torcedor_masked` (mantém o prefixo `vw_` por compatibilidade de contrato analítico, mas é materializada como `TABLE` física no `dbt` justamente para interromper a propagação de Policy Tags e permitir que `sa-matchday-apps` leia apenas `SHA-256` + e-mail mascarado enquanto `gold.dim_socio_torcedor` bloqueia PII bruto com `403 Access Denied`). |
| **IAM, Secret Manager & FinOps** | **5 Service Accounts segregadas** (Privilégio Mínimo, **0 chaves JSON estáticas**), **Secret Manager** (`football-data-api-key`, `alert-webhook-url`), **Workload Identity Federation (WIF)** no CD, Cloud Logging e **Billing Budget Alert** mensal (50% / 80% / 100%). |

### Engenharia de Dados, Data Apps, Orquestração & CI/CD

| Ferramenta | Papel no Projeto |
| :--- | :--- |
| **`dbt-bigquery` (v1.12)** | ELT unificado em `warehouse/` (`24` modelos, `1` snapshot SCD Type 2, `55` data tests + `2` unit tests, `3` testes singulares de integridade, `persist_docs` aplicando descrições e Policy Tags no BigQuery). |
| **Data Contracts (YAML + Pydantic v2)** | Motor declarativo em `contracts/` validando registros linha a linha (DLQ) e travando **Schema Drift** (`fail_fast`) antes de contaminar a camada Silver/Gold. |
| **FastAPI + Uvicorn** | API REST assíncrona com schemas Pydantic, injeção de dependência testável (`TestClient`), Swagger automático (`/docs`) e leitura em ms no Firestore Native. |
| **Streamlit + Plotly** | Painel interno *Matchday Intelligence Hub* (4 abas 100% focadas nos 4 grandes do RJ: *Brasileirão 2026 - Clubes RJ*, *Risco de Lesão*, *Matchday/LGPD/FinOps* e *Financeiro & CDC*; toggle Light/Dark, `@st.cache_data(ttl=3600)` e consumo exclusivo da Gold / tabela mascarada LGPD). |
| **Apache Airflow (Docker Local)** | DAG E2E (`matchday_rj_e2e_pipeline`) compatível com Cloud Composer usando `TaskGroup`, `retry_exponential_backoff=True`, `execution_timeout`, `sla` e `on_failure_callback` (custo cloud \$0). |
| **Terraform + GitHub Actions** | Infraestrutura 100% como código (`infra/terraform/`), CI automático em PR (`ruff`, `pytest`, `sqlfluff`/`dbt parse`, `terraform fmt/validate`) e CD (`dev` automático via WIF + *manual approval gate* `production`). |

---

## 3. Evidências Reais Executadas & Auditadas na GCP

### Ingestão Real (Batch, Streaming & Drill de Schema Drift)

| Fonte / Tabela (`raw.*`) | Tipo | Volume Auditado | Validação / Resiliência |
| :--- | :--- | :--- | :--- |
| `clubes_bsa` / `classificacao_bsa` / `partidas_bsa` | **API Oficial** (`football-data.org` v4 — `BSA`) | `4` clubes RJ · `145` atletas (elencos completos) · `140` partidas | Secret Manager + retry exponencial `tenacity` + GCS Raw (`0` DLQ). |
| `atletas_cadastro_v1` / `atletas_cadastro_v2` | Recorte de elenco principal (`20`/clube RJ) | `80` atletas v1 → `80` atletas v2 (`88` versões SCD2) | Alimenta `dbt snapshot` SCD Type 2 (4 renovações + 4 transferências simuladas de atletas de linha). |
| `statsbomb_eventos` | **Dataset Oficial — Estudo Técnico** (`StatsBomb Open Data`, Copa 2022) | `5` partidas · `21.040` eventos (`xG`, `x/y`) | JSONs brutos salvos em GCS Raw + achatamento `.get()` até `gold.fct_scouting_xg` (`0` DLQ); mantido fora do Hub Streamlit por ser dataset proxy da Copa 2022 (preservando o painel 100% fiel aos 4 grandes do RJ em 2026). |
| `telemetria_partidas` | Proprietário ancorado aos jogos reais do RJ | `822` válidas (`737` pós-`QUALIFY`/`MERGE`) + **`12` DLQ** (`1,44%`) | Duplicatas deduplicadas por `QUALIFY` + `MERGE`; drill `distancia_metros -> dist_m` bloqueado `fail_fast`. |
| `bilheteria_eventos` | **Streaming Real** (`Pub/Sub` → **Dataflow** + Worker — 5 clássicos RJ) | `350` recebidas → **`336` BQ (`+96` via Dataflow) + `14` DLQ** (`10` GCS + `4` Pub/Sub DLT) | Preservação **At-Least-Once** + job Dataflow `matchday-ticket-streaming-rj` (`2026-12-26_04_58_17-5698873720843262234`) drenado após validação. |
| `socio_torcedor_crm` / `atletas_historico_medico` | Proprietário ancorado aos 4 grandes do RJ | `500` sócios RJ + `726` avaliações médicas | Policy Tags LGPD (`PII_CPF`, `PII_EMAIL`, `MEDICO_RESTRITO`) + tabela mascarada. |
| `raw_cdc.public_faturas_socio_torcedor` & `public_receitas_patrocinio_licenciamento` | **CDC Relacional Ao Vivo** (`Cloud SQL PostgreSQL 16` → **Datastream WAL `pgoutput`**) | `1.545` faturas (`1.500` backfill + `50 INSERT` - `5 DELETE` + `50 UPDATE`) + `48` parcelas comerciais (`44` liquidadas) | Replicação contínua (~60s) em modo **BigQuery Merge** (`UPSERT` + `DELETE` físicos) com `100,00%` de paridade contábil PostgreSQL ↔ Gold (`diff = R$ 0,00`). |

> **Funil de Volumetria Esportiva (`145 → 80 → 46` atletas e `737 → 646` registros):** dos `145` atletas retornados pela API (elencos completos, incluindo reservas/sub-20), `80` (`20`/clube) compõem o elenco principal versionado em SCD Type 2 (`gold.dim_atleta`, `88` versões). Na `gold.fct_desempenho_partidas`, o `INNER JOIN` temporal com `dim_atleta` retém exatamente **`646` registros de `46` atletas ativos dos 4 grandes do RJ** (filtrando registros fora do elenco principal versionado), e **100% desses `46` atletas** recebem score semanal em `gold.fct_previsao_risco_lesao`.

### Auditoria Contábil & CDC — Fluxo de Caixa Consolidado (`gold.fct_fluxo_caixa_clubes_rj`)

Prova real de paridade ao centavo entre o banco transacional **Cloud SQL PostgreSQL 16** (`erp_financeiro`) e o BigQuery após execução ao vivo de `+50 INSERT`, `40 UPDATE (PENDENTE → PAGO)`, `10 UPDATE (PAGO → ESTORNADO)`, `5 DELETE` físicos nas faturas e `4 UPDATE (PREVISTO → LIQUIDADO)` em patrocínios/licenciamento (`diff_balanco_socio = R$ 0,00` e `diff_balanco_total = R$ 0,00` nos 4 clubes):

| Clube RJ | Patrocínio & TV (CDC) | Sócio Liquidado (CDC) | Bilheteria (Pub/Sub)* | Receita Realizada Consolidada** | Inadimplência (`ATRASADO`) | A Receber (`PENDENTE`) | Estornos (`ESTORNADO`) | Faturas CDC (`Pagas / Total`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **CR Flamengo** | R\$ 72.600.000,00 | R\$ 48.672,00 | R\$ 0,00* | **R\$ 72.648.672,00** | R\$ 4.206,50 (`7,35%`) | R\$ 2.448,00 | R\$ 1.918,40 | `380 / 451` |
| **Botafogo FR** | R\$ 44.850.000,00 | R\$ 38.328,20 | R\$ 2.865,00 | **R\$ 44.891.193,20** | R\$ 4.596,30 (`9,78%`) | R\$ 1.818,20 | R\$ 2.238,30 | `318 / 390` |
| **Fluminense FC** | R\$ 41.250.000,00 | R\$ 37.408,60 | R\$ 2.359,00 | **R\$ 41.289.767,60** | R\$ 2.457,70 (`5,39%`) | R\$ 3.657,10 | R\$ 2.077,60 | `314 / 390` |
| **CR Vasco da Gama** | R\$ 35.600.000,00 | R\$ 32.202,90 | R\$ 3.558,00 | **R\$ 35.635.760,90** | R\$ 2.218,20 (`6,00%`) | R\$ 729,10 | R\$ 1.818,40 | `271 / 314` |
| **TOTAL RJ (4 Grandes)** | **R\$ 194.300.000,00** | **R\$ 156.611,70** | **R\$ 8.782,00** | **R\$ 194.465.393,70** | **R\$ 13.478,70 (`113` fat.)** | **R\$ 8.652,40 (`76` fat.)** | **R\$ 8.052,70 (`73` fat.)** | **`1.283 / 1.545`** |

> **Notas de Escala e Terminologia Contábil:**
> - **\*Bilheteria por mandante:** atribuída ao clube mandante do clássico; nos 5 clássicos iniciais ingeridos no streaming (`Botafogo` 1×, `Vasco` 2×, `Fluminense` 2×), o Flamengo atuou como visitante.
> - **\*\*Escala amostral & nomenclatura:** `Patrocínio & TV` usa valores comerciais em escala anual real de clubes Série A, enquanto `Sócio-Torcedor` (`500` sócios) e `Bilheteria Matchday` (`336` eventos de streaming) são **amostras sintéticas proporcionais** ao lab de CDC/streaming (não a receita real de estádio). O campo SQL `receita_liquida_realizada_brl` representa a **Receita Realizada** já descontada de inadimplência/estornos — sem deduções de impostos ou despesas operacionais.

### Auditoria Histórica SCD Type 2 (`gold.dim_atleta` + `gold.fct_desempenho_partidas`)

Goleiros titulares (`Fábio`, `Agustín Rossi`, `Léo Jardim`) preservados 100% em seus clubes reais; `dbt snapshot` (`80 -> 88` linhas) registrou **4 renovações contratuais** e **4 transferências simuladas de atletas de linha** preservando jogos do 1º e 2º semestres via Surrogate Key (`sk_atleta`):

| Atleta (Posição) | 1º Semestre (`ATIVO`, `is_current=false`) | 2º Semestre (`is_current=true`) | Tipo de Evento SCD2 |
| :--- | :--- | :--- | :--- |
| Ayrton Lucas (`Defence`) | CR Flamengo (`7` jogos) | CR Flamengo (`9` jogos) | `RENOVADO_FAIXA_A` (+20%) |
| Carlos Cuesta (`Defence`) | CR Vasco da Gama (`9` jogos) | CR Vasco da Gama (`7` jogos) | `RENOVADO_FAIXA_A` (+20%) |
| Samuel Xavier (`Defence`) | Fluminense FC (`9` jogos) | Fluminense FC (`9` jogos) | `RENOVADO_FAIXA_A` (+20%) |
| Vitinho (`Defence`) | Botafogo FR (`8` jogos) | Botafogo FR (`8` jogos) | `RENOVADO_FAIXA_A` (+20%) |
| Emerson Royal (`Defence`) | CR Flamengo (`7` jogos) | CR Vasco da Gama (`9` jogos) | `TRANSFERENCIA_SIMULADA_SCD2` |
| Igor Rabello (`Defence`) | Fluminense FC (`9` jogos) | CR Flamengo (`9` jogos) | `TRANSFERENCIA_SIMULADA_SCD2` |
| José Rodríguez (`Defence`) | CR Vasco da Gama (`9` jogos) | Botafogo FR (`7` jogos) | `TRANSFERENCIA_SIMULADA_SCD2` |
| Marçal (`Defence`) | Botafogo FR (`8` jogos) | CR Flamengo (`8` jogos) | `TRANSFERENCIA_SIMULADA_SCD2` |

### MLOps Serverless — Comparativo de Modelos & Shapley (Holdout Cronológico 20%, Zero Leakage)

| Modelo | Registry | Recall | Precision | F1-Score | ROC-AUC | Online Endpoints |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| `baseline_logistic_reg` (`LOGISTIC_REG`) | BigQuery ML | **0.7941** | 0.2967 | 0.4320 | **0.4696** | `0` |
| `xgb_champion_vertex` (`BOOSTED_TREE_CLASSIFIER`) | **Vertex AI Model Registry (`@champion`)** | 0.6765 | **0.3286** | **0.4423** | 0.4336 | **`0`** |

- **Explicabilidade (`ML.EXPLAIN_PREDICT` → `gold.fct_previsao_risco_lesao`):** `46` atletas avaliados na rodada semanal (incluindo jogos recentes com target `NULL` graças ao desacoplamento `ml.features_base_atleta_partida → ml.input_inferencia_semanal`; `2` `ALTO`, `42` `MODERADO`, `2` `BAIXO`):
  - **Botafogo FR — Mateo Ponte:** `70,5% risco` | Shapley: `nivel_fadiga_ck (+0.309)`, `lesoes_previas_sem_leakage (+0.104)`
  - **CR Flamengo — Léo Pereira:** `70,5% risco` | Shapley: `nivel_fadiga_ck (+0.290)`, `lesoes_previas_sem_leakage (+0.105)`

> **Nota de Honestidade Técnica (ROC-AUC < 0,50 & Critério de Promoção):** os números acima são reportados sem maquiagem sobre um holdout cronológico reduzido (`~100` linhas / `~34` casos positivos) gerado a partir de biomarcadores sintéticos de baixa separabilidade linear — por isso o `ROC-AUC < 0,50`. Em medicina esportiva real, **Recall** pesa mais que Precision (deixar passar uma lesão custa mais caro que um falso alerta), cenário em que o `baseline_logistic_reg` superou em Recall (`0.7941`) e ROC-AUC (`0.4696`). O `xgb_champion_vertex` foi promovido a `@champion` no Vertex AI pelo melhor `F1-Score` (`0.4423`) com o objetivo de validar ponta a ponta o ciclo **XGBoost → Vertex AI Model Registry → `ML.EXPLAIN_PREDICT` (Shapley)** sem data leakage e com `0` endpoints ociosos; com dados fisiológicos reais de um clube, o pipeline já permite reavaliar e trocar o campeão por Recall sem alterar a arquitetura.

### Orquestração (Cloud Workflows + Cloud Composer 3), Data Apps & FinOps Auditado

- **Data Apps em Produção no Cloud Run (`min_instance_count = 0`, R\$ 0,00 ocioso):**
  - **Streamlit Dashboard:** `https://matchday-dashboard-dzqqlz2p4a-uc.a.run.app` (`HTTP 200`) — *em `dev` liberado via `allUsers` (consumindo apenas Gold + tabela mascarada LGPD) para demonstração imediata e custo zero de Load Balancer; em `prod` protegido por **IAP (Identity-Aware Proxy)** sem acesso público (`var.environment == "dev"` em `serving_apps.tf`).*
  - **FastAPI Swagger (Firestore Native):** `https://matchday-club-api-dzqqlz2p4a-uc.a.run.app/docs` (`HTTP 200`)
- **Cloud Composer 3 (`composer-3-airflow-2.11.1`) validado ao vivo (`manual__2026-12-26T15:49:03+00:00`):**
  - DAG `matchday_composer_gcp_native`: **`4/4 tasks success`** (`execute_cloud_run_batch_ingestion` → `run_workflow_daily_etl_audit` → `run_workflow_weekly_injury_mlops` → `verify_gold_injury_predictions_slo`) em **`2m13s`** — destruído após validação por disciplina FinOps.
- **Cloud Workflows executados ao vivo (`us-central1` — gates leves de auditoria & orquestração):**
  - `matchday-daily-etl` (`1,52s`): `SUCCEEDED` · `status: HEALTHY` (gate de auditoria pós-ingestão verificando volumetria e integridade de `140` partidas RJ, `88` versões SCD2, `646` registros de desempenho e `30` setores matchday; a carga pesada roda no Cloud Run Job `matchday-batch-ingestion` e no `dbt`).
  - `matchday-weekly-injury-mlops` (`2,36s`): `SUCCEEDED` · `online_endpoints_active: 0` (gate semanal de verificação de SLO/alertas pós-inferência batch `46` avaliados / `2` ALTO; o treino/inferência BQML roda via `mlops/serving/run_mlops_pipeline.py`).
- **Consumo BigQuery auditado em 30 dias (`gold.vw_bq_finops_jobs`, excluindo `SCRIPT` pai para evitar dupla contagem):** `453` statements executados = **`43,38 GiB`** em `total_bytes_billed` (`US$ 0,26` na estimativa equivalente à tarifa padrão de queries de `US$ 6,25/TiB`), separados em:
  - **Queries SQL / `dbt` / Dashboard / CDC (`451` statements):** apenas **`3,09 GiB`** (**~7 MiB/query** em média, incluindo *cache hits* e DDLs a `0 B`) — **R\$ 0,00** dentro do Free Tier permanente de `1 TiB/mês`.
  - **Treino BigQuery ML (`2` jobs `CREATE_MODEL` — `LOGISTIC_REG` + `BOOSTED_TREE_CLASSIFIER`):** **`40,29 GiB`** (SKU de treino BQML com cota/tarifa própria — `10 GiB/mês` de Free Tier + excedente coberto pelos créditos promocionais em `dev`).
- **Recursos ociosos 24/7 (pós-limpeza das stacks efêmeras Composer e CDC):** `0` Vertex AI Endpoints, `0` Cloud Run com `min-instances > 0`, `0` Dataflow ativos, `0` Composer/GKE, `0` Cloud SQL ativos e `2/2` Cloud Schedulers em estado `PAUSED` em dev.

### Evidências Visuais em Nuvem (Cloud Run, BigQuery Gold, Vertex AI, CDC & Composer 3)

#### Matchday Intelligence Hub (Streamlit no Cloud Run — 4 Abas 100% Clubes RJ 2026)

<table>
  <tr>
    <td width="50%" valign="top">
      <strong>1. Brasileirão 2026 - Clubes RJ &amp; SCD Type 2</strong><br/>
      <img src="docs/assets/hub_BR.png" alt="Matchday Intelligence Hub — Brasileirão 2026 e SCD Type 2" width="100%"/><br/>
      <sub>Classificação real via <code>football-data.org</code> e auditoria histórica SCD2 preservando jogos por <code>sk_atleta</code>.</sub>
    </td>
    <td width="50%" valign="top">
      <strong>2. Risco de Lesão Semanal (Vertex AI &amp; Shapley)</strong><br/>
      <img src="docs/assets/hub_lesao.png" alt="Matchday Intelligence Hub — Risco de Lesão Vertex AI e Shapley" width="100%"/><br/>
      <sub>ACWR × probabilidade de lesão, comparativo Baseline vs. XGBoost (<code>@champion</code>, 0 endpoints) e fatores Shapley individuais.</sub>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <strong>3. Matchday Streaming, Sócio-Torcedor &amp; LGPD</strong><br/>
      <img src="docs/assets/hub_matchday.png" alt="Matchday Intelligence Hub — Matchday Streaming e LGPD" width="100%"/><br/>
      <sub>Bilheteria Pub/Sub + Dataflow por clássico, MRR em risco de churn e prova LGPD (<code>SHA-256</code> + máscara em <code>vw_socio_torcedor_masked</code>).</sub>
    </td>
    <td width="50%" valign="top">
      <strong>4. Financeiro &amp; CDC (Cloud SQL → Datastream → Gold)</strong><br/>
      <img src="docs/assets/hub_financeiro.png" alt="Matchday Intelligence Hub — Financeiro e CDC Datastream" width="100%"/><br/>
      <sub>Fluxo de caixa consolidado (R&#36; 194,47M), inadimplência real (R&#36; 13.478,70), estornos e 1.545 faturas sincronizadas via WAL Merge.</sub>
    </td>
  </tr>
</table>

#### API REST Serverless (FastAPI + Firestore Native) & Orquestração Cloud Composer 3

<table>
  <tr>
    <td width="50%" valign="top">
      <strong>Matchday Club API — Swagger UI (Cloud Run + Firestore)</strong><br/>
      <img src="docs/assets/API_matchday.png" alt="Matchday Club API FastAPI Swagger no Cloud Run" width="100%"/><br/>
      <sub>Leitura OLTP em milissegundos no Firestore Native desacoplando o App Mobile das consultas OLAP do BigQuery.</sub>
    </td>
    <td width="50%" valign="top">
      <strong>Cloud Composer 3 — DAG <code>matchday_composer_gcp_native</code> (4/4 Success)</strong><br/>
      <img src="docs/assets/composer_matchday.png" alt="Cloud Composer 3 DAG matchday_composer_gcp_native" width="100%"/><br/>
      <sub>Orquestração nativa GCP (<code>CloudRunExecuteJobOperator</code> → <code>WorkflowsCreateExecutionOperator</code> → <code>BigQueryCheckOperator</code>) em <code>2m13s</code>.</sub>
    </td>
  </tr>
</table>

---

## 4. Segurança, Governança LGPD & Qualidade Validada

- **IAM & Segredos:** 5 Service Accounts segregadas (`ingestion`, `transform`, `mlops`, `apps`, `workflows`) com **0 chaves JSON estáticas**; API Key armazenada exclusivamente no Secret Manager (`football-data-api-key`).
- **LGPD:** 3 Policy Tags no Data Catalog (`PII_CPF`, `PII_EMAIL`, `MEDICO_RESTRITO`) persistidas no BigQuery + defesa em profundidade via tabela materializada `gold.vw_socio_torcedor_masked` (`TO_HEX(SHA256(cpf))` e máscara de e-mail), comprovada ao vivo pelo bloqueio `403 Access Denied` contra `sa-matchday-apps` na leitura de PII bruto.
- **Qualidade Automatizada:**
  - `dbt build`: **`24` modelos + `55` data tests + `2` unit tests + `3` testes singulares** (`0` erros, `0` avisos)
  - `make dbt-backfill-drill`: **`PASS=8 WARN=0 ERROR=0`** (prova de idempotência 2× com `0` duplicatas)
  - `pytest tests/ -v`: **`21/21 passed`** (`contracts`, `ingestion`, `cdc`, `mlops`, `api`, `orchestration`) + `ruff` limpo (`40` arquivos) + `terraform validate` OK.

---

## 5. Estrutura do Repositório

| Diretório | Responsabilidade |
| :--- | :--- |
| `infra/terraform/` | IaC completo: 20 APIs GCP, 5 SAs Least Privilege + Service Agent Datastream, 3 buckets GCS (UBLA + Lifecycle), Pub/Sub + DLT, 5 datasets BQ (`raw`, `raw_cdc`, `silver`, `gold`, `ml`), Policy Tags LGPD/DDM, Cloud SQL PostgreSQL 16 + Datastream CDC (atrás do toggle FinOps `enable_cdc_stack`), Firestore Native, Secret Manager, Artifact Registry, Cloud Run (Job + 2 Services), 2 Cloud Workflows + 2 Cloud Schedulers e Billing Budget Alert. |
| `contracts/` | Data Contracts declarativos YAML (`football_data_matches`, `statsbomb_events`, `telemetria_partidas`, `bilheteria_eventos`) + engine Pydantic com roteamento DLQ e bloqueio *fail-fast* de Schema Drift. |
| `ingestion/` | Ingestão batch (`football-data.org` BSA, `StatsBomb Open Data`, simulador ancorado aos 4 grandes do RJ + `Dockerfile` Cloud Run Job), streaming Matchday (produtor Pub/Sub, worker At-Least-Once e pipeline Apache Beam / Dataflow) e **CDC relacional** (`ingestion/cdc/`: DDL de replicação lógica PostgreSQL 16 `pgoutput` + simulador OLTP de faturas e patrocínios). |
| `warehouse/` | Projeto `dbt-bigquery`: `staging` (`QUALIFY` + `MERGE` incremental + `stg_cdc_*` + 2 unit tests), `snapshots` (`dim_atleta_snapshot` SCD Type 2), `intermediate` (`LAG()` / `WINDOW` / ACWR), `marts` (Esportivo, Negócios LGPD, Fluxo de Caixa Consolidado CDC e FinOps `INFORMATION_SCHEMA`) e testes singulares. |
| `mlops/` | Scripts SQL BigQuery ML (`01_build_features`, `02_train_and_register_models`, `03_evaluate_and_batch_predict`), orquestrador Python (`--skip-train`) e notificador automático de atletas em risco ALTO (`risk_alert_notifier.py`). |
| `apps/` | `apps/api/` (FastAPI + sync BigQuery Gold → Firestore Native + `Dockerfile`) e `apps/dashboard/` (Streamlit *Matchday Intelligence Hub* + `Dockerfile`). |
| `orchestration/` | Cloud Workflows YAML (`daily_matchday_etl.yaml`, `weekly_injury_mlops.yaml`) e Apache Airflow local (`docker-compose.yml` + DAG `matchday_e2e_dag.py`). |
| `observability/` | Runbook operacional de triagem em 5 minutos (`runbook.md`) e 2 RCAs reais documentados (`rca_01_schema_drift_scouting.md`, `rca_02_matchday_spike_dlq.md`). |
| `.github/workflows/` | Pipeline CI (`ci.yml`: Ruff, Pytest, SQLFluff/dbt, Terraform) e CD (`cd.yml`: deploy `dev` keyless via WIF + aprovação manual para `prod`). |
| `docs/` | Arquitetura + 6 ADRs + Matriz IAM (`architecture.md`) e guia didático de Vertex AI & MLOps (`mlops_vertex_walkthrough.md`). |
| `tests/` | Suíte de `21` testes unitários offline (`test_contracts`, `test_ingestion`, `test_cdc`, `test_mlops`, `test_api`, `test_orchestration`). |

---

## 6. Como Reproduzir Localmente e na GCP

```bash
# 1. Preparar ambiente Python 3.12 (uv) e validar qualidade offline
make setup
make lint && make test

# 2. Provisionar infraestrutura GCP (Terraform)
# Copie infra/terraform/terraform.tfvars.example -> infra/terraform/terraform.tfvars e preencha seus dados
make tf-init && make tf-validate && make tf-apply

# 3. Salvar a API Key gratuita da football-data.org no Secret Manager (sem expor no terminal/Git)
make secret-set-football-data

# 4. Executar ingestão batch real (4 Grandes RJ + StatsBomb) + drill de Schema Drift + streaming Pub/Sub
make ingest-batch-drift
make ingest-streaming-demo

# 5. Rodar ELT dbt-bigquery (SCD Type 2 v1->v2, 60 testes [55 data + 2 unit + 3 singulares] e prova de backfill idempotente 2x)
make dbt-build-scd2
make dbt-backfill-drill

# 6. Executar MLOps Serverless (BigQuery ML -> Vertex AI Model Registry @champion + Shapley + Alertas)
make mlops-run      # Treino completo + registro Vertex AI + inferência + alertas
make mlops-predict  # Apenas inferência batch semanal (sem retreinar)

# 7. Sincronizar Gold -> Firestore Native e subir FastAPI / Streamlit localmente
make sync-firestore
make run-api        # Swagger interativo em http://127.0.0.1:8000/docs
make run-dashboard  # Painel em http://127.0.0.1:8501

# 8. Executar orquestração serverless na GCP (Cloud Workflows) ou Airflow local (Docker)
make wf-run-daily
make wf-run-mlops
make airflow-up

# 9. (Opcional — Lab CDC Efêmero) Subir Cloud SQL PostgreSQL 16 + Datastream, simular OLTP e desligar
# terraform apply -var="enable_cdc_stack=true" -var="cdc_admin_cidr=<SEU_IP>/32"
make cdc-init-seed PG_HOST=<IP_CLOUDSQL>
# terraform apply -var="enable_cdc_stack=true" -var="enable_datastream_stream=true" -var="cdc_admin_cidr=<SEU_IP>/32"
make cdc-events PG_HOST=<IP_CLOUDSQL>
make tf-cdc-off   # Destrói Cloud SQL + Datastream mantendo raw_cdc e gold no BigQuery a R$ 0,00/h
```

---

## 7. Documentação Complementar, Runbook & RCAs

- [docs/architecture.md](docs/architecture.md) — Diagrama, 6 ADRs de trade-offs técnicos e matriz IAM de Privilégio Mínimo.
- [docs/mlops_vertex_walkthrough.md](docs/mlops_vertex_walkthrough.md) — Guia didático de BigQuery ML, Vertex AI Model Registry, Shapley e FinOps.
- [observability/runbook.md](observability/runbook.md) — Protocolo de triagem e remediação em 5 minutos para dias de jogo.
- [observability/rcas/rca_01_schema_drift_scouting.md](observability/rcas/rca_01_schema_drift_scouting.md) — Bloqueio preventivo *fail-fast* de quebra de contrato (`distancia_metros -> dist_m`) antes da Gold.
- [observability/rcas/rca_02_matchday_spike_dlq.md](observability/rcas/rca_02_matchday_spike_dlq.md) — Preservação **At-Least-Once** no Pub/Sub (250 mensagens sem perda) e isolamento de 10 eventos corrompidos na DLQ.
