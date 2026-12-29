# Arquitetura & ADRs — Matchday Data Platform (GCP)

## 1. Visão Arquitetural End-to-End

A **Matchday Data Platform** unifica a **Frente Esportiva** (Performance, Scouting xG, SCD Type 2 de contratos/transferências e Risco de Lesão no Vertex AI) e a **Frente de Negócios & Financeiro** (Bilheteria Matchday em tempo real, ERP Financeiro OLTP via CDC Cloud SQL PostgreSQL 16 + Datastream, Sócio-Torcedor sob LGPD e Data Apps de baixa latência) para os **4 grandes clubes do Rio de Janeiro** (Flamengo, Vasco, Fluminense e Botafogo).

```mermaid
flowchart LR
  subgraph Sources["Fontes (Reais + OLTP + Proprietarias RJ)"]
    FD["football-data.org API v4\n(Brasileirao BSA Real)"]
    SB["StatsBomb Open Data\n(21k Eventos Reais / xG)"]
    CLUB["Telemetria GPS, Medico\n& Socio-Torcedor (RJ Big 4)"]
    TKT["Bilheteria & Catraca\n(Classicos RJ Streaming)"]
    ERP["Cloud SQL PostgreSQL 16\n(ERP Financeiro OLTP / WAL)"]
  end

  subgraph Ingestion["Ingestao, Contratos & CDC"]
    CRJ["Batch Python + Pydantic\n(Schema Drift Fail-Fast)"]
    GCS_RAW["GCS Raw / Landing\n(Lifecycle 30d/90d)"]
    GCS_DLQ["GCS DLQ\n(Quarentena & Auditoria)"]
    PS["Pub/Sub + Dead-Letter Topic"]
    BEAM["Pub/Sub Worker /\nDataflow Apache Beam"]
    DS["Google Cloud Datastream\n(CDC pgoutput / Merge 60s)"]
  end

  subgraph Warehouse["BigQuery Medallion + dbt + Governanca"]
    RAW["BQ raw (10 tabelas)\n+ raw_cdc (2 tabelas CDC)"]
    SLV["BQ silver (QUALIFY + MERGE +\nCDC Silver + dbt snapshot SCD2)"]
    GLD["BQ gold (Star Schema + Fluxo\nCaixa RJ + Policy Tags LGPD)"]
  end

  subgraph MLOps["MLOps Serverless (0 Endpoints 24/7)"]
    FEAT["BQ ml (Features D+0\nLAG anti-leakage)"]
    BQML["BigQuery ML\n(Baseline vs XGBoost)"]
    VAI["Vertex AI Model Registry\n(matchday-injury-risk-model @champion)"]
    ALERT["Notificador Risco ALTO\n(Webhook / GCS Auditoria)"]
  end

  subgraph Serving["Data Apps & Orquestracao"]
    FS["Firestore Native\n(Serving OLTP em ms)"]
    API["FastAPI (Cloud Run)\n(App Oficial do Clube)"]
    ST["Streamlit (Cloud Run · IAP em Prod)\n(Comissao Tecnica & Diretoria)"]
    WF["Cloud Workflows + Scheduler\n(+ Airflow Local Docker)"]
  end

  FD --> CRJ
  SB --> CRJ
  CLUB --> CRJ
  CRJ -->|"Valido"| GCS_RAW --> RAW
  CRJ -->|"Invalido / Drift"| GCS_DLQ
  TKT --> PS --> BEAM --> RAW
  BEAM -->|"Invalido"| GCS_DLQ
  ERP -->|"WAL pgoutput"| DS -->|"UPSERT + DELETE"| RAW

  RAW -->|"dbt-bigquery"| SLV -->|"dbt-bigquery"| GLD
  GLD --> FEAT --> BQML --> VAI
  VAI -->|"ML.EXPLAIN_PREDICT Batch"| GLD --> ALERT
  GLD -->|"Sync Pos-Jogo"| FS --> API
  GLD -->|"st.cache_data(3600)"| ST
  WF -.->|"Orquestracao Serverless"| GLD
```

---

## 2. Architecture Decision Records (ADRs)

### ADR-01: Fontes Oficiais (`football-data.org` + `StatsBomb`) em vez de Scraping do Sofascore
- **Contexto:** Dados de futebol ao vivo são frequentemente buscados via scraping não oficial (ex.: Sofascore).
- **Decisão:** Adotar a API REST oficial `football-data.org` (v4, Brasileirão `BSA`) e o dataset aberto oficial `StatsBomb Open Data` (Copa 2022 como estudo técnico de ingestão/achatamento de JSONs aninhados de event data até `gold.fct_scouting_xg`), complementados por geradores ancorados nos clubes/jogos reais do RJ para dados proprietários (GPS, médico, bilheteria, CPF de sócio e ERP financeiro).
- **Justificativa:** Sofascore não oferece API pública e protege endpoints internos com Cloudflare/TLS fingerprinting, bloqueando IPs GCP (`403 Forbidden`) e violando termos de uso. Fontes oficiais garantem estabilidade e contrato claro; além disso, **decidimos deliberadamente não expor a aba de Scouting (Copa 2022) no Matchday Intelligence Hub (Streamlit)**, mantendo o painel executivo 100% coerente com os 4 grandes do RJ em 2026 enquanto preservamos o estudo completo de event data no Warehouse (`raw → silver → gold.fct_scouting_xg`).

### ADR-02: Persistência Obrigatória no GCS Raw antes do BigQuery + Data Contracts Fail-Fast
- **Contexto:** APIs externas possuem limites de taxa (`429 Too Many Requests`, comprovado durante o desenvolvimento no GitHub/StatsBomb) e podem renomear colunas sem aviso (*schema drift*).
- **Decisão:** Todo payload bruto é persistido no bucket `raw` (com lifecycle FinOps `30d Nearline -> 90d Delete`) e validado por contratos YAML + Pydantic antes do carregamento no BigQuery.
- **Resultado:** Reprocessamentos não dependem de bater novamente na API externa (`--skip-statsbomb`), registros pontuais quebrados vão para o bucket `dlq` e quebras estruturais (`distancia_metros -> dist_m`) abortam *fail-fast* antes de contaminar a camada Gold.

### ADR-03: Cloud Workflows Serverless vs. Cloud Composer 3 (Airflow Gerenciado)
- **Contexto:** Cargas diárias (03h) e inferência semanal de ML (segunda-feira 06h) não justificam manter um ambiente de Cloud Composer ligado 24/7 em projetos enxutos.
- **Decisão:** Manter **Cloud Workflows + Cloud Scheduler** na GCP como camada serverless permanente (custo de centavos por execução) e **validar uma DAG nativa GCP (`matchday_composer_gcp_native`) em Cloud Composer 3 (`composer-3-airflow-2.11.1`)** orquestrando o Cloud Run Job + Cloud Workflows via operadores oficiais (`CloudRunExecuteJobOperator`, `WorkflowsCreateExecutionOperator`, `BigQueryCheckOperator`) — destruindo o ambiente Composer após a validação por disciplina FinOps, mantendo a compatibilidade também via Docker local (`orchestration/airflow/`).

### ADR-04: BigQuery ML + Vertex AI Model Registry (Batch Semanal, 0 Online Endpoints 24/7)
- **Contexto:** A comissão técnica consome o radar de risco de lesão semanalmente antes dos treinos; não há requisito de inferência em milissegundos 24/7.
- **Decisão:** Treinar Baseline (`LOGISTIC_REG`) vs. `BOOSTED_TREE_CLASSIFIER` regularizado diretamente no BigQuery ML com split cronológico (`SEQ`), eliminar data leakage via `LAG()`, registrar o campeão nativamente no **Vertex AI Model Registry (`matchday-injury-risk-model`)** e executar `ML.EXPLAIN_PREDICT` (Shapley) em lote gravando em `gold.fct_previsao_risco_lesao`.
- **Justificativa & Honestidade Técnica:** Zero movimentação de dados, governança centralizada no Vertex AI, explicabilidade clínica para o departamento médico e **R\$ 0,00 de custo ocioso de endpoints**. Sobre o dataset sintético pequeno (`~34` positivos no holdout), o `ROC-AUC < 0,50` é exposto sem maquiagem (com `baseline_logistic_reg` vencendo em Recall `0.7941`, métrica prioritária em medicina esportiva, e o XGBoost promovido por `F1` para validar o ciclo completo com Shapley no Vertex AI).

### ADR-05: Serving Layer OLTP no Firestore Native para a FastAPI + Cache no Streamlit (IAP em Prod)
- **Contexto:** O BigQuery é um motor analítico (OLAP), com latência de 1–2s e cobrança por volume escaneado — inadequado para atender milhares de torcedores simultâneos em um App Mobile. Além disso, Policy Tags no BigQuery propagam através de views lógicas, bloqueando leituras sem `Fine-Grained Reader`.
- **Decisão:** Materializar visões da Gold em coleções chave-valor no **Firestore Native** (`sync_bq_to_firestore.py`) para a **FastAPI** ler em milissegundos; no **Streamlit**, aplicar `@st.cache_data(ttl=3600)` lendo exclusivamente da Gold e da projeção mascarada `gold.vw_socio_torcedor_masked` (materializada como `TABLE` física no `dbt` para quebrar propagação de Policy Tags mantendo `gold.dim_socio_torcedor` bloqueada com `403`). Em `dev`, o Streamlit usa `allUsers` (R\$ 0,00 ocioso, sem Load Balancer); em `prod`, fica atrás de **IAP (Identity-Aware Proxy)** sem invocação pública.

### ADR-06: CDC Serverless via Cloud SQL PostgreSQL 16 + Google Cloud Datastream (Modo Merge) & Toggle FinOps
- **Contexto:** Um ERP financeiro de clube registra continuamente emissões, liquidações (`PENDENTE → PAGO`), chargebacks (`ESTORNADO`) e cancelamentos (`DELETE`) de faturas de sócios e contratos comerciais. Extrações `SELECT *` periódicas sobrecarregam o banco transacional e perdem exclusões físicas.
- **Decisão:** Habilitar *Logical Decoding* (`cloudsql.logical_decoding=on`, `pgoutput`, publication + slot lógico) no Cloud SQL PostgreSQL 16 (`edition=ENTERPRISE`, `db-custom-1-3840`) e replicar via **Google Cloud Datastream** (`data_freshness=60s`, modo **BigQuery Merge** por chave primária) para o dataset permanente `raw_cdc`, consolidando com a bilheteria streaming em `gold.fct_fluxo_caixa_clubes_rj` (separando rigorosamente `inadimplencia_socio_brl` = `ATRASADO` de `a_receber_pendente_brl` = `PENDENTE`).
- **Disciplina FinOps:** Instância Cloud SQL e Datastream ficam isolados atrás das variáveis Terraform `enable_cdc_stack` e `enable_datastream_stream` (padrão `false`), enquanto o dataset `raw_cdc` permanece fora do toggle — permitindo provar CDC ao vivo (`INSERT`/`UPDATE`/`DELETE`) e desligar os recursos cobrados por hora mantendo 100% da camada Gold e dos Data Apps operacionais a **R\$ 0,00/h**.

---

## 3. Matriz IAM — Privilégio Mínimo (Zero Chaves JSON Estáticas)

| Service Account | Escopo de Permissão | O que NÃO pode fazer |
| :--- | :--- | :--- |
| `sa-matchday-ingestion` | `storage.objectUser` (`raw`/`dlq`), `bigquery.dataEditor` (`raw`), `pubsub.publisher/subscriber`, `secretmanager.secretAccessor` (`football-data-api-key`) | Não altera `silver`/`gold`/`ml`; não lê `alert-webhook-url`. |
| `sa-matchday-transform` | `bigquery.dataViewer` (`raw`/`raw_cdc`), `bigquery.dataEditor` (`silver`/`gold`), `datacatalog.categoryFineGrainedReader` | Não publica no Pub/Sub; não acessa Secret Manager nem Cloud SQL. |
| `sa-matchday-mlops` | `bigquery.dataViewer` (`gold`), `bigquery.dataEditor` (`ml`), `aiplatform.user`, `secretmanager.secretAccessor` (`alert-webhook-url`) | Não altera `raw`/`silver`; não acessa chaves de APIs de ingestão. |
| `sa-matchday-apps` | `bigquery.dataViewer` (`gold`/`ml`), `bigquery.jobUser`, `bigquery.resourceViewer` (FinOps `INFORMATION_SCHEMA`), `datastore.user` (Firestore) | Somente leitura na Gold/ML; **sem** acesso a `raw`, `raw_cdc` ou `silver`; **sem** `Fine-Grained Reader` (bloqueada com `403` ao tentar ler PII bruto de `dim_socio_torcedor`); nunca escreve no BigQuery. |
| `sa-matchday-workflows` | `bigquery.jobUser`, `bigquery.dataEditor` (`gold`), `bigquery.dataViewer` (`ml`), `workflows.invoker`, `logging.logWriter` | Não acessa segredos de API externa nem buckets `raw`. |
| `gcp-sa-datastream` *(Service Agent)* | `bigquery.jobUser` (projeto), `bigquery.dataEditor` (`raw_cdc` apenas) — ativo somente quando `enable_cdc_stack=true` | Não acessa `raw`, `silver`, `gold`, `ml`, GCS nem Secret Manager. |
