# Arquitetura & ADRs — Matchday Data Platform (GCP)

## 1. Visão Arquitetural End-to-End

A **Matchday Data Platform** unifica a **Frente Esportiva** (Performance, Scouting xG, SCD Type 2 de contratos/transferências e Risco de Lesão no Vertex AI) e a **Frente de Negócios** (Bilheteria Matchday em tempo real, Sócio-Torcedor sob LGPD e Data Apps de baixa latência) para os **4 grandes clubes do Rio de Janeiro** (Flamengo, Vasco, Fluminense e Botafogo).

```mermaid
flowchart LR
  subgraph Sources["Fontes (Reais + Proprietarias RJ)"]
    FD["football-data.org API v4\n(Brasileirao BSA Real)"]
    SB["StatsBomb Open Data\n(21k Eventos Reais / xG)"]
    CLUB["Telemetria GPS, Medico\n& Socio-Torcedor (RJ Big 4)"]
    TKT["Bilheteria & Catraca\n(Classicos RJ Streaming)"]
  end

  subgraph Ingestion["Ingestao & Contratos"]
    CRJ["Batch Python + Pydantic\n(Schema Drift Fail-Fast)"]
    GCS_RAW["GCS Raw / Landing\n(Lifecycle 30d/90d)"]
    GCS_DLQ["GCS DLQ\n(Quarentena & Auditoria)"]
    PS["Pub/Sub + Dead-Letter Topic"]
    BEAM["Pub/Sub Worker /\nDataflow Apache Beam"]
  end

  subgraph Warehouse["BigQuery Medallion + dbt + Governanca"]
    RAW["BQ raw (10 tabelas)"]
    SLV["BQ silver (QUALIFY + MERGE +\ndbt snapshot SCD2)"]
    GLD["BQ gold (Star Schema +\nPolicy Tags LGPD + FinOps)"]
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
    ST["Streamlit (Cloud Run + IAP)\n(Comissao Tecnica & Diretoria)"]
    WF["Cloud Workflows + Scheduler\n(+ Airflow Local Docker)"]
  end

  FD --> CRJ
  SB --> CRJ
  CLUB --> CRJ
  CRJ -->|"Valido"| GCS_RAW --> RAW
  CRJ -->|"Invalido / Drift"| GCS_DLQ
  TKT --> PS --> BEAM --> RAW
  BEAM -->|"Invalido"| GCS_DLQ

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
- **Decisão:** Adotar a API REST oficial `football-data.org` (v4, Brasileirão `BSA`) e o dataset aberto oficial `StatsBomb Open Data`, complementados por um gerador ancorado nos clubes/jogos reais do RJ para dados proprietários (GPS, médico, bilheteria, CPF de sócio).
- **Justificativa:** Sofascore não oferece API pública e protege endpoints internos com Cloudflare/TLS fingerprinting, bloqueando IPs GCP (`403 Forbidden`) e violando termos de uso. Fontes oficiais garantem estabilidade, contrato claro e defesa jurídica/técnica em produção.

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
- **Justificativa:** Zero movimentação de dados, governança centralizada no Vertex AI, explicabilidade clínica para o departamento médico e **R\$ 0,00 de custo ocioso de endpoints**.

### ADR-05: Serving Layer OLTP no Firestore Native para a FastAPI + Cache no Streamlit
- **Contexto:** O BigQuery é um motor analítico (OLAP), com latência de 1–2s e cobrança por volume escaneado — inadequado para atender milhares de torcedores simultâneos em um App Mobile.
- **Decisão:** Materializar visões da Gold em coleções chave-valor no **Firestore Native** (`sync_bq_to_firestore.py`) para a **FastAPI** ler em milissegundos; no **Streamlit** (poucos usuários internos da comissão técnica, protegido por IAP no Cloud Run), aplicar `@st.cache_data(ttl=3600)` sobre a Gold.

---

## 3. Matriz IAM — Privilégio Mínimo (Zero Chaves JSON Estáticas)

| Service Account | Escopo de Permissão | O que NÃO pode fazer |
| :--- | :--- | :--- |
| `sa-matchday-ingestion` | `storage.objectUser` (`raw`/`dlq`), `bigquery.dataEditor` (`raw`), `pubsub.publisher/subscriber`, `secretmanager.secretAccessor` (`football-data-api-key`) | Não altera `silver`/`gold`/`ml`; não lê `alert-webhook-url`. |
| `sa-matchday-transform` | `bigquery.dataViewer` (`raw`), `bigquery.dataEditor` (`silver`/`gold`), `datacatalog.categoryFineGrainedReader` | Não publica no Pub/Sub; não acessa Secret Manager. |
| `sa-matchday-mlops` | `bigquery.dataViewer` (`gold`), `bigquery.dataEditor` (`ml`), `aiplatform.user`, `secretmanager.secretAccessor` (`alert-webhook-url`) | Não altera `raw`/`silver`; não acessa chaves de APIs de ingestão. |
| `sa-matchday-apps` | `bigquery.dataViewer` (`gold`/`ml`), `bigquery.jobUser`, `bigquery.resourceViewer` (FinOps `INFORMATION_SCHEMA`), `datastore.user` (Firestore) | Somente leitura na Gold/ML; **sem** `Fine-Grained Reader` (bloqueada com `403` ao tentar ler PII bruto de `dim_socio_torcedor`); nunca escreve no BigQuery; sem acesso a `raw`. |
| `sa-matchday-workflows` | `bigquery.jobUser`, `bigquery.dataEditor` (`gold`), `bigquery.dataViewer` (`ml`), `workflows.invoker`, `logging.logWriter` | Não acessa segredos de API externa nem buckets `raw`. |
