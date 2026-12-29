.PHONY: setup lint format test tf-init tf-validate tf-plan tf-apply secret-set-football-data ingest-batch ingest-batch-drift ingest-streaming-demo dbt-compile dbt-build-scd2 dbt-backfill-drill mlops-run mlops-predict mlops-alerts sync-firestore run-api run-dashboard wf-run-daily wf-run-mlops airflow-up

PROJECT_ID ?= matchday-data-platform-dev
REGION ?= us-central1

## Fase 1: Ambiente Python (uv) & Qualidade
setup:
	uv sync --extra dev --extra dbt --extra apps

lint:
	uv run ruff check .
	uv run ruff format --check .

format:
	uv run ruff format .
	uv run ruff check --fix .

test:
	uv run pytest tests/ -v

## Fase 2: Ingestão Batch Real (APIs -> GCS Raw/DLQ -> BigQuery) & Streaming Matchday
ingest-batch:
	uv run python -m ingestion.batch.main --project-id $(PROJECT_ID) --competition BSA --statsbomb-matches 5

ingest-batch-drift:
	uv run python -m ingestion.batch.main --project-id $(PROJECT_ID) --competition BSA --statsbomb-matches 5 --simulate-schema-drift

ingest-streaming-demo:
	uv run python -m ingestion.streaming.ticket_producer --project-id $(PROJECT_ID) --count 250
	uv run python -m ingestion.streaming.pubsub_worker --project-id $(PROJECT_ID) --max-messages 500

## Fase 3: Modelagem dbt-bigquery (Silver/Gold + SCD Type 2 + Backfill Idempotente)
dbt-compile:
	cd warehouse && uv run dbt compile --profiles-dir .

dbt-build-scd2:
	cd warehouse && uv run dbt snapshot --profiles-dir . --vars '{"atletas_source_version": "v1"}'
	cd warehouse && uv run dbt snapshot --profiles-dir . --vars '{"atletas_source_version": "v2"}'
	cd warehouse && uv run dbt build --profiles-dir . --exclude dim_atleta_snapshot --vars '{"atletas_source_version": "v2"}'

dbt-backfill-drill:
	cd warehouse && uv run dbt run --profiles-dir . --select stg_telemetria_partidas stg_bilheteria_eventos
	cd warehouse && uv run dbt run --profiles-dir . --select stg_telemetria_partidas stg_bilheteria_eventos
	cd warehouse && uv run dbt test --profiles-dir . --select assert_zero_duplicate_telemetry_events stg_telemetria_partidas stg_bilheteria_eventos

## Fase 4: MLOps Serverless (BQML + Vertex AI Model Registry @champion + Shapley + Alertas)
mlops-run:
	uv run python -m mlops.serving.run_mlops_pipeline --project-id $(PROJECT_ID)

mlops-predict:
	uv run python -m mlops.serving.run_mlops_pipeline --project-id $(PROJECT_ID) --skip-train

mlops-alerts:
	uv run python -m mlops.serving.risk_alert_notifier --project-id $(PROJECT_ID)

## Fase 5: Data Apps (FastAPI + Firestore Serving Layer & Streamlit Dashboard)
sync-firestore:
	uv run python -m apps.api.sync_bq_to_firestore --project-id $(PROJECT_ID)

run-api:
	GCP_PROJECT_ID=$(PROJECT_ID) uv run uvicorn apps.api.main:app --host 0.0.0.0 --port 8000 --reload

run-dashboard:
	GCP_PROJECT_ID=$(PROJECT_ID) uv run streamlit run apps/dashboard/app.py --server.port 8501

## Fase 6: Orquestração Serverless (Cloud Workflows) & Airflow Local (Docker custo $0)
wf-run-daily:
	gcloud workflows run matchday-daily-etl --location=$(REGION) --project=$(PROJECT_ID) --data='{"project_id":"$(PROJECT_ID)"}'

wf-run-mlops:
	gcloud workflows run matchday-weekly-injury-mlops --location=$(REGION) --project=$(PROJECT_ID) --data='{"project_id":"$(PROJECT_ID)"}'

airflow-up:
	cd orchestration/airflow && docker compose up -d

## Infraestrutura como Código (Terraform)
tf-init:
	cd infra/terraform && terraform init

tf-validate:
	cd infra/terraform && terraform fmt -check -recursive && terraform validate

tf-plan:
	cd infra/terraform && terraform plan

tf-apply:
	cd infra/terraform && terraform apply

## Fase 7: Frente Financeira & CDC Efêmero (Cloud SQL PostgreSQL 16 -> Datastream -> BigQuery)
## Uso: make tf-cdc-off desliga Cloud SQL + Datastream mantendo raw_cdc e gold no BigQuery a R$ 0,00/h
tf-cdc-off:
	cd infra/terraform && terraform apply -auto-approve -var="enable_cdc_stack=false" -var="enable_datastream_stream=false"

cdc-init-seed:
	uv run python -m ingestion.cdc.simulate_erp_transactions --project-id $(PROJECT_ID) --host $(PG_HOST) --mode init-and-seed

cdc-events:
	uv run python -m ingestion.cdc.simulate_erp_transactions --project-id $(PROJECT_ID) --host $(PG_HOST) --mode cdc-events

## Secret Manager: salva a API Key da football-data.org sem expor em arquivos/Git
## Uso: make secret-set-football-data (solicita a chave sem ecoar no terminal)
secret-set-football-data:
	@read -s -p "Cole sua API Key da football-data.org: " API_KEY; echo ""; \
	printf "%s" "$$API_KEY" | gcloud secrets versions add football-data-api-key \
		--project=$(PROJECT_ID) \
		--data-file=- && echo "Chave salva com sucesso no Secret Manager ($(PROJECT_ID))!"
