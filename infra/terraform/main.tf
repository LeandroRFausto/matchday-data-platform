locals {
  common_labels = {
    platform   = "matchday-data-platform"
    env        = var.environment
    managed_by = "terraform"
  }

  enabled_apis = toset([
    "bigquery.googleapis.com",
    "bigquerydatapolicy.googleapis.com",
    "storage.googleapis.com",
    "pubsub.googleapis.com",
    "dataflow.googleapis.com",
    "compute.googleapis.com",
    "run.googleapis.com",
    "workflows.googleapis.com",
    "cloudscheduler.googleapis.com",
    "secretmanager.googleapis.com",
    "firestore.googleapis.com",
    "artifactregistry.googleapis.com",
    "aiplatform.googleapis.com",
    "datacatalog.googleapis.com",
    "dataplex.googleapis.com",
    "cloudbuild.googleapis.com",
    "monitoring.googleapis.com",
    "logging.googleapis.com",
    "billingbudgets.googleapis.com",
    "sqladmin.googleapis.com",
    "datastream.googleapis.com",
  ])
}

data "google_project" "current" {
  project_id = var.project_id
}

# Habilita APIs GCP de forma declarativa (sem clicar manualmente no console)
resource "google_project_service" "apis" {
  for_each = local.enabled_apis

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# ------------------------------------------------------------------------------
# Service Accounts Segregadas (Privilégio Mínimo — 0 chaves JSON estáticas)
# ------------------------------------------------------------------------------

resource "google_service_account" "ingestion" {
  account_id   = "sa-matchday-ingestion"
  display_name = "Matchday Ingestion SA (APIs, GCS Raw/DLQ, Pub/Sub)"
  description  = "Executa ingestão batch (Cloud Run Jobs) e streaming (Dataflow) para a camada Raw."
  depends_on   = [google_project_service.apis]
}

resource "google_service_account" "transform" {
  account_id   = "sa-matchday-transform"
  display_name = "Matchday Transform SA (dbt BigQuery Medallion)"
  description  = "Executa transformações Silver/Gold, snapshots SCD2 e testes de qualidade no BigQuery."
  depends_on   = [google_project_service.apis]
}

resource "google_service_account" "mlops" {
  account_id   = "sa-matchday-mlops"
  display_name = "Matchday MLOps SA (BQML + Vertex AI Registry)"
  description  = "Treina modelos no BQML, registra no Vertex AI Model Registry e gera previsões em lote."
  depends_on   = [google_project_service.apis]
}

resource "google_service_account" "apps" {
  account_id   = "sa-matchday-apps"
  display_name = "Matchday Data Apps SA (FastAPI + Streamlit Cloud Run)"
  description  = "Leitura restrita da camada Gold (BigQuery) e Serving Layer (Firestore)."
  depends_on   = [google_project_service.apis]
}

# Permissões mínimas em nível de projeto (execução de jobs BQ e uso Vertex AI)
resource "google_project_iam_member" "ingestion_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_project_iam_member" "ingestion_dataflow_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_project_iam_member" "transform_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.transform.email}"
}

resource "google_project_iam_member" "mlops_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.mlops.email}"
}

resource "google_project_iam_member" "mlops_vertex_user" {
  project = var.project_id
  role    = "roles/aiplatform.user"
  member  = "serviceAccount:${google_service_account.mlops.email}"
}

resource "google_project_iam_member" "apps_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.apps.email}"
}

resource "google_project_iam_member" "apps_bq_resource_viewer" {
  project = var.project_id
  role    = "roles/bigquery.resourceViewer"
  member  = "serviceAccount:${google_service_account.apps.email}"
}

resource "google_project_iam_member" "apps_firestore_user" {
  project = var.project_id
  role    = "roles/datastore.user"
  member  = "serviceAccount:${google_service_account.apps.email}"
}
