# ------------------------------------------------------------------------------
# BigQuery Datasets (Arquitetura Medallion + Camada ML)
# ------------------------------------------------------------------------------

resource "google_bigquery_dataset" "raw" {
  dataset_id                 = "raw"
  friendly_name              = "Matchday Raw Layer"
  description                = "Dados brutos ingeridos de APIs (football-data.org, StatsBomb), telemetria e streaming de bilheteria."
  location                   = var.bq_location
  delete_contents_on_destroy = var.environment == "dev"
  labels                     = merge(local.common_labels, { layer = "raw" })
  depends_on                 = [google_project_service.apis]
}

resource "google_bigquery_dataset" "silver" {
  dataset_id                 = "silver"
  friendly_name              = "Matchday Silver Layer"
  description                = "Dados deduplicados (QUALIFY), padronizados e validados via dbt."
  location                   = var.bq_location
  delete_contents_on_destroy = var.environment == "dev"
  labels                     = merge(local.common_labels, { layer = "silver" })
  depends_on                 = [google_project_service.apis]
}

resource "google_bigquery_dataset" "gold" {
  dataset_id                 = "gold"
  friendly_name              = "Matchday Gold Layer (Star Schema + SCD2)"
  description                = "Marts analíticos das frentes Esportiva e de Negócios + FinOps."
  location                   = var.bq_location
  delete_contents_on_destroy = var.environment == "dev"
  labels                     = merge(local.common_labels, { layer = "gold" })
  depends_on                 = [google_project_service.apis]
}

resource "google_bigquery_dataset" "ml" {
  dataset_id                 = "ml"
  friendly_name              = "Matchday ML & Features Layer"
  description                = "Feature tables sem leakage, modelos BQML integrados ao Vertex AI Model Registry e previsões batch."
  location                   = var.bq_location
  delete_contents_on_destroy = var.environment == "dev"
  labels                     = merge(local.common_labels, { layer = "ml" })
  depends_on                 = [google_project_service.apis]
}

# IAM de Dataset (Privilégio Mínimo entre camadas)
resource "google_bigquery_dataset_iam_member" "ingestion_raw_editor" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_bigquery_dataset_iam_member" "transform_raw_viewer" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.transform.email}"
}

resource "google_bigquery_dataset_iam_member" "transform_silver_editor" {
  dataset_id = google_bigquery_dataset.silver.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.transform.email}"
}

resource "google_bigquery_dataset_iam_member" "transform_gold_editor" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.transform.email}"
}

resource "google_bigquery_dataset_iam_member" "mlops_gold_viewer" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.mlops.email}"
}

resource "google_bigquery_dataset_iam_member" "mlops_ml_editor" {
  dataset_id = google_bigquery_dataset.ml.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.mlops.email}"
}

resource "google_bigquery_dataset_iam_member" "apps_gold_viewer" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.apps.email}"
}

resource "google_bigquery_dataset_iam_member" "apps_ml_viewer" {
  dataset_id = google_bigquery_dataset.ml.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.apps.email}"
}

# ------------------------------------------------------------------------------
# Secret Manager — Credenciais de APIs externas (nunca no código ou Terraform state)
# ------------------------------------------------------------------------------

resource "google_secret_manager_secret" "football_data_api_key" {
  secret_id = "football-data-api-key"
  labels    = local.common_labels

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret" "alert_webhook_url" {
  secret_id = "alert-webhook-url"
  labels    = local.common_labels

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_iam_member" "ingestion_football_key_accessor" {
  secret_id = google_secret_manager_secret.football_data_api_key.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_secret_manager_secret_iam_member" "mlops_webhook_accessor" {
  secret_id = google_secret_manager_secret.alert_webhook_url.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.mlops.email}"
}

# ------------------------------------------------------------------------------
# Artifact Registry — Imagens Docker (Cloud Run Jobs, FastAPI e Streamlit)
# ------------------------------------------------------------------------------

resource "google_artifact_registry_repository" "matchday_apps" {
  location      = var.region
  repository_id = "matchday-apps"
  description   = "Repositório Docker para Cloud Run Jobs (ingestão), FastAPI e Streamlit."
  format        = "DOCKER"
  labels        = local.common_labels

  cleanup_policies {
    id     = "keep-recent-images"
    action = "KEEP"
    most_recent_versions {
      keep_count = 3
    }
  }

  depends_on = [google_project_service.apis]
}

# ------------------------------------------------------------------------------
# FinOps — Billing Budget Alert (50%, 80%, 100%)
# ------------------------------------------------------------------------------

resource "google_billing_budget" "matchday_monthly_budget" {
  count = var.billing_account_id != "" ? 1 : 0

  billing_account = var.billing_account_id
  display_name    = "Matchday Data Platform (${var.environment}) Monthly Budget"

  budget_filter {
    projects = ["projects/${data.google_project.current.number}"]
  }

  amount {
    specified_amount {
      currency_code = "BRL"
      units         = tostring(var.monthly_budget_amount)
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }

  threshold_rules {
    threshold_percent = 0.8
  }

  threshold_rules {
    threshold_percent = 1.0
  }

  depends_on = [google_project_service.apis]
}
