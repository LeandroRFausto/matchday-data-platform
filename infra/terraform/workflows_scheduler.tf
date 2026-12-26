# ------------------------------------------------------------------------------
# Orquestração Serverless — Cloud Workflows + Cloud Scheduler (FinOps: $0 ocioso)
# Substitui a necessidade de manter Cloud Composer (GKE) 24/7 para rotinas diárias/semanais.
# Os Cloud Schedulers são criados em estado PAUSED em dev para evitar execuções não planejadas.
# ------------------------------------------------------------------------------

resource "google_service_account" "workflows" {
  account_id   = "sa-matchday-workflows"
  display_name = "Matchday Cloud Workflows Orchestrator SA"
  description  = "Orquestra auditorias ETL diárias e inferência batch semanal no BigQuery/Vertex AI."
  depends_on   = [google_project_service.apis]
}

resource "google_project_iam_member" "workflows_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.workflows.email}"
}

resource "google_project_iam_member" "workflows_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.workflows.email}"
}

resource "google_project_iam_member" "workflows_invoker" {
  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = "serviceAccount:${google_service_account.workflows.email}"
}

resource "google_bigquery_dataset_iam_member" "workflows_gold_editor" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.workflows.email}"
}

resource "google_bigquery_dataset_iam_member" "workflows_ml_viewer" {
  dataset_id = google_bigquery_dataset.ml.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.workflows.email}"
}

resource "google_workflows_workflow" "daily_matchday_etl" {
  name            = "matchday-daily-etl"
  region          = var.region
  description     = "Auditoria e validação de SLOs da camada Gold após a carga diária das 03h."
  service_account = google_service_account.workflows.id
  source_contents = file("${path.module}/../../orchestration/workflows/daily_matchday_etl.yaml")
  labels          = merge(local.common_labels, { cadence = "daily" })

  depends_on = [google_project_service.apis]
}

resource "google_workflows_workflow" "weekly_injury_mlops" {
  name            = "matchday-weekly-injury-mlops"
  region          = var.region
  description     = "Inferência batch semanal com Shapley (Vertex AI @champion) sem Online Endpoints 24/7."
  service_account = google_service_account.workflows.id
  source_contents = file("${path.module}/../../orchestration/workflows/weekly_injury_mlops.yaml")
  labels          = merge(local.common_labels, { cadence = "weekly" })

  depends_on = [google_project_service.apis]
}

# Cloud Schedulers (PAUSED em dev por FinOps; em prod definir paused = false)
resource "google_cloud_scheduler_job" "daily_etl_trigger" {
  name        = "matchday-daily-etl-03h"
  region      = var.region
  description = "Dispara auditoria diária do Matchday ETL às 03h00 (America/Sao_Paulo)."
  schedule    = "0 3 * * *"
  time_zone   = "America/Sao_Paulo"
  paused      = var.environment == "dev"

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/${google_workflows_workflow.daily_matchday_etl.id}/executions"
    body        = base64encode(jsonencode({ argument = jsonencode({ project_id = var.project_id }) }))

    oauth_token {
      service_account_email = google_service_account.workflows.email
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_cloud_scheduler_job" "weekly_mlops_trigger" {
  name        = "matchday-weekly-mlops-mon-06h"
  region      = var.region
  description = "Dispara inferência batch semanal de Risco de Lesão toda segunda-feira às 06h00."
  schedule    = "0 6 * * 1"
  time_zone   = "America/Sao_Paulo"
  paused      = var.environment == "dev"

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/${google_workflows_workflow.weekly_injury_mlops.id}/executions"
    body        = base64encode(jsonencode({ argument = jsonencode({ project_id = var.project_id }) }))

    oauth_token {
      service_account_email = google_service_account.workflows.email
    }
  }

  depends_on = [google_project_service.apis]
}

output "workflows" {
  value = {
    daily_etl    = google_workflows_workflow.daily_matchday_etl.name
    weekly_mlops = google_workflows_workflow.weekly_injury_mlops.name
  }
}
