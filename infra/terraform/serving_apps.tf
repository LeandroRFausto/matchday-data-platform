# ------------------------------------------------------------------------------
# Serving Layer de Baixa Latência (Firestore Native) + Cloud Run (FastAPI & Streamlit)
# - Firestore Native: evita que o App Oficial do Clube consulte BigQuery a cada clique
#   (Free Tier: 1 GiB storage + 50k leituras/dia + 20k escritas/dia).
# - Cloud Run: scale-to-zero (min_instance_count = 0 -> custo ocioso R$ 0,00).
# ------------------------------------------------------------------------------

resource "google_firestore_database" "default" {
  project                     = var.project_id
  name                        = "(default)"
  location_id                 = var.region
  type                        = "FIRESTORE_NATIVE"
  concurrency_mode            = "OPTIMISTIC"
  app_engine_integration_mode = "DISABLED"
  delete_protection_state     = "DELETE_PROTECTION_DISABLED"
  deletion_policy             = "DELETE"

  depends_on = [google_project_service.apis]
}

resource "google_cloud_run_v2_job" "batch_ingestion" {
  name                = "matchday-batch-ingestion"
  location            = var.region
  project             = var.project_id
  deletion_protection = false
  labels              = merge(local.common_labels, { layer = "ingestion" })

  template {
    task_count = 1
    template {
      service_account = google_service_account.ingestion.email
      timeout         = "600s"
      max_retries     = 1

      containers {
        image = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.matchday_apps.repository_id}/batch-ingestion:latest"
        args = [
          "--project-id",
          var.project_id,
          "--competition",
          "BSA",
          "--skip-statsbomb",
        ]

        resources {
          limits = {
            cpu    = "1"
            memory = "1Gi"
          }
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}

output "firestore_database" {
  value = {
    name        = google_firestore_database.default.name
    location_id = google_firestore_database.default.location_id
    type        = google_firestore_database.default.type
  }
}

output "cloud_run_jobs" {
  value = {
    batch_ingestion = google_cloud_run_v2_job.batch_ingestion.name
  }
}
