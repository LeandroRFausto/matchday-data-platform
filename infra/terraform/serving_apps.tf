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

resource "google_cloud_run_v2_service" "club_api" {
  name                = "matchday-club-api"
  location            = var.region
  project             = var.project_id
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false
  labels              = merge(local.common_labels, { app = "fastapi" })

  template {
    service_account = google_service_account.apps.email

    scaling {
      min_instance_count = 0
      max_instance_count = 3
    }

    containers {
      image = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.matchday_apps.repository_id}/club-api:latest"

      ports {
        container_port = 8080
      }

      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
        cpu_idle = true
      }
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_cloud_run_v2_service_iam_member" "club_api_public" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.club_api.name
  role     = "roles/run.invoker"
  member   = "allUsers"
}

resource "google_cloud_run_v2_service" "dashboard" {
  name                = "matchday-dashboard"
  location            = var.region
  project             = var.project_id
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false
  labels              = merge(local.common_labels, { app = "streamlit" })

  template {
    service_account = google_service_account.apps.email

    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }

    containers {
      image = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.matchday_apps.repository_id}/dashboard:latest"

      ports {
        container_port = 8080
      }

      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }

      resources {
        limits = {
          cpu    = "1"
          memory = "1Gi"
        }
        cpu_idle = true
      }
    }
  }

  depends_on = [google_project_service.apis]
}

# Em prod o Streamlit deve ficar protegido por IAP/IAM interno (sem allUsers);
# em dev liberamos acesso para demonstração instantânea na entrevista (consome apenas Gold + View Mascarada LGPD).
resource "google_cloud_run_v2_service_iam_member" "dashboard_dev_demo" {
  count    = var.environment == "dev" ? 1 : 0
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.dashboard.name
  role     = "roles/run.invoker"
  member   = "allUsers"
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

output "cloud_run_urls" {
  value = {
    club_api_docs = "${google_cloud_run_v2_service.club_api.uri}/docs"
    club_api      = google_cloud_run_v2_service.club_api.uri
    dashboard     = google_cloud_run_v2_service.dashboard.uri
  }
}
