# ------------------------------------------------------------------------------
# Cloud Storage (GCS) — Camada Raw/Landing, DLQ e Artefatos
# UBLA ativado, acesso público bloqueado e Lifecycle FinOps (30d Nearline -> 90d Delete)
# ------------------------------------------------------------------------------

resource "google_storage_bucket" "raw" {
  name                        = "${var.project_id}-raw"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.environment == "dev"
  labels                      = merge(local.common_labels, { layer = "raw" })

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition {
      age = 90
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_storage_bucket" "dlq" {
  name                        = "${var.project_id}-dlq"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.environment == "dev"
  labels                      = merge(local.common_labels, { layer = "dlq" })

  lifecycle_rule {
    condition {
      age = 60
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_storage_bucket" "artifacts" {
  name                        = "${var.project_id}-artifacts"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.environment == "dev"
  labels                      = merge(local.common_labels, { layer = "artifacts" })

  depends_on = [google_project_service.apis]
}

# IAM de Bucket (Privilégio Mínimo)
resource "google_storage_bucket_iam_member" "ingestion_raw_admin" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_storage_bucket_iam_member" "ingestion_dlq_admin" {
  bucket = google_storage_bucket.dlq.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_storage_bucket_iam_member" "ingestion_artifacts_admin" {
  bucket = google_storage_bucket.artifacts.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.ingestion.email}"
}

# ------------------------------------------------------------------------------
# Pub/Sub — Streaming de Bilheteria / Matchday com Dead-Letter Topic Nativo
# ------------------------------------------------------------------------------

resource "google_pubsub_topic" "ticket_events" {
  name       = "matchday-ticket-events"
  labels     = merge(local.common_labels, { domain = "negocios" })
  depends_on = [google_project_service.apis]
}

resource "google_pubsub_topic" "ticket_events_dlq" {
  name       = "matchday-ticket-events-dlq"
  labels     = merge(local.common_labels, { domain = "negocios", role = "dlq" })
  depends_on = [google_project_service.apis]
}

resource "google_pubsub_subscription" "ticket_events_dlq_sub" {
  name  = "matchday-ticket-events-dlq-sub"
  topic = google_pubsub_topic.ticket_events_dlq.id

  message_retention_duration = "604800s" # 7 dias para auditoria
  ack_deadline_seconds       = 30
  labels                     = local.common_labels
}

# Permite que o Service Agent do Pub/Sub encaminhe mensagens falhas para a DLT
resource "google_pubsub_topic_iam_member" "pubsub_dlq_publisher" {
  topic  = google_pubsub_topic.ticket_events_dlq.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_subscription" "ticket_events_sub" {
  name  = "matchday-ticket-events-sub"
  topic = google_pubsub_topic.ticket_events.id

  ack_deadline_seconds = 60
  labels               = local.common_labels

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.ticket_events_dlq.id
    max_delivery_attempts = 5
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "300s"
  }

  depends_on = [google_pubsub_topic_iam_member.pubsub_dlq_publisher]
}

resource "google_pubsub_subscription_iam_member" "pubsub_dlq_subscriber" {
  subscription = google_pubsub_subscription.ticket_events_sub.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_topic_iam_member" "ingestion_ticket_publisher" {
  topic  = google_pubsub_topic.ticket_events.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_pubsub_subscription_iam_member" "ingestion_ticket_subscriber" {
  subscription = google_pubsub_subscription.ticket_events_sub.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.ingestion.email}"
}

resource "google_pubsub_topic_iam_member" "ingestion_dlq_publisher" {
  topic  = google_pubsub_topic.ticket_events_dlq.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_service_account.ingestion.email}"
}
