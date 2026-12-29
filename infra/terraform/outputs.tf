output "project_id" {
  value = var.project_id
}

output "buckets" {
  value = {
    raw       = google_storage_bucket.raw.name
    dlq       = google_storage_bucket.dlq.name
    artifacts = google_storage_bucket.artifacts.name
  }
}

output "bigquery_datasets" {
  value = [
    google_bigquery_dataset.raw.dataset_id,
    google_bigquery_dataset.raw_cdc.dataset_id,
    google_bigquery_dataset.silver.dataset_id,
    google_bigquery_dataset.gold.dataset_id,
    google_bigquery_dataset.ml.dataset_id,
  ]
}

output "pubsub" {
  value = {
    topic        = google_pubsub_topic.ticket_events.name
    subscription = google_pubsub_subscription.ticket_events_sub.name
    dlq_topic    = google_pubsub_topic.ticket_events_dlq.name
  }
}

output "service_accounts" {
  value = {
    ingestion = google_service_account.ingestion.email
    transform = google_service_account.transform.email
    mlops     = google_service_account.mlops.email
    apps      = google_service_account.apps.email
  }
}

output "artifact_registry_repo" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.matchday_apps.repository_id}"
}
