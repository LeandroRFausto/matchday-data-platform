# ------------------------------------------------------------------------------
# Fase 7: Frente Financeira & CDC (Cloud SQL PostgreSQL 16 + Datastream -> BigQuery)
#
# FinOps:
# - O dataset `raw_cdc` no BigQuery é PERMANENTE (fora do toggle `enable_cdc_stack`),
#   preservando as tabelas replicadas e a Gold financeira a custo R$ 0,00/h ocioso.
# - Cloud SQL + Datastream ficam atrás de `enable_cdc_stack` (default = false) e
#   `enable_datastream_stream` (default = false) para ligar, validar e desligar sem
#   deixar cobrança por hora ativa.
# ------------------------------------------------------------------------------

locals {
  # IPs estáticos oficiais do Google Cloud Datastream em us-central1 (porta TCP 5432)
  datastream_us_central1_cidrs = [
    { name = "datastream-us-central1-1", value = "34.72.28.29/32" },
    { name = "datastream-us-central1-2", value = "34.67.234.134/32" },
    { name = "datastream-us-central1-3", value = "34.67.6.157/32" },
    { name = "datastream-us-central1-4", value = "34.72.239.218/32" },
    { name = "datastream-us-central1-5", value = "34.71.242.81/32" },
  ]

  cloudsql_authorized_networks = concat(
    local.datastream_us_central1_cidrs,
    var.cdc_admin_cidr != "" ? [{ name = "temp-lab-admin", value = var.cdc_admin_cidr }] : []
  )

  datastream_service_agent = "service-${data.google_project.current.number}@gcp-sa-datastream.iam.gserviceaccount.com"
}

# Dataset permanente no BigQuery (sobrevive após `enable_cdc_stack = false`)
resource "google_bigquery_dataset" "raw_cdc" {
  dataset_id                 = "raw_cdc"
  friendly_name              = "Matchday Raw CDC Layer (Datastream)"
  description                = "Tabelas replicadas via Change Data Capture (Cloud SQL PostgreSQL -> Datastream -> BigQuery com UPSERT e soft delete)."
  location                   = var.bq_location
  delete_contents_on_destroy = var.environment == "dev"
  labels                     = merge(local.common_labels, { layer = "raw_cdc" })
  depends_on                 = [google_project_service.apis]
}

# Permissões mínimas: dbt lê `raw_cdc`
resource "google_bigquery_dataset_iam_member" "transform_raw_cdc_viewer" {
  dataset_id = google_bigquery_dataset.raw_cdc.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.transform.email}"
}

# Permissões mínimas do Service Agent do Datastream (ativas apenas quando CDC está habilitado)
resource "google_project_iam_member" "datastream_bq_job" {
  count      = var.enable_cdc_stack ? 1 : 0
  project    = var.project_id
  role       = "roles/bigquery.jobUser"
  member     = "serviceAccount:${local.datastream_service_agent}"
  depends_on = [google_project_service.apis]
}

resource "google_bigquery_dataset_iam_member" "datastream_raw_cdc_editor" {
  count      = var.enable_cdc_stack ? 1 : 0
  dataset_id = google_bigquery_dataset.raw_cdc.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.datastream_service_agent}"
  depends_on = [google_project_service.apis]
}

# ------------------------------------------------------------------------------
# Credenciais Efêmeras (geradas via random_password e salvas no Secret Manager)
# ------------------------------------------------------------------------------

resource "random_id" "erp_pg_suffix" {
  count       = var.enable_cdc_stack ? 1 : 0
  byte_length = 2
}

resource "random_password" "erp_pg_admin" {
  count   = var.enable_cdc_stack ? 1 : 0
  length  = 24
  special = false
}

resource "random_password" "erp_pg_datastream" {
  count   = var.enable_cdc_stack ? 1 : 0
  length  = 24
  special = false
}

resource "google_secret_manager_secret" "erp_pg_admin_password" {
  count     = var.enable_cdc_stack ? 1 : 0
  secret_id = "erp-postgres-admin-password"
  labels    = merge(local.common_labels, { layer = "cdc" })

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "erp_pg_admin_password" {
  count       = var.enable_cdc_stack ? 1 : 0
  secret      = google_secret_manager_secret.erp_pg_admin_password[0].id
  secret_data = random_password.erp_pg_admin[0].result
}

resource "google_secret_manager_secret" "erp_pg_datastream_password" {
  count     = var.enable_cdc_stack ? 1 : 0
  secret_id = "erp-postgres-datastream-password"
  labels    = merge(local.common_labels, { layer = "cdc" })

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "erp_pg_datastream_password" {
  count       = var.enable_cdc_stack ? 1 : 0
  secret      = google_secret_manager_secret.erp_pg_datastream_password[0].id
  secret_data = random_password.erp_pg_datastream[0].result
}

# ------------------------------------------------------------------------------
# Cloud SQL PostgreSQL 16 (OLTP ERP Financeiro dos 4 Grandes do RJ)
# ------------------------------------------------------------------------------

resource "google_sql_database_instance" "erp_postgres" {
  count               = var.enable_cdc_stack ? 1 : 0
  name                = "matchday-erp-pg-${var.environment}-${random_id.erp_pg_suffix[0].hex}"
  database_version    = "POSTGRES_16"
  region              = var.region
  deletion_protection = false

  settings {
    tier              = var.cloudsql_tier
    edition           = "ENTERPRISE"
    availability_type = "ZONAL"
    disk_type         = "PD_SSD"
    disk_size         = 10
    user_labels       = merge(local.common_labels, { layer = "cdc" })

    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
    }

    database_flags {
      name  = "cloudsql.logical_decoding"
      value = "on"
    }

    database_flags {
      name  = "max_replication_slots"
      value = "10"
    }

    database_flags {
      name  = "max_wal_senders"
      value = "10"
    }

    ip_configuration {
      ipv4_enabled = true

      dynamic "authorized_networks" {
        for_each = local.cloudsql_authorized_networks
        content {
          name  = authorized_networks.value.name
          value = authorized_networks.value.value
        }
      }
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_sql_database" "erp_financeiro" {
  count    = var.enable_cdc_stack ? 1 : 0
  name     = "erp_financeiro"
  instance = google_sql_database_instance.erp_postgres[0].name
}

resource "google_sql_user" "postgres_admin" {
  count           = var.enable_cdc_stack ? 1 : 0
  name            = "postgres_admin"
  instance        = google_sql_database_instance.erp_postgres[0].name
  password        = random_password.erp_pg_admin[0].result
  deletion_policy = "ABANDON"
}

resource "google_sql_user" "datastream_user" {
  count           = var.enable_cdc_stack ? 1 : 0
  name            = "datastream_user"
  instance        = google_sql_database_instance.erp_postgres[0].name
  password        = random_password.erp_pg_datastream[0].result
  deletion_policy = "ABANDON"
}

# ------------------------------------------------------------------------------
# Google Cloud Datastream (Connection Profiles + Stream CDC -> BigQuery)
# ------------------------------------------------------------------------------

resource "google_datastream_connection_profile" "pg_source" {
  count                 = var.enable_cdc_stack ? 1 : 0
  display_name          = "Matchday ERP PostgreSQL Source"
  location              = var.region
  connection_profile_id = "matchday-erp-pg-source"
  labels                = merge(local.common_labels, { layer = "cdc" })

  postgresql_profile {
    hostname = google_sql_database_instance.erp_postgres[0].public_ip_address
    port     = 5432
    username = google_sql_user.datastream_user[0].name
    password = random_password.erp_pg_datastream[0].result
    database = google_sql_database.erp_financeiro[0].name
  }

  depends_on = [
    google_sql_database.erp_financeiro,
    google_sql_user.datastream_user,
  ]
}

resource "google_datastream_connection_profile" "bq_destination" {
  count                 = var.enable_cdc_stack ? 1 : 0
  display_name          = "Matchday BigQuery CDC Destination"
  location              = var.region
  connection_profile_id = "matchday-bq-destination"
  labels                = merge(local.common_labels, { layer = "cdc" })

  bigquery_profile {}

  depends_on = [
    google_project_service.apis,
    google_bigquery_dataset.raw_cdc,
  ]
}

resource "google_datastream_stream" "erp_to_bq" {
  count         = var.enable_cdc_stack && var.enable_datastream_stream ? 1 : 0
  display_name  = "Matchday ERP Financeiro CDC Stream"
  location      = var.region
  stream_id     = "matchday-erp-cdc-stream"
  desired_state = "RUNNING"
  labels        = merge(local.common_labels, { layer = "cdc" })

  source_config {
    source_connection_profile = google_datastream_connection_profile.pg_source[0].id
    postgresql_source_config {
      publication      = "matchday_cdc_pub"
      replication_slot = "matchday_cdc_slot"
      include_objects {
        postgresql_schemas {
          schema = "public"
          postgresql_tables {
            table = "faturas_socio_torcedor"
          }
          postgresql_tables {
            table = "receitas_patrocinio_licenciamento"
          }
        }
      }
    }
  }

  destination_config {
    destination_connection_profile = google_datastream_connection_profile.bq_destination[0].id
    bigquery_destination_config {
      data_freshness = "60s"
      single_target_dataset {
        dataset_id = "${var.project_id}:${google_bigquery_dataset.raw_cdc.dataset_id}"
      }
    }
  }

  backfill_all {}

  depends_on = [
    google_project_iam_member.datastream_bq_job,
    google_bigquery_dataset_iam_member.datastream_raw_cdc_editor,
  ]
}

output "cdc_cloudsql" {
  value = var.enable_cdc_stack ? {
    instance_name = google_sql_database_instance.erp_postgres[0].name
    public_ip     = google_sql_database_instance.erp_postgres[0].public_ip_address
    database      = google_sql_database.erp_financeiro[0].name
    stream_active = var.enable_datastream_stream
  } : null
}
