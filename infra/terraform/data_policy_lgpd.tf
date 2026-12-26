# ------------------------------------------------------------------------------
# Governança LGPD — Data Catalog Taxonomy, Policy Tags e Dynamic Data Masking (DDM)
# - Policy Tags (Column-Level Access Control) funcionam em qualquer projeto GCP.
# - BigQuery Data Policies (DDM nativo) exigem GCP Organization (`enable_ddm_data_policies = true`).
#   Em conta pessoal sem Organization, a defesa em profundidade é garantida pelas Policy Tags +
#   View mascarada (`gold.vw_socio_torcedor_masked`).
# ------------------------------------------------------------------------------

resource "google_data_catalog_taxonomy" "matchday_lgpd" {
  project                = var.project_id
  region                 = lower(var.bq_location)
  display_name           = "Matchday LGPD Saude ${var.environment}"
  description            = "Taxonomia de classificacao de dados pessoais (socio-torcedor) e dados medicos sensiveis de atletas."
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]

  depends_on = [google_project_service.apis]
}

resource "google_data_catalog_policy_tag" "pii_cpf" {
  taxonomy     = google_data_catalog_taxonomy.matchday_lgpd.id
  display_name = "PII_CPF"
  description  = "CPF de sócio-torcedor protegido por Policy Tag / SHA-256."
}

resource "google_data_catalog_policy_tag" "pii_email" {
  taxonomy     = google_data_catalog_taxonomy.matchday_lgpd.id
  display_name = "PII_EMAIL"
  description  = "E-mail pessoal de sócio-torcedor protegido por Policy Tag / EMAIL_MASK."
}

resource "google_data_catalog_policy_tag" "medico_restrito" {
  taxonomy     = google_data_catalog_taxonomy.matchday_lgpd.id
  display_name = "MEDICO_RESTRITO"
  description  = "Observações clínicas e biomarcadores de atletas restritos ao departamento médico."
}

# Fine-Grained Reader na taxonomia para o admin (quando configurado) e para a SA de transformação (dbt)
resource "google_data_catalog_taxonomy_iam_member" "admin_fine_grained_reader" {
  count    = var.fine_grained_admin_email != "" ? 1 : 0
  project  = var.project_id
  region   = lower(var.bq_location)
  taxonomy = google_data_catalog_taxonomy.matchday_lgpd.id
  role     = "roles/datacatalog.categoryFineGrainedReader"
  member   = "user:${var.fine_grained_admin_email}"
}

resource "google_data_catalog_taxonomy_iam_member" "transform_fine_grained_reader" {
  project  = var.project_id
  region   = lower(var.bq_location)
  taxonomy = google_data_catalog_taxonomy.matchday_lgpd.id
  role     = "roles/datacatalog.categoryFineGrainedReader"
  member   = "serviceAccount:${google_service_account.transform.email}"
}

# Regras de Dynamic Data Masking (ativadas em ambientes corporativos com GCP Organization)
resource "google_bigquery_datapolicy_data_policy" "mask_cpf_sha256" {
  count            = var.enable_ddm_data_policies ? 1 : 0
  project          = var.project_id
  location         = lower(var.bq_location)
  data_policy_id   = "matchday_mask_cpf_sha256"
  policy_tag       = google_data_catalog_policy_tag.pii_cpf.name
  data_policy_type = "DATA_MASKING_POLICY"

  data_masking_policy {
    predefined_expression = "SHA256"
  }
}

resource "google_bigquery_datapolicy_data_policy" "mask_email" {
  count            = var.enable_ddm_data_policies ? 1 : 0
  project          = var.project_id
  location         = lower(var.bq_location)
  data_policy_id   = "matchday_mask_email"
  policy_tag       = google_data_catalog_policy_tag.pii_email.name
  data_policy_type = "DATA_MASKING_POLICY"

  data_masking_policy {
    predefined_expression = "EMAIL_MASK"
  }
}

resource "google_bigquery_datapolicy_data_policy" "mask_medico_default" {
  count            = var.enable_ddm_data_policies ? 1 : 0
  project          = var.project_id
  location         = lower(var.bq_location)
  data_policy_id   = "matchday_mask_medico_default"
  policy_tag       = google_data_catalog_policy_tag.medico_restrito.name
  data_policy_type = "DATA_MASKING_POLICY"

  data_masking_policy {
    predefined_expression = "DEFAULT_MASKING_VALUE"
  }
}

resource "google_bigquery_datapolicy_data_policy_iam_member" "apps_masked_cpf" {
  count          = var.enable_ddm_data_policies ? 1 : 0
  project        = var.project_id
  location       = lower(var.bq_location)
  data_policy_id = google_bigquery_datapolicy_data_policy.mask_cpf_sha256[0].data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = "serviceAccount:${google_service_account.apps.email}"
}

resource "google_bigquery_datapolicy_data_policy_iam_member" "apps_masked_email" {
  count          = var.enable_ddm_data_policies ? 1 : 0
  project        = var.project_id
  location       = lower(var.bq_location)
  data_policy_id = google_bigquery_datapolicy_data_policy.mask_email[0].data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = "serviceAccount:${google_service_account.apps.email}"
}

output "lgpd_policy_tags" {
  value = {
    pii_cpf         = google_data_catalog_policy_tag.pii_cpf.name
    pii_email       = google_data_catalog_policy_tag.pii_email.name
    medico_restrito = google_data_catalog_policy_tag.medico_restrito.name
  }
}
