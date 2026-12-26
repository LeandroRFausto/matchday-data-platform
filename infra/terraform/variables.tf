variable "project_id" {
  description = "ID do projeto GCP da plataforma Matchday"
  type        = string
  default     = "matchday-data-platform-dev"
}

variable "region" {
  description = "Região principal dos recursos serverless e Artifact Registry"
  type        = string
  default     = "us-central1"
}

variable "bq_location" {
  description = "Localização dos datasets BigQuery (US mantém compatibilidade com datasets públicos e free tier)"
  type        = string
  default     = "US"
}

variable "environment" {
  description = "Ambiente lógico (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "billing_account_id" {
  description = "ID da conta de faturamento para criação do Billing Budget Alert (FinOps)"
  type        = string
  default     = ""
}

variable "monthly_budget_amount" {
  description = "Teto mensal de alerta de custos (em BRL/moeda da conta) para proteção FinOps"
  type        = number
  default     = 50
}

variable "enable_ddm_data_policies" {
  description = "Habilita BigQuery Data Policies (DDM). Requer projeto vinculado a uma GCP Organization."
  type        = bool
  default     = false
}

variable "fine_grained_admin_email" {
  description = "E-mail do usuário administrador autorizado como Fine-Grained Reader das Policy Tags LGPD (informar em terraform.tfvars)."
  type        = string
  default     = ""
}
