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

variable "enable_cdc_stack" {
  description = "Habilita a stack efêmera de CDC (Cloud SQL PostgreSQL 16 + Datastream Connection Profiles). Padrão false para custo R$ 0,00/h ocioso."
  type        = bool
  default     = false
}

variable "enable_datastream_stream" {
  description = "Inicia o Google Cloud Datastream Stream (RUNNING) após a criação da publication e replication slot no PostgreSQL."
  type        = bool
  default     = false
}

variable "cloudsql_tier" {
  description = "Tier da instância Cloud SQL PostgreSQL 16 durante o lab CDC (db-custom-1-3840 evita OOM com logical_decoding)."
  type        = string
  default     = "db-custom-1-3840"
}

variable "cdc_admin_cidr" {
  description = "CIDR temporário (/32) autorizado para carga inicial/simulação OLTP no PostgreSQL (passado via -var, nunca commitado no Git)."
  type        = string
  default     = ""
}
