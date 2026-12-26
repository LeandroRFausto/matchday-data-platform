"""Data Contracts declarativos (YAML + Pydantic) para validação e bloqueio de Schema Drift."""

from contracts.validator import (
    BilheteriaEventoContract,
    ContractValidationReport,
    FootballDataMatchContract,
    SchemaDriftError,
    StatsBombEventContract,
    TelemetriaPartidaContract,
    validate_records,
)

__all__ = [
    "BilheteriaEventoContract",
    "ContractValidationReport",
    "FootballDataMatchContract",
    "SchemaDriftError",
    "StatsBombEventContract",
    "TelemetriaPartidaContract",
    "validate_records",
]
