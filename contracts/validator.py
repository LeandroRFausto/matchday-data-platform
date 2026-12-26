"""Motor de Data Contracts (YAML + Pydantic) com detecção de Schema Drift e roteamento para DLQ.

Resolve diretamente dois cenários críticos de produção:
1. Qualidade por registro: isola payloads inválidos (nulos, valores negativos, tipos quebrados)
   para a lista `invalidos` (DLQ/Quarentena) sem derrubar o pipeline inteiro.
2. Schema Drift (quebra de contrato na fonte): se a API externa renomear uma coluna obrigatória
   (ex.: `distancia_metros` -> `dist_m`) em todos os registros do lote, levanta `SchemaDriftError`
   imediatamente antes de sobrescrever a camada Silver/Gold.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

SCHEMAS_DIR = Path(__file__).parent / "schemas"


class SchemaDriftError(ValueError):
    """Exceção disparada quando o lote sofre quebra estrutural de contrato (schema drift)."""

    def __init__(self, contract_name: str, missing_columns: list[str], message: str) -> None:
        self.contract_name = contract_name
        self.missing_columns = missing_columns
        super().__init__(message)


class FootballDataMatchContract(BaseModel):
    """Contrato para partidas reais vindas da API football-data.org (v4)."""

    model_config = ConfigDict(extra="ignore")

    id_partida: int = Field(..., gt=0)
    codigo_competicao: str = Field(..., min_length=2)
    temporada: int = Field(..., ge=2000, le=2100)
    rodada: int | None = Field(default=None, ge=1)
    status: str = Field(..., min_length=2)
    data_partida_utc: datetime
    id_clube_mandante: int = Field(..., gt=0)
    nome_clube_mandante: str = Field(..., min_length=2)
    id_clube_visitante: int = Field(..., gt=0)
    nome_clube_visitante: str = Field(..., min_length=2)
    gols_mandante: int | None = Field(default=None, ge=0)
    gols_visitante: int | None = Field(default=None, ge=0)


class StatsBombEventContract(BaseModel):
    """Contrato para eventos táticos achatados do StatsBomb Open Data."""

    model_config = ConfigDict(extra="ignore")

    id_evento: str = Field(..., min_length=1)
    id_partida: int = Field(..., gt=0)
    minuto: int = Field(..., ge=0, le=150)
    segundo: int = Field(..., ge=0, le=59)
    tipo_evento: str = Field(..., min_length=1)
    id_clube: int = Field(..., gt=0)
    nome_clube: str = Field(..., min_length=1)
    id_atleta: int | None = Field(default=None, gt=0)
    nome_atleta: str | None = None
    pos_x: float | None = Field(default=None, ge=0.0, le=125.0)
    pos_y: float | None = Field(default=None, ge=0.0, le=85.0)
    statsbomb_xg: float | None = Field(default=None, ge=0.0, le=1.0)
    resultado_finalizacao: str | None = None


class TelemetriaPartidaContract(BaseModel):
    """Contrato para telemetria física / GPS de atletas (base do exercício Coploy + MLOps)."""

    model_config = ConfigDict(extra="ignore")

    id_evento: str = Field(..., min_length=1)
    id_atleta: int = Field(..., gt=0)
    id_partida: int = Field(..., gt=0)
    distancia_metros: float = Field(..., ge=0.0, le=20000.0)
    sprints_alta_intensidade: int = Field(default=0, ge=0, le=200)
    minutos_jogados: int = Field(default=90, ge=0, le=130)
    velocidade_max_kmh: float | None = Field(default=None, ge=0.0, le=45.0)
    updated_at: datetime

    @field_validator("distancia_metros", mode="before")
    @classmethod
    def reject_boolean_as_number(cls, value: Any) -> Any:
        # Em Python, bool é subclasse de int; bloqueamos True/False como distância válida.
        if isinstance(value, bool):
            raise ValueError("distancia_metros não pode ser booleano")
        return value


class BilheteriaEventoContract(BaseModel):
    """Contrato para eventos em tempo real de bilheteria e catraca (Pub/Sub -> Dataflow)."""

    model_config = ConfigDict(extra="ignore")

    id_evento: str = Field(..., min_length=1)
    id_partida: int = Field(..., gt=0)
    id_setor: str = Field(..., min_length=1)
    id_socio: str | None = None
    tipo_movimento: Literal["COMPRA", "CHECKIN_CATRACA", "CANCELAMENTO"]
    valor_ingresso_brl: float = Field(..., ge=0.0, le=50000.0)
    event_timestamp: datetime


CONTRACT_REGISTRY: dict[str, type[BaseModel]] = {
    "football_data_matches": FootballDataMatchContract,
    "statsbomb_events": StatsBombEventContract,
    "telemetria_partidas": TelemetriaPartidaContract,
    "bilheteria_eventos": BilheteriaEventoContract,
}


@dataclass
class ContractValidationReport:
    """Resultado estruturado da validação de um lote de registros."""

    contract_name: str
    total_records: int
    valid_records: list[dict[str, Any]] = field(default_factory=list)
    invalid_records: list[dict[str, Any]] = field(default_factory=list)
    missing_contract_columns: list[str] = field(default_factory=list)

    @property
    def dlq_rate_pct(self) -> float:
        if self.total_records == 0:
            return 0.0
        return round((len(self.invalid_records) / self.total_records) * 100.0, 4)


def load_contract_spec(contract_name: str) -> dict[str, Any]:
    """Carrega o arquivo YAML declarativo do contrato."""
    yaml_path = SCHEMAS_DIR / f"{contract_name}.yaml"
    if not yaml_path.exists():
        raise FileNotFoundError(f"Especificação YAML não encontrada para o contrato: {yaml_path}")
    with yaml_path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _detect_batch_schema_drift(
    records: list[dict[str, Any]],
    required_columns: list[str],
) -> list[str]:
    """Identifica colunas obrigatórias completamente ausentes em todo o lote (schema drift)."""
    if not records:
        return []
    present_keys: set[str] = set()
    for rec in records:
        if isinstance(rec, dict):
            present_keys.update(rec.keys())
    return [col for col in required_columns if col not in present_keys]


def validate_records(
    contract_name: str,
    records: list[dict[str, Any]],
    *,
    raise_on_schema_drift: bool | None = None,
) -> ContractValidationReport:
    """Valida um lote de registros contra o contrato YAML + Pydantic.

    Retorna `ContractValidationReport` com `valid_records` (prontos para ingestão) e
    `invalid_records` (roteados para DLQ com motivo estruturado).
    Dispara `SchemaDriftError` se uma coluna obrigatória desaparecer de todo o lote
    e a política do contrato for `fail_fast`.
    """
    if contract_name not in CONTRACT_REGISTRY:
        raise KeyError(f"Contrato não registrado: {contract_name}")

    spec = load_contract_spec(contract_name)
    model_cls = CONTRACT_REGISTRY[contract_name]
    required_columns: list[str] = spec.get("required_columns", [])
    policy = spec.get("schema_drift_policy", "fail_fast")

    should_fail_fast = (
        raise_on_schema_drift if raise_on_schema_drift is not None else (policy == "fail_fast")
    )

    missing_cols = _detect_batch_schema_drift(records, required_columns)
    if missing_cols and should_fail_fast:
        raise SchemaDriftError(
            contract_name=contract_name,
            missing_columns=missing_cols,
            message=(
                f"[SCHEMA DRIFT DETECTADO] Contrato '{contract_name}' bloqueou o lote: "
                f"colunas obrigatórias ausentes em 100% dos registros: {missing_cols}"
            ),
        )

    valid: list[dict[str, Any]] = []
    invalid: list[dict[str, Any]] = []

    for record in records:
        if not isinstance(record, dict):
            invalid.append(
                {
                    "contract_name": contract_name,
                    "payload_original": record,
                    "motivo": "Registro não é um objeto JSON (dict)",
                }
            )
            continue
        try:
            parsed = model_cls.model_validate(record)
            valid.append(parsed.model_dump(mode="json"))
        except ValidationError as exc:
            invalid.append(
                {
                    "contract_name": contract_name,
                    "payload_original": record,
                    "motivo": exc.errors(include_url=False, include_context=False),
                }
            )

    return ContractValidationReport(
        contract_name=contract_name,
        total_records=len(records),
        valid_records=valid,
        invalid_records=invalid,
        missing_contract_columns=missing_cols,
    )
