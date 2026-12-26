"""Testes unitários offline para orquestração (Cloud Workflows YAML, Airflow DAG e CI/CD)."""

from __future__ import annotations

import ast
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


def test_cloud_workflows_yaml_valid_structure() -> None:
    for wf_file in (
        ROOT / "orchestration/workflows/daily_matchday_etl.yaml",
        ROOT / "orchestration/workflows/weekly_injury_mlops.yaml",
    ):
        assert wf_file.exists(), f"Workflow ausente: {wf_file}"
        parsed = yaml.safe_load(wf_file.read_text(encoding="utf-8"))
        assert "main" in parsed
        assert "steps" in parsed["main"]
        assert len(parsed["main"]["steps"]) >= 4


def test_airflow_dag_syntax_and_resilience_config() -> None:
    dag_file = ROOT / "orchestration/airflow/dags/matchday_e2e_dag.py"
    source = dag_file.read_text(encoding="utf-8")

    # Valida sintaxe Python via AST sem exigir apache-airflow instalado no venv local
    ast.parse(source)

    assert "retry_exponential_backoff" in source
    assert "on_failure_callback" in source
    assert "execution_timeout" in source
    assert "catchup=False" in source
    assert "TaskGroup" in source


def test_github_actions_ci_cd_exist_and_valid_yaml() -> None:
    ci_path = ROOT / ".github/workflows/ci.yml"
    cd_path = ROOT / ".github/workflows/cd.yml"
    assert ci_path.exists()
    assert cd_path.exists()

    ci_doc = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    cd_doc = yaml.safe_load(cd_path.read_text(encoding="utf-8"))
    assert "python-quality-and-tests" in ci_doc["jobs"]
    assert "terraform-iac-checks" in ci_doc["jobs"]
    assert "deploy-prod" in cd_doc["jobs"]
    assert cd_doc["jobs"]["deploy-prod"]["environment"] == "production"
