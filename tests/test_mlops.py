"""Testes unitários offline para a camada MLOps (classificação de risco e formatação de alertas)."""

from mlops.serving.risk_alert_notifier import (
    classify_injury_risk,
    format_high_risk_alert_message,
)


def test_classify_injury_risk_thresholds() -> None:
    assert classify_injury_risk(0.82) == "ALTO"
    assert classify_injury_risk(0.65) == "ALTO"
    assert classify_injury_risk(0.50) == "MODERADO"
    assert classify_injury_risk(0.40) == "MODERADO"
    assert classify_injury_risk(0.15) == "BAIXO"


def test_format_high_risk_alert_message_groups_by_club_with_shapley() -> None:
    sample = [
        {
            "nome_atleta": "Guga",
            "posicao": "Defence",
            "nome_clube": "Fluminense FC",
            "probabilidade_lesao": 0.784,
            "acwr_carga_aguda_cronica": 2.41,
            "top_fator_risco_1": "acwr_carga_aguda_cronica",
            "impacto_fator_1": 0.214,
            "top_fator_risco_2": "sprints_totais",
            "impacto_fator_2": 0.118,
        },
        {
            "nome_atleta": "Ayrton Lucas",
            "posicao": "Defence",
            "nome_clube": "CR Flamengo",
            "probabilidade_lesao": 0.691,
            "acwr_carga_aguda_cronica": 1.65,
            "top_fator_risco_1": "nivel_fadiga_ck",
            "impacto_fator_1": 0.185,
            "top_fator_risco_2": "acwr_carga_aguda_cronica",
            "impacto_fator_2": 0.092,
        },
    ]

    msg = format_high_risk_alert_message(sample)
    assert "2 atleta(s) sinalizado(s)" in msg
    assert "CR Flamengo (1):" in msg
    assert "Fluminense FC (1):" in msg
    assert "78.4% risco" in msg
    assert "Shapley: acwr_carga_aguda_cronica (+0.214)" in msg


def test_format_high_risk_alert_message_handles_empty_list() -> None:
    msg = format_high_risk_alert_message([])
    assert "Nenhum atleta" in msg
