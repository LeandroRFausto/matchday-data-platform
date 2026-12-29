"""Testes unitários offline para a Camada 7 — Simulador OLTP ERP Financeiro (PostgreSQL CDC)."""

from ingestion.cdc.simulate_erp_transactions import (
    RJ_CLUB_IDS,
    build_offline_members,
    generate_cdc_new_invoices,
    generate_initial_invoices,
    generate_initial_sponsorships,
)


def test_initial_invoices_cover_500_members_and_only_rj_big_4() -> None:
    members = build_offline_members(total_members=500, seed=42)
    invoices = generate_initial_invoices(members)

    assert len(members) == 500
    assert len(invoices) == 1500
    assert len({inv["id_fatura"] for inv in invoices}) == 1500
    assert {inv["id_clube"] for inv in invoices} == set(RJ_CLUB_IDS)

    # Garante que existem registros PENDENTE, PAGO, ATRASADO e ESTORNADO para o drill CDC
    statuses = {inv["status_fatura"] for inv in invoices}
    assert {"PAGO", "PENDENTE", "ATRASADO", "ESTORNADO"}.issubset(statuses)


def test_initial_sponsorships_have_48_rj_installments() -> None:
    sponsorships = generate_initial_sponsorships()

    assert len(sponsorships) == 48
    assert len({s["id_lancamento"] for s in sponsorships}) == 48
    assert {s["id_clube"] for s in sponsorships} == set(RJ_CLUB_IDS)
    assert any(s["status_parcela"] == "PREVISTO" for s in sponsorships)
    assert any(s["status_parcela"] == "LIQUIDADO" for s in sponsorships)


def test_cdc_new_invoices_are_unique_and_paid() -> None:
    members = build_offline_members(total_members=500, seed=42)
    new_rows = generate_cdc_new_invoices(members, count=50)

    assert len(new_rows) == 50
    assert all(r["id_fatura"].startswith("FAT-202612-CDC-") for r in new_rows)
    assert all(r["status_fatura"] == "PAGO" for r in new_rows)
    assert all(r["valor_liquidado_brl"] == r["valor_cobrado_brl"] for r in new_rows)
