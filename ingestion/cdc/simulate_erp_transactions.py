"""Simulador OLTP do ERP Financeiro dos 4 Grandes do RJ (Cloud SQL PostgreSQL 16 -> Datastream CDC).

Modos de execução:
- `--mode init`: executa `setup_postgres_cdc.sql` (tabelas, privilégios REPLICATION, publication e slot).
- `--mode seed`: insere o snapshot inicial (1.500 faturas de sócios-torcedores + 48 parcelas de patrocínio/TV/licenciamento).
- `--mode cdc-events`: aplica mutações reais após o backfill (`+50 INSERT`, `40 UPDATE PENDENTE->PAGO`,
  `10 UPDATE PAGO->ESTORNADO` e `5 DELETE` físicos) para provar captura de CDC ao vivo no BigQuery.

A senha do banco é lida exclusivamente do Secret Manager (`erp-postgres-admin-password`) ou via
variável de ambiente `PGPASSWORD` em testes locais (nunca hardcoded).
"""

from __future__ import annotations

import argparse
import os
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

RJ_CLUB_IDS: tuple[int, ...] = (1783, 1780, 1765, 1770)

SPONSOR_CONTRACTS: list[dict[str, Any]] = [
    # Flamengo (1783)
    {
        "id_clube": 1783,
        "categoria_receita": "PATROCINIO_MASTER",
        "parceiro": "Pixbet Master RJ",
        "valor_mensal": 8500000.00,
    },
    {
        "id_clube": 1783,
        "categoria_receita": "FORNECEDOR_ESPORTIVO",
        "parceiro": "Adidas Brasil",
        "valor_mensal": 4200000.00,
    },
    {
        "id_clube": 1783,
        "categoria_receita": "DIREITOS_TV",
        "parceiro": "Libra Broadcast",
        "valor_mensal": 11500000.00,
    },
    {
        "id_clube": 1783,
        "categoria_receita": "LICENCIAMENTO_LOJAS",
        "parceiro": "Lojas Oficiais Nação",
        "valor_mensal": 2100000.00,
    },
    # Botafogo (1770)
    {
        "id_clube": 1770,
        "categoria_receita": "PATROCINIO_MASTER",
        "parceiro": "VBet Estrela Solitária",
        "valor_mensal": 4600000.00,
    },
    {
        "id_clube": 1770,
        "categoria_receita": "FORNECEDOR_ESPORTIVO",
        "parceiro": "Reebok Brasil",
        "valor_mensal": 2300000.00,
    },
    {
        "id_clube": 1770,
        "categoria_receita": "DIREITOS_TV",
        "parceiro": "LFU Broadcast",
        "valor_mensal": 6800000.00,
    },
    {
        "id_clube": 1770,
        "categoria_receita": "LICENCIAMENTO_LOJAS",
        "parceiro": "Botafogo Store RJ",
        "valor_mensal": 1250000.00,
    },
    # Fluminense (1765)
    {
        "id_clube": 1765,
        "categoria_receita": "PATROCINIO_MASTER",
        "parceiro": "Superbet Tricolor",
        "valor_mensal": 4300000.00,
    },
    {
        "id_clube": 1765,
        "categoria_receita": "FORNECEDOR_ESPORTIVO",
        "parceiro": "Umbro Brasil",
        "valor_mensal": 1950000.00,
    },
    {
        "id_clube": 1765,
        "categoria_receita": "DIREITOS_TV",
        "parceiro": "LFU Broadcast",
        "valor_mensal": 6400000.00,
    },
    {
        "id_clube": 1765,
        "categoria_receita": "LICENCIAMENTO_LOJAS",
        "parceiro": "Lojas Oficiais Flu",
        "valor_mensal": 1100000.00,
    },
    # Vasco (1780)
    {
        "id_clube": 1780,
        "categoria_receita": "PATROCINIO_MASTER",
        "parceiro": "Betfair Colina",
        "valor_mensal": 3900000.00,
    },
    {
        "id_clube": 1780,
        "categoria_receita": "FORNECEDOR_ESPORTIVO",
        "parceiro": "Kappa Brasil",
        "valor_mensal": 1750000.00,
    },
    {
        "id_clube": 1780,
        "categoria_receita": "DIREITOS_TV",
        "parceiro": "LFU Broadcast",
        "valor_mensal": 6100000.00,
    },
    {
        "id_clube": 1780,
        "categoria_receita": "LICENCIAMENTO_LOJAS",
        "parceiro": "Gigante da Colina Store",
        "valor_mensal": 1050000.00,
    },
]

PAYMENT_METHODS: tuple[str, ...] = ("PIX", "CARTAO_CREDITO", "BOLETO")
DEFAULT_PLANS: tuple[tuple[str, float], ...] = (
    ("BRONZE", 59.90),
    ("PRATA", 119.90),
    ("OURO", 199.90),
    ("DIAMANTE", 349.90),
)


@dataclass(frozen=True)
class MemberRecord:
    id_socio: str
    id_clube: int
    plano: str
    valor_mensalidade_brl: float


def build_offline_members(total_members: int = 500, seed: int = 42) -> list[MemberRecord]:
    """Gera cadastro determinístico de 500 sócios dos 4 grandes do RJ para uso offline/testes."""
    rng = random.Random(seed)
    members: list[MemberRecord] = []
    for idx in range(1, total_members + 1):
        club_id = RJ_CLUB_IDS[(idx - 1) % len(RJ_CLUB_IDS)]
        plano, valor = rng.choice(DEFAULT_PLANS)
        members.append(
            MemberRecord(
                id_socio=f"SOC_{idx:05d}",
                id_clube=club_id,
                plano=plano,
                valor_mensalidade_brl=valor,
            )
        )
    return members


def fetch_bq_members(project_id: str) -> list[MemberRecord]:
    """Carrega os 500 sócios reais já existentes em `raw.socio_torcedor_crm` para 100% de integridade."""
    from google.cloud import bigquery

    client = bigquery.Client(project=project_id)
    query = f"""
        SELECT id_socio, id_clube, plano, valor_mensalidade_brl
        FROM `{project_id}.raw.socio_torcedor_crm`
        WHERE id_clube IN (1783, 1780, 1765, 1770)
        ORDER BY id_socio
    """
    cfg = bigquery.QueryJobConfig(
        labels={"platform": "matchday", "layer": "cdc_seed", "datacloud": "antigravity"}
    )
    rows = list(client.query(query, job_config=cfg).result())
    if not rows:
        return build_offline_members()
    return [
        MemberRecord(
            id_socio=str(r["id_socio"]),
            id_clube=int(r["id_clube"]),
            plano=str(r["plano"]),
            valor_mensalidade_brl=float(r["valor_mensalidade_brl"]),
        )
        for r in rows
    ]


def generate_initial_invoices(
    members: list[MemberRecord],
    competencias: tuple[str, ...] = ("2026-10", "2026-11", "2026-12"),
    seed: int = 2026,
) -> list[dict[str, Any]]:
    """Gera 1.500 faturas iniciais (500 sócios x 3 competências) com distribuição realista."""
    rng = random.Random(seed)
    now_utc = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
    invoices: list[dict[str, Any]] = []

    for comp in competencias:
        year, month = (int(x) for x in comp.split("-"))
        due_date = date(year, month, 10)
        for member in members:
            roll = rng.random()
            if comp == "2026-12":
                # Mês corrente mantém parcela PENDENTE para ser liquidada ao vivo no drill CDC
                if roll < 0.70:
                    status = "PAGO"
                elif roll < 0.88:
                    status = "PENDENTE"
                elif roll < 0.96:
                    status = "ATRASADO"
                else:
                    status = "ESTORNADO"
            else:
                if roll < 0.86:
                    status = "PAGO"
                elif roll < 0.94:
                    status = "ATRASADO"
                elif roll < 0.98:
                    status = "ESTORNADO"
                else:
                    status = "PENDENTE"

            valor_cobrado = round(member.valor_mensalidade_brl, 2)
            valor_liquidado = valor_cobrado if status == "PAGO" else 0.00
            data_liq = (
                datetime(year, month, rng.randint(5, 12), 14, rng.randint(0, 59), tzinfo=UTC)
                if status == "PAGO"
                else None
            )

            invoices.append(
                {
                    "id_fatura": f"FAT-{comp.replace('-', '')}-{member.id_socio}",
                    "id_socio": member.id_socio,
                    "id_clube": member.id_clube,
                    "competencia": comp,
                    "plano": member.plano,
                    "valor_cobrado_brl": valor_cobrado,
                    "valor_liquidado_brl": valor_liquidado,
                    "meio_pagamento": rng.choice(PAYMENT_METHODS),
                    "status_fatura": status,
                    "data_vencimento": due_date,
                    "data_liquidacao": data_liq,
                    "updated_at": now_utc,
                }
            )
    return invoices


def generate_initial_sponsorships(
    competencias: tuple[str, ...] = ("2026-10", "2026-11", "2026-12"),
) -> list[dict[str, Any]]:
    """Gera 48 parcelas (4 clubes x 4 categorias x 3 competências) de receita comercial/TV."""
    now_utc = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
    records: list[dict[str, Any]] = []
    for comp in competencias:
        year, month = (int(x) for x in comp.split("-"))
        prev_date = date(year, month, 15)
        for idx, contract in enumerate(SPONSOR_CONTRACTS, start=1):
            is_december_pending = comp == "2026-12" and contract["categoria_receita"] in {
                "LICENCIAMENTO_LOJAS",
                "FORNECEDOR_ESPORTIVO",
            }
            status = "PREVISTO" if is_december_pending else "LIQUIDADO"
            valor_prev = round(float(contract["valor_mensal"]), 2)
            valor_rec = 0.00 if status == "PREVISTO" else valor_prev
            data_rec = None if status == "PREVISTO" else prev_date + timedelta(days=1)

            records.append(
                {
                    "id_lancamento": f"PAT-{comp.replace('-', '')}-{contract['id_clube']}-{idx:02d}",
                    "id_clube": int(contract["id_clube"]),
                    "categoria_receita": str(contract["categoria_receita"]),
                    "parceiro": str(contract["parceiro"]),
                    "competencia": comp,
                    "valor_previsto_brl": valor_prev,
                    "valor_recebido_brl": valor_rec,
                    "status_parcela": status,
                    "data_prevista": prev_date,
                    "data_recebimento": data_rec,
                    "updated_at": now_utc,
                }
            )
    return records


def generate_cdc_new_invoices(
    members: list[MemberRecord],
    count: int = 50,
    seed: int = 999,
) -> list[dict[str, Any]]:
    """Gera +50 novas faturas avulsas (upgrade de plano / adesão matchday) para evento INSERT CDC."""
    rng = random.Random(seed)
    now_utc = datetime.now(UTC)
    sample = members[:count]
    new_rows: list[dict[str, Any]] = []
    for idx, member in enumerate(sample, start=1):
        valor = round(member.valor_mensalidade_brl, 2)
        new_rows.append(
            {
                "id_fatura": f"FAT-202612-CDC-{idx:03d}",
                "id_socio": member.id_socio,
                "id_clube": member.id_clube,
                "competencia": "2026-12",
                "plano": member.plano,
                "valor_cobrado_brl": valor,
                "valor_liquidado_brl": valor,
                "meio_pagamento": rng.choice(PAYMENT_METHODS),
                "status_fatura": "PAGO",
                "data_vencimento": date(2026, 12, 28),
                "data_liquidacao": now_utc,
                "updated_at": now_utc,
            }
        )
    return new_rows


def _get_admin_password(project_id: str, secret_id: str = "erp-postgres-admin-password") -> str:
    env_pw = os.getenv("PGPASSWORD")
    if env_pw:
        return env_pw
    from google.cloud import secretmanager

    sm = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
    resp = sm.access_secret_version(request={"name": name})
    return resp.payload.data.decode("utf-8")


def _connect_pg(host: str, dbname: str, user: str, password: str) -> Any:
    import psycopg

    return psycopg.connect(
        host=host,
        port=5432,
        dbname=dbname,
        user=user,
        password=password,
        connect_timeout=15,
    )


def run_init_sql(host: str, dbname: str, user: str, password: str) -> None:
    sql_path = Path(__file__).parent / "setup_postgres_cdc.sql"
    sql_blocks = [
        block.strip()
        for block in sql_path.read_text(encoding="utf-8").split("-- SLOT_CREATION_STEP")
        if block.strip()
    ]
    with _connect_pg(host, dbname, user, password) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for block in sql_blocks:
                cur.execute(block)
    print(
        f"[CDC INIT OK] Tabelas, privilégios REPLICATION, publication e slot configurados em {host}/{dbname}."
    )


def run_seed(project_id: str, host: str, dbname: str, user: str, password: str) -> dict[str, int]:
    members = fetch_bq_members(project_id)
    invoices = generate_initial_invoices(members)
    sponsorships = generate_initial_sponsorships()

    inv_sql = """
        INSERT INTO public.faturas_socio_torcedor (
            id_fatura, id_socio, id_clube, competencia, plano,
            valor_cobrado_brl, valor_liquidado_brl, meio_pagamento,
            status_fatura, data_vencimento, data_liquidacao, updated_at
        ) VALUES (
            %(id_fatura)s, %(id_socio)s, %(id_clube)s, %(competencia)s, %(plano)s,
            %(valor_cobrado_brl)s, %(valor_liquidado_brl)s, %(meio_pagamento)s,
            %(status_fatura)s, %(data_vencimento)s, %(data_liquidacao)s, %(updated_at)s
        )
        ON CONFLICT (id_fatura) DO NOTHING
    """
    pat_sql = """
        INSERT INTO public.receitas_patrocinio_licenciamento (
            id_lancamento, id_clube, categoria_receita, parceiro, competencia,
            valor_previsto_brl, valor_recebido_brl, status_parcela,
            data_prevista, data_recebimento, updated_at
        ) VALUES (
            %(id_lancamento)s, %(id_clube)s, %(categoria_receita)s, %(parceiro)s, %(competencia)s,
            %(valor_previsto_brl)s, %(valor_recebido_brl)s, %(status_parcela)s,
            %(data_prevista)s, %(data_recebimento)s, %(updated_at)s
        )
        ON CONFLICT (id_lancamento) DO NOTHING
    """

    with _connect_pg(host, dbname, user, password) as conn:
        with conn.cursor() as cur:
            cur.executemany(inv_sql, invoices)
            cur.executemany(pat_sql, sponsorships)
        conn.commit()

    summary = {"faturas_seed": len(invoices), "patrocinios_seed": len(sponsorships)}
    print(f"[CDC SEED OK] Snapshot inicial gravado no Cloud SQL PostgreSQL: {summary}")
    return summary


def run_cdc_events(
    project_id: str, host: str, dbname: str, user: str, password: str
) -> dict[str, int]:
    """Executa mutações reais (INSERT, UPDATE, DELETE) para validar CDC contínuo via WAL."""
    members = fetch_bq_members(project_id)
    new_invoices = generate_cdc_new_invoices(members, count=50)
    now_utc = datetime.now(UTC)

    insert_sql = """
        INSERT INTO public.faturas_socio_torcedor (
            id_fatura, id_socio, id_clube, competencia, plano,
            valor_cobrado_brl, valor_liquidado_brl, meio_pagamento,
            status_fatura, data_vencimento, data_liquidacao, updated_at
        ) VALUES (
            %(id_fatura)s, %(id_socio)s, %(id_clube)s, %(competencia)s, %(plano)s,
            %(valor_cobrado_brl)s, %(valor_liquidado_brl)s, %(meio_pagamento)s,
            %(status_fatura)s, %(data_vencimento)s, %(data_liquidacao)s, %(updated_at)s
        )
        ON CONFLICT (id_fatura) DO NOTHING
    """

    with _connect_pg(host, dbname, user, password) as conn:
        with conn.cursor() as cur:
            # 1. +50 INSERTs de novas faturas
            cur.executemany(insert_sql, new_invoices)
            n_inserts = len(new_invoices)

            # 2. 40 UPDATEs: liquidação de faturas PENDENTE -> PAGO via PIX
            cur.execute(
                """
                UPDATE public.faturas_socio_torcedor
                SET status_fatura = 'PAGO',
                    valor_liquidado_brl = valor_cobrado_brl,
                    data_liquidacao = %s,
                    updated_at = %s
                WHERE id_fatura IN (
                    SELECT id_fatura
                    FROM public.faturas_socio_torcedor
                    WHERE status_fatura = 'PENDENTE'
                    ORDER BY id_fatura
                    LIMIT 40
                )
                """,
                (now_utc, now_utc),
            )
            n_updates_paid = cur.rowcount

            # 3. 10 UPDATEs: chargeback/estorno PAGO -> ESTORNADO
            cur.execute(
                """
                UPDATE public.faturas_socio_torcedor
                SET status_fatura = 'ESTORNADO',
                    valor_liquidado_brl = 0.00,
                    updated_at = %s
                WHERE id_fatura IN (
                    SELECT id_fatura
                    FROM public.faturas_socio_torcedor
                    WHERE status_fatura = 'PAGO'
                      AND id_fatura NOT LIKE 'FAT-202612-CDC-%%'
                    ORDER BY id_fatura DESC
                    LIMIT 10
                )
                """,
                (now_utc,),
            )
            n_updates_refund = cur.rowcount

            # 4. 5 DELETEs físicos (testando soft delete datastream_metadata.is_deleted = TRUE no BQ)
            cur.execute(
                """
                DELETE FROM public.faturas_socio_torcedor
                WHERE id_fatura IN (
                    SELECT id_fatura
                    FROM public.faturas_socio_torcedor
                    WHERE status_fatura = 'ATRASADO'
                    ORDER BY id_fatura
                    LIMIT 5
                )
                """
            )
            n_deletes = cur.rowcount

            # 5. Liquidação de 4 parcelas de patrocínio/licenciamento (PREVISTO -> LIQUIDADO)
            cur.execute(
                """
                UPDATE public.receitas_patrocinio_licenciamento
                SET status_parcela = 'LIQUIDADO',
                    valor_recebido_brl = valor_previsto_brl,
                    data_recebimento = %s,
                    updated_at = %s
                WHERE id_lancamento IN (
                    SELECT id_lancamento
                    FROM public.receitas_patrocinio_licenciamento
                    WHERE status_parcela = 'PREVISTO'
                    ORDER BY id_lancamento
                    LIMIT 4
                )
                """,
                (date(2026, 12, 29), now_utc),
            )
            n_pat_updates = cur.rowcount

        conn.commit()

    summary = {
        "faturas_insert": n_inserts,
        "faturas_update_pago": n_updates_paid,
        "faturas_update_estornado": n_updates_refund,
        "faturas_delete": n_deletes,
        "patrocinios_update_liquidado": n_pat_updates,
    }
    print(
        f"[CDC EVENTS OK] Mutações OLTP aplicadas no PostgreSQL (aguardando Datastream WAL): {summary}"
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Simulador OLTP ERP Financeiro (PostgreSQL -> Datastream CDC)"
    )
    parser.add_argument("--project-id", default="matchday-data-platform-dev")
    parser.add_argument(
        "--host", required=True, help="IP público da instância Cloud SQL PostgreSQL"
    )
    parser.add_argument("--dbname", default="erp_financeiro")
    parser.add_argument("--user", default="postgres_admin")
    parser.add_argument(
        "--mode",
        choices=["init", "seed", "init-and-seed", "cdc-events"],
        required=True,
    )
    args = parser.parse_args()

    password = _get_admin_password(args.project_id)

    if args.mode in {"init", "init-and-seed"}:
        run_init_sql(args.host, args.dbname, args.user, password)
    if args.mode in {"seed", "init-and-seed"}:
        run_seed(args.project_id, args.host, args.dbname, args.user, password)
    if args.mode == "cdc-events":
        run_cdc_events(args.project_id, args.host, args.dbname, args.user, password)


if __name__ == "__main__":
    main()
