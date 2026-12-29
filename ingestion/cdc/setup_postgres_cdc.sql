-- =============================================================================
-- Matchday Data Platform — Setup PostgreSQL 16 para CDC (Google Cloud Datastream)
-- Tabelas OLTP do ERP Financeiro dos 4 Grandes do RJ (Flamengo, Vasco, Fluminense, Botafogo)
-- =============================================================================

-- 1. Tabela de Faturas Recorrentes de Sócio-Torcedor (PK obrigatória para UPSERT no BigQuery)
CREATE TABLE IF NOT EXISTS public.faturas_socio_torcedor (
    id_fatura VARCHAR(32) PRIMARY KEY,
    id_socio VARCHAR(16) NOT NULL,
    id_clube INTEGER NOT NULL,
    competencia VARCHAR(7) NOT NULL, -- YYYY-MM
    plano VARCHAR(32) NOT NULL,
    valor_cobrado_brl NUMERIC(10, 2) NOT NULL,
    valor_liquidado_brl NUMERIC(10, 2) NOT NULL DEFAULT 0.00,
    meio_pagamento VARCHAR(24) NOT NULL,
    status_fatura VARCHAR(24) NOT NULL, -- PENDENTE, PAGO, ATRASADO, ESTORNADO
    data_vencimento DATE NOT NULL,
    data_liquidacao TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Tabela de Parcelas de Patrocínio, Direitos de TV e Licenciamento dos 4 Grandes do RJ
CREATE TABLE IF NOT EXISTS public.receitas_patrocinio_licenciamento (
    id_lancamento VARCHAR(32) PRIMARY KEY,
    id_clube INTEGER NOT NULL,
    categoria_receita VARCHAR(40) NOT NULL, -- PATROCINIO_MASTER, FORNECEDOR_ESPORTIVO, DIREITOS_TV, LICENCIAMENTO_LOJAS
    parceiro VARCHAR(80) NOT NULL,
    competencia VARCHAR(7) NOT NULL, -- YYYY-MM
    valor_previsto_brl NUMERIC(12, 2) NOT NULL,
    valor_recebido_brl NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
    status_parcela VARCHAR(24) NOT NULL, -- PREVISTO, LIQUIDADO, ATRASADO
    data_prevista DATE NOT NULL,
    data_recebimento DATE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Privilégios mínimos de leitura + replicação lógica para o usuário do Datastream
ALTER USER postgres_admin WITH REPLICATION;
ALTER USER datastream_user WITH REPLICATION;
GRANT USAGE ON SCHEMA public TO datastream_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO datastream_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO datastream_user;

-- 4. Publication (pgoutput) + Logical Replication Slot (idempotente)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'matchday_cdc_pub') THEN
        CREATE PUBLICATION matchday_cdc_pub FOR TABLE
            public.faturas_socio_torcedor,
            public.receitas_patrocinio_licenciamento;
    END IF;
END
$$;

-- SLOT_CREATION_STEP
-- Nota PostgreSQL: pg_create_logical_replication_slot exige sessão isolada (sem writes na mesma transação).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'matchday_cdc_slot') THEN
        PERFORM pg_create_logical_replication_slot('matchday_cdc_slot', 'pgoutput');
    END IF;
END
$$;
