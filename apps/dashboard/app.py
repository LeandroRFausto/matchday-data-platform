"""Matchday Intelligence Hub — Painel Streamlit para Comissão Técnica & Diretoria (4 Grandes do RJ).

Boas práticas aplicadas (foco entrevista GCP):
- `@st.cache_data(ttl=3600)` evitando recomputação no BigQuery a cada clique dos usuários.
- Consumo exclusivo da camada Gold e View Mascarada LGPD (`gold.vw_socio_torcedor_masked`).
- Design system minimalista (DM Sans + JetBrains Mono, toggle Light/Dark, KPI cards e tabelas HTML).
- Pronto para Cloud Run (scale-to-zero) protegido por IAP (Identity-Aware Proxy).
"""

from __future__ import annotations

import os
from html import escape

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from google.cloud import bigquery

PROJECT_ID = os.getenv("GCP_PROJECT_ID", "matchday-data-platform-dev")

st.set_page_config(
    page_title="Matchday Intelligence Hub | 4 Grandes do RJ",
    page_icon="◆",
    layout="wide",
    initial_sidebar_state="collapsed",
)

if "theme" not in st.session_state:
    st.session_state.theme = "light"


def toggle_theme() -> None:
    st.session_state.theme = "dark" if st.session_state.theme == "light" else "light"


IS_DARK = st.session_state.theme == "dark"

CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&display=swap');

:root {{
    --bg: {"#09090b" if IS_DARK else "#ffffff"};
    --bg-subtle: {"#0c0c0f" if IS_DARK else "#f9fafb"};
    --card: {"#0c0c0f" if IS_DARK else "#ffffff"};
    --card-hover: {"#131316" if IS_DARK else "#f4f4f5"};
    --border: {"#1e1e24" if IS_DARK else "#e4e4e7"};
    --border-subtle: {"#16161a" if IS_DARK else "#f0f0f2"};
    --text: {"#fafafa" if IS_DARK else "#09090b"};
    --text-muted: #71717a;
    --text-dim: {"#52525b" if IS_DARK else "#a1a1aa"};
    --accent: #2563eb;
    --green: {"#22c55e" if IS_DARK else "#16a34a"};
    --green-muted: {"rgba(34,197,94,0.12)" if IS_DARK else "rgba(22,163,74,0.08)"};
    --red: {"#ef4444" if IS_DARK else "#dc2626"};
    --red-muted: {"rgba(239,68,68,0.12)" if IS_DARK else "rgba(220,38,38,0.08)"};
    --amber: {"#f59e0b" if IS_DARK else "#d97706"};
    --amber-muted: {"rgba(245,158,11,0.12)" if IS_DARK else "rgba(217,119,6,0.08)"};
    --shadow: {"none" if IS_DARK else "0 1px 3px rgba(0,0,0,0.04), 0 1px 2px rgba(0,0,0,0.03)"};
    --radius: 10px;
}}

header[data-testid="stHeader"], #MainMenu, footer, [data-testid="stToolbar"],
[data-testid="stDecoration"], [data-testid="stStatusWidget"], .stDeployButton,
div[data-testid="stSidebarCollapsedControl"] {{
    display: none !important;
}}

html, body, [data-testid="stAppViewContainer"], [data-testid="stApp"], .main, .block-container, section[data-testid="stMain"] {{
    background-color: var(--bg) !important;
    color: var(--text) !important;
    font-family: 'DM Sans', -apple-system, sans-serif !important;
}}
.block-container {{
    padding: 1.75rem 2.25rem 3rem !important;
    max-width: 1360px !important;
}}
[data-testid="stHorizontalBlock"] {{ gap: 1.2rem !important; }}

.brand {{ display: flex; align-items: baseline; gap: 0.75rem; margin-bottom: 0.5rem; }}
.brand-name {{ font-size: 1.35rem; font-weight: 700; letter-spacing: -0.025em; color: var(--text); }}
.brand-sub {{ font-size: 0.82rem; color: var(--text-muted); }}

button[data-baseweb="tab"] {{
    background: transparent !important;
    color: var(--text-muted) !important;
    font-size: 0.84rem !important;
    font-weight: 500 !important;
    padding: 0.55rem 1rem !important;
    border: 1px solid transparent !important;
    border-radius: 7px !important;
    transition: all 0.18s ease !important;
}}
button[data-baseweb="tab"][aria-selected="true"] {{
    color: var(--text) !important;
    background: var(--card) !important;
    border-color: var(--border) !important;
}}
[data-baseweb="tab-highlight"], [data-baseweb="tab-border"] {{ display: none !important; }}
[data-baseweb="tab-list"] {{
    gap: 4px !important;
    background: var(--bg-subtle) !important;
    border: 1px solid var(--border) !important;
    border-radius: 10px !important;
    padding: 3px;
    margin-bottom: 1rem;
}}

.metric-card {{
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 1.15rem 1.3rem;
    box-shadow: var(--shadow);
    transition: border-color 0.2s ease, background-color 0.2s ease;
}}
.metric-card:hover {{ border-color: var(--accent); background: var(--card-hover); }}
.metric-label {{ font-size: 0.76rem; color: var(--text-muted); font-weight: 500; text-transform: uppercase; letter-spacing: 0.03em; }}
.metric-value {{ font-family: 'JetBrains Mono', monospace; font-size: 1.45rem; font-weight: 700; color: var(--text); letter-spacing: -0.03em; margin-top: 0.2rem; white-space: nowrap; }}
button[data-testid="stBaseButton-secondary"] {{
    background-color: var(--card) !important;
    color: var(--text) !important;
    border: 1px solid var(--border) !important;
    border-radius: 8px !important;
}}
button[data-testid="stBaseButton-secondary"]:hover {{
    background-color: var(--card-hover) !important;
    border-color: var(--accent) !important;
}}
[data-baseweb="select"] > div {{
    background-color: var(--card) !important;
    color: var(--text) !important;
    border-color: var(--border) !important;
}}
[data-baseweb="select"] span, [data-baseweb="select"] input {{
    color: var(--text) !important;
}}
label[data-testid="stWidgetLabel"] p {{
    color: var(--text-muted) !important;
}}
.metric-delta {{ font-size: 0.74rem; font-weight: 500; margin-top: 0.4rem; padding: 2px 8px; border-radius: 6px; display: inline-flex; align-items: center; gap: 3px; }}
.delta-up {{ color: var(--green); background: var(--green-muted); }}
.delta-down {{ color: var(--red); background: var(--red-muted); }}
.delta-warn {{ color: var(--amber); background: var(--amber-muted); }}

.chart-wrap {{
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 1.15rem 1.2rem 0.65rem;
    box-shadow: var(--shadow);
    margin-bottom: 1rem;
}}
.chart-title {{ font-size: 0.88rem; font-weight: 600; color: var(--text); }}
.chart-subtitle {{ font-size: 0.75rem; color: var(--text-muted); margin-bottom: 0.75rem; }}

.data-table {{ width: 100%; border-collapse: separate; border-spacing: 0; font-size: 0.8rem; }}
.data-table th {{
    text-align: left;
    padding: 0.6rem 0.75rem;
    color: var(--text-muted);
    font-weight: 600;
    font-size: 0.7rem;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    border-bottom: 1px solid var(--border);
}}
.data-table td {{
    padding: 0.62rem 0.75rem;
    color: var(--text);
    border-bottom: 1px solid var(--border-subtle);
    font-family: 'DM Sans', sans-serif;
}}
.data-table td.mono {{ font-family: 'JetBrains Mono', monospace; font-size: 0.76rem; }}
.data-table tr:last-child td {{ border-bottom: none; }}

.badge {{ display: inline-block; padding: 2px 9px; border-radius: 6px; font-size: 0.72rem; font-weight: 600; }}
.badge-green {{ color: var(--green); background: var(--green-muted); }}
.badge-red {{ color: var(--red); background: var(--red-muted); }}
.badge-amber {{ color: var(--amber); background: var(--amber-muted); }}
.badge-blue {{ color: var(--accent); background: rgba(37,99,235,0.12); }}
</style>
"""
st.markdown(CSS, unsafe_allow_html=True)

PLOT_LAYOUT = dict(
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(0,0,0,0)",
    font=dict(
        family="DM Sans, sans-serif",
        color="#3f3f46" if not IS_DARK else "#d4d4d8",
        size=11,
    ),
    margin=dict(l=0, r=0, t=12, b=0),
    xaxis=dict(
        gridcolor="rgba(0,0,0,0.06)" if not IS_DARK else "rgba(255,255,255,0.06)",
        zerolinecolor="rgba(0,0,0,0.06)" if not IS_DARK else "rgba(255,255,255,0.06)",
        tickfont=dict(size=10, color="#3f3f46" if not IS_DARK else "#d4d4d8"),
    ),
    yaxis=dict(
        gridcolor="rgba(0,0,0,0.06)" if not IS_DARK else "rgba(255,255,255,0.06)",
        zerolinecolor="rgba(0,0,0,0.06)" if not IS_DARK else "rgba(255,255,255,0.06)",
        tickfont=dict(size=10, color="#3f3f46" if not IS_DARK else "#d4d4d8"),
    ),
)


def metric_card(label: str, value: str, delta: str | None = None, delta_type: str = "up") -> None:
    cls = f"delta-{delta_type}"
    arrow = "↑" if delta_type == "up" else ("↓" if delta_type == "down" else "•")
    delta_html = f'<div class="metric-delta {cls}">{arrow} {escape(delta)}</div>' if delta else ""
    st.markdown(
        f"""
        <div class="metric-card">
            <div class="metric-label">{escape(label)}</div>
            <div class="metric-value">{escape(value)}</div>
            {delta_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def risk_badge(faixa: str) -> str:
    f = str(faixa).upper()
    if f == "ALTO":
        return '<span class="badge badge-red">ALTO</span>'
    if f == "MODERADO":
        return '<span class="badge badge-amber">MODERADO</span>'
    return '<span class="badge badge-green">BAIXO</span>'


@st.cache_data(ttl=3600, show_spinner=False)
def run_bq_query(sql: str) -> pd.DataFrame:
    """Executa leitura na Gold do BigQuery com cache de 1h (FinOps)."""
    client = bigquery.Client(project=PROJECT_ID)
    job = client.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            labels={"platform": "matchday", "layer": "dashboard", "datacloud": "antigravity"}
        ),
    )
    return job.to_dataframe()


# Header
head_left, head_right = st.columns([8, 1.3])
with head_left:
    st.markdown(
        """
        <div class="brand">
            <span class="brand-name">◆ Matchday Intelligence Hub</span>
            <span class="brand-sub">4 Grandes do RJ · BigQuery Gold + Vertex AI Registry + LGPD</span>
        </div>
        """,
        unsafe_allow_html=True,
    )
with head_right:
    theme_label = "☀️ Light" if IS_DARK else "🌙 Dark"
    st.button(theme_label, on_click=toggle_theme, use_container_width=True)

try:
    df_clubes = run_bq_query(
        f"SELECT * FROM `{PROJECT_ID}.gold.dim_clube` ORDER BY posicao_brasileirao ASC"
    )
    df_risco = run_bq_query(
        f"SELECT * FROM `{PROJECT_ID}.gold.fct_previsao_risco_lesao` ORDER BY probabilidade_lesao DESC"
    )
    df_metrics = run_bq_query(
        f"SELECT * FROM `{PROJECT_ID}.ml.model_comparison_metrics` ORDER BY roc_auc DESC"
    )
    df_bilheteria = run_bq_query(
        f"SELECT * FROM `{PROJECT_ID}.gold.fct_bilheteria_matchday` ORDER BY data_partida ASC, id_setor ASC"
    )
    df_socios = run_bq_query(
        f"SELECT * FROM `{PROJECT_ID}.gold.fct_receita_socio_torcedor` ORDER BY nome_clube, mrr_ativo_brl DESC"
    )
    df_masked = run_bq_query(
        f"SELECT id_socio, nome_clube, nome_mascarado, SUBSTR(cpf_hash_sha256, 1, 16) AS cpf_sha256_prefix, email_mascarado, plano, status_ativo FROM `{PROJECT_ID}.gold.vw_socio_torcedor_masked` LIMIT 8"
    )
    df_scd2 = run_bq_query(
        f"""
        SELECT a.nome_atleta, a.posicao, a.nome_clube, a.status_contrato, a.is_current,
               COUNT(f.id_partida) AS jogos_no_clube
        FROM `{PROJECT_ID}.gold.dim_atleta` a
        LEFT JOIN `{PROJECT_ID}.gold.fct_desempenho_partidas` f ON a.sk_atleta = f.sk_atleta
        WHERE a.id_atleta IN (SELECT id_atleta FROM `{PROJECT_ID}.gold.dim_atleta` GROUP BY 1 HAVING COUNT(*) > 1)
        GROUP BY 1,2,3,4,5
        ORDER BY a.nome_atleta, a.is_current
        """
    )
    df_finops = run_bq_query(
        f"SELECT SUM(total_jobs) AS jobs, ROUND(SUM(total_mib_faturados), 2) AS mib, ROUND(SUM(custo_estimado_usd), 4) AS usd FROM `{PROJECT_ID}.gold.vw_bq_finops_jobs`"
    )
    df_fluxo_caixa = run_bq_query(
        f"SELECT * FROM `{PROJECT_ID}.gold.fct_fluxo_caixa_clubes_rj` ORDER BY receita_liquida_realizada_brl DESC"
    )
except Exception as exc:
    st.error(f"Erro ao carregar dados do BigQuery (`{PROJECT_ID}`): {exc}")
    st.stop()

# KPIs Executivos
c1, c2, c3, c4 = st.columns(4)
with c1:
    total_alto = int((df_risco["faixa_risco"] == "ALTO").sum())
    metric_card(
        "Atletas em Risco ALTO",
        str(total_alto),
        delta="Vertex AI @champion (Batch)",
        delta_type="down" if total_alto > 0 else "up",
    )
with c2:
    mrr_total = float(df_socios["mrr_ativo_brl"].sum())
    metric_card(
        "MRR Sócio-Torcedor (RJ)",
        f"R$ {mrr_total:,.2f}",
        delta=f"{int(df_socios['socios_ativos'].sum())} sócios ativos",
        delta_type="up",
    )
with c3:
    rec_match = float(df_bilheteria["receita_liquida_brl"].sum())
    metric_card(
        "Bilheteria Clássicos RJ",
        f"R$ {rec_match:,.2f}",
        delta=f"{int(df_bilheteria['checkins_catraca'].sum())} check-ins streaming",
        delta_type="up",
    )
with c4:
    usd_bq = float(df_finops["usd"].iloc[0] or 0.0)
    mib_bq = float(df_finops["mib"].iloc[0] or 0.0)
    metric_card(
        "Custo BigQuery (30d)",
        f"US$ {usd_bq:.4f}",
        delta=f"{mib_bq:.1f} MiB · 0 Endpoints 24/7",
        delta_type="up",
    )

tab1, tab2, tab3, tab4 = st.tabs(
    [
        "⚽ Brasileirão 2026 - Clubes RJ",
        "🧠 Risco de Lesão (Vertex AI)",
        "🎟️ Matchday, LGPD & FinOps",
        "💰 Financeiro & CDC",
    ]
)

# ------------------------------------------------------------------------------
# ABA 1: Brasileirão RJ & Histórico SCD Type 2
# ------------------------------------------------------------------------------
with tab1:
    st.markdown(
        """
        <div class="chart-wrap">
            <div class="chart-title">Classificação Real no Brasileirão Série A — 4 Grandes do RJ</div>
            <div class="chart-subtitle">Fonte oficial: API REST football-data.org (BSA) -> GCS Raw -> BigQuery Gold</div>
        """,
        unsafe_allow_html=True,
    )
    club_rows = ""
    for _, r in df_clubes.iterrows():
        club_rows += (
            f"<tr>"
            f'<td class="mono">{int(r["posicao_brasileirao"])}º</td>'
            f'<td><strong>{escape(str(r["nome_clube"]))}</strong> <span class="badge badge-blue">{escape(str(r["sigla"]))}</span></td>'
            f'<td class="mono">{int(r["pontos"])}</td>'
            f'<td class="mono">{int(r["jogos"])}</td>'
            f'<td class="mono">{int(r["vitorias"])}V / {int(r["empates"])}E / {int(r["derrotas"])}D</td>'
            f'<td class="mono">{int(r["saldo_gols"]):+d}</td>'
            f"<td>{escape(str(r['estadio'] or '-'))}</td>"
            f"</tr>"
        )
    st.markdown(
        f"""
        <table class="data-table">
            <thead><tr><th>Pos</th><th>Clube</th><th>Pts</th><th>Jogos</th><th>Campanha</th><th>SG</th><th>Estádio</th></tr></thead>
            <tbody>{club_rows}</tbody>
        </table>
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.markdown(
        """
        <div class="chart-wrap">
            <div class="chart-title">Auditoria Histórica SCD Type 2 (dim_atleta + fct_desempenho_partidas)</div>
            <div class="chart-subtitle">Renovações contratuais e transferências simuladas preservando jogos do 1º e 2º semestres via Surrogate Key (sk_atleta)</div>
        """,
        unsafe_allow_html=True,
    )
    scd_rows = ""
    for _, r in df_scd2.iterrows():
        badge_cur = (
            '<span class="badge badge-green">ATUAL</span>'
            if bool(r["is_current"])
            else '<span class="badge badge-amber">HISTÓRICO</span>'
        )
        scd_rows += (
            f"<tr>"
            f"<td><strong>{escape(str(r['nome_atleta']))}</strong></td>"
            f"<td>{escape(str(r['posicao']))}</td>"
            f"<td>{escape(str(r['nome_clube']))}</td>"
            f'<td class="mono">{escape(str(r["status_contrato"]))}</td>'
            f"<td>{badge_cur}</td>"
            f'<td class="mono">{int(r["jogos_no_clube"])}</td>'
            f"</tr>"
        )
    st.markdown(
        f"""
        <table class="data-table">
            <thead><tr><th>Atleta</th><th>Posição</th><th>Clube na Época</th><th>Status Contrato</th><th>Vigência</th><th>Jogos na Fato</th></tr></thead>
            <tbody>{scd_rows}</tbody>
        </table>
        </div>
        """,
        unsafe_allow_html=True,
    )

# ------------------------------------------------------------------------------
# ABA 2: Radar de Risco de Lesão (BigQuery ML + Vertex AI Registry + Shapley)
# ------------------------------------------------------------------------------
with tab2:
    f1, f2 = st.columns(2)
    with f1:
        clubes_opt = ["Todos"] + sorted(df_risco["nome_clube"].dropna().unique().tolist())
        sel_clube = st.selectbox("Filtrar por clube carioca", clubes_opt)
    with f2:
        faixas_opt = ["Todas", "ALTO", "MODERADO", "BAIXO"]
        sel_faixa = st.selectbox("Filtrar por faixa de risco", faixas_opt)

    df_filt = df_risco.copy()
    if sel_clube != "Todos":
        df_filt = df_filt[df_filt["nome_clube"] == sel_clube]
    if sel_faixa != "Todas":
        df_filt = df_filt[df_filt["faixa_risco"] == sel_faixa]

    col_left, col_right = st.columns([1.35, 1])
    with col_left:
        st.markdown(
            """
            <div class="chart-wrap">
                <div class="chart-title">Carga Física (ACWR) vs. Probabilidade de Lesão</div>
                <div class="chart-subtitle">Inferência Batch Semanal via ML.EXPLAIN_PREDICT (Vertex AI Model Registry @champion)</div>
            """,
            unsafe_allow_html=True,
        )
        fig_risk = px.scatter(
            df_filt,
            x="acwr_carga_aguda_cronica",
            y="probabilidade_lesao",
            color="faixa_risco",
            hover_name="nome_atleta",
            hover_data=["nome_clube", "nivel_fadiga_ck", "top_fator_risco_1"],
            color_discrete_map={"ALTO": "#ef4444", "MODERADO": "#f59e0b", "BAIXO": "#22c55e"},
            labels={
                "acwr_carga_aguda_cronica": "ACWR (Carga Aguda / Crônica)",
                "probabilidade_lesao": "Probabilidade de Lesão",
            },
        )
        fig_risk.update_layout(**PLOT_LAYOUT, height=320, legend_title_text="Faixa")
        st.plotly_chart(fig_risk, use_container_width=True, config={"displayModeBar": False})
        st.markdown("</div>", unsafe_allow_html=True)

    with col_right:
        st.markdown(
            """
            <div class="chart-wrap">
                <div class="chart-title">Comparativo de Modelos (Holdout Cronológico 20%)</div>
                <div class="chart-subtitle">Split temporal SEQ + LAG anti-leakage (Zero Endpoints 24/7)</div>
            """,
            unsafe_allow_html=True,
        )
        m_rows = ""
        for _, r in df_metrics.iterrows():
            m_rows += (
                f"<tr>"
                f'<td class="mono">{escape(str(r["modelo"]))}</td>'
                f'<td class="mono">{float(r["recall"]):.3f}</td>'
                f'<td class="mono">{float(r["precision"]):.3f}</td>'
                f'<td class="mono">{float(r["f1_score"]):.3f}</td>'
                f'<td class="mono">{float(r["roc_auc"]):.3f}</td>'
                f"</tr>"
            )
        st.markdown(
            f"""
            <table class="data-table">
                <thead><tr><th>Modelo</th><th>Recall</th><th>Prec.</th><th>F1</th><th>AUC</th></tr></thead>
                <tbody>{m_rows}</tbody>
            </table>
            </div>
            """,
            unsafe_allow_html=True,
        )

    st.markdown(
        """
        <div class="chart-wrap">
            <div class="chart-title">Boletim Explicável para a Comissão Técnica (Shapley Values)</div>
            <div class="chart-subtitle">Principais fatores individuais que explicam o score de risco de cada atleta</div>
        """,
        unsafe_allow_html=True,
    )
    risk_rows = ""
    for _, r in df_filt.head(20).iterrows():
        dt_str = pd.to_datetime(r["data_ultima_partida"]).strftime("%b %d, %Y")
        f1_txt = f"{r['top_fator_risco_1']} ({float(r['impacto_fator_1']):+.3f})"
        f2_txt = f"{r['top_fator_risco_2']} ({float(r['impacto_fator_2']):+.3f})"
        risk_rows += (
            f"<tr>"
            f"<td><strong>{escape(str(r['nome_atleta']))}</strong></td>"
            f"<td>{escape(str(r['nome_clube']))}</td>"
            f'<td class="mono">{dt_str}</td>'
            f"<td>{risk_badge(str(r['faixa_risco']))}</td>"
            f'<td class="mono">{float(r["probabilidade_lesao"]) * 100:.1f}%</td>'
            f'<td class="mono">{escape(f1_txt)}</td>'
            f'<td class="mono">{escape(f2_txt)}</td>'
            f"</tr>"
        )
    st.markdown(
        f"""
        <table class="data-table">
            <thead><tr><th>Atleta</th><th>Clube</th><th>Último Jogo</th><th>Risco</th><th>Prob.</th><th>Top Fator Shapley #1</th><th>Top Fator Shapley #2</th></tr></thead>
            <tbody>{risk_rows}</tbody>
        </table>
        </div>
        """,
        unsafe_allow_html=True,
    )

# ------------------------------------------------------------------------------
# ABA 3: Matchday Streaming, Sócio-Torcedor (LGPD) & FinOps
# ------------------------------------------------------------------------------
with tab3:
    b_left, b_right = st.columns(2)
    with b_left:
        st.markdown(
            """
            <div class="chart-wrap">
                <div class="chart-title">Receita Líquida por Clássico Carioca (Pub/Sub Streaming)</div>
                <div class="chart-subtitle">Eventos deduplicados via MERGE incremental em gold.fct_bilheteria_matchday</div>
            """,
            unsafe_allow_html=True,
        )
        df_bil_agg = df_bilheteria.groupby("confronto", as_index=False)["receita_liquida_brl"].sum()
        fig_bil = px.bar(
            df_bil_agg,
            x="confronto",
            y="receita_liquida_brl",
            color_discrete_sequence=["#2563eb"],
            labels={"confronto": "Clássico", "receita_liquida_brl": "Receita Líquida (R$)"},
        )
        fig_bil.update_layout(**PLOT_LAYOUT, height=300)
        st.plotly_chart(fig_bil, use_container_width=True, config={"displayModeBar": False})
        st.markdown("</div>", unsafe_allow_html=True)

    with b_right:
        st.markdown(
            """
            <div class="chart-wrap">
                <div class="chart-title">MRR Ativo vs. MRR em Risco de Churn por Clube RJ</div>
                <div class="chart-subtitle">Base CRM consolidada em gold.fct_receita_socio_torcedor</div>
            """,
            unsafe_allow_html=True,
        )
        df_soc_agg = df_socios.groupby("nome_clube", as_index=False)[
            ["mrr_ativo_brl", "mrr_em_risco_brl"]
        ].sum()
        fig_soc = go.Figure()
        fig_soc.add_trace(
            go.Bar(
                name="MRR Ativo (R$)",
                x=df_soc_agg["nome_clube"],
                y=df_soc_agg["mrr_ativo_brl"],
                marker_color="#16a34a",
            )
        )
        fig_soc.add_trace(
            go.Bar(
                name="MRR em Risco Churn (R$)",
                x=df_soc_agg["nome_clube"],
                y=df_soc_agg["mrr_em_risco_brl"],
                marker_color="#ef4444",
            )
        )
        fig_soc.update_layout(**PLOT_LAYOUT, barmode="group", height=300)
        st.plotly_chart(fig_soc, use_container_width=True, config={"displayModeBar": False})
        st.markdown("</div>", unsafe_allow_html=True)

    st.markdown(
        """
        <div class="chart-wrap">
            <div class="chart-title">Prova de Conformidade LGPD — View Mascarada (gold.vw_socio_torcedor_masked)</div>
            <div class="chart-subtitle">CPF protegido por Policy Tag PII_CPF + SHA-256 (permite COUNT DISTINCT sem expor PII) e e-mail mascarado</div>
        """,
        unsafe_allow_html=True,
    )
    lgpd_rows = ""
    for _, r in df_masked.iterrows():
        st_badge = (
            '<span class="badge badge-green">ATIVO</span>'
            if bool(r["status_ativo"])
            else '<span class="badge badge-red">INATIVO</span>'
        )
        lgpd_rows += (
            f"<tr>"
            f'<td class="mono">{escape(str(r["id_socio"]))}</td>'
            f"<td>{escape(str(r['nome_clube']))}</td>"
            f"<td>{escape(str(r['nome_mascarado']))}</td>"
            f'<td class="mono">{escape(str(r["cpf_sha256_prefix"]))}...</td>'
            f'<td class="mono">{escape(str(r["email_mascarado"]))}</td>'
            f'<td class="mono">{escape(str(r["plano"]))}</td>'
            f"<td>{st_badge}</td>"
            f"</tr>"
        )
    st.markdown(
        f"""
        <table class="data-table">
            <thead><tr><th>ID</th><th>Clube</th><th>Nome Mascarado</th><th>CPF (SHA-256)</th><th>E-mail Mascarado</th><th>Plano</th><th>Status</th></tr></thead>
            <tbody>{lgpd_rows}</tbody>
        </table>
        </div>
        """,
        unsafe_allow_html=True,
    )

# ------------------------------------------------------------------------------
# ABA 4: Financeiro & CDC (Cloud SQL PostgreSQL 16 -> Datastream -> BigQuery Gold)
# ------------------------------------------------------------------------------
with tab4:
    fc1, fc2, fc3, fc4 = st.columns(4)
    total_realizado = float(df_fluxo_caixa["receita_liquida_realizada_brl"].sum())
    total_inadimplencia = float(df_fluxo_caixa["inadimplencia_socio_brl"].sum())
    total_estornos = float(df_fluxo_caixa["estornos_chargeback_brl"].sum())
    total_atrasadas = int(df_fluxo_caixa["faturas_atrasadas_cdc"].sum())
    total_faturas_ativas = int(df_fluxo_caixa["faturas_ativas_cdc"].sum())

    with fc1:
        metric_card(
            "Receita Líquida Consolidada",
            f"R$ {total_realizado / 1_000_000:,.2f}M",
            delta="Patrocínio + Sócio CDC + Bilheteria",
            delta_type="up",
        )
    with fc2:
        metric_card(
            "Inadimplência Sócio (CDC)",
            f"R$ {total_inadimplencia:,.2f}",
            delta=f"{total_atrasadas} faturas atrasadas",
            delta_type="warn",
        )
    with fc3:
        metric_card(
            "Estornos / Chargeback",
            f"R$ {total_estornos:,.2f}",
            delta="Capturados via UPDATE CDC",
            delta_type="down" if total_estornos > 0 else "up",
        )
    with fc4:
        metric_card(
            "Faturas Sincronizadas (WAL)",
            f"{total_faturas_ativas:,}",
            delta="Datastream Merge (UPSERT + DELETE)",
            delta_type="up",
        )

    f_left, f_right = st.columns([1.25, 1])
    with f_left:
        st.markdown(
            """
            <div class="chart-wrap">
                <div class="chart-title">Composição da Receita Realizada por Clube RJ (Cloud SQL CDC + Streaming)</div>
                <div class="chart-subtitle">Consolidação multicanal em gold.fct_fluxo_caixa_clubes_rj (Patrocínio/TV, Faturas Sócio-Torcedor e Bilheteria)</div>
            """,
            unsafe_allow_html=True,
        )
        fig_fc = go.Figure()
        fig_fc.add_trace(
            go.Bar(
                name="Patrocínio & TV (CDC)",
                x=df_fluxo_caixa["nome_clube"],
                y=df_fluxo_caixa["receita_patrocinio_recebida_brl"],
                marker_color="#2563eb",
            )
        )
        fig_fc.add_trace(
            go.Bar(
                name="Sócio-Torcedor Liquidado (CDC)",
                x=df_fluxo_caixa["nome_clube"],
                y=df_fluxo_caixa["receita_socio_liquidada_brl"],
                marker_color="#16a34a",
            )
        )
        fig_fc.add_trace(
            go.Bar(
                name="Bilheteria Matchday (Pub/Sub)",
                x=df_fluxo_caixa["nome_clube"],
                y=df_fluxo_caixa["receita_bilheteria_matchday_brl"],
                marker_color="#f59e0b",
            )
        )
        fig_fc.update_layout(**PLOT_LAYOUT, barmode="stack", height=320)
        st.plotly_chart(fig_fc, use_container_width=True, config={"displayModeBar": False})
        st.markdown("</div>", unsafe_allow_html=True)

    with f_right:
        st.markdown(
            """
            <div class="chart-wrap">
                <div class="chart-title">Receita Comercial & Direitos de TV por Categoria (CDC)</div>
                <div class="chart-subtitle">Parcelas replicadas via PostgreSQL WAL (pgoutput) -> Datastream -> BigQuery</div>
            """,
            unsafe_allow_html=True,
        )
        df_cat = pd.DataFrame(
            [
                {
                    "categoria_receita": "Direitos de TV",
                    "valor_recebido_brl": float(df_fluxo_caixa["receita_tv_brl"].sum()),
                },
                {
                    "categoria_receita": "Patrocínio Máster",
                    "valor_recebido_brl": float(
                        df_fluxo_caixa["receita_patrocinio_master_brl"].sum()
                    ),
                },
                {
                    "categoria_receita": "Fornecedor Esportivo",
                    "valor_recebido_brl": float(df_fluxo_caixa["receita_fornecedor_brl"].sum()),
                },
                {
                    "categoria_receita": "Licenciamento & Lojas",
                    "valor_recebido_brl": float(df_fluxo_caixa["receita_licenciamento_brl"].sum()),
                },
            ]
        )
        fig_cat = px.bar(
            df_cat,
            x="categoria_receita",
            y="valor_recebido_brl",
            color_discrete_sequence=["#2563eb"],
            labels={
                "categoria_receita": "Categoria Comercial",
                "valor_recebido_brl": "Valor Recebido (R$)",
            },
        )
        fig_cat.update_layout(**PLOT_LAYOUT, height=320)
        st.plotly_chart(fig_cat, use_container_width=True, config={"displayModeBar": False})
        st.markdown("</div>", unsafe_allow_html=True)

    st.markdown(
        """
        <div class="chart-wrap">
            <div class="chart-title">Auditoria de Fluxo de Caixa & Replicação CDC (gold.fct_fluxo_caixa_clubes_rj)</div>
            <div class="chart-subtitle">Rastreabilidade completa de faturas sincronizadas (UPSERT + DELETE nativos via Datastream Merge) preservadas no BigQuery</div>
        """,
        unsafe_allow_html=True,
    )
    fc_rows = ""
    for _, r in df_fluxo_caixa.iterrows():
        cdc_ts = (
            pd.to_datetime(r["ultima_captura_cdc_utc"]).strftime("%b %d, %Y %H:%M")
            if pd.notna(r["ultima_captura_cdc_utc"])
            else "-"
        )
        fc_rows += (
            f"<tr>"
            f'<td><strong>{escape(str(r["nome_clube"]))}</strong> <span class="badge badge-blue">{escape(str(r["sigla"]))}</span></td>'
            f'<td class="mono">R$ {float(r["receita_patrocinio_recebida_brl"]):,.2f}</td>'
            f'<td class="mono">R$ {float(r["receita_socio_liquidada_brl"]):,.2f}</td>'
            f'<td class="mono">R$ {float(r["receita_bilheteria_matchday_brl"]):,.2f}</td>'
            f'<td class="mono"><strong>R$ {float(r["receita_liquida_realizada_brl"]):,.2f}</strong></td>'
            f'<td class="mono">{float(r["taxa_inadimplencia_pct"]):.2f}%</td>'
            f'<td class="mono">{int(r["faturas_pagas_cdc"])} / {int(r["faturas_ativas_cdc"])}</td>'
            f'<td class="mono">{escape(cdc_ts)}</td>'
            f"</tr>"
        )
    st.markdown(
        f"""
        <table class="data-table">
            <thead><tr><th>Clube</th><th>Patrocínio/TV</th><th>Sócio (CDC)</th><th>Bilheteria</th><th>Líquido Total</th><th>Inadimp.</th><th>Pagas / Total CDC</th><th>Último WAL (UTC)</th></tr></thead>
            <tbody>{fc_rows}</tbody>
        </table>
        </div>
        """,
        unsafe_allow_html=True,
    )
