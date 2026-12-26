"""Entrypoint de Ingestão Batch (Cloud Run Job / execução local).

Fluxo Arquitetural (Padrão Sênior GCP):
  APIs Reais (football-data.org + StatsBomb) + Gerador Proprietário
    -> Validação Data Contracts (Pydantic + Schema Drift Fail-Fast)
    -> GCS Raw (auditoria/backfill) + GCS DLQ (registros rejeitados)
    -> BigQuery Load Jobs (`raw.*`, particionamento/clusterização + idempotência)
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime

from google.cloud import bigquery

from contracts import SchemaDriftError, validate_records
from ingestion.batch.club_simulator import (
    RJ_BIG4_CLUB_IDS,
    build_athletes_and_transfers,
    build_socio_torcedor_crm,
    build_telemetry_and_medical_data,
    filter_rj_big4_clubs,
    filter_rj_big4_matches,
)
from ingestion.batch.football_data_client import (
    FootballDataClient,
    normalize_matches,
    normalize_standings,
    normalize_teams,
)
from ingestion.batch.gcp_io import (
    get_secret,
    load_gcs_jsonl_to_bigquery,
    upload_json_to_gcs,
    upload_jsonl_to_gcs,
)
from ingestion.batch.statsbomb_loader import (
    fetch_statsbomb_match_events,
    fetch_statsbomb_matches,
    flatten_statsbomb_events,
)


def run_schema_drift_drill(dlq_bucket: str, run_date: str) -> None:
    """Simula quebra de contrato na API externa (`distancia_metros` -> `dist_m`) bloqueando antes do BQ."""
    print(
        "\n[DRILL] Simulando Schema Drift na API de Telemetria (`distancia_metros` -> `dist_m`)..."
    )
    payload_quebrado = [
        {
            "id_evento": "drill_evt_01",
            "id_atleta": 10,
            "id_partida": 9999,
            "dist_m": 10250.0,
            "updated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        }
    ]
    try:
        validate_records("telemetria_partidas", payload_quebrado)
    except SchemaDriftError as exc:
        dlq_uri = upload_jsonl_to_gcs(
            dlq_bucket,
            f"schema_drift/dt={run_date}/telemetria_drift.jsonl",
            [
                {
                    "erro": str(exc),
                    "missing_columns": exc.missing_columns,
                    "amostra": payload_quebrado,
                }
            ],
        )
        print(f"  [OK] Schema Drift bloqueado ANTES da camada Raw/Gold: {exc}")
        print(f"  [OK] Evidência isolada na DLQ: {dlq_uri}")


def run_batch_ingestion(
    project_id: str,
    competition_code: str = "BSA",
    statsbomb_matches_limit: int = 5,
    run_drift_drill: bool = False,
    skip_statsbomb: bool = False,
) -> None:
    """Executa o pipeline completo de ingestão batch para o projeto GCP."""
    raw_bucket = f"{project_id}-raw"
    dlq_bucket = f"{project_id}-dlq"
    run_date = datetime.now(UTC).strftime("%Y-%m-%d")

    print(f"=== Ingestão Batch Matchday | Projeto: {project_id} | Data: {run_date} ===")

    # 1. API Real: football-data.org (Brasileirão Série A - BSA)
    print(f"\n[1/4] Consultando API oficial football-data.org ({competition_code})...")
    api_key = get_secret(project_id, "football-data-api-key", env_fallback="FOOTBALL_DATA_API_KEY")
    fd_client = FootballDataClient(api_key=api_key)

    raw_teams = fd_client.fetch_teams(competition_code)
    raw_matches = fd_client.fetch_matches(competition_code)
    raw_standings = fd_client.fetch_standings(competition_code)

    upload_json_to_gcs(
        raw_bucket, f"football_data/{competition_code}/dt={run_date}/teams_raw.json", raw_teams
    )
    upload_json_to_gcs(
        raw_bucket, f"football_data/{competition_code}/dt={run_date}/matches_raw.json", raw_matches
    )
    upload_json_to_gcs(
        raw_bucket,
        f"football_data/{competition_code}/dt={run_date}/standings_raw.json",
        raw_standings,
    )

    clubs_all, real_players_all = normalize_teams(raw_teams)
    matches_all = normalize_matches(raw_matches)
    standings_all = normalize_standings(raw_standings)

    # Escopo focado nos 4 grandes clubes do RJ (Flamengo, Vasco, Fluminense e Botafogo)
    clubs = filter_rj_big4_clubs(clubs_all)
    real_players = [p for p in real_players_all if int(p["id_clube"]) in RJ_BIG4_CLUB_IDS]
    matches_norm = filter_rj_big4_matches(matches_all)
    standings_norm = [s for s in standings_all if int(s["id_clube"]) in RJ_BIG4_CLUB_IDS]

    matches_report = validate_records("football_data_matches", matches_norm)
    print(
        f"  -> BSA (4 Grandes do RJ): {len(clubs)} clubes, {len(real_players)} atletas nos elencos RJ, "
        f"{len(matches_report.valid_records)} partidas envolvendo clubes RJ ({len(matches_report.invalid_records)} DLQ), "
        f"{len(standings_norm)} linhas de classificação RJ."
    )

    clubs_uri = upload_jsonl_to_gcs(
        raw_bucket, f"curated_jsonl/dt={run_date}/clubes_bsa.jsonl", clubs
    )
    matches_uri = upload_jsonl_to_gcs(
        raw_bucket, f"curated_jsonl/dt={run_date}/partidas_bsa.jsonl", matches_report.valid_records
    )
    standings_uri = upload_jsonl_to_gcs(
        raw_bucket, f"curated_jsonl/dt={run_date}/classificacao_bsa.jsonl", standings_norm
    )

    if matches_report.invalid_records:
        upload_jsonl_to_gcs(
            dlq_bucket,
            f"football_data/dt={run_date}/partidas_dlq.jsonl",
            matches_report.invalid_records,
        )

    load_gcs_jsonl_to_bigquery(
        project_id=project_id,
        dataset_id="raw",
        table_id="clubes_bsa",
        gcs_uri=clubs_uri,
        clustering_fields=["id_clube"],
    )
    load_gcs_jsonl_to_bigquery(
        project_id=project_id,
        dataset_id="raw",
        table_id="partidas_bsa",
        gcs_uri=matches_uri,
        time_partitioning_field="data_partida_utc",
        clustering_fields=["status", "id_clube_mandante"],
        schema=[
            bigquery.SchemaField("id_partida", "INT64"),
            bigquery.SchemaField("codigo_competicao", "STRING"),
            bigquery.SchemaField("temporada", "INT64"),
            bigquery.SchemaField("rodada", "INT64"),
            bigquery.SchemaField("status", "STRING"),
            bigquery.SchemaField("data_partida_utc", "TIMESTAMP"),
            bigquery.SchemaField("id_clube_mandante", "INT64"),
            bigquery.SchemaField("nome_clube_mandante", "STRING"),
            bigquery.SchemaField("id_clube_visitante", "INT64"),
            bigquery.SchemaField("nome_clube_visitante", "STRING"),
            bigquery.SchemaField("gols_mandante", "INT64"),
            bigquery.SchemaField("gols_visitante", "INT64"),
        ],
    )
    load_gcs_jsonl_to_bigquery(
        project_id=project_id,
        dataset_id="raw",
        table_id="classificacao_bsa",
        gcs_uri=standings_uri,
        clustering_fields=["posicao"],
    )

    # 2. Dados Reais de Alta Granularidade: StatsBomb Open Data (Event Data + xG)
    if skip_statsbomb:
        print(
            "\n[2/4] Pulando StatsBomb (--skip-statsbomb ativo; preservando GCS Raw e raw.statsbomb_eventos)."
        )
    else:
        print(
            f"\n[2/4] Extraindo Event Data oficial do StatsBomb Open Data ({statsbomb_matches_limit} partidas)..."
        )
        sb_matches = fetch_statsbomb_matches(max_matches=statsbomb_matches_limit)
        all_sb_events: list[dict] = []
        for sb_m in sb_matches:
            mid = int(sb_m["match_id"])
            raw_evs = fetch_statsbomb_match_events(mid)
            upload_json_to_gcs(
                raw_bucket, f"statsbomb/events/dt={run_date}/match_{mid}.json", raw_evs
            )
            all_sb_events.extend(flatten_statsbomb_events(mid, raw_evs))

        sb_report = validate_records("statsbomb_events", all_sb_events)
        print(
            f"  -> StatsBomb extraído: {len(sb_matches)} partidas, "
            f"{len(sb_report.valid_records)} eventos válidos ({len(sb_report.invalid_records)} DLQ)."
        )
        sb_uri = upload_jsonl_to_gcs(
            raw_bucket,
            f"curated_jsonl/dt={run_date}/statsbomb_eventos.jsonl",
            sb_report.valid_records,
        )
        if sb_report.invalid_records:
            upload_jsonl_to_gcs(
                dlq_bucket,
                f"statsbomb/dt={run_date}/eventos_dlq.jsonl",
                sb_report.invalid_records,
            )

        load_gcs_jsonl_to_bigquery(
            project_id=project_id,
            dataset_id="raw",
            table_id="statsbomb_eventos",
            gcs_uri=sb_uri,
            clustering_fields=["id_partida", "tipo_evento", "nome_clube"],
        )

    # 3. Dados Proprietários Ancorados (Telemetria GPS, Transferências SCD2, Médico, Sócio-Torcedor)
    print(
        "\n[3/4] Gerando e validando datasets proprietários ancorados nos clubes/jogos reais do BSA..."
    )
    atletas_v1, atletas_v2 = build_athletes_and_transfers(real_players, clubs)
    telemetria_raw, medico_raw = build_telemetry_and_medical_data(
        atletas_v1, atletas_v2, matches_report.valid_records
    )
    socios_raw = build_socio_torcedor_crm(real_clubs=clubs, total_members=500)

    tel_report = validate_records("telemetria_partidas", telemetria_raw)
    print(
        f"  -> Telemetria GPS: {len(tel_report.valid_records)} válidos | "
        f"{len(tel_report.invalid_records)} isolados na DLQ ({tel_report.dlq_rate_pct}%)."
    )

    tel_uri = upload_jsonl_to_gcs(
        raw_bucket,
        f"curated_jsonl/dt={run_date}/telemetria_partidas.jsonl",
        tel_report.valid_records,
    )
    if tel_report.invalid_records:
        dlq_tel_uri = upload_jsonl_to_gcs(
            dlq_bucket, f"telemetria/dt={run_date}/telemetria_dlq.jsonl", tel_report.invalid_records
        )
        print(f"  -> Registros corrompidos salvos na DLQ: {dlq_tel_uri}")

    atletas_v1_uri = upload_jsonl_to_gcs(
        raw_bucket, f"curated_jsonl/dt={run_date}/atletas_cadastro_v1.jsonl", atletas_v1
    )
    atletas_v2_uri = upload_jsonl_to_gcs(
        raw_bucket, f"curated_jsonl/dt={run_date}/atletas_cadastro_v2.jsonl", atletas_v2
    )
    medico_uri = upload_jsonl_to_gcs(
        raw_bucket, f"curated_jsonl/dt={run_date}/atletas_historico_medico.jsonl", medico_raw
    )
    socios_uri = upload_jsonl_to_gcs(
        raw_bucket, f"curated_jsonl/dt={run_date}/socio_torcedor_crm.jsonl", socios_raw
    )

    print("\n[4/4] Carregando tabelas particionadas/clusterizadas no BigQuery (`raw.*`)...")
    rows_tel = load_gcs_jsonl_to_bigquery(
        project_id=project_id,
        dataset_id="raw",
        table_id="telemetria_partidas",
        gcs_uri=tel_uri,
        time_partitioning_field="updated_at",
        clustering_fields=["id_partida", "id_atleta"],
        schema=[
            bigquery.SchemaField("id_evento", "STRING"),
            bigquery.SchemaField("id_atleta", "INT64"),
            bigquery.SchemaField("id_partida", "INT64"),
            bigquery.SchemaField("distancia_metros", "FLOAT64"),
            bigquery.SchemaField("sprints_alta_intensidade", "INT64"),
            bigquery.SchemaField("minutos_jogados", "INT64"),
            bigquery.SchemaField("velocidade_max_kmh", "FLOAT64"),
            bigquery.SchemaField("updated_at", "TIMESTAMP"),
        ],
    )
    rows_v1 = load_gcs_jsonl_to_bigquery(
        project_id=project_id,
        dataset_id="raw",
        table_id="atletas_cadastro_v1",
        gcs_uri=atletas_v1_uri,
        clustering_fields=["id_clube", "id_atleta"],
    )
    rows_v2 = load_gcs_jsonl_to_bigquery(
        project_id=project_id,
        dataset_id="raw",
        table_id="atletas_cadastro_v2",
        gcs_uri=atletas_v2_uri,
        clustering_fields=["id_clube", "id_atleta"],
    )
    rows_med = load_gcs_jsonl_to_bigquery(
        project_id=project_id,
        dataset_id="raw",
        table_id="atletas_historico_medico",
        gcs_uri=medico_uri,
        time_partitioning_field="data_avaliacao",
        clustering_fields=["id_atleta"],
    )
    rows_soc = load_gcs_jsonl_to_bigquery(
        project_id=project_id,
        dataset_id="raw",
        table_id="socio_torcedor_crm",
        gcs_uri=socios_uri,
        clustering_fields=["plano", "status_ativo"],
    )

    print(
        f"\n[SUCESSO] BigQuery `raw.*` atualizado:\n"
        f"  - raw.telemetria_partidas: {rows_tel} linhas\n"
        f"  - raw.atletas_cadastro_v1 / v2: {rows_v1} / {rows_v2} atletas (8 transferências para SCD2)\n"
        f"  - raw.atletas_historico_medico: {rows_med} avaliações\n"
        f"  - raw.socio_torcedor_crm: {rows_soc} sócios-torcedores (PII sintético para Policy Tags)"
    )

    if run_drift_drill:
        run_schema_drift_drill(dlq_bucket=dlq_bucket, run_date=run_date)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestão Batch do Matchday Data Platform (GCP)")
    parser.add_argument("--project-id", default="matchday-data-platform-dev")
    parser.add_argument("--competition", default="BSA")
    parser.add_argument("--statsbomb-matches", type=int, default=5)
    parser.add_argument("--simulate-schema-drift", action="store_true")
    parser.add_argument("--skip-statsbomb", action="store_true")
    args = parser.parse_args()

    run_batch_ingestion(
        project_id=args.project_id,
        competition_code=args.competition,
        statsbomb_matches_limit=args.statsbomb_matches,
        run_drift_drill=args.simulate_schema_drift,
        skip_statsbomb=args.skip_statsbomb,
    )


if __name__ == "__main__":
    main()
