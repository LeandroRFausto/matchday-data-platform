{{
    config(
        materialized = "table",
        partition_by = {
            "field": "data_partida",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by = ["id_clube_na_partida", "id_atleta"]
    )
}}

{#
  Tabela Fato de Performance Esportiva com integridade histórica SCD Type 2:
  - Faz join temporal (`data_partida_utc >= valid_from AND data_partida_utc < valid_to`) para
    gravar a `sk_atleta` exata do clube que o jogador defendia naquela data.
  - Assim, relatórios históricos mantêm os jogos do 1º semestre no Clube A e os do 2º no Clube B.
#}

SELECT
    a.sk_atleta,
    d.id_atleta,
    a.nome_atleta,
    a.posicao,
    a.id_clube AS id_clube_na_partida,
    a.nome_clube AS nome_clube_na_partida,
    a.status_contrato,
    d.id_partida,
    p.confronto,
    p.is_classico_rj,
    d.data_partida,
    d.data_partida_utc,
    d.distancia_total_metros,
    d.sprints_totais,
    d.minutos_jogados,
    d.velocidade_max_kmh,
    d.distancia_partida_anterior,
    d.variacao_distancia_metros,
    d.media_cronica_4_jogos,
    d.acwr_carga_aguda_cronica,
    d.dias_descanso_desde_ultimo_jogo,
    d.ranking_distancia_partida,
    d.pct_distancia_da_partida,
    m.nivel_fadiga_ck,
    m.qualidade_sono_score,
    m.lesoes_anteriores_12m,
    m.lesao_proxima_semana
FROM {{ ref("int_desempenho_atleta_partida") }} AS d
INNER JOIN {{ ref("dim_partida") }} AS p
    ON d.id_partida = p.id_partida
INNER JOIN {{ ref("dim_atleta") }} AS a
    ON d.id_atleta = a.id_atleta
    AND d.data_partida_utc >= a.valid_from
    AND d.data_partida_utc < a.valid_to
LEFT JOIN {{ ref("stg_atletas_historico_medico") }} AS m
    ON d.id_atleta = m.id_atleta
    AND d.id_partida = m.id_partida
