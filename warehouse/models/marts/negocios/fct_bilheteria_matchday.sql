{{
    config(
        materialized = "table",
        partition_by = {
            "field": "data_partida",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by = ["id_partida", "id_setor"]
    )
}}

SELECT
    o.id_partida,
    p.confronto,
    p.data_partida,
    p.is_classico_rj,
    p.nome_clube_mandante,
    p.nome_clube_visitante,
    o.id_setor,
    o.total_eventos,
    o.ingressos_comprados,
    o.checkins_catraca,
    o.cancelamentos,
    o.eventos_socio_torcedor,
    ROUND(
        SAFE_DIVIDE(o.eventos_socio_torcedor, o.total_eventos) * 100,
        2
    ) AS pct_participacao_socio,
    ROUND(
        SAFE_DIVIDE(o.checkins_catraca, NULLIF(o.ingressos_comprados - o.cancelamentos, 0)) * 100,
        2
    ) AS taxa_comparecimento_pct,
    o.receita_liquida_brl,
    o.primeiro_evento_utc,
    o.ultimo_evento_utc
FROM {{ ref("int_ocupacao_matchday") }} AS o
INNER JOIN {{ ref("dim_partida") }} AS p
    ON o.id_partida = p.id_partida
