{{
    config(
        materialized = "table",
        cluster_by = ["id_clube"]
    )
}}

SELECT
    c.id_clube,
    c.nome_clube,
    c.nome_curto,
    c.sigla,
    c.estadio,
    c.fundacao_ano,
    c.escudo_url,
    cl.temporada,
    cl.posicao AS posicao_brasileirao,
    cl.jogos,
    cl.vitorias,
    cl.empates,
    cl.derrotas,
    cl.pontos,
    cl.gols_pro,
    cl.gols_contra,
    cl.saldo_gols
FROM {{ ref("stg_clubes_bsa") }} AS c
LEFT JOIN {{ ref("stg_classificacao_bsa") }} AS cl
    ON c.id_clube = cl.id_clube
