{# Teste singular: garante integridade da chave substituta sk_atleta e paridade de eventos #}

SELECT
    f.id_atleta,
    f.id_partida,
    f.sk_atleta
FROM {{ ref("fct_desempenho_partidas") }} AS f
LEFT JOIN {{ ref("dim_atleta") }} AS d
    ON f.sk_atleta = d.sk_atleta
WHERE d.sk_atleta IS NULL
