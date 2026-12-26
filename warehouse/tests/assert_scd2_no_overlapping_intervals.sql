{# Teste singular: garante ausência de intervalos SCD Type 2 sobrepostos na dim_atleta #}

SELECT
    a.id_atleta,
    a.sk_atleta AS sk_a,
    b.sk_atleta AS sk_b
FROM {{ ref("dim_atleta") }} AS a
INNER JOIN {{ ref("dim_atleta") }} AS b
    ON a.id_atleta = b.id_atleta
    AND a.sk_atleta != b.sk_atleta
    AND a.valid_from < b.valid_to
    AND b.valid_from < a.valid_to
