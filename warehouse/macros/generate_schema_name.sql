{% macro generate_schema_name(custom_schema_name, node) -%}
    {# Mantém exatamente o nome dos datasets Medallion (silver, gold, ml) sem prefixo redundante #}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
