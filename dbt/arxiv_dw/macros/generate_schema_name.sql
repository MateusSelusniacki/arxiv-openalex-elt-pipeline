{#
  dbt's default generate_schema_name macro concatenates the target schema
  with a model's custom `+schema:` config (e.g. "staging_marts"), which
  produces exactly one schema per environment instead of the
  staging/intermediate/marts separation this project's layering is built
  around. This is dbt's own documented override for getting one schema per
  custom_schema_name instead: https://docs.getdbt.com/docs/build/custom-schemas
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
