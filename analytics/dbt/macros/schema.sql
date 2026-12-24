{# Use the schema name as written, without the target prefix #}
{% macro generate_schema_name(custom_schema_name, node) %}{{ custom_schema_name or target.schema }}{% endmacro %}

{# Publish step of Write-Audit-Publish.
   shortcut: atomic per table, not across tables; use Iceberg branches or a view switch if readers need that #}
{% macro publish_gold() %}
  {% do run_query("CREATE SCHEMA IF NOT EXISTS lake.gold") %}
  {% for node in graph.nodes.values() if node.resource_type == 'model' and node.schema == 'gold_audit' %}
    {% do run_query("CREATE OR REPLACE TABLE lake.gold." ~ node.name ~ " AS SELECT * FROM lake.gold_audit." ~ node.name) %}
    {% do log("published gold." ~ node.name, info=true) %}
  {% endfor %}
{% endmacro %}

{# BTS hhmm integer + date -> local timestamp; 2400 is midnight at the end of the day #}
{% macro hhmm(date_col, col) %}
  CAST({{ date_col }} AS timestamp(6)) + ({{ col }} / 100) * INTERVAL '1' HOUR + mod({{ col }}, 100) * INTERVAL '1' MINUTE
{% endmacro %}
