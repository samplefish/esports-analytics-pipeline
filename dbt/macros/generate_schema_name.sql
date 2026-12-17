{#
  dbt calls this to decide which schema each model lands in.

  dbt's default glues the profile's schema onto the folder's custom schema, giving names
  like "analytics_staging". That prefix exists so several developers can each build into
  their own copy. This project has one developer and one environment, so use the custom
  schema as-is: workspace.staging, workspace.intermediate, workspace.marts.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
