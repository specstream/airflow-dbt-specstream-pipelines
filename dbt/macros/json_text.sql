{# The text value of one key of a JSON payload, NULL when the key is missing, null or blank. Keys may hold spaces. #}
{% macro json_text(column, key) -%}
  {{ return(adapter.dispatch('json_text')(column, key)) }}
{%- endmacro %}

{% macro default__json_text(column, key) -%}
  nullif({{ column }} ->> '{{ key }}', '')
{%- endmacro %}

{% macro bigquery__json_text(column, key) -%}
  nullif(json_value({{ column }}, '$."{{ key }}"'), '')
{%- endmacro %}

{% macro snowflake__json_text(column, key) -%}
  nullif({{ column }}:"{{ key }}"::string, '')
{%- endmacro %}



{# A number from text, NULL when the text is not one. #}
{% macro safe_number(expr) -%}
  {{ return(adapter.dispatch('safe_number')(expr)) }}
{%- endmacro %}

{% macro default__safe_number(expr) -%}
  case when {{ expr }} ~ '^-?[0-9]+(\.[0-9]+)?$' then ({{ expr }})::numeric end
{%- endmacro %}

{% macro bigquery__safe_number(expr) -%}
  safe_cast({{ expr }} as numeric)
{%- endmacro %}

{% macro snowflake__safe_number(expr) -%}
  try_to_number({{ expr }}, 38, 2)
{%- endmacro %}



{# A date from YYYY-MM-DD text, NULL when the text is not one. #}
{% macro safe_date(expr) -%}
  {{ return(adapter.dispatch('safe_date')(expr)) }}
{%- endmacro %}

{% macro default__safe_date(expr) -%}
  case when {{ expr }} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' then ({{ expr }})::date end
{%- endmacro %}

{% macro bigquery__safe_date(expr) -%}
  safe_cast({{ expr }} as date)
{%- endmacro %}

{% macro snowflake__safe_date(expr) -%}
  try_to_date({{ expr }})
{%- endmacro %}

