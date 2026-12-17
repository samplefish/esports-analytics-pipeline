{#
  Keep one raw row per key: the most recently extracted one.

  The Airflow load already replaces a day's rows on every run, so duplicates are rare. They
  can still happen: if a tournament's start date is moved on start.gg, its files land in a
  new date partition and the old partition keeps its copy until that day is re-run. The newer
  extraction is the more current one, so it wins.

  Usage, at the end of a select from a raw table:
      {{ latest_extract('event_id') }}
#}
{% macro latest_extract(key) -%}
    qualify row_number() over (
        partition by {{ key }}
        order by data:_meta.extracted_at::timestamp desc, loaded_at desc
    ) = 1
{%- endmacro %}
