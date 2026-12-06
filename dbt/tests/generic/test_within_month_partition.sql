{#-
  Custom generic test: every timestamp must fall inside the month named by the
  row's partition column (YYYY-MM). Catches late/early records leaking into the
  wrong partition, a common issue in the TLC files.
-#}
{% test within_month_partition(model, column_name, partition_column='source_month') %}

select {{ column_name }}, {{ partition_column }}
from {{ model }}
where strftime({{ column_name }}, '%Y-%m') <> {{ partition_column }}

{% endtest %}
