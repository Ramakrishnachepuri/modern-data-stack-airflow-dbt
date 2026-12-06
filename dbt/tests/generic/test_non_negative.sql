{#-
  Custom generic test: fails for every row where the column is negative.
  Optional `where` config is supported by dbt automatically.

  Usage:
    columns:
      - name: trip_distance_miles
        data_tests:
          - non_negative
-#}
{% test non_negative(model, column_name) %}

select {{ column_name }}
from {{ model }}
where {{ column_name }} < 0

{% endtest %}
