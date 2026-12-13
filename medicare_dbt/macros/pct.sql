{#
  Percentage of numerator over denominator, rounded to one decimal place.

  Typed explicitly as NUMERIC(5,1) so it behaves the same on Postgres and
  Redshift. A bare ::numeric is NUMERIC(18,0) on Redshift, which silently
  rounded every rate to a whole number.
#}
{% macro pct(numerator, denominator) %}
    cast(round(cast({{ numerator }} / nullif({{ denominator }}, 0) * 100 as numeric(12, 6)), 1) as numeric(5, 1))
{% endmacro %}
