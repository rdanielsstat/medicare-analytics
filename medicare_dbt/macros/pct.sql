{#
  Percentage of numerator over denominator, rounded to one decimal place.

  Both sides are cast to DOUBLE PRECISION first so integer counts never use
  integer division, and the result is typed NUMERIC(5,1) so it behaves the
  same on Postgres and Redshift. (A bare ::numeric is NUMERIC(18,0) on
  Redshift, which rounds every rate to a whole number.)
#}
{% macro pct(numerator, denominator) %}
    cast(
        round(
            cast(
                cast({{ numerator }} as double precision)
                / nullif(cast({{ denominator }} as double precision), 0) * 100
                as numeric(12, 6)
            ),
            1
        ) as numeric(5, 1)
    )
{%- endmacro %}
