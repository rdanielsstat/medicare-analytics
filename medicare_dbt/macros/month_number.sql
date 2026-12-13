{#
  Month number (1 to 12) from a full month name, or null for anything else
  (such as CMS's 'Year' rows). Plain CASE so it runs unchanged on Postgres and
  Redshift.
#}
{% macro month_number(column) %}
    case {{ column }}
        {%- for name in ['January', 'February', 'March', 'April', 'May', 'June', 'July',
                         'August', 'September', 'October', 'November', 'December'] %}
        when '{{ name }}' then {{ loop.index }}
        {%- endfor %}
    end
{%- endmacro %}
