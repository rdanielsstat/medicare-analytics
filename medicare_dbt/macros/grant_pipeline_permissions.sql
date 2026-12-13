{#
  Redshift permissions bootstrap, run by on-run-start before every dbt run.

  Nothing is hardcoded: the admin user and database come from the dbt target
  (dbt_profiles/profiles.yml -> REDSHIFT_ADMIN_USER / medicare_db), and the IAM
  role from the `pipeline_iam_role` var (default matches infra/iam.tf).
#}
{% macro grant_pipeline_permissions() %}
  {% set role_user = 'IAMR:' ~ var('pipeline_iam_role', 'medicare-analytics-ec2-airflow-role') %}

  {% if execute and target.type == 'redshift' %}
    {# Create the IAM user only if absent. Redshift lacks CREATE USER IF NOT EXISTS. #}
    {% set check_user %}
      SELECT 1 FROM pg_user WHERE usename = '{{ role_user }}'
    {% endset %}
    {% set results = run_query(check_user) %}

    {% if results | length == 0 %}
      CREATE USER "{{ role_user }}" WITH PASSWORD DISABLE;
    {% endif %}

    GRANT ALL ON DATABASE "{{ target.database }}" TO "{{ role_user }}";
    GRANT ALL ON SCHEMA public TO "{{ role_user }}";
    CREATE SCHEMA IF NOT EXISTS {{ target.schema }};
    GRANT ALL ON SCHEMA {{ target.schema }} TO "{{ role_user }}";
    ALTER SCHEMA {{ target.schema }} OWNER TO "{{ role_user }}";

    GRANT SELECT ON ALL TABLES IN SCHEMA {{ target.schema }} TO "{{ role_user }}";

    ALTER DEFAULT PRIVILEGES FOR USER "{{ target.user }}" IN SCHEMA {{ target.schema }}
      GRANT SELECT ON TABLES TO "{{ role_user }}";
  {% endif %}
{% endmacro %}
