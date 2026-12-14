# medicare_dbt

dbt project for the CMS [Medicare Monthly Enrollment](https://data.cms.gov/summary-statistics-on-beneficiary-enrollment/medicare-and-medicaid-reports/medicare-monthly-enrollment) data. The same models run on PostgreSQL (`dev` target, local and CI) and Amazon Redshift Serverless (`prod` target, the monthly AWS run).

Published docs: https://rdanielsstat.github.io/medicare-analytics/

## Models

| Model                         | Materialization | Grain                                                    |
|-------------------------------|-----------------|----------------------------------------------------------|
| `stg_cms__monthly_enrollment` | view            | One row per source row: every geography level, monthly and annual |
| `mart_enrollment_national`    | table           | One row per month, national                              |
| `mart_enrollment_by_state`    | table           | One row per state or territory per month                 |
| `mart_enrollment_by_county`   | table           | One row per county or county equivalent per month        |

The source, `cms.medicare_monthly_enrollment`, is the raw table the Airflow DAGs load. Every column is documented in `models/staging/_cms__sources.yml` with the CMS definition from the [data dictionary](https://data.cms.gov/resources/medicare-monthly-enrollment-data-dictionary).

Staging renames the CMS columns (`MA_AND_OTH_BENES` becomes `medicare_advantage_beneficiaries`), casts counts to `bigint`, turns blank text into nulls, and adds `report_date`, `month_number` and `is_annual`. The marts drop the annual rows (`month = 'Year'`, which hold person-year counts rather than monthly counts), the state mart also drops the `UK` (unknown) and `FO` (foreign) codes, and the county mart drops the "Unknown" county CMS reports for each state (FIPS codes ending in 999).

## Macros

- `pct(numerator, denominator)`: percentage rounded to one decimal as `numeric(5,1)`. It casts explicitly because Redshift's bare `numeric` is `numeric(18,0)` and would round rates to whole numbers.
- `month_number(column)`: month name to number, written as a `case` so it runs on both warehouses.
- `grant_pipeline_permissions()`: `on-run-start` hook that creates the pipeline's IAM database user and grants it read access on Redshift. It does nothing on Postgres.

## Tests

`dbt build` runs 39 tests: grain (`unique_combination_of_columns`), `not_null` and `accepted_values` on key columns, `accepted_range` 0 to 100 on the rates, and `tests/assert_penetration_rates_keep_decimals.sql`, which fails if the rates lose their decimal places.

## Running

From the repository root, with the local stack up (`make up`):

```bash
make dbt-build   # dbt build against local Postgres, inside the Airflow container
make dbt-docs    # regenerate docs/ and preview it at http://localhost:8001
```
