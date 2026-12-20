# Medicare Enrollment Analytics Pipeline

[![CI](https://github.com/rdanielsstat/medicare-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/rdanielsstat/medicare-analytics/actions/workflows/ci.yml)
[![Monthly AWS run](https://github.com/rdanielsstat/medicare-analytics/actions/workflows/monthly.yml/badge.svg)](https://github.com/rdanielsstat/medicare-analytics/actions/workflows/monthly.yml)
[![Streamlit App](https://static.streamlit.io/badges/streamlit_badge_black_white.svg)](https://medicare-analytics.streamlit.app/)
[![dbt docs](https://img.shields.io/badge/dbt_docs-live-FF694B?logo=dbt&logoColor=white)](https://rdanielsstat.github.io/medicare-analytics/)

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.12-FF694B?logo=dbt&logoColor=white)
![Amazon Redshift](https://img.shields.io/badge/Redshift-Serverless-8C4FFF?logo=amazonredshift&logoColor=white)
![Amazon S3](https://img.shields.io/badge/Amazon_S3-569A31?logo=amazons3&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![OpenTofu](https://img.shields.io/badge/OpenTofu-1.12-FFDA00?logo=opentofu&logoColor=black)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.68-FF4B4B?logo=streamlit&logoColor=white)
![uv](https://img.shields.io/badge/uv-DE5FE9?logo=uv&logoColor=white)
![Ruff](https://img.shields.io/badge/Ruff-D7FF64?logo=ruff&logoColor=black)

An end-to-end batch pipeline for the U.S. Medicare enrollment data that the Centers for Medicare & Medicaid Services (CMS) publishes every month. It downloads enrollment counts for more than 70 million beneficiaries at the national, state and county level, loads them into a cloud data warehouse, models them with dbt, and publishes the results to an interactive dashboard.

Live dashboard: [Medicare Enrollment Dashboard](https://medicare-analytics.streamlit.app/)

Live documentation: [dbt docs](https://rdanielsstat.github.io/medicare-analytics/)

Pipeline last run: December 19, 2026 (data through August 2026)

## Overview

![Infographic](docs/images/gemini_notebook_infographic.png)

CMS publishes [Medicare Monthly Enrollment](https://data.cms.gov/summary-statistics-on-beneficiary-enrollment/medicare-and-medicaid-reports/medicare-monthly-enrollment) counts for the nation, every state and territory, and every county, broken down by coverage type, age, sex, race and ethnicity, dual eligibility and Part D enrollment. Followed over time, the data shows how fast Medicare Advantage is growing and how coverage differs from state to state. The raw file needs cleaning and reshaping before it is useful for that kind of analysis.

This project automates that work. Airflow downloads the data from the CMS API as parquet, stages it in Amazon S3 and loads it into Amazon Redshift Serverless. dbt turns the raw table into national, state and county mart tables, and Airflow exports them as CSV files to S3, where the Streamlit dashboard reads them. All of the cloud infrastructure is defined in OpenTofu, the open-source fork of Terraform.

The Redshift Serverless workgroup is private to its VPC (`publicly_accessible = false`). The Airflow EC2 instance connects to it over the private endpoint, and the warehouse is never reachable from the internet.

The AWS environment is ephemeral. Each monthly run builds it from scratch and destroys it afterwards, and the teardown runs and is verified even when the pipeline fails. A GitHub Actions workflow checks every Monday for a new CMS release and starts the run when there is one. The same run can be started from a laptop with `make aws-monthly`. Between runs, AWS holds only the S3 bucket with the dashboard's three CSV files and the OpenTofu state, and the IAM role the workflow signs in with.

## Architecture

### Cloud pipeline (AWS)

```mermaid
flowchart LR
    S([GitHub Actions, weekly<br/>or make aws-monthly]) -. builds the stack, triggers DAG1 .-> B
    A([CMS public API]) --> B

    subgraph DAG1 ["DAG: medicare_enrollment_pipeline_redshift"]
        subgraph EC2 ["Apache Airflow (Docker on EC2)"]
            B[Download and validate]
            B --> C[Upload to S3 staging]
            C --> D[COPY into Redshift]
            D --> E

            subgraph dbt ["dbt"]
                E[stg_cms__monthly_enrollment]
                E --> F[mart_enrollment_national<br/>mart_enrollment_by_state<br/>mart_enrollment_by_county]
                F --> T[dbt test]
            end
            T --> V[Validate mart]
        end
    end

    subgraph DAG2 ["DAG: medicare_dashboard_export (triggered by DAG1)"]
        K[Query Redshift<br/>export CSVs to S3]
    end

    G[(S3 staging bucket<br/>raw parquet, ephemeral)]
    L[(Local master copy<br/>data/raw/enrollment)]
    H[(Redshift Serverless<br/>VPC-private)]
    I[(S3 dashboard bucket<br/>3 CSV files, persistent)]

    C --> G
    G -. fetched before teardown .-> L
    D --> H
    F --> H
    V --> K
    H --> K
    K --> I
    I --> J([Streamlit dashboard<br/>Community Cloud])
```

### Local pipeline

```mermaid
flowchart LR
    A([CMS public API]) --> B

    subgraph DAG1 ["DAG: medicare_enrollment_pipeline_postgres"]
        subgraph Docker ["Apache Airflow (Docker)"]
            B[Download and validate]
            B --> C[Load into PostgreSQL]
            C --> D

            subgraph dbt ["dbt"]
                D[stg_cms__monthly_enrollment]
                D --> E[mart_enrollment_national<br/>mart_enrollment_by_state<br/>mart_enrollment_by_county]
                E --> T[dbt test]
            end
            T --> V[Validate mart]
        end
    end

    L[(Local master copy<br/>data/raw/enrollment)]
    F[(PostgreSQL<br/>public.medicare_monthly_enrollment)]
    G[(PostgreSQL<br/>dbt_medicare schema)]

    B --> L
    C --> F
    E --> G
    G --> H([Streamlit<br/>local])
```

## Dataset

**Source:** Centers for Medicare & Medicaid Services, [Medicare Monthly Enrollment](https://data.cms.gov/summary-statistics-on-beneficiary-enrollment/medicare-and-medicaid-reports/medicare-monthly-enrollment)

**Documentation:** [data dictionary](https://data.cms.gov/resources/medicare-monthly-enrollment-data-dictionary) and [methodology](https://data.cms.gov/resources/medicare-monthly-enrollment-methodology)

**Coverage:** January 2013 to the most recent month, updated monthly

**Volume:** about 590,000 rows and 60 columns per release

**Geographic levels:** National, State (the 50 states, DC and the territories) and County

**Key metrics per row:**

- Total beneficiaries
- Original Medicare and Medicare Advantage enrollment
- Aged and disabled beneficiaries, and age bands
- Sex, and race and ethnicity
- Dual eligibility (Medicare and Medicaid)
- Part D, standalone prescription drug plan and low-income subsidy enrollment
- State and county names, and FIPS codes

Each year also has a row with `MONTH = 'Year'`. Those rows hold person-year counts (months of enrollment divided by 12), not counts for a single month, so the marts leave them out. CMS suppresses counts from 1 to 10 for privacy, and they load as nulls.

The full column definitions are in the dbt source documentation (`medicare_dbt/models/staging/_cms__sources.yml`, published with the [dbt docs](https://rdanielsstat.github.io/medicare-analytics/)). A copy of the CMS data dictionary from December 2025 is in `docs/Medicare Monthly Enrollment Data Dictionary.pdf`.

## Tech Stack

| Layer              | Local                                   | Cloud                                   |
|--------------------|-----------------------------------------|-----------------------------------------|
| Orchestration      | Apache Airflow 3.4.1 (Docker)           | Apache Airflow 3.4.1 (Docker on EC2)    |
| Data lake          | Local folder                            | Amazon S3                               |
| Data warehouse     | PostgreSQL 17 (Docker)                  | Amazon Redshift Serverless (4 RPU)      |
| Transformations    | dbt-core 1.12, dbt-postgres 1.11        | dbt-core 1.12, dbt-redshift 1.11        |
| Infrastructure     | Docker Compose                          | OpenTofu 1.12                           |
| Dashboard          | Streamlit 1.68                          | Streamlit Community Cloud               |
| Language           | Python 3.12                             | Python 3.12                             |
| Package management | uv                                      | uv, pip (dbt in the Airflow image)      |
| CI and scheduling  | GitHub Actions (Ruff, dbt on Postgres)  | GitHub Actions (weekly check, OIDC)     |

## Project Structure

```
medicare-analytics/
├── .github/
│   ├── fixtures/                                     # Sample source rows that CI loads before dbt build
│   └── workflows/
│       ├── ci.yml                                    # Secrets guard, Ruff, dbt build on Postgres
│       └── monthly.yml                               # Weekly check for new CMS data; runs the AWS batch
├── dags/
│   ├── pipelines/
│   │   ├── medicare_enrollment_pipeline_postgres.py  # Local pipeline DAG
│   │   └── medicare_enrollment_pipeline_redshift.py  # AWS pipeline DAG
│   └── exports/
│       └── enrollment_dashboard_export.py            # Exports the marts to S3 (triggered by the AWS DAG)
├── dashboards/
│   ├── app.py                                        # Streamlit dashboard
│   └── geo/us_counties_2024.geojson                  # County boundaries (Census Bureau, 2024)
├── data/raw/enrollment/                              # Local master copy of the raw data (gitignored)
├── dbt_profiles/profiles.yml                         # dbt targets: dev (Postgres), prod (Redshift)
├── docs/                                             # dbt docs site (GitHub Pages), data dictionary, images
├── infra/                                            # OpenTofu: ephemeral stack, destroyed after every run
│   ├── bootstrap.sh.tftpl                            # EC2 first-boot script (installs, clones, starts Airflow)
│   ├── ec2.tf, iam.tf, keypair.tf, main.tf, outputs.tf, redshift.tf, staging.tf, variables.tf, vpc.tf
│   ├── terraform.tfvars.example                      # Template for terraform.tfvars (gitignored)
│   └── persistent/                                   # OpenTofu: persistent stack, never destroyed
│       ├── iam_github.tf                             # The monthly workflow's role (GitHub OIDC)
│       ├── main.tf
│       └── s3.tf                                     # Dashboard bucket (CSVs and OpenTofu state)
├── logs/                                             # Airflow task logs and aws-runs/ (gitignored)
├── medicare_dbt/                                     # dbt project
│   ├── macros/                                       # pct, month_number, grant_pipeline_permissions
│   ├── models/
│   │   ├── staging/                                  # Source definition and stg_cms__monthly_enrollment
│   │   └── marts/                                    # mart_enrollment_national, _by_state, _by_county
│   ├── tests/                                        # Singular test: rates keep their decimals
│   ├── dbt_project.yml
│   ├── packages.yml, package-lock.yml                # dbt_utils, pinned
│   └── README.md
├── notebooks/                                        # Exploration and warehouse queries
├── scripts/
│   ├── build_county_geojson.py                       # Rebuilds the county GeoJSON from the Census file
│   └── monthly.py                                    # Monthly AWS run: preflight, up, run, fetch, down, verify, sync-raw
├── src/
│   ├── db/init/01_create_airflow_db.sh               # Creates the Airflow metadata database on first start
│   └── ingestion/cms_enrollment.py                   # CMS download, validation and table DDL, shared by both DAGs
├── .dockerignore                                     # Keeps the image build context small
├── .env.example                                      # Template for the local .env
├── docker-compose.yml                                # Base stack (what runs on EC2)
├── docker-compose.local.yml                          # Local overlay: pgAdmin, live code mounts, local data folder
├── Dockerfile.airflow                                # Airflow image with the code and pinned dbt built in
├── Makefile                                          # Local and AWS commands
├── pyproject.toml, uv.lock                           # Python dependencies for the dashboard, notebooks and tools
└── requirements-dbt.in, requirements-dbt.txt         # dbt versions and the full lock for the Airflow image
```

## Data Pipeline

Both pipeline DAGs share one ingestion module, `src/ingestion/cms_enrollment.py`. It downloads the release in parallel pages with a resumable checkpoint, checks the schema, writes parquet, validates it, and generates the raw table DDL for either warehouse.

### Local pipeline (PostgreSQL)

Six-task Airflow DAG (`medicare_enrollment_pipeline_postgres`):

1. `download_from_api` — downloads the release from the CMS API to `data/raw/enrollment/YYYY-MM/` (skipped if the file is already there)
2. `validate_raw_data` — fails if the row count is too low, the columns differ from the expected 60 in order, or the latest national month is not the requested `release_month`
3. `load_to_postgres` — creates the raw table if needed, then truncates and reloads it with `COPY` in one transaction
4. `run_dbt_transforms` — `dbt run` against the `dev` target
5. `run_dbt_tests` — `dbt test` against the `dev` target
6. `validate_mart` — checks that the national mart has a plausible number of rows

### Cloud pipeline (Redshift)

Eight-task Airflow DAG (`medicare_enrollment_pipeline_redshift`):

1. `download_from_api` — downloads the release to the EC2 instance
2. `validate_raw_data` — the same checks as the local DAG; column order matters here because Redshift `COPY` maps parquet columns by position
3. `upload_to_s3` — uploads the parquet to the ephemeral staging bucket
4. `load_s3_to_redshift` — `CREATE TABLE IF NOT EXISTS`, `TRUNCATE` and `COPY FROM S3`
5. `run_dbt_transforms` — `dbt run` against the `prod` target; the `on-run-start` hook applies the grants first
6. `run_dbt_tests` — `dbt test` against Redshift
7. `validate_mart` — queries `dbt_medicare.mart_enrollment_national` through the Redshift Data API as the EC2 IAM role
8. `export_dashboard` — triggers `medicare_dashboard_export` and waits for it to finish

### Dashboard export

`medicare_dashboard_export` has no schedule. The AWS pipeline triggers it as its last task, so a run only succeeds once the dashboard data is written. It:

- Queries the three mart tables through the Redshift Data API
- Writes three files to the persistent dashboard bucket:
  - `exports/mart_enrollment_national/enrollment_national.csv`, every month
  - `exports/mart_enrollment_by_state/enrollment_by_state.csv`, every month
  - `exports/mart_enrollment_by_county/enrollment_by_county.csv`, only the months the dashboard shows: the latest month of each year, plus the month a year before the latest. That is about 48,000 rows instead of more than half a million. The months are picked in Python from the state export, so the query itself is a plain `IN` list.

The dashboard reads these files and never connects to Redshift.

## dbt Transformations

The dbt project (`medicare_dbt`) has a staging layer and a mart layer, named after the [dbt style guide](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview). See `medicare_dbt/README.md` for a short tour.

### Source

`cms.medicare_monthly_enrollment` is the raw table the DAGs load into `public`. All 60 columns are documented with the CMS definitions in `_cms__sources.yml`.

### Staging (view)

`stg_cms__monthly_enrollment` keeps every row and every column of the source:

- Renames the CMS columns to readable names (`MA_AND_OTH_BENES` becomes `medicare_advantage_beneficiaries`)
- Casts the year to an integer and every count to `bigint`
- Turns blank state, county and FIPS values into nulls, and keeps the county name only on county rows
- Adds `month_number`, `report_date` (null on annual rows) and `is_annual`

### Marts (tables)

`mart_enrollment_national` has one row per month for the nation. `mart_enrollment_by_state` has one row per state or territory per month and leaves out the `UK` (unknown) and `FO` (foreign) codes. `mart_enrollment_by_county` has one row per county per month, about 3,200 counties a month, and leaves out the "Unknown" county CMS reports for each state (FIPS codes ending in 999). Connecticut reports by its nine planning regions from 2022, matching the Census Bureau's current county equivalents. All three carry the main counts and two rates: `ma_penetration_rate` (Medicare Advantage share of all beneficiaries) and `original_medicare_rate`.

The rates come from the `pct()` macro, which returns `numeric(5,1)`. Redshift treats a bare `numeric` as `numeric(18,0)`, so without the explicit type the rates would round to whole numbers.

### Permissions (`on-run-start` hook)

On Redshift, the `grant_pipeline_permissions()` hook runs before every `dbt run`. It:

- Creates the IAM database user `IAMR:medicare-analytics-ec2-airflow-role` if it does not exist
- Grants database and schema privileges and creates the `dbt_medicare` schema
- Grants `SELECT` on existing marts and sets default privileges, so the IAM role can read every table dbt builds as the admin user (this is what lets `validate_mart` and the export DAG run as the instance role)

The hook is wrapped in `{% if execute and target.type == 'redshift' %}`, so it does nothing on Postgres. Because it is idempotent, a freshly built warehouse needs no manual setup.

### Tests

`dbt build` runs 39 tests:

- Grain: `unique_combination_of_columns` on `(year, month)` in the national mart, `(report_date, state)` in the state mart and `(report_date, fips_code)` in the county mart, and `unique` on the national `report_date`
- `not_null` on key columns in staging and all three marts
- `accepted_values` on `month` and `geo_level` in staging
- `accepted_range` from 0 to 100 on both rates in all three marts
- `tests/assert_penetration_rates_keep_decimals.sql`, which fails if the rates lose their decimal places

The tests run in CI against Postgres and in every monthly run against Redshift.

### dbt documentation

The lineage graph, model descriptions and column definitions are published at [rdanielsstat.github.io/medicare-analytics](https://rdanielsstat.github.io/medicare-analytics/) from the `docs/` folder. To regenerate it from the local stack:

```bash
make dbt-docs
```

This writes `index.html`, `catalog.json` and `manifest.json` into `docs/` and serves a preview at `http://localhost:8001`. Commit the three files to publish them.

## Data Warehouse Design

**Raw table:** `public.medicare_monthly_enrollment`, generated from the expected column list in `src/ingestion/cms_enrollment.py`, so both warehouses get the same columns in the same order.

**Column types:** the 53 count columns are `DOUBLE PRECISION` to match the parquet, where suppressed counts are nulls and pandas stores the columns as `float64`. The seven text columns are `VARCHAR`. The staging model casts the counts to `bigint`.

**Redshift keys:** `DISTKEY (bene_state_abrvtn)` and `SORTKEY (year, month, bene_state_abrvtn)`. The distribution key keeps each state's rows on the same slice for state aggregations, and the sort key lets queries that filter on a period or a state skip blocks. These play the role that partitioning and clustering do in warehouses such as BigQuery. At about 590,000 rows the table is small for Redshift, so the keys matter less here than they would at scale; they are set explicitly to show the design.

**Layers:** raw data in `public`, the staging view and mart tables in `dbt_medicare`. The marts are rebuilt in full on every run. Each release from CMS restates the full history, so there is nothing to append incrementally.

## Infrastructure (OpenTofu)

The infrastructure is split into two OpenTofu stacks with separate state. Both keep their state in the dashboard bucket under `tfstate/`, with S3 lock files, so a run from a laptop and one from GitHub Actions see the same state and cannot overlap.

**Persistent stack (`infra/persistent/`):** what survives between runs. None of it costs more than a few cents a month.

- The dashboard bucket, with `prevent_destroy` and versioning suspended. It holds the three export CSV files and the OpenTofu state, and nothing else.
- The `medicare-analytics-github-actions` IAM role (`iam_github.tf`), which the monthly workflow assumes. Only workflows on this repository's `main` branch can assume it. It can manage resources whose names start with `medicare-analytics-`, and it cannot change itself.

The role trusts the account's GitHub OIDC provider. An AWS account has only one, often shared by several projects, so the stack reads it rather than creating it. If your account has none, `iam_github.tf` has the one-line command to create it.

Apply the stack with `make aws-persistent`. It is safe to run again.

**Ephemeral stack (`infra/`):** everything a run needs, created at the start of each run and destroyed at the end.

| Resource            | Details                                                         |
|---------------------|-----------------------------------------------------------------|
| VPC                 | Dedicated VPC with 3 public subnets across 3 availability zones |
| EC2                 | `t3.large`, pinned Amazon Linux 2023 AMI, Elastic IP, configures itself at boot (`bootstrap.sh.tftpl`), and terminates itself after `max_instance_hours` as a safety net |
| Key pair            | Created from your local public key, destroyed with the stack    |
| S3 staging bucket   | Raw parquet for Redshift `COPY`, `force_destroy`                |
| Redshift Serverless | 4 RPU base capacity (the minimum), `medicare_db` database, VPC-private |
| IAM, EC2 role       | Staging bucket read and write, dashboard bucket `exports/` only, Redshift Data API |
| IAM, Redshift role  | Reads the staging bucket for `COPY`                             |
| Security groups     | SSH and the Airflow UI/API (8080) open only to `allowed_ssh_cidr`; Redshift (5439) open only to the Airflow security group |

Versions are pinned so each month's rebuild matches the last: the AMI (`ec2_ami_id`; `make aws-latest-ami` shows the newest), the Docker Compose and buildx versions, the Airflow image (`apache/airflow:3.4.1-python3.12`, which also fixes the Airflow provider versions), the dbt packages (`requirements-dbt.txt`, `package-lock.yml`), OpenTofu (`~> 1.12.0`) and the AWS provider (`.terraform.lock.hcl`).

## CI

GitHub Actions runs three jobs on every push and pull request (`.github/workflows/ci.yml`). The monthly AWS run has its own workflow, described under [Automating the monthly run](#automating-the-monthly-run).

**Secrets guard:** fails if any `*.tfstate*`, `*.tfvars`, `.env`, `*.pem` or `*.key` file is tracked.

**Lint:** runs `ruff check .` with the settings in `pyproject.toml`.

**dbt:**

- Starts a PostgreSQL 17 service container
- Creates the raw table with the same DDL code the DAGs use and loads `.github/fixtures/medicare_monthly_enrollment_sample.csv`. It has 42 real rows (national, state, territory, unknown and foreign codes, suppressed counts, counties) and one "Unknown" county row of the kind the county mart leaves out.
- Installs the same pinned dbt set as the Airflow image (`requirements-dbt.txt`) and runs `dbt deps`
- Runs `dbt build --target dev`, which builds every model and runs all 39 tests

CI uses only the Postgres `dev` target, so the Redshift grants hook is skipped.

## Dashboard

The dashboard is deployed on Streamlit Community Cloud. It reads the three CSV exports from S3, or the local Postgres marts when `S3_BUCKET` is not set or `DASHBOARD_DATA_SOURCE=postgres`. Data is cached for an hour, so a new monthly export appears without restarting the app.

**Current enrollment:** a donut chart of the Medicare Advantage and Original Medicare split for the latest month, with the total in the center, and three cards for total, Medicare Advantage and Original Medicare enrollment. Each card shows the change from the same month a year earlier; recent months are revised by CMS, so year-over-year changes are more reliable than month-over-month ones.

**Medicare Advantage by state:** a map of the states shaded by Medicare Advantage share or by the change in share from a year earlier, with a year slider (each year shows its latest month, so the current year shows the most recent data) and lists of the five highest and lowest states. A toggle switches to a sortable table that includes the territories.

**Counties:** pick a state to see its counties shaded the same way, next to a table sorted by enrollment. The year and measure follow the state controls. County boundaries are the Census Bureau's 2024 cartographic boundary file (`cb_2024_us_county_20m`), simplified to GeoJSON and kept in the repository, so the app makes no network calls for them. `make county-geojson` rebuilds the file from the Census download and lists any CMS county without a boundary; today that is only the three U.S. Virgin Islands districts, which appear in the table but not on the map.

**National trends:** monthly lines for total, Medicare Advantage and Original Medicare enrollment since 2013, and a stacked area chart of each program's share, marked at the month Medicare Advantage passed 50%.

![Streamlit 1](docs/images/streamlit_dashboard1.png)
![Streamlit 2](docs/images/streamlit_dashboard2.png)
![Streamlit 3](docs/images/streamlit_dashboard3.png)

<sub>Screenshots predate the Counties section.</sub>

## Local Setup

### Prerequisites

- Docker Desktop
- [uv](https://docs.astral.sh/uv/), which installs Python 3.12 for you
- For the AWS run only: the AWS CLI and OpenTofu 1.12

### 1. Clone the repository

```bash
git clone https://github.com/rdanielsstat/medicare-analytics.git
cd medicare-analytics
```

### 2. Install the Python dependencies

```bash
uv sync
```

This installs the dashboard, notebook and lint dependencies into `.venv`. dbt is not installed on your machine; it runs inside the Airflow image.

### 3. Configure environment variables

```bash
cp .env.example .env
```

Fill in the Postgres, pgAdmin and Airflow values (`.env.example` shows how to generate the Fernet and secret keys). The S3 and AWS key settings are only needed if you want the local dashboard to read the exported CSVs from S3.

### 4. Start the services

```bash
make up
```

This builds the Airflow image and starts PostgreSQL, the Airflow API server (UI and REST API), scheduler and DAG processor, and pgAdmin, using `docker-compose.yml` with the local overlay `docker-compose.local.yml`. DAG and `src/` changes are picked up live. dbt changes need another `make up`, because the dbt project is built into the image.

### 5. Open Airflow

Go to `http://localhost:8080` and sign in as `admin` with the `AIRFLOW_ADMIN_PASSWORD` from `.env` (default `admin`).

### 6. Run the pipeline

```bash
make trigger MONTH=2026-08
```

Without `MONTH`, it runs the latest month CMS has published. You can also trigger `medicare_enrollment_pipeline_postgres` in the Airflow UI with `{"release_month": "2026-08"}`. The first run downloads about 85 MB; later runs of the same month reuse the file.

### 7. Run the dashboard

```bash
make streamlit-local
```

This reads the marts from local Postgres. `make streamlit` reads the CSV exports from S3 instead.

### Makefile commands

```bash
make up                     # Build and start the local services
make down                   # Stop the local services
make logs                   # Follow the service logs
make restart                # Stop, rebuild and start
make rebuild                # Rebuild the image from scratch and start
make down-v                 # Stop and delete the volumes (local Postgres data)
make trigger MONTH=2026-08  # Run the local pipeline (default: latest CMS month)
make dbt-build              # dbt build against local Postgres
make dbt-docs               # Regenerate docs/ and preview it
make streamlit-local        # Dashboard from local Postgres
make streamlit              # Dashboard from the S3 exports
make county-geojson         # Rebuild the county boundaries from the Census file
make airflow                # Open the Airflow UI
make pgadmin                # Open pgAdmin
```

## Cloud Deployment (AWS)

`scripts/monthly.py` runs the whole AWS batch. You can start it from your machine with `make aws-monthly`, and GitHub Actions starts it on a schedule. After `tofu apply`, the EC2 instance installs pinned tooling, clones this repository, writes its own `.env` from OpenTofu values, builds the image and starts Airflow (`infra/bootstrap.sh.tftpl`). There is no SSH session or manual setup on the server.

### Prerequisites (one time)

- AWS CLI configured (`~/.aws/credentials`) with an admin or infrastructure user, OpenTofu 1.12 and `uv`
- The public half of your EC2 key on disk (`ssh-keygen -y -f your-key.pem > your-key.pub`)
- `infra/terraform.tfvars`, created from `infra/terraform.tfvars.example`
- The persistent stack: `make aws-persistent`

Both stacks keep their state in the dashboard bucket. The bucket name is written into the `backend "s3"` blocks of `infra/main.tf` and `infra/persistent/main.tf`, so a fork using a different bucket changes it there.

If you ran this project before the state moved to S3, move your local state first, before `make aws-persistent`. Answer `yes` when asked to copy it:

```bash
tofu -chdir=infra/persistent init -migrate-state
tofu -chdir=infra init -migrate-state
```

### Monthly run

CMS adds a month to the dataset about once a month, covering enrollment from roughly four months earlier. The scheduled workflow picks it up on its own (see [Automating the monthly run](#automating-the-monthly-run)). To run it by hand instead:

**1. Push the code you want to run.** The EC2 instance clones `git_ref` (default `main`) from GitHub.

**2. Run the batch:**

```bash
make aws-monthly
```

This runs the latest month CMS has published. Use `make aws-monthly MONTH=2026-08` to name a month, and add `FORCE=1` to rerun a month the dashboard already has.

The command runs these steps in order:

1. **Preflight** (`make aws-preflight`, changes nothing) — checks the OpenTofu version and both stacks' S3 state, AWS credentials, `terraform.tfvars`, your IP against `allowed_ssh_cidr`, that the persistent stack owns the dashboard bucket, that nothing is left from the last run, that local code matches `origin/main`, and that the month is the latest CMS month and not already on the dashboard
2. **Up** — `tofu apply` of the ephemeral stack
3. **Wait** — polls Airflow until it is healthy and the DAG has loaded (about 10 minutes)
4. **Run** — triggers the pipeline through the Airflow REST API and reports each task as it finishes; on failure it prints the failed task's log, and the export DAG's log if the export failed
5. **Fetch** — copies the new parquet into `data/raw/enrollment/YYYY-MM/`; files in that folder are only ever added, never overwritten or deleted
6. **Down** — runs even if an earlier step failed or you press Ctrl-C: saves any raw data not yet copied, runs `tofu destroy`, removes anything in the dashboard bucket other than the CSV files and the OpenTofu state, then verifies that no EC2 instance, Elastic IP, volume, key pair, VPC, security group, Redshift workgroup, namespace or snapshot, IAM role (other than the GitHub Actions role), other project bucket, or resource tagged `Project=medicare-analytics` remains
7. **README** — only when everything above succeeded: sets the "Pipeline last run" line at the top of this README to today's date (Pacific time) and the month loaded. Commit it with your other changes.

If the raw parquet cannot be saved locally, teardown stops before destroying the staging bucket and says so. Fix the problem and run `make aws-down` again, or `make aws-down DESTROY_ANYWAY=1` to destroy without saving.

**3. Check the dashboard** at https://medicare-analytics.streamlit.app/ for the new month.

### Individual steps

Each step can be run on its own for debugging:

```bash
make aws-preflight [MONTH=YYYY-MM]
make aws-up
make aws-wait
make aws-run MONTH=YYYY-MM
make aws-fetch
make aws-down    # Always safe to run; ends with verification
make aws-verify  # Confirm AWS holds only what the persistent stack keeps
make sync-raw    # Add raw parquet saved by GitHub Actions runs to data/raw/enrollment
```

While the stack is up, the Airflow UI is at the `airflow_ui_url` output (`tofu -chdir=infra output airflow_ui_url`), user `admin`, password `airflow_admin_password` from `terraform.tfvars`. Port 8080 is open only to `allowed_ssh_cidr`. `make aws-wait` and `make aws-run` call the Airflow API on that port, so preflight stops if your current IP is outside it.

![Airflow Redshift](docs/images/airflow_redshift.png)

<sub>Screenshot from the Airflow 2 UI; the project now runs Airflow 3.</sub>

### Automating the monthly run

`.github/workflows/monthly.yml` runs every Monday. It first checks whether CMS has published a month the dashboard does not have. Most weeks there is none, and the job ends without creating anything. When there is one, it runs `scripts/monthly.py all`, the same as `make aws-monthly`. A last step runs `down` again whatever happened, so a failed or cancelled job still tears down.

- **No stored AWS keys.** The workflow signs in with GitHub's OIDC token and assumes the `medicare-analytics-github-actions` role from the persistent stack.
- **Throwaway credentials.** Each run generates random Redshift and Airflow passwords and a new SSH key, and opens port 8080 and SSH only to the runner's IP. All of it is destroyed with the stack.
- **Raw data.** The runner has no copy of `data/raw/enrollment`, so the new parquet is saved as a workflow artifact for 90 days, with the run logs as a second artifact. `make sync-raw` (needs the `gh` CLI) adds any you do not have to your local master folder, never overwriting.
- **README date.** After a run that succeeds and tears down cleanly, a last step commits the updated "Pipeline last run" line to `main` as `github-actions[bot]`, using the workflow's built-in token. Weekly checks that find nothing new leave the README alone. Pull before you push in a month the pipeline ran.
- **One run at a time.** The workflow never overlaps with itself, and the S3 state lock and preflight stop a laptop run while a scheduled one is in progress.

Setup, once: apply the persistent stack, then give GitHub the role's ARN.

```bash
make aws-persistent
```

```bash
gh variable set AWS_DEPLOY_ROLE_ARN --body "$(tofu -chdir=infra/persistent output -raw github_actions_role_arn)"
```

To run it by hand, use **Run workflow** on the Actions tab, or:

```bash
gh workflow run monthly.yml -f force=true
```

The form also has a `command` choice: `down` only tears down and verifies, which is useful after a run that was cut off. GitHub turns off scheduled workflows in a repository with no activity for 60 days. If that happens, turn it back on from the Actions tab.

### Troubleshooting

Every `make aws-*` command writes its full output to `logs/aws-runs/<timestamp>-<command>[-<month>].log` and prints the path at the end. The screen shows a condensed view; start with the log file.

| Problem | What to do |
|---------|------------|
| Preflight: IP outside `allowed_ssh_cidr` | Your public IP changed. Set `allowed_ssh_cidr = "<your ip>/32"` in `terraform.tfvars` as the message says. |
| Preflight: AWS not clean | A previous run did not finish teardown. Run `make aws-down`, then start again. |
| Preflight: OpenTofu lock held | Another run is in progress; check the Actions tab. If none is, a run crashed while holding the lock: `tofu -chdir=infra force-unlock <lock id>`. |
| Preflight: `tofu init` failed | Local state from before the move to S3. Run the two `init -migrate-state` commands under Prerequisites. |
| Preflight: local code differs from `origin/main` | Commit and push. The instance runs what is on GitHub, not your working copy. |
| Preflight: month already on the dashboard | Add `FORCE=1` if you mean to rerun it. |
| `make aws-wait` times out | It prints the instance's console output. The full bootstrap log is `/var/log/medicare-bootstrap.log` on the instance (`ssh -i <your key> ec2-user@<ec2_public_ip>`). Usual causes are a failed image build or a GitHub clone problem. |
| A task fails | The run prints the task log (for `export_dashboard`, the export DAG's log too), and teardown runs anyway. Fix the code, push, and run again. The environment is never patched in place. |
| `validate_raw_data` fails on the month | CMS has not finished publishing that month, or the month is wrong. Check the dataset page and the `MONTH` you passed. |
| `validate_raw_data` fails on columns | CMS changed the file layout. Update `EXPECTED_COLUMNS` in `src/ingestion/cms_enrollment.py` and the source documentation in dbt. |
| Teardown stops before destroying the staging bucket | The raw parquet could not be copied locally (disk space, network). Fix it and run `make aws-down`, or use `DESTROY_ANYWAY=1`. |
| `make aws-verify` reports leftovers | Run `make aws-down` again. It is safe to repeat and verifies at the end. |
| Laptop closed or the run was interrupted | Run `make aws-down`. The EC2 instance also terminates itself after `max_instance_hours` (default 8). |
| Dashboard errors after a push | Streamlit Cloud redeploys on push, but the CSV files only change on the next AWS run. If the code expects new columns, run `make aws-monthly FORCE=1`. |
| Workflow fails at "configure-aws-credentials" | The `AWS_DEPLOY_ROLE_ARN` repository variable is missing, the run is not on `main`, or the account has no GitHub OIDC provider. See Automating the monthly run. |
| Push rejected after a monthly run | The workflow committed the README date to `main`. Run `git pull --rebase`, then push. |
| Workflow failed and you want its logs | Download the `run-logs-*` artifact from the run's page. It has the same log files a laptop run writes. |
| Local: DAG missing in the UI | `docker compose -f docker-compose.yml -f docker-compose.local.yml exec airflow-scheduler airflow dags list-import-errors` |
| Local: port 5432 or 8080 in use | Stop the other service. The Postgres port can also be changed with `POSTGRES_PORT` in `.env`. |

## Environment Variables and Secrets

- `.env` — gitignored, local only. Holds the local Postgres, pgAdmin and Airflow settings and, optionally, the AWS keys the local dashboard uses to read S3. It is never committed (CI fails if it is) and never copied to AWS.
- `.env.example` — the committed template for `.env`
- `infra/terraform.tfvars` — gitignored. Holds the Redshift and Airflow admin passwords for the AWS run. OpenTofu renders the instance's `.env` from these at boot; the instance generates its own Postgres, Fernet and API secrets. GitHub Actions writes its own copy with random values for each run.
- OpenTofu state — kept in the dashboard bucket under `tfstate/`, encrypted at rest. CI fails if a state file is ever tracked in git.
- Streamlit secrets — set in the Streamlit Community Cloud settings, or `.streamlit/secrets.toml` locally (gitignored)

### AWS credentials

| Context                   | Credential source                                    | Identity                                     |
|---------------------------|------------------------------------------------------|----------------------------------------------|
| OpenTofu and `make aws-*` | `~/.aws/credentials` default profile                 | IAM admin or infrastructure user             |
| Monthly workflow          | GitHub OIDC token                                    | `medicare-analytics-github-actions` role     |
| Streamlit dashboard       | Streamlit secrets (cloud) or `.env` (local)          | `streamlit-dashboard` IAM user, S3 read-only |
| Airflow on EC2            | EC2 instance profile                                 | `medicare-analytics-ec2-airflow-role`        |

## Notebooks

- `notebooks/01_explore_enrollment_data.ipynb` — first look at the raw CMS file: shape, years, geography levels, the row key, and national trends by program and by race
- `notebooks/02_query_postgres.ipynb` — queries the local warehouse after a pipeline run: row counts by layer, the national mart, the latest state figures, and the annual rows in staging

Open them in VS Code or JupyterLab with the `.venv` kernel (`uv sync` installs `ipykernel`).

## Logging

- **AWS runs:** `logs/aws-runs/`, one file per `make aws-*` command with the full OpenTofu and pipeline output; for scheduled runs, the `run-logs-*` artifact of the workflow run
- **Airflow tasks, local:** `logs/dag_id=<dag>/run_id=<run>/task_id=<task>/attempt=<n>.log` (gitignored, mounted by `docker-compose.local.yml`)
- **Airflow tasks, EC2:** the `airflow_logs` Docker volume, readable in the Airflow UI and printed by `make aws-run` on failure

The DAGs and the ingestion module log with Python's `logging` module at `INFO` level.

## Acknowledgments

This project was built as part of the February 2026 cohort of the [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp) by [Alexey Grigorev](https://github.com/alexeygrigorev) and [DataTalks.Club](https://datatalks.club).
