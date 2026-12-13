# Medicare Enrollment Analytics Pipeline

![Airflow](https://img.shields.io/badge/Airflow-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?logo=dbt&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-232F3E?logo=amazonaws&logoColor=white)
![OpenTofu](https://img.shields.io/badge/OpenTofu-FFDA00?logo=opentofu&logoColor=black)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)

An end-to-end batch data pipeline that ingests, transforms, and visualizes U.S. Medicare enrollment data published monthly by the Centers for Medicare & Medicaid Services (CMS). The pipeline processes enrollment figures for over 65 million beneficiaries across all U.S. states and counties, loading them into a cloud data warehouse and surfacing trends through an interactive dashboard.

Live dashboard: [Medicare Enrollment Dashboard](https://medicare-analytics.streamlit.app/)

Live documentation: [dbt docs](https://rdanielsstat.github.io/medicare-analytics/)

Pipeline last run: December 13, 2026 (data through August 2026)

## Overview

![Infographic](docs/images/notebooklm_infographic.png)

Medicare enrollment data is published monthly by CMS and covers all 50 states at the national, state, and county level, broken down by plan type, age, sex, and demographic group. Tracking this data over time reveals trends in Medicare Advantage adoption, demographic shifts, and geographic variation in coverage — but the raw CMS files require significant cleaning and transformation before they are analytically useful.

This project builds a production-style pipeline that automates that process end-to-end: ingesting raw parquet files from the CMS API, staging them in Amazon S3, loading into Amazon Redshift Serverless, transforming with dbt into analytics-ready mart tables, and exporting results to S3 for dashboard consumption. The entire cloud infrastructure is defined as code using OpenTofu (open-source Terraform).

The Redshift Serverless workgroup is provisioned as **VPC-private** (`publicly_accessible = false`). All warehouse access happens from within the VPC — the Airflow EC2 instance connects over the private endpoint — so the warehouse is never exposed to the public internet.

The AWS environment is **ephemeral by design**: every monthly run builds it from scratch with one command and destroys it afterwards. The only AWS resource that outlives a run is the S3 bucket holding the two CSVs the dashboard reads. Teardown is automatic, verified, and happens even when a run fails.

## Architecture

### Cloud Pipeline (AWS)
```mermaid
flowchart LR
    A([CMS Public API]) --> B

    subgraph DAG1 ["DAG: medicare_enrollment_pipeline_redshift"]
        subgraph EC2 ["Apache Airflow (EC2)"]
            B[Download & validate]
            B --> C[Upload to S3 staging]
            C --> D[COPY to Redshift]
            D --> E

            subgraph dbt ["dbt transformations"]
                E[stg_medicare_enrollment]
                E --> F[mart_enrollment_national\nmart_enrollment_by_state]
            end
        end
    end

    subgraph DAG2 ["DAG: medicare_dashboard_export (triggered by DAG1)"]
        K[Query Redshift\nExport to S3]
    end

    G[(S3 staging bucket\nRaw Parquet, ephemeral)]
    L[(Local master copy\ndata/raw/enrollment)]
    H[(Redshift Serverless\nmedicare_monthly_enrollment)]
    I[(S3 dashboard bucket\n2 CSV exports, persistent)]

    C --> G
    G -. fetched before teardown .-> L
    D --> H
    F --> H
    H --> K
    K --> I
    I --> J([Streamlit Dashboard\nCommunity Cloud])
```

### Local Development Pipeline
```mermaid
flowchart LR
    A([CMS Public API]) --> B

    subgraph DAG1 ["DAG: medicare_enrollment_pipeline_postgres"]
        subgraph Docker ["Apache Airflow (Docker)"]
            B[Download & validate]
            B --> C[Load to PostgreSQL]
            C --> D

            subgraph dbt ["dbt transformations"]
                D[stg_medicare_enrollment]
                D --> E[mart_enrollment_national\nmart_enrollment_by_state]
            end
        end
    end

    F[(PostgreSQL\nmedicare_monthly_enrollment)]
    G[(dbt_medicare schema\nmart tables)]

    C --> F
    E --> G
    G --> H([Streamlit\nlocal])
```

## Dataset

**Source:** Centers for Medicare & Medicaid Services (CMS) — Monthly Enrollment by Contract/Plan/State/County
**Coverage:** January 2013 through present (monthly updates)
**Volume:** ~557,000 rows per monthly snapshot across all geographic levels
**Geographic levels:** National, State, County
**Key metrics per record:**
- Total beneficiaries
- Original Medicare vs. Medicare Advantage enrollment
- Aged vs. disabled beneficiaries
- Enrollment by sex
- FIPS codes and state/county identifiers

The data dictionary is included at `docs/Medicare Monthly Enrollment Data Dictionary.pdf`.

## Tech Stack

| Layer              | Local                         | Cloud                      |
|--------------------|-------------------------------|----------------------------|
| Orchestration      | Apache Airflow 2.9.0 (Docker) | Apache Airflow 2.9.0 (Docker on EC2) |
| Data Lake          | Local folder                  | Amazon S3                  |
| Data Warehouse     | PostgreSQL 17 (Docker)        | Amazon Redshift Serverless |
| Transformations    | dbt-postgres 1.8 (pinned)     | dbt-redshift 1.8 (pinned)  |
| Infrastructure     | Docker Compose                | OpenTofu (IaC)             |
| Dashboard          | Streamlit (local)             | Streamlit Community Cloud  |
| Package Management | uv                            | uv                         |
| CI                 | GitHub Actions                | GitHub Actions             |

## Project Structure

```
medicare-analytics/
├── .github/workflows/ci.yml                 # Secrets guard, lint, dbt validation
├── dags/
│   ├── pipelines/
│   │   ├── medicare_enrollment_pipeline_postgres.py   # Local pipeline DAG
│   │   └── medicare_enrollment_pipeline_redshift.py   # AWS pipeline DAG
│   └── exports/
│       └── enrollment_dashboard_export.py             # Export marts to S3 (triggered by the AWS DAG)
├── dashboards/app.py                        # Streamlit dashboard
├── data/raw/enrollment/                     # Local master copy of the raw data (gitignored)
├── dbt_profiles/profiles.yml                # dbt connection profiles
├── docs/                                    # dbt docs site (GitHub Pages), data dictionary, images
├── infra/                                   # OpenTofu: EPHEMERAL stack, destroyed after every run
│   ├── bootstrap.sh.tftpl                   # EC2 first-boot script (installs, clones, starts Airflow)
│   ├── ec2.tf  iam.tf  keypair.tf  main.tf  outputs.tf  redshift.tf  staging.tf  variables.tf  vpc.tf
│   ├── terraform.tfvars.example
│   └── persistent/                          # OpenTofu: PERSISTENT stack, the dashboard bucket only
│       ├── main.tf
│       └── s3.tf
├── medicare_dbt/                            # dbt project (staging + marts, grants macro)
├── notebooks/                               # Exploration notebooks
├── scripts/monthly.py                       # Monthly AWS run: preflight, up, run, fetch, down, verify
├── src/
│   ├── db/init/01_create_airflow_db.sh      # Creates the Airflow metadata DB on first Postgres start
│   ├── ingestion/medicare_enrollment.py     # CMS API client (standalone)
│   └── loaders/                             # postgres.py, redshift.py, s3.py
├── .dockerignore                            # Build context allowlist
├── .env.example                             # Local development settings
├── docker-compose.yml                       # Base stack (what runs on EC2)
├── docker-compose.local.yml                 # Local overlay: pgAdmin, live code mounts, local data folder
├── Dockerfile.airflow                       # Airflow image with code + pinned dbt baked in
├── requirements-dbt.in / requirements-dbt.txt   # dbt version pins / full lock
├── Makefile
└── pyproject.toml
```

## Data Pipeline

### Local Pipeline (PostgreSQL)

Five-step Airflow DAG (`medicare_enrollment_pipeline_postgres`):

1. `download_from_api` — fetches monthly enrollment data from the CMS API, saves as parquet to the local filesystem
2. `validate_raw_data` — checks row counts and required columns
3. `load_to_postgres` — loads parquet into the PostgreSQL staging table
4. `run_dbt_transforms` — runs dbt models against PostgreSQL (dev target)
5. `validate_mart` — confirms mart table row counts

### Cloud Pipeline (Redshift)

Eight-step Airflow DAG (`medicare_enrollment_pipeline_redshift`):

1. `download_from_api` — fetches from the CMS API, saves parquet on the EC2 instance
2. `validate_raw_data` — fails the run if the row count is too low, the parquet's columns are not exactly `EXPECTED_COLUMNS` in order (Redshift `COPY` maps parquet columns by position), or the latest national month in the data is not the run's `release_month`
3. `upload_to_s3` — uploads the parquet to the ephemeral **staging** bucket (re-uploads if the file changed)
4. `load_s3_to_redshift` — `CREATE TABLE IF NOT EXISTS` (DDL generated from `EXPECTED_COLUMNS`) + `TRUNCATE` + `COPY FROM S3`
5. `run_dbt_transforms` — `dbt run` against the Redshift `prod` target; the dbt `on-run-start` hook applies all required grants before models build
6. `run_dbt_tests` — `dbt test` against Redshift (21 data tests, including 0–100 range checks on penetration rates and a guard that they keep their decimals)
7. `validate_mart` — queries `dbt_medicare.mart_enrollment_national` via the Redshift Data API (reads as the EC2 IAM role)
8. `export_dashboard` — triggers `medicare_dashboard_export` and waits for it to finish

### Dashboard Export Pipeline

`medicare_dashboard_export` has no schedule; the AWS pipeline triggers it as its last step, so a run only succeeds once the dashboard data is written:

- Queries both mart tables from Redshift via the Data API
- Writes `enrollment_national.csv` and `enrollment_by_state.csv` to the persistent dashboard bucket under `exports/`
- Streamlit reads these CSVs directly — no direct Redshift connection required from the dashboard

## dbt Transformations

The dbt project (`medicare_dbt`) follows a staging and mart layer architecture:

### Staging Layer (`dbt_medicare` schema, materialized as views)

`stg_medicare_enrollment` — cleans and standardizes the raw enrollment table:
- Casts year to integer
- Renames all CMS column names to readable equivalents
- Passes through all geographic levels and months for downstream filtering

### Mart Layer (materialized as tables)

`mart_enrollment_national` — one row per month at the national level:
- Filters to `bene_geo_lvl = 'National'` and excludes annual summary rows
- Constructs a `report_date` column compatible with both PostgreSQL and Redshift using `{% if target.type == 'redshift' %}` conditional logic
- Calculates Medicare Advantage and fee-for-service penetration rates as a percentage of total beneficiaries
- Ordered by `report_date`

`mart_enrollment_by_state` — one row per state per year using the CMS annual snapshot:
- Filters to `bene_geo_lvl = 'State'` and `month = 'Year'` (CMS annual totals)
- Excludes unknown state code `'UK'`
- Includes FIPS codes for choropleth map rendering
- Calculates Medicare Advantage and fee-for-service penetration rates as a percentage of total beneficiaries
- Ordered by year and state abbreviation

### Permissions Bootstrap (`on-run-start` hook)

Redshift permissions are applied automatically by a dbt `on-run-start` hook (`macros/grant_pipeline_permissions.sql`) rather than by manual SQL. On every `dbt run` against the `prod` target, the hook:

- Creates the IAM database user `IAMR:medicare-analytics-ec2-airflow-role` if it does not already exist (idempotent — skips if present)
- Grants database and schema privileges to that role, and creates the `dbt_medicare` schema
- Grants `SELECT` on existing mart tables and sets `ALTER DEFAULT PRIVILEGES` so future dbt-built tables are automatically readable by the IAM role (this is what allows the `validate_mart` task, which reads as the IAM role, to query tables dbt builds as the admin user)

The entire hook is guarded by `{% if execute and target.type == 'redshift' %}`, so it runs only against Redshift. On the local/CI Postgres target it is a no-op — the Redshift-specific `CREATE USER ... WITH PASSWORD DISABLE` syntax is never emitted against Postgres.

Because the hook is idempotent and rebuild-safe, tearing down and recreating the Redshift workgroup requires no manual permission steps — the next pipeline run reapplies everything.

### Testing

21 data tests defined across staging and mart layers using `dbt-utils`:
- `not_null` on key columns in staging and both mart tables
- `accepted_values` on `bene_geo_lvl` in staging
- `unique` on `report_date` in `mart_enrollment_national`
- `unique_combination_of_columns` on `(year, month)` and `(year, state)` to enforce mart grain
- `accepted_range` 0–100 on `ma_penetration_rate` and `ffs_penetration_rate` in both marts
- `tests/assert_penetration_rates_keep_decimals.sql`: fails if every national rate is a whole number (guards against Redshift's `::numeric` = `NUMERIC(18,0)` rounding; rates are computed by the `pct()` macro as `NUMERIC(5,1)`)

Tests run automatically in CI against PostgreSQL, and against Redshift as the `run_dbt_tests` task of every monthly run.

### dbt Documentation

Live documentation including lineage graph, model descriptions, and column definitions:  
[https://rdanielsstat.github.io/medicare-analytics/](https://rdanielsstat.github.io/medicare-analytics/)

To regenerate locally:
```bash
cd medicare_dbt
dbt docs generate --profiles-dir ../dbt_profiles --target local
dbt docs serve --profiles-dir ../dbt_profiles --target local
```

## Data Warehouse Design

**Table:** `public.medicare_monthly_enrollment`

**Optimization:** `DISTKEY (bene_state_abrvtn)` — `SORTKEY (year, month, bene_state_abrvtn)`

The distribution key on `bene_state_abrvtn` collocates rows by state across Redshift compute nodes, minimizing data movement for state-based joins and aggregations. The sort key on `(year, month, bene_state_abrvtn)` optimizes the most common query patterns — filtering by time period and slicing by state — by minimizing the number of 1MB blocks scanned per query.

In Redshift, `DISTKEY` and `SORTKEY` are the idiomatic equivalents of partitioning and clustering in other data warehouse platforms such as BigQuery. This implementation satisfies the same query optimization goals.

All numeric columns use `DOUBLE PRECISION` to match the `float64` types in the source parquet files, avoiding casting overhead during `COPY`.

## Infrastructure (OpenTofu / Terraform)

Infrastructure is split into two OpenTofu stacks with separate state:

**Persistent stack (`infra/persistent/`)** — the dashboard bucket and nothing else. It is never destroyed (`prevent_destroy`), has versioning suspended, and may contain only the two export CSVs. Apply it once (safe to repeat): `make aws-persistent`.

**Ephemeral stack (`infra/`)** — everything a run needs, created at the start of each run and destroyed at the end:

| Resource            | Details                                                         |
|---------------------|-----------------------------------------------------------------|
| VPC                 | Dedicated VPC with 3 public subnets across 3 availability zones |
| EC2                 | `t3.large`, pinned Amazon Linux 2023 AMI, Elastic IP, self-bootstrapping (`bootstrap.sh.tftpl`), terminates itself after `max_instance_hours` as a safety net |
| Key pair            | Created from your local public key, destroyed with the stack    |
| S3 staging bucket   | Raw parquet for Redshift `COPY`; `force_destroy`                |
| Redshift Serverless | 32 RPU base capacity, `medicare_db` database, **VPC-private** (`publicly_accessible = false`) |
| IAM — EC2 role      | Staging bucket read/write, dashboard bucket `exports/` only, Redshift Data API |
| IAM — Redshift role | Read the staging bucket for `COPY`                              |
| Security Groups     | SSH + Airflow UI/API (8080) restricted to `allowed_ssh_cidr`; Redshift (5439) reachable only from the Airflow security group |

Pinned so nothing drifts between runs: the AMI (`ec2_ami_id`; `make aws-latest-ami` shows the newest), Docker Compose and buildx versions, the Airflow image (`apache/airflow:2.9.0-python3.12`), the dbt package set (`requirements-dbt.txt`), OpenTofu (`~> 1.12.0`) and the AWS provider (`.terraform.lock.hcl`). Bump any of these deliberately, never implicitly.

## CI/CD

GitHub Actions runs on every push and pull request:

**Secrets guard job:**
- Fails if any `*.tfstate*`, `*.tfvars`, `.env`, `*.pem` or `*.key` file is tracked in git

**Lint job:**
- Installs `flake8`
- Lints `dags/`, `src/`, `dashboards/`, and `scripts/` with max line length 120

**dbt validation job:**
- Spins up a PostgreSQL service container and seeds a small sample source table
- Installs the same pinned dbt set as the Airflow image (`requirements-dbt.txt`) and `dbt-utils` via `dbt deps`
- Creates a `profiles.yml` pointing to the CI PostgreSQL instance
- Runs `dbt compile` to validate all model SQL
- Runs `dbt run` to build the models against the CI PostgreSQL instance
- Runs `dbt test` — 21 data tests across staging and mart layers

CI runs entirely against the `dev` (Postgres) target. The `on-run-start` grants hook is guarded to `target.type == 'redshift'`, so it is skipped in CI — the Redshift-only grant SQL never executes against Postgres.

The CI configuration is at `.github/workflows/ci.yml`.

## Dashboard

The Streamlit dashboard is deployed at Streamlit Community Cloud and detects its environment automatically:

- **Local:** connects to PostgreSQL via SQLAlchemy, reads from the `dbt_medicare` schema
- **Cloud:** reads pre-exported CSV files from S3 via boto3

**Row 1 — Enrollment Summary**

A donut chart showing the current MA vs FFS split with total beneficiaries at center, alongside three KPI metric cards displaying total beneficiaries, Medicare Advantage enrollment, and Fee-for-Service enrollment — each with month-over-month deltas.

**Row 2 — State-Level View**

A US choropleth map shaded by Medicare Advantage penetration rate, with a year slider and a toggle to switch to a sortable state-level data table. Hover data includes MA rate, FFS rate, and total beneficiaries per state.

**Row 3 — Enrollment Trends**

Two side-by-side yearly trend charts: an enrollment count line chart showing total, MA, and FFS beneficiaries in millions; and a stacked area chart showing MA vs FFS share of total enrollment as a percentage over time.

## Local Setup

### Prerequisites

- Docker Desktop
- Python 3.12+
- `uv` package manager (`pip install uv`)
- AWS CLI (for cloud deployment only)
- OpenTofu (for infrastructure provisioning only)

### 1. Clone the repository
```bash
git clone https://github.com/rdanielsstat/medicare-analytics.git
cd medicare-analytics
```

### 2. Install dependencies
```bash
uv sync
```

### 3. Configure environment variables
```bash
cp .env.example .env
# Edit .env with your values
```

`.env` is gitignored and local to your machine. It holds the local Postgres, pgAdmin and Airflow settings, plus the AWS access keys and bucket name the local Streamlit dashboard uses to read the exported CSVs. See `.env.example` for every variable.

### 4. Start services
```bash
make up
```

This builds the Airflow image and starts PostgreSQL, Airflow (scheduler + webserver), and pgAdmin using `docker-compose.yml` plus the local overlay `docker-compose.local.yml`. Locally, DAG and `src/` changes are picked up live; dbt changes need `make up` again (dbt and its packages are baked into the image). Downloads land directly in the local master folder `data/raw/enrollment/`.

### 5. Access Airflow

Navigate to `http://localhost:8080` — username `admin`, password `AIRFLOW_ADMIN_PASSWORD` from `.env` (default `admin`).

### 6. Trigger the pipeline

In the Airflow UI, trigger `medicare_enrollment_pipeline_postgres` with parameter:
```json
{"release_month": "2025-12"}
```

### 7. Run the dashboard locally
```bash
cd dashboards
streamlit run app.py
```

### Makefile commands
```bash
make up        # Build and start all local services
make down      # Stop all local services
make logs      # Tail logs
make restart   # Restart local services
make trigger month=2026-08   # Trigger the local Postgres pipeline
```

## Cloud Deployment (AWS)

The AWS run is driven entirely from your Mac. There is no SSH, no editing files on the server, and no clicking through the Airflow UI: after `tofu apply` the EC2 instance installs pinned tooling, clones this repository, writes its own `.env` from OpenTofu values, builds the image and starts Airflow (`infra/bootstrap.sh.tftpl`). Airflow Variables are passed in as environment variables.

### Prerequisites (one-time)

- AWS CLI configured (`~/.aws/credentials`, admin/infra user), OpenTofu 1.12, `uv`
- Your EC2 key's public half on disk (derive it from the private key with `ssh-keygen -y -f your-key.pem > your-key.pub`)
- `infra/terraform.tfvars` created from `infra/terraform.tfvars.example`
- The dashboard bucket adopted into the persistent stack: `make aws-persistent`

### Monthly Run Checklist

When new CMS data is published (typically mid-month):

**1. Make sure the code you want to run is committed and pushed.** The EC2 instance clones `git_ref` (default `main`) from GitHub.

**2. Run it:**
```bash
make aws-monthly                 # runs the latest month CMS has published
make aws-monthly MONTH=2026-08   # or name it explicitly
```

This one command:

1. **Preflight** (`make aws-preflight`, changes nothing): OpenTofu version, AWS credentials, `terraform.tfvars` (required keys, password rules, your public key), that your current IP matches `allowed_ssh_cidr`, that the persistent stack owns the dashboard bucket, that AWS is clean from the last run, that local code matches `origin/main`, and that `MONTH` is the latest CMS month and not already on the dashboard (`FORCE=1` to rerun a month)
2. **Up**: `tofu apply` of the ephemeral stack
3. **Wait**: polls Airflow until it is healthy and the DAG is loaded (bootstrap takes about 10 minutes)
4. **Run**: triggers the pipeline through the Airflow REST API and reports each task as it finishes; on failure it prints the failed task's log
5. **Fetch**: copies the new raw parquet into the local master folder `data/raw/enrollment/YYYY-MM/` (files there are only ever added, never overwritten or deleted)
6. **Down — always, even if a step above failed or you press Ctrl-C**: fetches any raw data not yet saved locally, runs `tofu destroy`, purges anything in the dashboard bucket except the two current CSVs, then **verifies** that nothing else exists: no EC2, EIP, volumes, key pair, VPC, security groups, Redshift workgroup/namespace/snapshots, IAM roles, other project buckets, or anything else tagged `Project=medicare-analytics`

If the raw parquet cannot be saved locally, teardown stops before destroying the staging bucket and says so. Fix the problem and rerun `make aws-down`, or use `make aws-down DESTROY_ANYWAY=1`.

**3. Verify the dashboard** at https://medicare-analytics.streamlit.app/ shows the new month.

![Streamlit 1](docs/images/streamlit_dashboard1.png)
![Streamlit 2](docs/images/streamlit_dashboard2.png)
![Streamlit 3](docs/images/streamlit_dashboard3.png)

### Individual steps

Each step can be run on its own, for debugging:

```bash
make aws-preflight [MONTH=YYYY-MM]
make aws-up
make aws-wait
make aws-run MONTH=YYYY-MM
make aws-fetch
make aws-down          # always safe to run; ends with verification
make aws-verify        # confirm AWS holds only the dashboard bucket + 2 CSVs
```

While the stack is up, the Airflow UI is at the `airflow_ui_url` output (`tofu -chdir=infra output airflow_ui_url`), user `admin`, password `airflow_admin_password` from `terraform.tfvars`. Your IP must match `allowed_ssh_cidr`.

![Airflow Redshift](docs/images/airflow_redshift.png)

### Troubleshooting

- **Every `make aws-*` command writes its full output to `logs/aws-runs/<timestamp>-<command>[-<month>].log`** (gitignored) and prints the path at the end. The screen shows a condensed view (tofu progress lines, not the full plan); the log file has everything. Start there.
- **Bootstrap did not finish**: `make aws-wait` prints the instance's console output. The full log is `/var/log/medicare-bootstrap.log` on the instance (`ssh -i <your key> ec2-user@<ec2_public_ip>`).
- **A task failed**: `make aws-run` prints the failed task's log; the UI has the rest. Fix, commit, push, then `make aws-down` and start again — the environment is never patched in place.
- **Forgot to tear down / laptop closed mid-run**: `make aws-down`. As a backstop the EC2 instance terminates itself after `max_instance_hours` (default 8).

## Environment Variable Handling

- `.env` — gitignored, local to your Mac. Holds local Postgres/pgAdmin/Airflow settings and the AWS keys the local Streamlit dashboard uses. Keys in this file are fine; it is never committed (CI fails if it is) and never copied to AWS.
- `.env.example` — committed template for the local `.env`
- `infra/terraform.tfvars` — gitignored. Holds the Redshift admin password and Airflow admin password for the AWS run. OpenTofu renders the EC2 instance's own `.env` from these values at boot; Postgres, Fernet and webserver secrets for the instance are generated on the instance.
- OpenTofu state (`*.tfstate*`) — gitignored, local only. CI fails if any state file is ever tracked.
- Streamlit secrets — configured in the Streamlit Community Cloud UI

### AWS Credential Contexts

| Context                   | Credential Source                    | User                                          |
|---------------------------|--------------------------------------|-----------------------------------------------|
| OpenTofu and `make aws-*` | `~/.aws/credentials` default profile | IAM admin/infra user                          |
| Streamlit dashboard       | `.streamlit/secrets.toml` (cloud) or `.env` (local) | `streamlit-dashboard` IAM user (S3 read-only) |
| Airflow on EC2            | EC2 instance profile (automatic)     | IAM role via instance metadata                |

## Notebooks

Exploratory notebooks are in `notebooks/`:

- `01_explore_enrollment_data.ipynb` — initial data exploration of the CMS dataset
- `02_query_postgres.ipynb` — querying the local PostgreSQL warehouse
- `03_app_testing.ipynb` — prototyping dashboard queries

## Logging

Monthly AWS runs: see `logs/aws-runs/` (one file per `make aws-*` command, full tofu and pipeline output).

Locally, Airflow task logs are written to `logs/` (gitignored, bind-mounted by `docker-compose.local.yml`); on EC2 they live in the `airflow_logs` Docker volume and are readable in the Airflow UI or via `make aws-run` on failure. Each task run produces a structured log file at:
```
logs/dag_id=<dag>/run_id=<run>/task_id=<task>/attempt=<n>.log
```

Application-level logging uses Python's standard `logging` module with `INFO` level throughout the DAG and loader modules.

## Acknowledgments

This project was built as part of the [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp) by [Alexey Grigorev](https://github.com/alexeygrigorev) and [DataTalks.Club](https://datatalks.club).