# ─────────────────────────────────────────
# Medicare Analytics
# ─────────────────────────────────────────

# ── Local stack (Docker) ─────────────────
COMPOSE_LOCAL = docker compose -f docker-compose.yml -f docker-compose.local.yml
AIRFLOW_EXEC  = $(COMPOSE_LOCAL) exec -T airflow-scheduler
DBT_FLAGS     = --project-dir /opt/airflow/dbt/medicare_dbt --profiles-dir /opt/airflow/dbt/profiles --target dev

up:
	$(COMPOSE_LOCAL) up -d --build

down:
	$(COMPOSE_LOCAL) down

down-v:
	$(COMPOSE_LOCAL) down -v

restart:
	$(COMPOSE_LOCAL) down && $(COMPOSE_LOCAL) up -d --build

rebuild:
	$(COMPOSE_LOCAL) down --rmi local && $(COMPOSE_LOCAL) build --no-cache && $(COMPOSE_LOCAL) up -d

logs:
	$(COMPOSE_LOCAL) logs -f

# Trigger the local pipeline. MONTH defaults to the latest month CMS has published.
trigger:
	@month="$(MONTH)"; [ -n "$$month" ] || month=$$(uv run python -m src.ingestion.cms_enrollment latest); \
	echo "Triggering medicare_enrollment_pipeline_postgres for $$month"; \
	$(AIRFLOW_EXEC) airflow dags trigger medicare_enrollment_pipeline_postgres --conf "{\"release_month\": \"$$month\"}"

# ── AWS monthly batch ─────────────────────
# One command does everything and ALWAYS tears down, even on failure:
#   make aws-monthly                 # month = latest published by CMS
#   make aws-monthly MONTH=2026-08
# The individual steps are below for debugging.
MONTHLY = uv run python scripts/monthly.py
MONTH_ARG = $(if $(MONTH),--month $(MONTH))
FORCE_ARG = $(if $(FORCE),--force)
DESTROY_ARG = $(if $(DESTROY_ANYWAY),--destroy-even-if-fetch-fails)

aws-monthly:
	$(MONTHLY) all $(MONTH_ARG) $(FORCE_ARG) $(DESTROY_ARG)

aws-preflight:
	$(MONTHLY) preflight $(MONTH_ARG) $(FORCE_ARG)

aws-up:
	$(MONTHLY) up

aws-wait:
	$(MONTHLY) wait

aws-run:
	$(MONTHLY) run --month $(MONTH)

aws-fetch:
	$(MONTHLY) fetch

aws-down:
	$(MONTHLY) down $(DESTROY_ARG)

aws-verify:
	$(MONTHLY) verify

# Pull raw parquet saved by GitHub Actions runs into data/raw/enrollment (add-only; needs gh)
sync-raw:
	$(MONTHLY) sync-raw

# Rebuild the county boundaries the dashboard maps, from the Census Bureau file.
# YEAR picks the boundary release (default 2024).
county-geojson:
	uv run --with pyshp python scripts/build_county_geojson.py $(if $(YEAR),--year $(YEAR))

# The persistent stack: dashboard bucket, state location, GitHub Actions role.
# Safe to repeat; never destroyed. Prints the role ARN for the AWS_DEPLOY_ROLE_ARN variable.
aws-persistent:
	tofu -chdir=infra/persistent init -input=false && tofu -chdir=infra/persistent apply
	@tofu -chdir=infra/persistent output -raw github_actions_role_arn && echo

# Print the newest Amazon Linux 2023 AMI, to bump ec2_ami_id deliberately
aws-latest-ami:
	aws ec2 describe-images --region us-east-1 --owners amazon \
		--filters 'Name=name,Values=al2023-ami-2023.*-x86_64' 'Name=virtualization-type,Values=hvm' \
		--query 'sort_by(Images,&CreationDate)[-1].[ImageId,Name]' --output text

# ── dbt (in the running Airflow container, against local Postgres) ─
dbt-build:
	$(AIRFLOW_EXEC) dbt build $(DBT_FLAGS)

# Regenerate the dbt docs site in docs/ (published by GitHub Pages) and preview it
dbt-docs:
	$(AIRFLOW_EXEC) dbt docs generate $(DBT_FLAGS)
	for f in index.html catalog.json manifest.json; do \
		docker cp airflow_scheduler:/opt/airflow/dbt/medicare_dbt/target/$$f docs/$$f; done
	@echo "Preview at http://localhost:8001 (Ctrl-C to stop)"
	uv run python -m http.server 8001 --directory docs

# ── Dashboard ────────────────────────────
streamlit:
	uv run streamlit run dashboards/app.py

streamlit-local:
	DASHBOARD_DATA_SOURCE=postgres uv run streamlit run dashboards/app.py

# ── Tools ────────────────────────────────
pgadmin:
	open http://localhost:8085

airflow:
	open http://localhost:8080

.PHONY: up down down-v restart rebuild logs trigger aws-monthly aws-preflight aws-up aws-wait aws-run \
	aws-fetch aws-down aws-verify sync-raw county-geojson aws-persistent aws-latest-ami dbt-build dbt-docs streamlit \
	streamlit-local pgadmin airflow
