# ─────────────────────────────────────────
# Medicare Analytics — Makefile
# ─────────────────────────────────────────

# ── Local stack (Docker on your Mac) ─────
COMPOSE_LOCAL = docker compose -f docker-compose.yml -f docker-compose.local.yml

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

month ?= 2025-12

trigger:
	docker exec -it airflow_webserver airflow dags trigger medicare_enrollment_pipeline_postgres \
		--conf '{"release_month": "$(month)"}'

trigger-force:
	docker exec -it airflow_webserver airflow dags trigger medicare_enrollment_pipeline_postgres \
		--conf '{"release_month": "$(month)", "force": true}'

# ── AWS monthly batch (run from your Mac) ─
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

# One-time (and safe to repeat): adopt the dashboard bucket into the
# persistent stack. Never destroyed.
aws-persistent:
	tofu -chdir=infra/persistent init -input=false && tofu -chdir=infra/persistent apply

# Print the newest Amazon Linux 2023 AMI, to bump ec2_ami_id deliberately
aws-latest-ami:
	aws ec2 describe-images --region us-east-1 --owners amazon \
		--filters 'Name=name,Values=al2023-ami-2023.*-x86_64' 'Name=virtualization-type,Values=hvm' \
		--query 'sort_by(Images,&CreationDate)[-1].[ImageId,Name]' --output text

# ── dbt (from your Mac against local Postgres) ─
dbt-run:
	cd medicare_dbt && dbt run --profiles-dir ../dbt_profiles --target local

dbt-test:
	cd medicare_dbt && dbt test --profiles-dir ../dbt_profiles --target local

dbt-docs:
	cd medicare_dbt && dbt docs generate --profiles-dir ../dbt_profiles --target local && dbt docs serve --profiles-dir ../dbt_profiles --target local

# ── Dashboard ────────────────────────────
streamlit:
	uv run streamlit run dashboards/app.py

# ── Tools ────────────────────────────────
pgadmin:
	open http://localhost:8085

airflow:
	open http://localhost:8080

.PHONY: up down down-v restart rebuild logs trigger trigger-force aws-monthly aws-preflight aws-up \
	aws-wait aws-run aws-fetch aws-down aws-verify aws-persistent aws-latest-ami dbt-run dbt-test \
	dbt-docs streamlit pgadmin airflow
