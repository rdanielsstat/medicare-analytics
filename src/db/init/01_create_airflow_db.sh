#!/bin/bash
# Runs once, on first initialization of a fresh postgres volume
# (docker-entrypoint-initdb.d). Creates the Airflow metadata database, owned by
# whatever POSTGRES_USER is configured, separate from the analytics database.
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -c "CREATE DATABASE airflow OWNER \"$POSTGRES_USER\";"
