#!/bin/bash
# docker/init-multiple-databases.sh
# -----------------------------------
# Creates the disaster_sentinel database and sentinel user on first
# PostgreSQL startup. The airflow database is created automatically
# by the POSTGRES_DB environment variable.
#
# This script runs automatically when the postgres container starts
# for the first time (placed in /docker-entrypoint-initdb.d/).

set -e
set -u

function create_database() {
    local database=$1
    local owner=$2
    echo "Creating database: $database (owner: $owner)"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
        CREATE USER $owner WITH PASSWORD '$owner';
        CREATE DATABASE $database OWNER $owner;
        GRANT ALL PRIVILEGES ON DATABASE $database TO $owner;
EOSQL
}

echo "=== disaster-sentinel: Initializing PostgreSQL databases ==="

# Create the disaster_sentinel database for pipeline data
create_database "disaster_sentinel" "sentinel"

# Grant the airflow user read access for debugging
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
    GRANT CONNECT ON DATABASE disaster_sentinel TO airflow;
EOSQL

echo "=== PostgreSQL initialization complete ==="
