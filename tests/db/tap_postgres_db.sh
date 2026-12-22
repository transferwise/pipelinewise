#!/bin/bash -e
#
# Building a test PostgreSQL database for integration testing of tap-postgres
PWD="$(dirname "$0")"

echo "Building test PostgreSQL database..."

# To run this script some environment variables must be set.
# Normally it's defined in .circleci/config.yml
if [[ -z "${TAP_POSTGRES_HOST}" || -z "${TAP_POSTGRES_PORT}" || -z "${TAP_POSTGRES_USER}" || -z "${TAP_POSTGRES_PASSWORD}" || -z "${TAP_POSTGRES_DB}" ]]; then
    echo "ERROR: One or more required environment variable is not defined:"
    echo "       - TAP_POSTGRES_HOST"
    echo "       - TAP_POSTGRES_PORT"
    echo "       - TAP_POSTGRES_USER"
    echo "       - TAP_POSTGRES_PASSWORD"
    echo "       - TAP_POSTGRES_DB"
    exit 1
fi

# Create an isolated password file so parallel DB seed scripts do not clobber ~/.pgpass
PGPASSFILE="$(mktemp)"
export PGPASSFILE
trap 'rm -f "${PGPASSFILE}"' EXIT
echo "${TAP_POSTGRES_HOST}:${TAP_POSTGRES_PORT}:${TAP_POSTGRES_DB}:${TAP_POSTGRES_USER}:${TAP_POSTGRES_PASSWORD}" > "${PGPASSFILE}"
chmod 0600 "${PGPASSFILE}"

# Wait for TCP readiness before psql: Compose's socket-only pg_isready healthcheck
# can pass during first-boot init before PostgreSQL accepts TCP connections.
PG_READY=0
DEADLINE=$((SECONDS + 60))
while (( SECONDS < DEADLINE )); do
    if pg_isready -t 2 -h "${TAP_POSTGRES_HOST}" -p "${TAP_POSTGRES_PORT}" -U "${TAP_POSTGRES_USER}" -d "${TAP_POSTGRES_DB}" >/dev/null 2>&1; then
        PG_READY=1
        break
    fi
    sleep 1
done
if [ "${PG_READY}" != "1" ]; then
    echo "ERROR: PostgreSQL source ${TAP_POSTGRES_HOST}:${TAP_POSTGRES_PORT} did not accept TCP connections within 60s." >&2
    exit 1
fi

# Build the test Databases
TEST_DB_SQL=${PWD}/tap_postgres_data.sql
psql -U ${TAP_POSTGRES_USER} -h ${TAP_POSTGRES_HOST} -f ${TEST_DB_SQL} -d ${TAP_POSTGRES_DB}

TEST_DB_SQL=${PWD}/tap_postgres_data_logical.sql
psql -U ${TAP_POSTGRES_USER} -h ${TAP_POSTGRES_HOST} -f ${TEST_DB_SQL} -d ${TAP_POSTGRES_DB}