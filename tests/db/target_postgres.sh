#!/bin/bash -e
#
# Building a test PostgreSQL target database for integration testing of tap-postgres
PWD="$(dirname "$0")"

echo "Building test PostgreSQL target database..."

# To run this script some environment variables must be set.
# Normally it's defined in .circleci/config.yml
if [[ -z "${TARGET_POSTGRES_HOST}" || -z "${TARGET_POSTGRES_PORT}" || -z "${TARGET_POSTGRES_USER}" || -z "${TARGET_POSTGRES_PASSWORD}" || -z "${TARGET_POSTGRES_DB}" ]]; then
    echo "ERROR: One or more required environment variable is not defined:"
    echo "       - TARGET_POSTGRES_HOST"
    echo "       - TARGET_POSTGRES_PORT"
    echo "       - TARGET_POSTGRES_USER"
    echo "       - TARGET_POSTGRES_PASSWORD"
    echo "       - TARGET_POSTGRES_DB"
    exit 1
fi

# Create an isolated password file so parallel DB seed scripts do not clobber ~/.pgpass
PGPASSFILE="$(mktemp)"
export PGPASSFILE
trap 'rm -f "${PGPASSFILE}"' EXIT
echo "${TARGET_POSTGRES_HOST}:${TARGET_POSTGRES_PORT}:${TARGET_POSTGRES_DB}:${TARGET_POSTGRES_USER}:${TARGET_POSTGRES_PASSWORD}" > "${PGPASSFILE}"
chmod 0600 "${PGPASSFILE}"

# Wait for TCP readiness before psql: Compose's socket-only pg_isready healthcheck
# can pass during first-boot init before PostgreSQL accepts TCP connections.
PG_READY=0
DEADLINE=$((SECONDS + 60))
while (( SECONDS < DEADLINE )); do
    if pg_isready -t 2 -h "${TARGET_POSTGRES_HOST}" -p "${TARGET_POSTGRES_PORT}" -U "${TARGET_POSTGRES_USER}" -d "${TARGET_POSTGRES_DB}" >/dev/null 2>&1; then
        PG_READY=1
        break
    fi
    sleep 1
done
if [ "${PG_READY}" != "1" ]; then
    echo "ERROR: PostgreSQL target ${TARGET_POSTGRES_HOST}:${TARGET_POSTGRES_PORT} did not accept TCP connections within 60s." >&2
    exit 1
fi

# Build the test Databases
TEST_DB_SQL=${PWD}/target_postgres_data.sql
psql -U ${TARGET_POSTGRES_USER} -h ${TARGET_POSTGRES_HOST} -f ${TEST_DB_SQL} -d ${TARGET_POSTGRES_DB}
