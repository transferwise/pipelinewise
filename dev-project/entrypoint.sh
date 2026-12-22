#!/usr/bin/env bash

set -e

# The repo root is bind-mounted here, so scratch logs go to /tmp to keep the
# developer's working tree clean.
DOWNLOAD_DIR=/tmp
DB_SEED_LOG_DIR=${DOWNLOAD_DIR}/pipelinewise-db-seed
CONNECTOR_INSTALL_LOG_DIR=${DOWNLOAD_DIR}/pipelinewise-connector-install
CONNECTOR_INSTALL_PARALLELISM=4

ALL_DBS=(
  mysql
  oracle-mysql
  postgres
  yugabyte
  mongodb
  target-postgres
)

ALL_CONNECTORS=(
  target-snowflake
  target-postgres
  tap-mysql
  tap-postgres
  tap-yugabyte
  tap-mongodb
  transform-field
  tap-s3-csv
)

DB_SEED_PIDS=()
DB_SEED_NAMES=()
DB_SEED_LOGS=()
SELECTED_DBS=()
INSTALL_PIDS=()

print_db_seed_logs() {
  local index
  local db
  local log_file

  for index in "${!DB_SEED_LOGS[@]}"; do
    db=${DB_SEED_NAMES[$index]}
    log_file=${DB_SEED_LOGS[$index]}
    [ -f "$log_file" ] || continue
    echo
    echo "----- ${db} test database seed log -----"
    sed "s/^/[db:${db}] /" "$log_file"
  done
}

write_combined_pgpass() {
  local db
  local entries=()

  for db in "${SELECTED_DBS[@]}"; do
    case "$db" in
      postgres)
        entries+=("${TAP_POSTGRES_HOST}:${TAP_POSTGRES_PORT}:${TAP_POSTGRES_DB}:${TAP_POSTGRES_USER}:${TAP_POSTGRES_PASSWORD}")
        ;;
      yugabyte)
        entries+=("${TAP_YUGABYTE_HOST}:${TAP_YUGABYTE_PORT}:*:${TAP_YUGABYTE_SUPERUSER}:${TAP_YUGABYTE_SUPERUSER_PASSWORD}")
        entries+=("${TAP_YUGABYTE_HOST}:${TAP_YUGABYTE_PORT}:${TAP_YUGABYTE_DB}:${TAP_YUGABYTE_USER}:${TAP_YUGABYTE_PASSWORD}")
        ;;
      target-postgres)
        entries+=("${TARGET_POSTGRES_HOST}:${TARGET_POSTGRES_PORT}:${TARGET_POSTGRES_DB}:${TARGET_POSTGRES_USER}:${TARGET_POSTGRES_PASSWORD}")
        ;;
    esac
  done

  if (( ${#entries[@]} > 0 )); then
    printf '%s\n' "${entries[@]}" > ~/.pgpass
    chmod 0600 ~/.pgpass
  fi
}

has_selected_db() {
  local needle=$1
  local db
  for db in "${SELECTED_DBS[@]}"; do
    if [ "$db" = "$needle" ]; then
      return 0
    fi
  done
  return 1
}

stop_background_jobs() {
  local pid
  for pid in "${INSTALL_PIDS[@]}" "${DB_SEED_PIDS[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  for pid in "${INSTALL_PIDS[@]}" "${DB_SEED_PIDS[@]}"; do
    wait "$pid" 2>/dev/null || true
  done
}

run_db_seed_script() {
  case "$1" in
    mysql)
      tests/db/tap_mysql_db.sh
      ;;
    oracle-mysql)
      tests/db/tap_oracle_mysql_db.sh
      ;;
    postgres)
      tests/db/tap_postgres_db.sh
      ;;
    yugabyte)
      tests/db/tap_yugabyte_db.sh
      ;;
    mongodb)
      dev-project/mongo/initiate-replica-set.sh
      tests/db/tap_mongodb.sh
      ;;
    target-postgres)
      tests/db/target_postgres.sh
      ;;
    *)
      echo "ERROR: Unknown dev database selector: $1" >&2
      return 1
      ;;
  esac
}

start_db_seeds() {
  local spec=${PIPELINEWISE_DEV_DBS:-all}
  local db
  local log_file

  SELECTED_DBS=()
  if [ "$spec" = "none" ] || [ -z "$spec" ]; then
    return 0
  elif [ "$spec" = "all" ]; then
    SELECTED_DBS=("${ALL_DBS[@]}")
  else
    IFS=',' read -r -a SELECTED_DBS <<< "$spec"
  fi

  mkdir -p "$DB_SEED_LOG_DIR"
  for db in "${SELECTED_DBS[@]}"; do
    [ -n "$db" ] || continue
    log_file=${DB_SEED_LOG_DIR}/${db}.log
    DB_SEED_NAMES+=("$db")
    DB_SEED_LOGS+=("$log_file")
    echo "Starting ${db} test database seeding..."
    run_db_seed_script "$db" >"$log_file" 2>&1 &
    DB_SEED_PIDS+=("$!")
  done
}

wait_for_db_seeds() {
  local failed=0
  local index
  local db

  for index in "${!DB_SEED_PIDS[@]}"; do
    db=${DB_SEED_NAMES[$index]}
    if wait "${DB_SEED_PIDS[$index]}"; then
      echo "Finished ${db} test database seeding."
    else
      echo "ERROR: Failed to seed ${db} test database."
      failed=1
    fi
  done

  print_db_seed_logs
  DB_SEED_PIDS=()
  return "$failed"
}

install_component_batch() {
  local component
  local failed=0
  local index
  local log_file
  local -a batch_components=("$@")
  local -a batch_logs=()

  INSTALL_PIDS=()
  for component in "${batch_components[@]}"; do
    log_file=${CONNECTOR_INSTALL_LOG_DIR}/${component}.log
    batch_logs+=("$log_file")
    echo "Starting ${component} installation..."
    if [ "$component" = "fastsync-yugabyte" ]; then
      make fastsync-yugabyte -e pw_acceptlicenses=y >"$log_file" 2>&1 &
    else
      make connectors \
        -e pw_acceptlicenses=y \
        -e pw_connector="$component" >"$log_file" 2>&1 &
    fi
    INSTALL_PIDS+=("$!")
  done

  for index in "${!INSTALL_PIDS[@]}"; do
    component=${batch_components[$index]}
    if wait "${INSTALL_PIDS[$index]}"; then
      echo "Finished ${component} installation."
    else
      echo "ERROR: Failed to install ${component}."
      failed=1
    fi
  done

  for index in "${!batch_logs[@]}"; do
    component=${batch_components[$index]}
    echo
    echo "----- ${component} install log -----"
    sed "s/^/[${component}] /" "${batch_logs[$index]}"
  done

  INSTALL_PIDS=()
  return "$failed"
}

trap 'stop_background_jobs; exit 130' INT
trap 'stop_background_jobs; exit 143' TERM

# In CI, the bind-mounted pip cache directory is created by the non-root runner
# user; align ownership with root before the first pip call so pip enables its
# cache instead of disabling it on UID mismatch.
if [ "${PIPELINEWISE_CI_PIP_CACHE:-0}" = "1" ] && [ -d /root/.cache/pip ]; then
  chown -R 0:0 /root/.cache/pip
fi

# Seed selected test databases concurrently with PipelineWise installation.
start_db_seeds

# Install PipelineWise before the connectors and isolated YugabyteDB FastSync
# venv so their concurrent pip installs reuse its warmed download cache.
if ! make pipelinewise -e pw_acceptlicenses=y; then
    echo
    echo "ERROR: Docker container not started. Failed to install PipelineWise."
    stop_background_jobs
    print_db_seed_logs
    exit 1
fi

COMPONENTS=()
if [ "${PIPELINEWISE_DEV_INSTALL_FASTSYNC_YUGABYTE:-1}" = "1" ]; then
  COMPONENTS+=("fastsync-yugabyte")
fi

CONNECTOR_SPEC=${PIPELINEWISE_DEV_CONNECTORS:-all}
if [ "$CONNECTOR_SPEC" = "all" ]; then
  COMPONENTS+=("${ALL_CONNECTORS[@]}")
elif [ "$CONNECTOR_SPEC" != "none" ] && [ -n "$CONNECTOR_SPEC" ]; then
  IFS=',' read -r -a REQUESTED_CONNECTORS <<< "$CONNECTOR_SPEC"
  for connector in "${REQUESTED_CONNECTORS[@]}"; do
    [ -n "$connector" ] || continue
    COMPONENTS+=("$connector")
  done
fi

mkdir -p "$CONNECTOR_INSTALL_LOG_DIR"
component_count=${#COMPONENTS[@]}
for ((batch_start = 0; batch_start < component_count; batch_start += CONNECTOR_INSTALL_PARALLELISM)); do
  if ! install_component_batch \
    "${COMPONENTS[@]:batch_start:CONNECTOR_INSTALL_PARALLELISM}"; then
    echo
    echo "ERROR: Docker container not started. Failed to install one or more PipelineWise components."
    stop_background_jobs
    print_db_seed_logs
    exit 1
  fi
done

if ! wait_for_db_seeds; then
    echo
    echo "ERROR: Docker container not started. Failed to seed one or more test databases."
    exit 1
fi

write_combined_pgpass

trap - INT TERM

# Ensure cached pip wheels written as root remain readable by CI cache steps.
if [ "${PIPELINEWISE_CI_PIP_CACHE:-0}" = "1" ] && [ -d /root/.cache/pip ]; then
  chmod -R a+rX /root/.cache/pip 2>/dev/null || true
fi

# Activate CLI virtual environment at every login
sed -i '/motd/d' ~/.bashrc  # Delete any existing old DO_AT_LOGIN line from bashrc
DO_AT_LOGIN="cd $PIPELINEWISE_HOME && source $PIPELINEWISE_HOME/.virtualenvs/pipelinewise/bin/activate && CURRENT_YEAR=\$(date +'%Y') envsubst < $PIPELINEWISE_HOME/../motd"
echo $DO_AT_LOGIN >> ~/.bashrc

echo
echo "=========================================================================="
echo "PipelineWise Dev environment is ready in Docker container(s)."
echo
echo "Running containers:"
echo "   - PipelineWise CLI and connectors"
if has_selected_db postgres; then
  echo "   - PostgreSQL server with test database  (From host: localhost:${TAP_POSTGRES_PORT_ON_HOST} - From CLI: ${TAP_POSTGRES_HOST}:${TAP_POSTGRES_PORT})"
fi
if has_selected_db yugabyte; then
  echo "   - YugabyteDB server with test database  (From host: localhost:${TAP_YUGABYTE_PORT_ON_HOST} - From CLI: ${TAP_YUGABYTE_HOST}:${TAP_YUGABYTE_PORT})"
fi
if has_selected_db mysql; then
  echo "   - MariaDB server with test database     (From host: localhost:${TAP_MYSQL_PORT_ON_HOST} - From CLI: ${TAP_MYSQL_HOST}:${TAP_MYSQL_PORT})"
fi
if has_selected_db oracle-mysql; then
  echo "   - MySQL server with test database       (From host: localhost:${TAP_ORACLE_MYSQL_PORT_ON_HOST} - From CLI: ${TAP_ORACLE_MYSQL_HOST}:${TAP_ORACLE_MYSQL_PORT})"
fi
if has_selected_db mongodb; then
  echo "   - MongoDB replicaSet server with test database (From host: localhost:${TAP_MONGODB_PORT_ON_HOST} - From CLI: ${TAP_MONGODB_HOST}:${TAP_MONGODB_PORT})"
fi
if has_selected_db target-postgres; then
  echo "   - PostgreSQL server with empty database (From host: localhost:${TARGET_POSTGRES_PORT_ON_HOST} - From CLI: ${TARGET_POSTGRES_HOST}:${TARGET_POSTGRES_PORT})"
fi
if [ "${PIPELINEWISE_DEV_BACKEND_DB:-1}" = "1" ]; then
  echo "   - PipelineWise backend PostgreSQL database (From host: localhost:${PIPELINEWISE_BACKEND_PORT_ON_HOST} - From CLI: ${PIPELINEWISE_BACKEND_HOST}:${PIPELINEWISE_BACKEND_PORT})"
fi
echo "(For database credentials check .env file)"
echo
echo
echo "To login to the PipelineWise container and start using Pipelinewise CLI:"
echo " $ docker exec -it pipelinewise bash"
echo " $ pipelinewise status"
echo "=========================================================================="

# Continue running the container
tail -f /dev/null
