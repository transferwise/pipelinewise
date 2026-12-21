#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "Usage: $0 --services <all|none|csv> [--write-build-cache] [--print-plan] [--prepare-bake <file>] [--github-output <file>] [--skip-build]" >&2
  exit 2
}

SERVICES_SPEC=""
WRITE_BUILD_CACHE=0
PRINT_PLAN=0
PREPARE_BAKE_FILE=""
GITHUB_OUTPUT_FILE=""
SKIP_BUILD=0

while (( $# > 0 )); do
  case "$1" in
    --services)
      (( $# >= 2 )) || usage
      SERVICES_SPEC="$2"
      shift 2
      ;;
    --write-build-cache)
      WRITE_BUILD_CACHE=1
      shift
      ;;
    --print-plan)
      PRINT_PLAN=1
      shift
      ;;
    --prepare-bake)
      (( $# >= 2 )) || usage
      PREPARE_BAKE_FILE="$2"
      shift 2
      ;;
    --github-output)
      (( $# >= 2 )) || usage
      GITHUB_OUTPUT_FILE="$2"
      shift 2
      ;;
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    *)
      usage
      ;;
  esac
done

[[ -n "${SERVICES_SPEC}" ]] || usage
if [[ -n "${PREPARE_BAKE_FILE}" ]] && (( SKIP_BUILD == 1 )); then
  usage
fi

contains_item() {
  local needle=$1
  shift
  local item
  for item in "$@"; do
    if [[ "${item}" == "${needle}" ]]; then
      return 0
    fi
  done
  return 1
}

add_build_target() {
  contains_item "$1" ${BUILD_TARGETS[@]+"${BUILD_TARGETS[@]}"} || BUILD_TARGETS+=("$1")
}

add_db_service() {
  contains_item "$1" ${DB_SERVICES[@]+"${DB_SERVICES[@]}"} || DB_SERVICES+=("$1")
}

add_dev_db() {
  contains_item "$1" ${DEV_DBS[@]+"${DEV_DBS[@]}"} || DEV_DBS+=("$1")
}

add_dev_connector() {
  contains_item "$1" ${DEV_CONNECTORS[@]+"${DEV_CONNECTORS[@]}"} || DEV_CONNECTORS+=("$1")
}

join_csv() {
  local IFS=,
  echo "$*"
}

BUILD_TARGETS=(pipelinewise)
DB_SERVICES=()
DEV_DBS=()
DEV_CONNECTORS=()
INSTALL_FASTSYNC_YUGABYTE=0
INSTALL_MONGO_TOOLS=0

if [[ "${SERVICES_SPEC}" == "all" ]]; then
  BUILD_TARGETS=(
    pipelinewise
    pipelinewise-postgres-source
    pipelinewise-mongodb-source
  )
  DB_SERVICES=(
    pipelinewise-backend-db
    pipelinewise-postgres-source
    pipelinewise-yugabyte-source
    pipelinewise-mysql-source
    pipelinewise-mysql-source-replica
    pipelinewise-oracle-mysql-source
    pipelinewise-mongodb-source
    pipelinewise-postgres-target
  )
  DEV_DBS_VALUE="all"
  DEV_CONNECTORS_VALUE="all"
  INSTALL_FASTSYNC_YUGABYTE=1
  INSTALL_MONGO_TOOLS=1
elif [[ "${SERVICES_SPEC}" == "none" ]]; then
  DEV_DBS_VALUE="none"
  DEV_CONNECTORS_VALUE="none"
else
  IFS=',' read -r -a RAW_TOKENS <<< "${SERVICES_SPEC}"
  add_dev_connector "target-snowflake"
  add_dev_connector "transform-field"
  for raw_token in "${RAW_TOKENS[@]}"; do
    token="${raw_token// /}"
    [[ -n "${token}" ]] || continue
    case "${token}" in
      pg)
        add_build_target "pipelinewise-postgres-source"
        add_db_service "pipelinewise-postgres-source"
        add_dev_db "postgres"
        add_dev_connector "tap-postgres"
        ;;
      mariadb)
        add_db_service "pipelinewise-mysql-source"
        add_db_service "pipelinewise-mysql-source-replica"
        add_dev_db "mysql"
        add_dev_connector "tap-mysql"
        ;;
      mysql8)
        add_db_service "pipelinewise-oracle-mysql-source"
        add_dev_db "oracle-mysql"
        add_dev_connector "tap-mysql"
        ;;
      yugabyte)
        add_db_service "pipelinewise-yugabyte-source"
        add_dev_db "yugabyte"
        add_dev_connector "tap-yugabyte"
        INSTALL_FASTSYNC_YUGABYTE=1
        ;;
      mongodb)
        add_build_target "pipelinewise-mongodb-source"
        add_db_service "pipelinewise-mongodb-source"
        add_dev_db "mongodb"
        add_dev_connector "tap-mongodb"
        INSTALL_MONGO_TOOLS=1
        ;;
      s3)
        add_dev_connector "tap-s3-csv"
        ;;
      target_pg)
        add_db_service "pipelinewise-postgres-target"
        add_dev_db "target-postgres"
        add_dev_connector "target-postgres"
        ;;
      backend_db)
        add_db_service "pipelinewise-backend-db"
        ;;
      *)
        echo "Unknown E2E service token: ${token}" >&2
        exit 2
        ;;
    esac
  done

  if (( ${#DEV_DBS[@]} == 0 )); then
    DEV_DBS_VALUE="none"
  else
    DEV_DBS_VALUE="$(join_csv "${DEV_DBS[@]}")"
  fi
  DEV_CONNECTORS_VALUE="$(join_csv "${DEV_CONNECTORS[@]}")"
fi

if (( PRINT_PLAN == 1 )); then
  echo "BUILD_TARGETS=${BUILD_TARGETS[*]}"
  echo "DB_SERVICES=${DB_SERVICES[*]+"${DB_SERVICES[*]}"}"
  echo "PIPELINEWISE_DEV_DBS=${DEV_DBS_VALUE}"
  echo "PIPELINEWISE_DEV_CONNECTORS=${DEV_CONNECTORS_VALUE}"
  echo "PIPELINEWISE_DEV_INSTALL_FASTSYNC_YUGABYTE=${INSTALL_FASTSYNC_YUGABYTE}"
  echo "PIPELINEWISE_INSTALL_MONGO_TOOLS=${INSTALL_MONGO_TOOLS}"
  exit 0
fi

export PIPELINEWISE_DEV_DBS="${DEV_DBS_VALUE}"
export PIPELINEWISE_DEV_CONNECTORS="${DEV_CONNECTORS_VALUE}"
export PIPELINEWISE_DEV_INSTALL_FASTSYNC_YUGABYTE="${INSTALL_FASTSYNC_YUGABYTE}"
export PIPELINEWISE_INSTALL_MONGO_TOOLS="${INSTALL_MONGO_TOOLS}"

COMPOSE_FILES=(-f dev-project/docker-compose.yml)
if [[ -n "${PIPELINEWISE_PIP_CACHE_DIR:-}" ]]; then
  mkdir -p "${PIPELINEWISE_PIP_CACHE_DIR}"
  COMPOSE_FILES+=(-f dev-project/docker-compose.ci.yml)
fi

BAKE_SETS=()
for target in "${BUILD_TARGETS[@]}"; do
  BAKE_SETS+=("${target}.cache-from=type=gha,scope=e2e-img-${target}")
  if (( WRITE_BUILD_CACHE == 1 )); then
    BAKE_SETS+=("${target}.cache-to=type=gha,mode=max,scope=e2e-img-${target}")
  fi
done

if [[ -n "${PREPARE_BAKE_FILE}" ]]; then
  mkdir -p "$(dirname "${PREPARE_BAKE_FILE}")"
  docker compose "${COMPOSE_FILES[@]}" build --print > "${PREPARE_BAKE_FILE}"
  if [[ -n "${GITHUB_OUTPUT_FILE}" ]]; then
    {
      echo "targets<<__PW_BAKE_EOF__"
      printf '%s\n' "${BUILD_TARGETS[@]}"
      echo "__PW_BAKE_EOF__"
      echo "set<<__PW_BAKE_EOF__"
      printf '%s\n' "${BAKE_SETS[@]}"
      echo "__PW_BAKE_EOF__"
    } >> "${GITHUB_OUTPUT_FILE}"
  fi
  exit 0
fi

if (( SKIP_BUILD == 0 )); then
  BAKE_ARGS=(--file - --allow network.host --load)
  if [[ "${GITHUB_ACTIONS:-}" == "true" && -n "${ACTIONS_RUNTIME_TOKEN:-}" ]]; then
    for bake_set in "${BAKE_SETS[@]}"; do
      BAKE_ARGS+=(--set "${bake_set}")
    done
  fi
  docker compose "${COMPOSE_FILES[@]}" build --print | docker buildx bake "${BAKE_ARGS[@]}" "${BUILD_TARGETS[@]}"
fi

if (( ${#DB_SERVICES[@]} > 0 )); then
  docker compose "${COMPOSE_FILES[@]}" up -d --no-build --wait "${DB_SERVICES[@]}"
fi

docker compose "${COMPOSE_FILES[@]}" up -d --no-build --no-deps pipelinewise
