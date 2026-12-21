#!/usr/bin/env bash
set -euo pipefail

DECIMAL_PIDS=()
DECIMAL_LOG_DIR=""
DECIMAL_LOGS_PRINTED=0

print_decimal_logs() {
    local log_file
    local connector
    if [ "${DECIMAL_LOGS_PRINTED}" = "1" ] || [ -z "${DECIMAL_LOG_DIR}" ] || [ ! -d "${DECIMAL_LOG_DIR}" ]; then
        return 0
    fi
    DECIMAL_LOGS_PRINTED=1
    for log_file in "${DECIMAL_LOG_DIR}"/*.log; do
        [ -f "${log_file}" ] || continue
        connector="$(basename "${log_file}" .log)"
        echo
        echo "----- ${connector} decimal integration log -----"
        sed "s/^/[${connector}] /" "${log_file}"
    done
}

cleanup_parallel() {
    local pid
    for pid in ${DECIMAL_PIDS[@]+"${DECIMAL_PIDS[@]}"}; do
        kill "$pid" 2>/dev/null || true
    done
    for pid in ${DECIMAL_PIDS[@]+"${DECIMAL_PIDS[@]}"}; do
        wait "$pid" 2>/dev/null || true
    done
    print_decimal_logs
    if [ -n "${DECIMAL_LOG_DIR}" ] && [ -d "${DECIMAL_LOG_DIR}" ]; then
        rm -rf "${DECIMAL_LOG_DIR}"
    fi
}

prepare_decimal_venv() {
    local connector=$1
    make -B -C "singer-connectors/${connector}" venv
}

run_decimal_pytest() {
    local connector=$1
    shift
    cd "singer-connectors/${connector}"
    exec venv/bin/python -m pytest -v "$@"
}

run_postgres_decimal_suite() {
    local -a connectors=(tap-mysql tap-postgres tap-yugabyte target-postgres)
    local -a selectors=(
        tests/integration/test_decimal_mapping.py
        tests/integration/test_decimal_mapping.py
        tests/integration/test_decimal_mapping.py
        tests/integration/test_decimals.py
    )
    local -a logs=()
    local connector
    local log_file
    local index
    local failed=0

    DECIMAL_LOG_DIR="$(mktemp -d)"
    trap 'cleanup_parallel' EXIT
    trap 'cleanup_parallel; exit 130' INT
    trap 'cleanup_parallel; exit 143' TERM

    # Build connector venvs serially so editable ../singer-python installs do not race on egg-info.
    for connector in "${connectors[@]}"; do
        prepare_decimal_venv "${connector}"
    done

    # Each suite targets its own isolated database container with per-test UUID objects.
    for index in "${!connectors[@]}"; do
        connector="${connectors[$index]}"
        log_file="${DECIMAL_LOG_DIR}/${connector}.log"
        logs+=("${log_file}")
        echo "Starting ${connector} decimal integration tests..."
        run_decimal_pytest "${connector}" "${selectors[$index]}" >"${log_file}" 2>&1 &
        DECIMAL_PIDS+=("$!")
    done

    for index in "${!DECIMAL_PIDS[@]}"; do
        connector="${connectors[$index]}"
        if wait "${DECIMAL_PIDS[$index]}"; then
            echo "Finished ${connector} decimal integration tests."
        else
            echo "ERROR: ${connector} decimal integration tests failed."
            failed=1
        fi
    done

    print_decimal_logs
    DECIMAL_PIDS=()
    return "${failed}"
}

case "${1:-}" in
    postgres)
        run_postgres_decimal_suite
        ;;
    snowflake)
        export CLIENT_SIDE_ENCRYPTION_MASTER_KEY=
        export TARGET_SNOWFLAKE_FILE_FORMAT_CSV="${TARGET_SNOWFLAKE_FILE_FORMAT_CSV:-${TARGET_SNOWFLAKE_FILE_FORMAT}}"
        shift
        decimal_tests=("$@")
        if [ "${#decimal_tests[@]}" -eq 0 ]; then
            decimal_tests=(tests/integration/test_decimals.py)
        fi
        prepare_decimal_venv target-snowflake
        run_decimal_pytest target-snowflake "${decimal_tests[@]}"
        ;;
    *)
        echo 'Usage: bash scripts/test_decimal_connectors.sh postgres|snowflake [pytest-selector ...]' >&2
        exit 2
        ;;
esac
