#!/bin/bash
# Copyright 2026-Present Couchbase, Inc.
#
# Use of this software is governed by the Business Source License included
# in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
# in that file, in accordance with the Business Source License, use of this
# software will be governed by the Apache License, Version 2.0, included in
# the file licenses/APL2.txt.

# Run Couchbase Lite C e2e tests against rosmar or Couchbase Server.
set -eux -o pipefail

# Resolve the script and repository directories
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}")"  && pwd)"
REPO_DIR="$( dirname "$( dirname "${SCRIPT_DIR}")")"

# Check for required environment variables
: "${BACKING_STORE:?BACKING_STORE must be set}"
: "${COUCHBASE_LITE_TESTS_COMMIT:?COUCHBASE_LITE_TESTS_COMMIT must be set}"
: "${COUCHBASE_LITE_VERSION:?COUCHBASE_LITE_VERSION must be set}"

# Validate BACKING_STORE
if [[ "$BACKING_STORE" != "rosmar" && "$BACKING_STORE" != "cbs" ]]; then
    echo "Error: BACKING_STORE must be 'rosmar' or 'cbs', found: $BACKING_STORE"
    exit 1
fi

if [[ "$BACKING_STORE" == "cbs" ]]; then
    : "${COUCHBASE_SERVER_VERSION:?COUCHBASE_SERVER_VERSION must be set when BACKING_STORE=cbs}"
    CBS_ENV_FILE="$(mktemp)"
    # start_cbs.py runs cbdinocluster out of the integration-test/tools module, so warm that
    # module cache here where a flaky proxy is retried rather than failing the whole run
    "${REPO_DIR}/.ci/retry.sh" go -C "${REPO_DIR}/integration-test/tools" mod download
    "${REPO_DIR}/integration-test/start_cbs.py" --version "${COUCHBASE_SERVER_VERSION}" --purpose sync_gateway_e2e --env-file "${CBS_ENV_FILE}" \
        --kv-memory-mb "${COUCHBASE_KV_MEMORY_MB:-3072}" \
        --index-memory-mb "${COUCHBASE_INDEX_MEMORY_MB:-3072}"
    # shellcheck disable=SC1090
    source "${CBS_ENV_FILE}"
    rm -f "${CBS_ENV_FILE}"
fi

export GIT_CONFIG_GLOBAL="${SCRIPT_DIR}/.gitconfig.e2e"
export GOPRIVATE="github.com/couchbaselabs/go-fleecedelta"
git config --global url.git@github.com:couchbaselabs/go-fleecedelta.insteadOf https://github.com/couchbaselabs/go-fleecedelta
git config --global filter.lfs.required true
git config --global filter.lfs.clean "git-lfs clean -- %f"
git config --global filter.lfs.smudge "git-lfs smudge -- %f"
git config --global filter.lfs.process "git-lfs filter-process"

# start_local.py builds Sync Gateway out of REPO_DIR further down, so warm the root module cache
# now that the private module rewrite above is in place
"${REPO_DIR}/.ci/retry.sh" go -C "${REPO_DIR}" mod download

# Clean up any existing clone to make local re-runs idempotent
rm -rf couchbase-lite-tests

git clone --recurse-submodules https://github.com/couchbaselabs/couchbase-lite-tests.git
cd couchbase-lite-tests
git fetch origin -- "${COUCHBASE_LITE_TESTS_COMMIT}"
git checkout --detach FETCH_HEAD
git submodule sync --recursive
git submodule update --init --recursive --force

# start_local.py builds/starts the test server and Sync Gateway in one go, and (for
# --server cbs) patches the cbltest topology config's Couchbase Server hostname with
# --connstr, since cbdinocluster clusters are reachable at their docker-network
# address, not localhost. cbltest's CouchbaseServer accepts either a bare host or a
# full connection string in the "hostname" field.
START_LOCAL_ARGS=(--server "${BACKING_STORE}" --build-testserver "${COUCHBASE_LITE_VERSION}" --repo-path "${REPO_DIR}")
if [[ "$BACKING_STORE" == "cbs" ]]; then
    START_LOCAL_ARGS+=(--connstr "${SG_TEST_COUCHBASE_SERVER_URL}")
fi
# Split on spaces like PYTEST_EXTRA_ARGS below, e.g. START_LOCAL_EXTRA_ARGS=--capella-pft-bootstrap
# shellcheck disable=SC2206
START_LOCAL_ARGS+=(${START_LOCAL_EXTRA_ARGS:-})
uv run -- ./environment/local/start_local.py "${START_LOCAL_ARGS[@]}"

TOPOLOGY_CONFIG="$(cat environment/local/topology_config)"
PYTEST_STATUS=0
# shellcheck disable=SC2086
uv run pytest --config "${TOPOLOGY_CONFIG}" --junitxml="tests/junit_report.xml" -o junit_logging=all -o junit_log_passing_tests=false "./tests" ${PYTEST_EXTRA_ARGS:-} || PYTEST_STATUS=$?

# pytest exits 1 when tests ran and some failed, which Jenkins should report as UNSTABLE rather than
# a broken build. Every other non-zero code means the suite never really ran (2 interrupted,
# 3 internal error, 4 usage error, 5 nothing collected) and is passed through as a hard failure.
if [[ "${PYTEST_STATUS}" -eq 1 ]]; then
    exit 50
fi
exit "${PYTEST_STATUS}"
