#!/usr/bin/env bash

set -euo pipefail

###############################################################################
# TFS API documentation
# https://tfs.etsi.org/documentation/latest/supported_nbis/#61-tfs-api
###############################################################################

###############################################################################
# Configuration
###############################################################################

# All values can be overridden from the environment.
HOST="${UBI_TFS_HOST:-http://192.168.5.137}"

USER="${UBI_TFS_USERNAME:-admin}"
PASS="${UBI_TFS_PASSWORD:-admin}"
AUTH="${USER}:${PASS}"

CONTEXT="admin"

# kubeconfig of the cluster running TFS (not committed: it holds credentials).
KUBECONFIG_TFS="${KUBECONFIG_TFS:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/tfs-controller-config.config}"

HEADER="Content-Type: application/json"

###############################################################################
# Utility Functions
###############################################################################

require_command() {
    command -v "$1" >/dev/null 2>&1 || {
        echo "ERROR: '$1' is required."
        exit 1
    }
}

prepare() {
    echo "Preparing Device Service..."
    local pod_name

    # Capture the full listing first, then filter — piping straight into an
    # awk that `exit`s on the first match closes the pipe early and can make
    # kubectl die with SIGPIPE (rc=141) if it hasn't finished writing yet.
    local pods_out
    pods_out="$(kubectl --kubeconfig="${KUBECONFIG_TFS}" get pods -n tfs)"
    pod_name=$(awk '/device/ {print $1; exit}' <<< "${pods_out}")

    echo "+++++++++++++++++++++ Pod name: ${pod_name}"

    [[ -n "${pod_name}" ]] || {
        echo "ERROR: Device pod not found."
        exit 1
    }

    kubectl --kubeconfig="${KUBECONFIG_TFS}" exec -n tfs "${pod_name}" -c server -- mkdir -p /root/p4

    kubectl --kubeconfig="${KUBECONFIG_TFS}" cp ../p4src/p4info.txt "tfs/${pod_name}:/root/p4" -c server

    kubectl --kubeconfig="${KUBECONFIG_TFS}" cp ../p4src/bmv2.json "tfs/${pod_name}:/root/p4" -c server

    echo "P4 artifacts copied."
}

api_get() {
    curl -fsS \
        --user "${AUTH}" \
        "${HOST}$1"
}

api_post() {
    local endpoint="$1"
    local payload="$2"

    printf "POST   %-40s" "${endpoint}"

    curl -fsS \
        -X POST \
        --header "${HEADER}" \
        --user "${AUTH}" \
        --data @"${payload}" \
        "${HOST}${endpoint}" >/dev/null

    echo "[OK]"
}

api_put() {
    local endpoint="$1"
    local payload="$2"

    printf "PUT    %-40s" "${endpoint}"

    curl -fsS \
        -X PUT \
        --header "${HEADER}" \
        --user "${AUTH}" \
        --data @"${payload}" \
        "${HOST}${endpoint}" >/dev/null

    echo "[OK]"
}

api_delete() {
    local endpoint="$1"

    printf "DELETE %-40s" "${endpoint}"

    curl -fsS \
        -X DELETE \
        --user "${AUTH}" \
        "${HOST}${endpoint}" >/dev/null

    echo "[OK]"
}
