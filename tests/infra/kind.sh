#!/bin/bash
set -euo pipefail

KIND_CLUSTER_NAME="test-cluster"
KIND_CONFIG_FILE="kind-config.yaml"

function create_kind_cluster() {
    echo "Creating kind cluster '${KIND_CLUSTER_NAME}'..."
    kind create cluster --name "${KIND_CLUSTER_NAME}" --config "${KIND_CONFIG_FILE}"
    echo "Kind cluster '${KIND_CLUSTER_NAME}' created."
}

function delete_kind_cluster() {
    echo "Deleting kind cluster '${KIND_CLUSTER_NAME}'..."
    kind delete cluster --name "${KIND_CLUSTER_NAME}"
    echo "Kind cluster '${KIND_CLUSTER_NAME}' deleted."
}

case "$1" in
    create)
        create_kind_cluster
        ;;
    delete)
        delete_kind_cluster
        ;;
    *)
        echo "Usage: $0 {create|delete}"
        exit 1
        ;;
esac
