#!/bin/bash
# Copyright 2022-2026 ETSI SDG TeraFlowSDN (TFS) (https://tfs.etsi.org/)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"

echo "Retrieving topology..."

TOPOLOGY_JSON=$(api_get "/tfs-api/context/${CONTEXT}/topologies")

###############################################################################
# Delete Links
###############################################################################

echo
echo "Deleting links..."

echo "${TOPOLOGY_JSON}" \
| jq -r '.topologies[].link_ids[].link_uuid.uuid' \
| while read -r LINK_UUID; do
    [[ -n "${LINK_UUID}" ]] || continue
    api_delete "/tfs-api/link/${LINK_UUID}"
done

###############################################################################
# Delete Devices
###############################################################################

echo
echo "Deleting devices..."

echo "${TOPOLOGY_JSON}" \
| jq -r '.topologies[].device_ids[].device_uuid.uuid' \
| while read -r DEVICE_UUID; do
    [[ -n "${DEVICE_UUID}" ]] || continue
    api_delete "/tfs-api/device/${DEVICE_UUID}"
done

###############################################################################
# Delete Topology
###############################################################################

echo
echo "========== Topologies =========="

TOPO_UUIDS=$(echo "$TOPOLOGY_JSON" \
    | jq -r '.topologies[].topology_id.topology_uuid.uuid')

for UUID in $TOPO_UUIDS; do
    echo "Topology still exists: $UUID"
    api_delete "/tfs-api/context/${CONTEXT}/topology/${TOPO_UUIDS}"
done

###############################################################################
# Context
###############################################################################

echo
echo "========== Context =========="

CTX_UUID=$(api_get "/tfs-api/contexts" \
    | jq -r '.contexts[]
             | select(.name=="'"${CONTEXT}"'")
             | .context_id.context_uuid.uuid')

if [[ -n "$CTX_UUID" ]]; then
    api_delete "/tfs-api/context/${CTX_UUID}"
fi

echo
echo "Cleanup complete."

exit 0
