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

deploy_topology() {
    echo
    echo "Deploying topology..."

    api_post "/tfs-api/contexts"                      "context.json"
    api_post "/tfs-api/context/${CONTEXT}/topologies" "topologies.json"
    api_post "/tfs-api/devices"                       "fs72-devices.json"
    api_post "/tfs-api/links"                         "fs72-links.json"

    echo
    echo "Topology deployed successfully."
}

require_command kubectl
require_command curl
require_command jq

prepare
deploy_topology
