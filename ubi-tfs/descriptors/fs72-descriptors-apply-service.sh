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

SERVICES=(
    "fs7.2-p4-service-int-backhaul:fs72-service-p4-int-nbi.json"
    "fs7.2-p4-service-l3-backhaul:fs72-service-p4-l3-nbi.json"
)

echo "Onboarding services..."

for service in "${SERVICES[@]}"; do
    IFS=":" read -r name json <<< "${service}"

    api_put \
        "/tfs-api/context/${CONTEXT}/service/${name}" \
        "${json}"
done

echo
echo "All services onboarded successfully."
