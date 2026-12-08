"""
rapp_interface.py — rApp Lifecycle Orchestration Interface
============================================================================
Handles the NBI→SBI mapping for rApp lifecycle:

  POST /api/intents/rapp   (NBI intent from operator/UI)
       └─► build_rapp_payload()        — pure data transformation
       └─► trigger_rapp_deployment()   — POST TMF641 ServiceOrder to HypO

The rApp is deployed on the CONTROL CLUSTER (192.168.5.140),
separate from the RAN cluster where the functional splits run (192.168.5.216).
Both clusters are on the same subnet — the rApp reaches Prometheus
(192.168.5.216:9090) and the SMO (192.168.5.216:8080) over the network.

Chart:         energy-aware-fs-rapp:1.0.0
Release name:  energy-aware-fs-rapp
Spec:          rApp spec  (id: 0a222b40-428b-47d8-bd7a-6b58e8d39a8f)
K8s cluster:   Control Cluster (id: 85d39564-f1cd-4972-ae2a-9dcad9270421)

Mirrors fs_interface.py's pattern exactly:
    build_rapp_payload()        ↔  build_fs_payload()
    trigger_rapp_deployment()   ↔  trigger_fs_deployment()
"""

import base64
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone

import requests

import state_store

log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
HYPO_API_URL         = os.getenv("MAESTRO_API_URL",
    "http://192.168.5.140:30088/tmf-api/serviceOrdering/v4/serviceOrder")
HYPO_INVENTORY_URL   = os.getenv("HYPO_INVENTORY_URL",
    "http://192.168.5.140:30088/tmf-api/serviceInventory/v4/service")
HYPO_SPEC_URL        = os.getenv("HYPO_SPEC_URL",
    "http://192.168.5.140:30088/tmf-api/serviceCatalogManagement/v4/serviceSpecification")
KEYCLOAK_TOKEN_URL   = os.getenv("KEYCLOAK_TOKEN_URL",
    "http://192.168.5.140:30081/realms/tmf/protocol/openid-connect/token")
KEYCLOAK_CLIENT_ID   = os.getenv("KEYCLOAK_CLIENT_ID",    "tmf-api")
KEYCLOAK_CLIENT_SECRET=os.getenv("KEYCLOAK_CLIENT_SECRET","")
KEYCLOAK_USERNAME    = os.getenv("KEYCLOAK_USERNAME",     "admin")
KEYCLOAK_PASSWORD    = os.getenv("KEYCLOAK_PASSWORD",     "")

# ── rApp deploys on the CONTROL CLUSTER — different from RAN cluster ──────────
RAPP_K8S_SERVICE_ID  = os.getenv("RAPP_K8S_SERVICE_ID",
                                   "85d39564-f1cd-4972-ae2a-9dcad9270421")

# ── rApp service specification (created in HypO for the rApp) ─────────────────
RAPP_SPEC_ID         = os.getenv("RAPP_SPEC_ID",
                                   "0a222b40-428b-47d8-bd7a-6b58e8d39a8f")
RAPP_SPEC_NAME       = os.getenv("RAPP_SPEC_NAME", "rApp")

REGISTRY_URL         = os.getenv("HELM_REGISTRY_URL",  "oci://registry.ubitech.eu/")
REGISTRY_PATH        = os.getenv("HELM_REGISTRY_PATH",
                                  "nsit/eu-projects/proteus-6g/ocudu-helm-functional-splits")

RAPP_CHART_NAME      = os.getenv("RAPP_CHART_NAME",    "energy-aware-fs-rapp")
RAPP_CHART_VERSION   = os.getenv("RAPP_CHART_VERSION", "1.0.0")
RAPP_RELEASE_NAME    = os.getenv("RAPP_RELEASE_NAME",  "energy-aware-fs-rapp")

# SMO and Prometheus addresses reachable from the Control Cluster (192.168.5.140)
# over the subnet to the RAN/monitoring node (192.168.5.216)
SMO_URL_FOR_RAPP     = os.getenv("SMO_INTERNAL_URL",   "http://192.168.5.216:8080")
PROM_URL_FOR_RAPP    = os.getenv("PROM_URL",           "http://192.168.5.216:9090")
SMO_NBI_USER         = os.getenv("SMO_NBI_USER",       "smo_admin")
SMO_NBI_PASS         = os.getenv("SMO_NBI_PASS",       "smo_password")

VALID_RAPP_TYPES = {"energy-aware-fs-rapp", "throughput-aware-fs-rapp"}


# ══════════════════════════════════════════════════════════════════════════════
#  rApp CATALOG — friendly metadata + tunable field schema per rApp spec
# ══════════════════════════════════════════════════════════════════════════════
# Maps a HypO serviceSpecification id → operator-friendly info + the fields the
# operator tunes in the confirmation popup. Only specs listed here are shown in
# the UI dropdown. Each field renders dynamically in the popup with its help text,
# so a different rApp with different fields produces a different popup automatically.
#
# `rapp_type` is the value POSTed back to the SMO (must be in VALID_RAPP_TYPES).
# `fields[].key` are the policy keys sent in the intent's "policy" object.

RAPP_CATALOG = {
    "0a222b40-428b-47d8-bd7a-6b58e8d39a8f": {
        "rapp_type":     "energy-aware-fs-rapp",
        "friendly_name": "Energy-Aware Split Manager",
        "tagline":       "Saves energy by shifting to lighter functional splits under high power.",
        "description":   "Continuously monitors the live power draw of the RAN and "
                         "automatically transitions between functional splits "
                         "(FS2 → FS7.2 → FS8) to reduce energy consumption, "
                         "reversing when demand rises.",
        "fields": [
            {"key": "p_high_watts", "label": "Power threshold",
             "help": "When estimated power stays above this value, the rApp moves "
                     "to a more energy-efficient split.",
             "type": "number", "default": 35, "min": 1, "max": 200,
             "step": 0.5, "unit": "W"},
            {"key": "n_high", "label": "Confirmation polls",
             "help": "How many consecutive readings above the threshold are required "
                     "before switching — prevents reacting to brief spikes.",
             "type": "number", "default": 2, "min": 1, "max": 10,
             "step": 1, "unit": "polls"},
            {"key": "poll_interval_s", "label": "Check frequency",
             "help": "How often the rApp measures power.",
             "type": "number", "default": 60, "min": 10, "max": 300,
             "step": 5, "unit": "s"},
        ],
    },
    "1814053a-2d65-497d-996f-48eeb3182bd8": {
        "rapp_type":     "throughput-aware-fs-rapp",
        "friendly_name": "Throughput-Aware Split Manager",
        "tagline":       "Maximizes capacity by shifting to higher-throughput functional splits under load.",
        "description":   "Continuously monitors the live user-plane throughput of the "
                         "RAN and automatically transitions between functional splits "
                         "to provide more capacity when demand is high, consolidating "
                         "to lighter splits when demand drops.",
        "fields": [
            {"key": "tput_high_mbps", "label": "Throughput threshold",
             "help": "When measured throughput stays above this value, the rApp moves "
                     "to a higher-capacity split.",
             "type": "number", "default": 100, "min": 1, "max": 10000,
             "step": 10, "unit": "Mbps"},
            {"key": "n_high", "label": "Confirmation polls",
             "help": "How many consecutive readings above the threshold are required "
                     "before switching — prevents reacting to brief spikes.",
             "type": "number", "default": 2, "min": 1, "max": 10,
             "step": 1, "unit": "polls"},
            {"key": "poll_interval_s", "label": "Check frequency",
             "help": "How often the rApp measures throughput.",
             "type": "number", "default": 60, "min": 10, "max": 300,
             "step": 5, "unit": "s"},
        ],
    },
}


def get_rapp_catalog_entry_by_type(rapp_type: str) -> dict | None:
    """Find a catalog entry by its rapp_type value."""
    for spec_id, entry in RAPP_CATALOG.items():
        if entry.get("rapp_type") == rapp_type:
            return {**entry, "spec_id": spec_id}
    return None


def get_available_rapps() -> tuple:
    """
    Query HypO's serviceSpecification catalog, keep only specs that are present
    in RAPP_CATALOG (i.e. known rApps), and return them enriched with the
    friendly metadata + tunable field schema the UI needs.

    Returns (list_of_rapps, status_code). Each item:
        {
          "spec_id":       "<hypo spec id>",
          "hypo_name":     "<raw name in HypO>",
          "rapp_type":     "energy-aware-fs-rapp",
          "friendly_name": "...",
          "tagline":       "...",
          "description":   "...",
          "fields":        [ {key,label,help,type,default,...}, ... ],
        }
    """
    try:
        token = _get_token()
        resp  = requests.get(
            HYPO_SPEC_URL,
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json"},
            timeout=15,
        )
        if resp.status_code != 200:
            log.error(f"HypO spec catalog query failed: HTTP {resp.status_code} "
                     f"{resp.text[:200]}")
            return [], resp.status_code

        specs = resp.json()
        if not isinstance(specs, list):
            specs = [specs]

        available = []
        for spec in specs:
            spec_id = spec.get("id")
            entry   = RAPP_CATALOG.get(spec_id)
            if not entry:
                continue  # not a known rApp — skip (FS charts, PTP, K8aaS, etc.)
            available.append({
                "spec_id":       spec_id,
                "hypo_name":     spec.get("name", ""),
                "rapp_type":     entry["rapp_type"],
                "friendly_name": entry["friendly_name"],
                "tagline":       entry.get("tagline", ""),
                "description":   entry["description"],
                "fields":        entry["fields"],
            })

        log.info(f"Available rApps from HypO catalog: "
                 f"{[r['friendly_name'] for r in available]}")
        return available, 200

    except Exception as e:
        log.error(f"get_available_rapps failed: {e}")
        return [], 500

_COMPLETION_DATE = (datetime.now(timezone.utc) + timedelta(days=90)
                   ).strftime("%Y-%m-%dT%H:%M:%SZ")


# ══════════════════════════════════════════════════════════════════════════════
#  AUTH
# ══════════════════════════════════════════════════════════════════════════════

def _get_token() -> str:
    resp = requests.post(
        KEYCLOAK_TOKEN_URL,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data={
            "client_id":     KEYCLOAK_CLIENT_ID.strip(),
            "client_secret": KEYCLOAK_CLIENT_SECRET.strip(),
            "grant_type":    "password",
            "username":      KEYCLOAK_USERNAME.strip(),
            "password":      KEYCLOAK_PASSWORD.strip(),
        },
        timeout=15,
    )
    if resp.status_code == 200:
        return resp.json().get("access_token")
    raise Exception(f"Keycloak auth failed: {resp.status_code} {resp.text[:200]}")


# ══════════════════════════════════════════════════════════════════════════════
#  SBI PAYLOAD BUILDER
# ══════════════════════════════════════════════════════════════════════════════

def build_rapp_helm_config(policy: dict, rapp_id: str) -> str:
    """
    Build the base64-encoded Helm Package Configuration (nested YAML) for the
    rApp from its policy. Shared by both create (POST) and update (PATCH) so the
    values format is identical in both paths.

    IMPORTANT: HypO applies this as a Helm VALUES FILE (helm -f), NOT --set. It
    MUST be proper nested YAML — flattened dotted keys like "config.pHighWatts"
    do NOT override the chart's nested defaults and the chart's values.yaml wins.
    """
    helm_values = {
        "config": {
            "smoUrl":               SMO_URL_FOR_RAPP,
            "promUrl":              PROM_URL_FOR_RAPP,
            "pHighWatts":           str(policy.get("p_high_watts", 35.0)),
            "nHigh":                str(policy.get("n_high", 2)),
            "pollIntervalSeconds":  str(policy.get("poll_interval_s", 60)),
            "intentTimeoutSeconds": "600",
            "logLevel":             "INFO",
        },
        "smoAuth": {
            "username": SMO_NBI_USER,
            "password": SMO_NBI_PASS,
        },
        "rappId": rapp_id,
    }

    def to_nested_yaml(d, indent=0):
        lines = []
        pad = "  " * indent
        for k, v in d.items():
            if isinstance(v, dict):
                lines.append(f"{pad}{k}:")
                lines.extend(to_nested_yaml(v, indent + 1))
            else:
                lines.append(f'{pad}{k}: "{v}"')
        return lines

    values_yaml = "\n".join(to_nested_yaml(helm_values))
    return base64.b64encode(values_yaml.encode()).decode()


def build_rapp_payload(input_intent: dict, rapp_id: str) -> dict:
    """
    Maps a high-level rApp NBI intent into a TMF641 ServiceOrder for HypO.

    NBI intent shape:
        {
          "rapp_type": "energy-aware-fs-rapp",
          "metadata":  {"name": "demo-rapp"},
          "objectives": {"metric": "estimated_power_watts", ...},
          "policy":    {"p_high_watts": 35.0, "n_high": 2, "poll_interval_s": 60},
          "scope":     {"managed_functions": ["fs2","fs72","fs8"], ...}
        }

    The rApp Helm chart is deployed via HypO exactly like a functional split
    chart — same registry, same K8s cluster, same serviceSpecification.
    """
    metadata = input_intent.get("metadata", {})
    policy   = input_intent.get("policy", {})

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    artifact_id = f"{REGISTRY_PATH}/{RAPP_CHART_NAME}"

    # Encode rApp parameters as Helm values override (passed via
    # "Helm Package Configuration" — same mechanism as ptp-client values).
    # build_rapp_helm_config() emits nested YAML (shared with the PATCH path).
    helm_config = build_rapp_helm_config(policy, rapp_id)

    return {
        "orderDate":               now,
        "completionDate":          None,
        "expectedCompletionDate":  _COMPLETION_DATE,
        "requestedCompletionDate": _COMPLETION_DATE,
        "requestedStartDate":      now,
        "startDate":               now,
        "@baseType":               "BaseRootEntity",
        "state":                   "INITIAL",
        "@schemaLocation":         None,
        "@type":                   "ServiceOrder",
        "href":                    None,
        "category":                None,
        "description":             f"SMO automated service order — rApp '{RAPP_RELEASE_NAME}' — action: add",
        "externalId":              None,
        "notificationContact":     None,
        "priority":                None,
        "note":                    [],
        "orderRelationship":       [],
        "relatedParty":            [],
        "serviceOrderItem": [{
            "@baseType":             "BaseEntity",
            "@schemaLocation":       None,
            "@type":                 None,
            "href":                  None,
            "action":                "add",
            "orderItemRelationship": [],
            "state":                 "ACKNOWLEDGED",
            "service": {
                "@baseType":       "BaseEntity",
                "@schemaLocation": None,
                "@type":           None,
                "href":            None,
                "name":            RAPP_SPEC_NAME,
                "category":        None,
                "serviceType":     None,
                "place":           [],
                "relatedParty":    [],
                "serviceSpecification": {
                    "@baseType":         "BaseEntity",
                    "@schemaLocation":   None,
                    "@type":             None,
                    "href":              None,
                    "name":              RAPP_SPEC_NAME,
                    "version":           "",
                    "targetServiceSchema": None,
                    "@referredType":     None,
                    "id":                RAPP_SPEC_ID,
                },
                "serviceCharacteristic": [
                    {"@baseType": "BaseRootEntity", "@schemaLocation": None,
                     "@type": None, "href": None,
                     "name": "Kubernetes Service Id", "valueType": "TEXT",
                     "value": {"value": RAPP_K8S_SERVICE_ID, "alias": None}},
                    {"@baseType": "BaseRootEntity", "@schemaLocation": None,
                     "@type": None, "href": None,
                     "name": "Service package manager", "valueType": "ENUM",
                     "value": {"value": "helm", "alias": None}},
                    {"@baseType": "BaseRootEntity", "@schemaLocation": None,
                     "@type": None, "href": None,
                     "name": "Base service registry/repository URL", "valueType": "TEXT",
                     "value": {"value": REGISTRY_URL, "alias": None}},
                    {"@baseType": "BaseRootEntity", "@schemaLocation": None,
                     "@type": None, "href": None,
                     "name": "Cluster Manager", "valueType": "ENUM",
                     "value": {"value": "kubernetes", "alias": None}},
                    {"@baseType": "BaseRootEntity", "@schemaLocation": None,
                     "@type": None, "href": None,
                     "name": "Service name", "valueType": "TEXT",
                     "value": {"value": RAPP_RELEASE_NAME, "alias": None}},
                    {"@baseType": "BaseRootEntity", "@schemaLocation": None,
                     "@type": None, "href": None,
                     "name": "Service artifact identifier in service registry/repository",
                     "valueType": "TEXT",
                     "value": {"value": artifact_id, "alias": None}},
                    {"@baseType": "BaseRootEntity", "@schemaLocation": None,
                     "@type": None, "href": None,
                     "name": "Service artifact version", "valueType": "TEXT",
                     "value": {"value": RAPP_CHART_VERSION, "alias": None}},
                    {"@baseType": "BaseRootEntity", "@schemaLocation": None,
                     "@type": None, "href": None,
                     "name": "Helm Package Configuration", "valueType": "TEXT",
                     "value": {"value": helm_config, "alias": None}},
                ],
                "state":               "feasibilityChecked",
                "supportingResource":  [],
                "serviceRelationship": [],
                "supportingService":   [],
            },
            "appointment": None,
        }],
    }


# ══════════════════════════════════════════════════════════════════════════════
#  SBI TRIGGER
# ══════════════════════════════════════════════════════════════════════════════

def trigger_rapp_deployment(payload: dict) -> tuple:
    """POST the rApp TMF641 ServiceOrder to HypO. Returns (body, status_code)."""
    try:
        token = _get_token()
        resp  = requests.post(
            HYPO_API_URL,
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {token}"},
            json=payload,
            timeout=60,
        )
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text}

        log.info(f"HypO rApp response: HTTP {resp.status_code} "
                 f"order_id={body.get('id','?')} state={body.get('state','?')}")
        return body, resp.status_code

    except Exception as e:
        log.error(f"HypO rApp SBI call failed: {e}")
        return {"error": str(e)}, 500


# ══════════════════════════════════════════════════════════════════════════════
#  PUBLIC API — called by app.py routes
# ══════════════════════════════════════════════════════════════════════════════

def create_rapp(input_intent: dict) -> tuple:
    """
    Handles a rApp creation NBI intent:
      1. Validate
      2. Generate rapp_id
      3. Build TMF641 ServiceOrder payload
      4. POST to HypO → deploys the rApp pod via Helm
      5. Register in InfluxDB state store
    Returns (response_dict, status_code).
    """
    rapp_type = input_intent.get("rapp_type")
    if rapp_type not in VALID_RAPP_TYPES:
        return {
            "error": "Invalid or missing rapp_type",
            "valid_types": sorted(VALID_RAPP_TYPES)
        }, 400

    rapp_id = str(uuid.uuid4())
    payload  = build_rapp_payload(input_intent, rapp_id)
    policy   = input_intent.get("policy", {})
    name     = input_intent.get("metadata", {}).get("name", f"{rapp_type}-{rapp_id[:8]}")

    sbi_body, sbi_status = trigger_rapp_deployment(payload)

    if sbi_status not in (200, 201, 202, 204):
        log.error(f"rApp HypO deployment failed: {sbi_body}")
        return {"error": "rApp deployment failed in HypO", "details": sbi_body}, sbi_status

    ok = state_store.register_rapp(
        rapp_id=rapp_id,
        rapp_type=rapp_type,
        status="CREATED",
        details=f"name={name} order_id={sbi_body.get('id','?')}"
    )
    if not ok:
        log.warning(f"rApp {rapp_id} deployed but InfluxDB registration failed")

    return {
        "status":    "ACKNOWLEDGED",
        "rapp_id":   rapp_id,
        "name":      name,
        "rapp_type": rapp_type,
        "policy":    policy,
        "hypo_order_id": sbi_body.get("id"),
    }, 200


def update_rapp_service(service_id: str, policy: dict, svc: dict | None = None) -> tuple:
    """
    PATCH an existing rApp service's Helm Package Configuration in HypO with
    new policy values (nested YAML). HypO re-applies the release; Kubernetes
    rolls the pod, which comes up with the new thresholds. Same service_id /
    rApp identity is preserved (no teardown, no new RAPP_ID).

    This is the exact PATCH proven to work: sending a new nested-YAML
    "Helm Package Configuration" characteristic to /service/{id} → HTTP 200,
    state=PENDING_UPDATE, pod restarts with the new values.

    Returns (success: bool, body: dict).
    """
    # The rApp reads its own id from the rappId value; keep it stable = service_id
    helm_config = build_rapp_helm_config(policy, service_id)
    url = f"{HYPO_INVENTORY_URL}/{service_id}"
    try:
        token = _get_token()
        # HypO matches PATCHed characteristics by their existing "id"; sending
        # one without it crashes HypO's rules (NPE on Characteristic.getId()
        # -> HTTP 400 "Rules Execution Error"). So reuse the existing id.
        def _helm_char(s):
            return next((c for c in (s or {}).get("serviceCharacteristic", [])
                         if c.get("name") == "Helm Package Configuration"), None)
        existing = _helm_char(svc)
        if not (existing and existing.get("id")):
            svc = requests.get(url, headers={"Authorization": f"Bearer {token}"},
                               timeout=15).json()
            existing = _helm_char(svc)
        char = {"name": "Helm Package Configuration", "valueType": "TEXT",
                "value": {"value": helm_config, "alias": None}}
        if existing and existing.get("id"):
            char["id"] = existing["id"]
        else:
            log.warning(f"rApp {service_id}: no existing 'Helm Package "
                        f"Configuration' id found; PATCH may be rejected")
        resp = requests.patch(
            url,
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json"},
            json={"serviceCharacteristic": [char]},
            timeout=30,
        )
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text}

        if resp.status_code in (200, 201, 202, 204):
            log.info(f"rApp service {service_id} updated in HypO: "
                     f"HTTP {resp.status_code} state={body.get('state','?')}")
            return True, body
        log.error(f"rApp PATCH-update failed (id={service_id}): "
                  f"HTTP {resp.status_code} — {body}")
        return False, body
    except Exception as e:
        log.error(f"update_rapp_service exception: {e}")
        return False, {"error": str(e)}


def update_rapp(input_intent: dict) -> tuple:
    """
    Update an ALREADY-RUNNING rApp in place with new policy values.

    Flow:
      1. Find the active rApp service in HypO (by release name)
      2. PATCH its Helm Package Configuration with the new nested-YAML values
      3. HypO re-applies → pod rolls with the new thresholds (same identity)
      4. Update the InfluxDB registry note

    Returns (response_dict, status_code). If no active rApp exists, returns
    404 so the caller can fall back to create.
    """
    rapp_type = input_intent.get("rapp_type")
    if rapp_type not in VALID_RAPP_TYPES:
        return {"error": "Invalid or missing rapp_type",
                "valid_types": sorted(VALID_RAPP_TYPES)}, 400

    policy = input_intent.get("policy", {})
    name   = input_intent.get("metadata", {}).get("name", rapp_type)

    svc = find_active_rapp_service()
    if not svc:
        return {"error": "No active rApp to update", "should_create": True}, 404

    service_id = svc["id"]
    ok, body = update_rapp_service(service_id, policy, svc)
    if not ok:
        return {"error": "rApp update failed in HypO", "details": body}, 502

    # Update the SAME registry entry that create() made, so create/update/delete
    # all reference one rapp_id. If we registered under service_id here, we'd
    # create a second CREATED entry that delete() never clears → the UI would
    # keep showing an active rApp after deletion. Reuse the active registry id.
    active = state_store.get_active_rapp()
    registry_id = active["rapp_id"] if active else service_id
    try:
        state_store.register_rapp(
            rapp_id=registry_id,
            rapp_type=rapp_type,
            status="CREATED",
            details=f"name={name} updated policy={policy}"
        )
    except Exception as e:
        log.warning(f"rApp {registry_id} updated but registry write failed: {e}")

    return {
        "status":    "UPDATED",
        "rapp_id":   registry_id,
        "name":      name,
        "rapp_type": rapp_type,
        "policy":    policy,
        "hypo_state": body.get("state"),
    }, 200


def find_active_rapp_service() -> dict | None:
    """
    Query HypO service inventory for an ACTIVE service whose
    "Service name" characteristic matches the rApp release name.
    Mirrors find_active_service() in fs_interface.py.
    """
    try:
        token = _get_token()
        resp  = requests.get(
            HYPO_INVENTORY_URL,
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json"},
            params={"state": "ACTIVE"},
            timeout=15,
        )
        if resp.status_code != 200:
            log.error(f"rApp inventory query failed: HTTP {resp.status_code} "
                     f"{resp.text[:200]}")
            return None

        services = resp.json()
        if not isinstance(services, list):
            services = [services]

        for svc in services:
            chars = {
                c["name"]: c["value"]["value"]
                for c in svc.get("serviceCharacteristic", [])
                if isinstance(c.get("value"), dict)
            }
            if chars.get("Service name") == RAPP_RELEASE_NAME:
                log.info(f"Found active rApp service: id={svc.get('id')} "
                         f"state={svc.get('state')}")
                return svc

        log.warning(f"No ACTIVE service found for rApp release '{RAPP_RELEASE_NAME}'")
        return None

    except Exception as e:
        log.error(f"rApp service inventory lookup failed: {e}")
        return None


def terminate_rapp_service(service_id: str) -> tuple:
    """
    PATCH the rApp service state to 'terminated' in HypO.
    HypO picks this up and removes the rApp Helm release from Kubernetes.
    Mirrors terminate_service() in fs_interface.py.
    Returns (success: bool, message: str).
    """
    url = f"{HYPO_INVENTORY_URL}/{service_id}"
    try:
        token = _get_token()
        resp  = requests.patch(
            url,
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json"},
            json={"state": "terminated"},
            timeout=30,
        )
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text}

        if resp.status_code in (200, 201, 202, 204):
            log.info(f"rApp service {service_id} terminated in HypO: "
                     f"HTTP {resp.status_code} state={body.get('state','?')}")
            return True, "rApp service terminated in HypO"
        else:
            msg = (f"PATCH failed for rApp (id={service_id}): "
                   f"HTTP {resp.status_code} — {body}")
            log.error(msg)
            return False, msg

    except Exception as e:
        msg = f"terminate_rapp_service exception: {e}"
        log.error(msg)
        return False, msg


def delete_rapp(rapp_id: str) -> tuple:
    """
    Handles rApp deletion NBI intent:
      1. Check rApp exists in InfluxDB state store
      2. Find the ACTIVE service in HypO inventory by release name
      3. PATCH state → terminated (HypO removes the Helm release from K8s)
      4. Update InfluxDB state store to DELETED

    Mirrors undeploy_split() in fs_interface.py.
    Returns (response_dict, status_code).
    """
    current = state_store.get_rapp_status(rapp_id)
    if not current.get("found"):
        return {"error": f"rApp '{rapp_id}' not found in state store"}, 404

    # Find and terminate in HypO
    svc = find_active_rapp_service()
    if svc is not None:
        ok, msg = terminate_rapp_service(svc["id"])
        if not ok:
            return {"error": f"HypO termination failed: {msg}"}, 500
        log.info(f"rApp service terminated in HypO: {msg}")
    else:
        log.warning(f"No ACTIVE rApp service found in HypO inventory — "
                   f"may already be terminated. Proceeding with state store update.")

    # Update InfluxDB — mark DELETED. Mark BOTH the passed rapp_id AND any other
    # entry currently in CREATED state (e.g. a service-id-based entry left by an
    # earlier update), so the UI's active-rApp view fully clears and can't show
    # a stale "active" after deletion.
    ids_to_clear = {rapp_id}
    other = state_store.get_active_rapp()
    if other and other.get("rapp_id"):
        ids_to_clear.add(other["rapp_id"])

    for rid in ids_to_clear:
        ok = state_store.register_rapp(
            rapp_id=rid,
            rapp_type=current.get("rapp_type", "energy-aware-fs-rapp"),
            status="DELETED",
            details="Terminated via HypO PATCH + operator intent"
        )
        if not ok:
            log.warning(f"rApp {rid} terminated in HypO but InfluxDB update failed")

    log.info(f"rApp {rapp_id} deleted (HypO terminated + InfluxDB updated)")
    return {
        "status":   "ACKNOWLEDGED",
        "rapp_id":  rapp_id,
        "message":  "rApp terminated in HypO and removed from registry"
    }, 200


def get_rapp(rapp_id: str) -> tuple:
    status = state_store.get_rapp_status(rapp_id)
    if not status.get("found"):
        return {"error": f"rApp '{rapp_id}' not found"}, 404
    return status, 200