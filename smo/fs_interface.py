"""
fs_interface.py — Functional Split Orchestration Interface (SBI via HypO)
==========================================================================
Maps high-level functional split intents to TMF641 ServiceOrder requests
sent to HypO (the compute orchestrator), following the same pattern as
compute_interface.py (get_maestro_token + trigger_maestro_deployment).

Flow:
    app.py  ──NBI intent──►  transition_split()
                                  ├── undeploy_split()  → POST ServiceOrder(action=delete) → HypO
                                  └── deploy_split()    → POST ServiceOrder(action=add)    → HypO

SBI structure mirrors the confirmed working service order for FS8:
    Kubernetes Service Id:  4588af7f-11f6-4550-a4a7-bf40cda34ceb  (fixed)
    Registry URL:           oci://registry.ubitech.eu/             (fixed)
    Cluster Manager:        kubernetes                              (fixed)
    Service package manager: helm                                   (fixed)
    Service name:           <helm-release-name>                    (per chart)
    Artifact identifier:    nsit/eu-projects/proteus-6g/...        (per chart)
    Version:                3.6.1 / 2.1.3 etc.                    (per chart)

Auth: same Keycloak as Maestro — reuses get_maestro_token() from
compute_interface.py so no credential duplication.
"""

import json
import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone

import requests

log = logging.getLogger(__name__)

# ══════════════════════════════════════════════════════════════════════════════
#  SBI REQUEST/RESPONSE LOGGING — for debugging HypO interactions
# ══════════════════════════════════════════════════════════════════════════════
# Every outbound call to HypO (POST service order, PATCH terminate, GET inventory)
# is saved as a timestamped JSON file so you can inspect exactly what was sent
# and what HypO replied, without digging through application logs.

SBI_LOG_DIR = os.getenv("SBI_LOG_DIR", "/tmp/sbi_requests")
os.makedirs(SBI_LOG_DIR, exist_ok=True)


def _log_sbi_call(call_type: str, method: str, url: str,
                  request_body: dict | None, response_body, status_code: int):
    """
    Save one SBI request/response pair to a JSON file in SBI_LOG_DIR.
    call_type: short label e.g. "service_order_add", "service_terminate_patch"
    """
    try:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%f")
        filename = f"{ts}_{call_type}.json"
        filepath = os.path.join(SBI_LOG_DIR, filename)

        record = {
            "timestamp":     datetime.now(timezone.utc).isoformat(),
            "call_type":     call_type,
            "method":        method,
            "url":           url,
            "status_code":   status_code,
            "request_body":  request_body,
            "response_body": response_body,
        }

        with open(filepath, "w") as f:
            json.dump(record, f, indent=2, default=str)

        log.info(f"[SBI-LOG] Saved {call_type} → {filepath} (HTTP {status_code})")
    except Exception as e:
        log.warning(f"[SBI-LOG] Failed to save SBI log: {e}")



# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURATION — reads from .env (loaded by app.py on startup)
# ══════════════════════════════════════════════════════════════════════════════

# HypO endpoints — same host as Maestro
HYPO_API_URL = os.getenv(
    "MAESTRO_API_URL",
    "http://192.168.5.140:30088/tmf-api/serviceOrdering/v4/serviceOrder"
)
# Service inventory — used for undeploy (PATCH state → terminated)
HYPO_INVENTORY_URL = os.getenv(
    "HYPO_INVENTORY_URL",
    "http://192.168.5.140:30088/tmf-api/serviceInventory/v4/service"
)

# Keycloak — reuse existing .env variables
KEYCLOAK_TOKEN_URL    = os.getenv("KEYCLOAK_TOKEN_URL",
    "http://192.168.5.140:30081/realms/tmf/protocol/openid-connect/token")
KEYCLOAK_CLIENT_ID    = os.getenv("KEYCLOAK_CLIENT_ID",    "tmf-api")
KEYCLOAK_CLIENT_SECRET= os.getenv("KEYCLOAK_CLIENT_SECRET","")
KEYCLOAK_USERNAME     = os.getenv("KEYCLOAK_USERNAME",     "admin")
KEYCLOAK_PASSWORD     = os.getenv("KEYCLOAK_PASSWORD",     "")

# Fixed SBI values (same for every service order)
K8S_SERVICE_ID  = os.getenv("HYPO_K8S_SERVICE_ID", "3b18fc52-a606-4ec1-b406-7b4af8be5512")
REGISTRY_URL    = os.getenv("HELM_REGISTRY_URL",    "oci://registry.ubitech.eu/")
REGISTRY_PATH   = os.getenv("HELM_REGISTRY_PATH",
                             "nsit/eu-projects/proteus-6g/ocudu-helm-functional-splits")

# Local charts directory — used to read values files for Helm Package Configuration
CHARTS_DIR = os.path.abspath(
    os.getenv("OCUDU_CHARTS_DIR",
              "/home/ubuntu/ocudu-helm-functional-splits/charts")
)

# Requested completion date — must be in the future
_COMPLETION_DATE = (datetime.now(timezone.utc) + timedelta(days=90)
                   ).strftime("%Y-%m-%dT%H:%M:%SZ")

# ── Embedded PTP values (self-contained — no dependency on charts dir) ────────
# These are the ptp-master-values.yaml and ptp-client-values.yaml content
# that ship inside the linuxptp chart. Embedded here so the SMO can build
# the Helm Package Configuration regardless of which node it runs on.
# Passed to HypO as the base64 Helm values override → helm install -f.

PTP_MASTER_VALUES = """\
# PTP master, runs on O-DU
nodeSelector:
  ocudu.role: ran2
interfaceNameList: "ens16"
serviceAccount:
  create: true
  annotations: {}
  name: "ptp-master-sa"
# Lower priority value wins BMCA -> this node becomes master
config:
  hwts_filter_mode: "normal"
  tx_timestamp_timeout: "400"
  priority1: "64"
  priority2: "128"
  dataset_comparison: "G.8275.x"
  G.8275.defaultDS.localPriority: "64"
  G.8275.portDS.localPriority: "64"
  maxStepsRemoved: "255"
  logAnnounceInterval: "-3"
  logSyncInterval: "-4"
  logMinDelayReqInterval: "-4"
  serverOnly: "1"
  ptp_dst_mac: "01:80:C2:00:00:0E"
  network_transport: "L2"
  domainNumber: "24"
  ts2phc:
    enabled: false
startupProbe:
  enabled: true
  failureThreshold: 30
  periodSeconds: 10
livenessProbe:
  enabled: true
  initialDelaySeconds: 5
  periodSeconds: 30
readinessProbe:
  enabled: true
  initialDelaySeconds: 30
  periodSeconds: 10
resources:
  requests:
    cpu: "2"
  limits:
    cpu: "2"
annotations:
  cpu-manager-policy: static
securityContext:
  privileged: true
  capabilities:
    add:
      - SYS_NICE
      - NET_ADMIN
"""

PTP_CLIENT_VALUES = """\
# PTP client, runs on O-RU
nodeSelector:
  ocudu.role: ran1
interfaceNameList: "ens16"
serviceAccount:
  create: true
  annotations: {}
  name: "ptp-client-sa"
config:
  hwts_filter_mode: "normal"
  tx_timestamp_timeout: "400"
  priority1: "128"
  priority2: "128"
  announceReceiptTimeout: "16"
  clientOnly: "1"
  dataset_comparison: "G.8275.x"
  G.8275.defaultDS.localPriority: "255"
  G.8275.portDS.localPriority: "255"
  maxStepsRemoved: "255"
  logAnnounceInterval: "-3"
  logSyncInterval: "-4"
  logMinDelayReqInterval: "-4"
  serverOnly: "0"
  ptp_dst_mac: "01:80:C2:00:00:0E"
  network_transport: "L2"
  domainNumber: "24"
  ts2phc:
    enabled: false
startupProbe:
  enabled: true
  failureThreshold: 30
  periodSeconds: 10
livenessProbe:
  enabled: true
  initialDelaySeconds: 5
  periodSeconds: 30
readinessProbe:
  enabled: true
  initialDelaySeconds: 30
  periodSeconds: 10
resources:
  requests:
    cpu: "2"
  limits:
    cpu: "2"
annotations:
  cpu-manager-policy: static
securityContext:
  privileged: true
  capabilities:
    add:
      - SYS_NICE
      - NET_ADMIN
"""

# Registry of embedded values by name — referenced from FS_PACKAGES via
# `values_embedded` key instead of reading a file from disk.
EMBEDDED_VALUES = {
    "ptp-master": PTP_MASTER_VALUES,
    "ptp-client": PTP_CLIENT_VALUES,
}


# ── Per-chart package metadata ────────────────────────────────────────────────
# Each dict:
#   release:     Helm release name  → "Service name" in TMF641
#   chart_name:  chart dir name     → last segment of artifact identifier
#   version:     chart version      → "Service artifact version"
#
# Artifact identifier = REGISTRY_PATH + "/" + chart_name

FS_PACKAGES = {
    "fs8": [
        dict(
            release     = "ocudu-gnb-fs8",
            chart_name  = "ocudu-gnb-fs8",
            version     = "3.6.1",
            values_file = None,
            extra_values= {},
            # HypO service specification for this package
            spec_id     = "eac0ed07-7961-4437-a0ee-3c2f45656075",
            spec_name   = "FS8",
        ),
    ],
    "fs2": [
        dict(
            release     = "ocudu-cu",
            chart_name  = "ocudu-cu",
            version     = "3.6.1",
            values_file = None,
            extra_values= {},
            spec_id     = "a2d0ae5b-23df-4df7-967c-28a5594d02c7",
            spec_name   = "FS2 - CU",
        ),
        dict(
            release     = "ocudu-du-fs2",
            chart_name  = "ocudu-du-fs2",
            version     = "3.6.1",
            values_file = None,
            extra_values= {},
            spec_id     = "82e5f4f8-0ad2-4459-b65c-04ba4a41fd50",
            spec_name   = "FS2 - DU",
        ),
    ],
    "fs72": [
        dict(
            release        = "ptp-master",
            chart_name     = "linuxptp",
            version        = "2.1.3",
            values_file    = None,
            values_embedded= "ptp-master",
            extra_values   = {},
            spec_id        = "add62369-6319-457f-92c2-45aa66f97151",
            spec_name      = "FS7.2 - PTP Master",
        ),
        dict(
            release        = "ptp-client",
            chart_name     = "linuxptp",
            version        = "2.1.3",
            values_file    = None,
            values_embedded= "ptp-client",
            extra_values   = {"fullnameOverride": "ptp-client"},
            spec_id        = "7c5dc07c-fd82-4f3f-b56d-84df96906b72",
            spec_name      = "FS7.2 - PTP Client",
        ),
        dict(
            release     = "ru-emulator",
            chart_name  = "proto-ru-emulator",
            version     = "2.4.0",
            values_file = None,
            extra_values= {},
            spec_id     = "ff85976b-da46-470f-b2bf-1ae37e6f73e7",
            spec_name   = "FS7.2 - Proto-RU Emulator",
        ),
        dict(
            release     = "ocudu-gnb-fs72",
            chart_name  = "ocudu-gnb-fs72",
            version     = "3.6.1",
            values_file = None,
            extra_values= {},
            spec_id     = "a56ce2bb-a466-4551-839d-52bef0cedb6a",
            spec_name   = "FS7.2",
        ),
    ],
}

# Release names per split — used for uninstall ordering
HELM_RELEASES = {
    "fs8":  ["ocudu-gnb-fs8"],
    "fs2":  ["ocudu-cu", "ocudu-du-fs2"],
    "fs72": ["ptp-master", "ptp-client", "ru-emulator", "ocudu-gnb-fs72"],
}

VALID_SPLITS = set(FS_PACKAGES.keys())

# Transition lock
_transition_lock        = threading.Lock()
_transition_in_progress = False


# ══════════════════════════════════════════════════════════════════════════════
#  AUTH — reuses Keycloak pattern from compute_interface.py
# ══════════════════════════════════════════════════════════════════════════════

def _get_token() -> str:
    """
    Obtain a Keycloak bearer token for HypO.
    Identical to get_maestro_token() in compute_interface.py —
    same Keycloak realm, same client, same credentials.
    """
    resp = requests.post(
        KEYCLOAK_TOKEN_URL,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data={
            "client_id":     KEYCLOAK_CLIENT_ID,
            "client_secret": KEYCLOAK_CLIENT_SECRET,
            "grant_type":    "password",
            "username":      KEYCLOAK_USERNAME,
            "password":      KEYCLOAK_PASSWORD,
        },
        timeout=15,
    )
    if resp.status_code == 200:
        return resp.json().get("access_token")
    raise Exception(f"Keycloak auth failed: {resp.status_code} {resp.text[:200]}")


# ══════════════════════════════════════════════════════════════════════════════
#  SBI PAYLOAD BUILDER — build_fs_payload()
#  Mirrors build_slice_payload() in transport_interface.py:
#  pure data transformation, no I/O, no side effects.
# ══════════════════════════════════════════════════════════════════════════════

def _build_helm_config(pkg: dict) -> str:
    """
    Build the base64-encoded values content for the
    'Helm Package Configuration' characteristic.

    Reads the values_file (YAML) from CHARTS_DIR if specified,
    then merges any extra_values on top (written as YAML appended
    to the file content). HypO passes this to `helm install -f`.

    Returns base64-encoded string, or empty string if no config needed.
    """
    import base64

    content_lines = []

    # 1. Embedded values (preferred — self-contained, no file dependency)
    values_embedded = pkg.get("values_embedded")
    if values_embedded:
        if values_embedded not in EMBEDDED_VALUES:
            raise KeyError(
                f"Package '{pkg.get('release','?')}' references embedded values "
                f"'{values_embedded}' which is not defined in EMBEDDED_VALUES."
            )
        content_lines.append(EMBEDDED_VALUES[values_embedded].rstrip())

    # 2. Values file (fallback — only if no embedded values)
    values_file = pkg.get("values_file")
    if values_file and not values_embedded:
        values_path = os.path.join(CHARTS_DIR, values_file)
        try:
            with open(values_path, "r") as f:
                content_lines.append(f.read().rstrip())
        except Exception as e:
            raise FileNotFoundError(
                f"Required values file for '{pkg.get('release','?')}' not found "
                f"at '{values_path}': {e}. "
                f"Set OCUDU_CHARTS_DIR in .env to the correct charts directory."
            )

    # Append extra_values as YAML key: value lines
    extra = pkg.get("extra_values", {})
    if extra:
        content_lines.append("")  # blank line separator
        for k, v in extra.items():
            # Simple scalar values only — quote strings
            if isinstance(v, str):
                content_lines.append(f'{k}: "{v}"')
            elif isinstance(v, bool):
                content_lines.append(f'{k}: {"true" if v else "false"}')
            else:
                content_lines.append(f"{k}: {v}")

    if not content_lines:
        return ""

    combined = "\n".join(content_lines)
    return base64.b64encode(combined.encode("utf-8")).decode("utf-8")


def build_fs_payload(pkg: dict, action: str = "add", inactive: bool = False) -> dict:
    """
    Maps one Helm package descriptor to a TMF641 ServiceOrder dict.

    Args:
        pkg:      one entry from FS_PACKAGES[fs]
                  keys: release, chart_name, version, values_file, extra_values
        action:   "add" (deploy) | "delete" (undeploy)
        inactive: if True, requestedStartDate/startDate are null →
                  HypO creates the service in INACTIVE state, WITHOUT
                  deploying pods. Pods are deployed later when the
                  service is PATCHed to state=active.

    Returns:
        dict — ready to POST to HypO's serviceOrdering endpoint.

    Variable fields per package:
        Service name                                    ← pkg["release"]
        Service artifact identifier in service registry ← REGISTRY_PATH/pkg["chart_name"]
        Service artifact version                        ← pkg["version"]
        Helm Package Configuration                      ← base64(values_file + extra_values)
    """
    now         = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    artifact_id = f"{REGISTRY_PATH}/{pkg['chart_name']}"
    helm_config = _build_helm_config(pkg)

    # Per-package service specification (set per fs package in FS_PACKAGES)
    spec_id   = pkg.get("spec_id",   "387bf1c9-7120-49bc-bb72-17c6fb2a481d")
    spec_name = pkg.get("spec_name", "RAN Spec")

    # INACTIVE creation: no start date → HypO registers the service but
    # does not run helm install until it is activated via PATCH.
    start_date = None if inactive else now

    return {
        "orderDate":               now,
        "completionDate":          None,
        "expectedCompletionDate":  _COMPLETION_DATE,
        "requestedCompletionDate": _COMPLETION_DATE,
        "requestedStartDate":      start_date,
        "startDate":               start_date,
        "@baseType":               "BaseRootEntity",
        "state":                   "INITIAL",
        "@schemaLocation":         None,
        "@type":                   "ServiceOrder",
        "href":                    None,
        "category":                None,
        "description": (
            f"SMO automated service order — "
            f"functional split package '{pkg['release']}' — action: {action}"
            + (" (INACTIVE pre-creation)" if inactive else "")
        ),
        "externalId":           None,
        "notificationContact":  None,
        "priority":             None,
        "note":                 [],
        "orderRelationship":    [],
        "relatedParty":         [],
        "serviceOrderItem": [
            {
                "@baseType":             "BaseEntity",
                "@schemaLocation":       None,
                "@type":                 None,
                "href":                  None,
                "action":                action,       # "add" or "delete"
                "orderItemRelationship": [],
                "state":                 "ACKNOWLEDGED",
                "service": {
                    "@baseType":        "BaseEntity",
                    "@schemaLocation":  None,
                    "@type":            None,
                    "href":             None,
                    "name":             spec_name,
                    "category":         None,
                    "serviceType":      None,
                    "place":            [],
                    "relatedParty":     [],
                    "serviceSpecification": {
                        "@baseType":         "BaseEntity",
                        "@schemaLocation":   None,
                        "@type":             None,
                        "href":              None,
                        "name":              spec_name,
                        "version":           "",
                        "targetServiceSchema": None,
                        "@referredType":     None,
                        "id":                spec_id,
                    },
                    "serviceCharacteristic": [
                        # ── Fixed fields ──────────────────────────────────────
                        {
                            "@baseType":   "BaseRootEntity",
                            "@schemaLocation": None, "@type": None, "href": None,
                            "name":        "Kubernetes Service Id",
                            "valueType":   "TEXT",
                            "value":       {"value": K8S_SERVICE_ID, "alias": None},
                        },
                        {
                            "@baseType":   "BaseRootEntity",
                            "@schemaLocation": None, "@type": None, "href": None,
                            "name":        "Service package manager",
                            "valueType":   "ENUM",
                            "value":       {"value": "helm", "alias": None},
                        },
                        {
                            "@baseType":   "BaseRootEntity",
                            "@schemaLocation": None, "@type": None, "href": None,
                            "name":        "Base service registry/repository URL",
                            "valueType":   "TEXT",
                            "value":       {"value": REGISTRY_URL, "alias": None},
                        },
                        {
                            "@baseType":   "BaseRootEntity",
                            "@schemaLocation": None, "@type": None, "href": None,
                            "name":        "Cluster Manager",
                            "valueType":   "ENUM",
                            "value":       {"value": "kubernetes", "alias": None},
                        },
                        # ── Variable fields (change per chart) ────────────────
                        {
                            "@baseType":   "BaseRootEntity",
                            "@schemaLocation": None, "@type": None, "href": None,
                            "name":        "Service name",
                            "valueType":   "TEXT",
                            "value":       {"value": pkg["release"], "alias": None},
                        },
                        {
                            "@baseType":   "BaseRootEntity",
                            "@schemaLocation": None, "@type": None, "href": None,
                            "name":        "Service artifact identifier in service registry/repository",
                            "valueType":   "TEXT",
                            "value":       {"value": artifact_id, "alias": None},
                        },
                        {
                            "@baseType":   "BaseRootEntity",
                            "@schemaLocation": None, "@type": None, "href": None,
                            "name":        "Service artifact version",
                            "valueType":   "TEXT",
                            "value":       {"value": pkg["version"], "alias": None},
                        },
                        # ── Helm values override (base64 encoded) ─────────────
                        # Included only when there is values file or extra overrides.
                        # HypO passes this to `helm install -f <decoded_content>`.
                        *([{
                            "@baseType":   "BaseRootEntity",
                            "@schemaLocation": None, "@type": None, "href": None,
                            "name":        "Helm Package Configuration",
                            "valueType":   "TEXT",
                            "value":       {"value": helm_config, "alias": None},
                        }] if helm_config else []),
                    ],
                    "state":               "feasibilityChecked",
                    "supportingResource":  [],
                    "serviceRelationship": [],
                    "supportingService":   [],
                },
                "appointment": None,
            }
        ],
    }


# ══════════════════════════════════════════════════════════════════════════════
#  SBI TRIGGER — trigger_fs_deployment()
#  Mirrors trigger_maestro_deployment() in compute_interface.py:
#  authenticates → POSTs the payload → returns (response, status_code).
# ══════════════════════════════════════════════════════════════════════════════

def trigger_fs_deployment(payload: dict) -> tuple:
    """
    POST one TMF641 ServiceOrder to HypO.
    Mirrors trigger_maestro_deployment() in compute_interface.py.

    Every request/response pair is saved to SBI_LOG_DIR for debugging.

    Returns (response_dict, status_code).
    """
    action = payload.get("serviceOrderItem", [{}])[0].get("action", "?")
    call_type = f"service_order_{action}"

    try:
        token = _get_token()
        resp  = requests.post(
            HYPO_API_URL,
            headers={
                "Content-Type":  "application/json",
                "Authorization": f"Bearer {token}",
            },
            json=payload,
            timeout=60,
        )
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text}

        log.info(f"HypO response: HTTP {resp.status_code} — "
                 f"order_id={body.get('id','?')} state={body.get('state','?')}")

        _log_sbi_call(call_type, "POST", HYPO_API_URL, payload, body, resp.status_code)

        return body, resp.status_code

    except Exception as e:
        log.error(f"HypO SBI call failed: {e}")
        _log_sbi_call(call_type, "POST", HYPO_API_URL, payload,
                      {"exception": str(e)}, 0)
        return {"error": str(e)}, 500


# ══════════════════════════════════════════════════════════════════════════════
#  DEPLOY / UNDEPLOY — public API called by transition_split()
# ══════════════════════════════════════════════════════════════════════════════

def deploy_split(fs: str) -> tuple:
    """
    Deploy all packages for functional split `fs` via HypO.
    Sends one ServiceOrder(action=add) per Helm package, in order.
    Returns (success: bool, message: str).
    """
    if fs not in VALID_SPLITS:
        return False, f"Unknown functional split: {fs}"

    packages = FS_PACKAGES[fs]
    log.info(f"Deploying {fs} via HypO: {len(packages)} package(s)")

    deployed = []
    for pkg in packages:
        payload = build_fs_payload(pkg, action="add")

        log.info(f"  → HypO add: release={pkg['release']} "
                 f"chart={pkg['chart_name']} version={pkg['version']}")

        body, status = trigger_fs_deployment(payload)

        if status not in (200, 201, 202, 204):
            msg = (f"HypO rejected install of '{pkg['release']}': "
                   f"HTTP {status} — {body}")
            log.error(msg)
            return False, msg

        deployed.append(pkg["release"])
        log.info(f"  ✓ {pkg['release']} accepted by HypO "
                 f"(order_id={body.get('id','?')})")

    return True, f"Successfully deployed {fs} ({len(deployed)} package(s) via HypO)"


# ══════════════════════════════════════════════════════════════════════════════
#  SBI — SERVICE INVENTORY LOOKUP + PATCH TERMINATE
#  Undeploy = find the ACTIVE service in HypO inventory by release name,
#  then PATCH its state to "terminated".
# ══════════════════════════════════════════════════════════════════════════════

def find_active_service(release_name: str) -> dict | None:
    """
    Query HypO's service inventory for an ACTIVE service whose
    "Service name" characteristic matches the given Helm release name.

    Returns the full service dict if found, None otherwise.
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
            log.error(f"Service inventory query failed: HTTP {resp.status_code} "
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
            if chars.get("Service name") == release_name:
                log.info(f"Found active service for '{release_name}': "
                         f"id={svc.get('id')} state={svc.get('state')}")
                return svc

        log.warning(f"No ACTIVE service found for release '{release_name}'")
        return None

    except Exception as e:
        log.error(f"Service inventory lookup failed: {e}")
        return None


def terminate_service(service_id: str, release_name: str) -> tuple:
    """
    PATCH a service to state=terminated in HypO.
    This triggers HypO to undeploy the Helm release from Kubernetes.

    Equivalent to:
        PATCH /tmf-api/serviceInventory/v4/service/{service_id}
        Body: {"state": "terminated"}

    Every request/response pair is saved to SBI_LOG_DIR for debugging.

    Returns (success: bool, message: str).
    """
    url = f"{HYPO_INVENTORY_URL}/{service_id}"
    request_body = {"state": "terminated"}

    try:
        token = _get_token()
        resp  = requests.patch(
            url,
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json"},
            json=request_body,
            timeout=30,
        )
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text}

        _log_sbi_call(f"terminate_{release_name}", "PATCH", url,
                      request_body, body, resp.status_code)

        if resp.status_code in (200, 201, 202, 204):
            log.info(f"Terminated service '{release_name}' (id={service_id}): "
                     f"HTTP {resp.status_code} state={body.get('state','?')}")
            return True, f"Service '{release_name}' terminated in HypO"
        else:
            msg = (f"PATCH failed for '{release_name}' (id={service_id}): "
                   f"HTTP {resp.status_code} — {body}")
            log.error(msg)
            return False, msg

    except Exception as e:
        msg = f"terminate_service exception for '{release_name}': {e}"
        _log_sbi_call(f"terminate_{release_name}", "PATCH", url,
                      request_body, {"exception": str(e)}, 0)
        log.error(msg)
        return False, msg


# ══════════════════════════════════════════════════════════════════════════════
#  SBI — GENERALIZED INVENTORY LOOKUP + STATE PATCH (for INACTIVE-first flow)
# ══════════════════════════════════════════════════════════════════════════════

def find_service_by_name(release_name: str, state: str = None) -> dict | None:
    """
    Query HypO's service inventory for a service whose "Service name"
    characteristic matches release_name, optionally filtered by state.

    Args:
        release_name: Helm release name (e.g. "ocudu-cu")
        state:        optional HypO state filter — "ACTIVE", "INACTIVE",
                      "TERMINATED", or None to match any state.

    Returns the full service dict if found, None otherwise.
    If multiple match (e.g. duplicates), returns the most recently created.
    """
    try:
        token  = _get_token()
        params = {}
        if state:
            params["state"] = state

        resp = requests.get(
            HYPO_INVENTORY_URL,
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json"},
            params=params,
            timeout=15,
        )
        if resp.status_code != 200:
            log.error(f"Inventory query failed: HTTP {resp.status_code} "
                     f"{resp.text[:200]}")
            return None

        services = resp.json()
        if not isinstance(services, list):
            services = [services]

        matches = []
        for svc in services:
            chars = {
                c["name"]: c["value"]["value"]
                for c in svc.get("serviceCharacteristic", [])
                if isinstance(c.get("value"), dict)
            }
            if chars.get("Service name") == release_name:
                matches.append(svc)

        if not matches:
            log.warning(f"No service found for '{release_name}' "
                       f"(state filter: {state or 'any'})")
            return None

        # If multiple, prefer the most recent by startDate/serviceDate
        matches.sort(
            key=lambda s: s.get("serviceDate") or s.get("startDate") or "",
            reverse=True
        )
        svc = matches[0]
        log.info(f"Found service for '{release_name}': id={svc.get('id')} "
                 f"state={svc.get('state')} (of {len(matches)} match(es))")
        return svc

    except Exception as e:
        log.error(f"Inventory lookup for '{release_name}' failed: {e}")
        return None


def set_service_state(service_id: str, state: str,
                      release_name: str = "") -> tuple:
    """
    PATCH a service to the given state in HypO.

    Args:
        service_id:   HypO service UUID
        state:        target state — "active" or "terminated" (lowercase,
                      as confirmed working in HypO Swagger)
        release_name: for logging only

    - "active"     → HypO runs helm install (deploys pods)
    - "terminated" → HypO runs helm uninstall (removes pods)

    Returns (success: bool, message: str).
    """
    url          = f"{HYPO_INVENTORY_URL}/{service_id}"
    request_body = {"state": state}
    label        = release_name or service_id

    try:
        token = _get_token()
        resp  = requests.patch(
            url,
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json"},
            json=request_body,
            timeout=30,
        )
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text}

        _log_sbi_call(f"set_state_{state}_{label}", "PATCH", url,
                      request_body, body, resp.status_code)

        if resp.status_code in (200, 201, 202, 204):
            log.info(f"Set '{label}' → state={state}: "
                     f"HTTP {resp.status_code} (now: {body.get('state','?')})")
            return True, f"Service '{label}' set to {state}"
        else:
            msg = (f"PATCH {state} failed for '{label}' (id={service_id}): "
                   f"HTTP {resp.status_code} — {body}")
            log.error(msg)
            return False, msg

    except Exception as e:
        msg = f"set_service_state({state}) exception for '{label}': {e}"
        _log_sbi_call(f"set_state_{state}_{label}", "PATCH", url,
                      request_body, {"exception": str(e)}, 0)
        log.error(msg)
        return False, msg


# ══════════════════════════════════════════════════════════════════════════════
#  MAKE-BEFORE-BREAK TRANSITION HELPERS
#  create_split_inactive → services created (no pods) →
#  terminate old → activate new (pods deploy)
# ══════════════════════════════════════════════════════════════════════════════

INACTIVE_POLL_TIMEOUT_S  = int(os.getenv("FS_INACTIVE_POLL_TIMEOUT_S", "30"))
INACTIVE_POLL_INTERVAL_S = int(os.getenv("FS_INACTIVE_POLL_INTERVAL_S", "2"))
ACTIVATION_WAIT_S        = int(os.getenv("FS_ACTIVATION_WAIT_S", "4"))


def _cleanup_stale_inactive(release_name: str):
    """
    Before creating a fresh INACTIVE service, terminate ANY pre-existing
    INACTIVE services with the same release name (leftovers from previous
    failed runs). Multiple can exist, so loop until none remain.
    This prevents the fresh service from being confused with stale ones.
    """
    for attempt in range(5):
        svc = find_service_by_name(release_name, state="INACTIVE")
        if svc is None:
            return  # no more stale INACTIVE services
        log.info(f"  ⚠ Stale INACTIVE '{release_name}' (id={svc['id']}) "
                 f"— terminating [{attempt+1}]")
        set_service_state(svc["id"], "terminated", release_name)
        time.sleep(3)  # give HypO time to move it out of INACTIVE
    log.warning(f"  ⚠ Still found stale INACTIVE '{release_name}' after 5 "
                f"cleanup attempts — proceeding anyway")


def create_split_inactive(fs: str) -> tuple:
    """
    Create ALL packages of `fs` as INACTIVE services in HypO (no pods yet).

    For each package:
      1. Clean up any stale INACTIVE service with the same name
      2. POST a service order with requestedStartDate=null (inactive=True)
      3. Poll the inventory until the INACTIVE service appears
      4. Record its service id

    Returns (success, result) where result on success is:
        {"services": [{"release":..., "service_id":..., "spec_name":...}, ...]}
    and on failure is {"error": "..."}.
    """
    if fs not in VALID_SPLITS:
        return False, {"error": f"Unknown functional split: {fs}"}

    packages = FS_PACKAGES[fs]
    log.info(f"Creating {fs} INACTIVE: {[p['release'] for p in packages]}")

    created = []
    for pkg in packages:
        release = pkg["release"]

        # 1. Remove stale INACTIVE duplicates, and WAIT for the terminate
        #    to propagate so it does not linger as INACTIVE and get picked
        #    up by mistake below.
        _cleanup_stale_inactive(release)

        # 2. POST inactive service order (requestedStartDate=null)
        payload = build_fs_payload(pkg, action="add", inactive=True)
        log.info(f"  → HypO create INACTIVE: release={release}")
        body, status = trigger_fs_deployment(payload)

        if status not in (200, 201, 202, 204):
            return False, {
                "error": f"HypO rejected INACTIVE create of '{release}': "
                         f"HTTP {status} — {body}"
            }

        order_id = body.get("id", "?")

        # 3. Extract the service id DIRECTLY from the create response.
        #    This avoids matching by name in the inventory, which is racy
        #    when stale duplicates of the same release momentarily linger.
        service_id = None
        try:
            items = body.get("serviceOrderItem", [])
            if items:
                service_id = items[0].get("service", {}).get("id")
        except Exception:
            service_id = None

        if not service_id:
            # Fallback: poll by name (older HypO responses may omit the id)
            log.warning(f"  ⚠ create response for '{release}' had no service id "
                       f"— falling back to inventory poll by name")
            svc = _poll_for_service(release, state="INACTIVE")
            if svc is None:
                return False, {
                    "error": f"INACTIVE service '{release}' did not appear in "
                             f"inventory within {INACTIVE_POLL_TIMEOUT_S}s "
                             f"(order_id={order_id})"
                }
            service_id = svc["id"]
        else:
            log.info(f"  ✓ {release} service id from response: {service_id}")
            # Verify this specific service reaches INACTIVE before proceeding
            svc = _poll_for_service_id(service_id, state="INACTIVE")
            if svc is None:
                return False, {
                    "error": f"Service '{release}' (id={service_id}) did not "
                             f"reach INACTIVE within {INACTIVE_POLL_TIMEOUT_S}s "
                             f"(order_id={order_id})"
                }

        created.append({
            "release":    release,
            "service_id": service_id,
            "spec_name":  pkg.get("spec_name", release),
        })
        log.info(f"  ✓ {release} INACTIVE service ready (id={service_id})")

    return True, {"services": created}


def _poll_for_service_id(service_id: str, state: str) -> dict | None:
    """
    Poll HypO inventory for a SPECIFIC service id until it reaches `state`,
    or until INACTIVE_POLL_TIMEOUT_S elapses. Unlike _poll_for_service,
    this matches by exact id — immune to name-based duplicate ambiguity.
    """
    deadline = time.time() + INACTIVE_POLL_TIMEOUT_S
    while time.time() < deadline:
        try:
            token = _get_token()
            resp  = requests.get(
                f"{HYPO_INVENTORY_URL}/{service_id}",
                headers={"Authorization": f"Bearer {token}",
                         "Content-Type": "application/json"},
                timeout=15,
            )
            if resp.status_code == 200:
                svc = resp.json()
                if svc.get("state", "").upper() == state.upper():
                    return svc
        except Exception as e:
            log.debug(f"_poll_for_service_id transient error: {e}")
        time.sleep(INACTIVE_POLL_INTERVAL_S)
    return None


def _poll_for_service(release_name: str, state: str) -> dict | None:
    """
    Poll HypO inventory until a service with release_name reaches `state`,
    or until INACTIVE_POLL_TIMEOUT_S elapses.
    """
    deadline = time.time() + INACTIVE_POLL_TIMEOUT_S
    while time.time() < deadline:
        svc = find_service_by_name(release_name, state=state)
        if svc is not None:
            return svc
        time.sleep(INACTIVE_POLL_INTERVAL_S)
    return None


def activate_split(fs: str, created_services: list) -> tuple:
    """
    Activate the INACTIVE services created by create_split_inactive(),
    one by one IN DEPLOY ORDER (the order of FS_PACKAGES[fs]).

    PATCH each service to state=active → HypO runs helm install → pods appear.

    Args:
        fs:               the target split
        created_services: list of {"release", "service_id", "spec_name"}
                          from create_split_inactive()

    Returns (success, message).
    """
    # created_services is already in deploy order (FS_PACKAGES order)
    log.info(f"Activating {fs} in deploy order: "
             f"{[s['release'] for s in created_services]}")

    for svc in created_services:
        release    = svc["release"]
        service_id = svc["service_id"]

        log.info(f"  → Activating '{release}' (id={service_id})...")
        ok, msg = set_service_state(service_id, "active", release)
        if not ok:
            return False, (f"Activation of '{release}' failed: {msg}. "
                          f"Split may be in a partial state.")

        log.info(f"  ✓ {release} activated — HypO deploying pod")
        # Small stagger so dependent pods (e.g. DU after CU, gNB after PTP)
        # come up in order
        time.sleep(ACTIVATION_WAIT_S)

    return True, f"Successfully activated {fs} ({len(created_services)} package(s))"


def undeploy_split(fs: str) -> tuple:
    """
    Undeploy all packages for functional split `fs` via HypO.

    For each Helm release in the split (in reverse order):
      1. Find its ACTIVE service in HypO's service inventory
         (by matching "Service name" characteristic = release name)
      2. PATCH the service state to "terminated"
         HypO picks this up and removes the Helm release from Kubernetes

    Returns (success: bool, message: str).
    """
    if fs is None:
        return True, "No active split to undeploy"

    if fs not in VALID_SPLITS:
        return False, f"Unknown functional split: {fs}"

    packages = list(reversed(FS_PACKAGES[fs]))
    log.info(f"Undeploying {fs} via HypO PATCH: "
             f"{[p['release'] for p in packages]}")

    errors = []
    for pkg in packages:
        release = pkg["release"]
        log.info(f"  → Looking up ACTIVE service for '{release}'...")

        svc = find_active_service(release)
        if svc is None:
            log.warning(f"  ⚠ No active service found for '{release}' "
                       f"— may already be terminated, skipping")
            continue

        ok, msg = terminate_service(svc["id"], release)
        if not ok:
            errors.append(msg)
        else:
            log.info(f"  ✓ {release} → terminated")

    if errors:
        return False, f"Errors while undeploying {fs}: " + "; ".join(errors)

    log.info(f"Waiting {TERMINATION_WAIT_S}s for pods to terminate...")
    time.sleep(TERMINATION_WAIT_S)
    return True, f"Successfully undeployed {fs} via HypO PATCH terminate"


# ══════════════════════════════════════════════════════════════════════════════
#  LIVE STATE DETECTION — HypO service inventory only (no helm/kubectl needed)
# ══════════════════════════════════════════════════════════════════════════════

TERMINATION_WAIT_S = int(os.getenv("FS_TERMINATION_WAIT_S", "8"))


def get_current_split() -> str:
    """
    Detect which functional split is currently deployed by querying
    HypO's service inventory for ACTIVE services.

    No helm or kubectl required — pure HypO API call.
    Works from any network location that can reach HypO (including
    the SMO running as a pod on the Control Cluster).

    Returns "fs8" | "fs2" | "fs72" | None.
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
            log.warning(f"HypO inventory query failed: HTTP {resp.status_code}")
            return None

        services = resp.json()
        if not isinstance(services, list):
            services = [services]

        active_names = set()
        for svc in services:
            if svc.get("state", "").upper() != "ACTIVE":
                continue
            for c in svc.get("serviceCharacteristic", []):
                if c.get("name") == "Service name":
                    val = c.get("value", {})
                    name = val.get("value", "") if isinstance(val, dict) else str(val)
                    if name:
                        active_names.add(name)

        log.debug(f"Active services in HypO: {active_names}")

        if "ocudu-gnb-fs8" in active_names:
            return "fs8"
        if "ocudu-cu" in active_names or "ocudu-du-fs2" in active_names:
            return "fs2"
        if "ocudu-gnb-fs72" in active_names:
            return "fs72"
        return None

    except Exception as e:
        log.warning(f"HypO inventory check failed: {e}")
        return None


def is_transition_in_progress() -> bool:
    return _transition_in_progress


# ══════════════════════════════════════════════════════════════════════════════
#  BACKGROUND STATE SYNC (every 60s — corrects InfluxDB if pods change externally)
# ══════════════════════════════════════════════════════════════════════════════

def _sync_state_store():
    """
    Background reconciliation: if the live split (HypO inventory) differs
    from what InfluxDB records, write a correction — but tagged kind="sync"
    so it does NOT appear in the UI transition history or counter.

    Guards against noise:
      - skips while a transition is in progress
      - requires the drift to be stable across TWO consecutive checks
        (avoids reacting to a transient mid-transition inventory read)
      - only writes when the corrected value actually differs from the
        last stored value (no repeated identical corrections)
    """
    import state_store as _ss
    last_live = None
    while True:
        time.sleep(60)
        try:
            if _transition_in_progress:
                last_live = None
                continue

            live      = get_current_split()
            stored    = _ss.get_current_fs()
            stored_fs = stored.get("active_fs") if stored.get("found") else None
            if stored_fs and stored_fs.lower() in ("none", "null", ""):
                stored_fs = None

            # Already consistent → nothing to do (the common case)
            if live == stored_fs:
                last_live = live
                continue

            # Require the drift to be stable across two checks before writing
            if live != last_live:
                log.debug(f"[state-sync] drift seen (InfluxDB='{stored_fs}' "
                          f"HypO='{live}') — waiting one cycle to confirm")
                last_live = live
                continue

            # Stable drift confirmed — correct it quietly (kind='sync')
            if live:
                log.info(f"[state-sync] Correcting InfluxDB '{stored_fs}' "
                         f"→ '{live}' (kind=sync, hidden from history)")
                _ss.set_current_fs(
                    live, triggered_by="state-sync",
                    reason=f"Background reconcile: was '{stored_fs}', now '{live}'",
                    kind="sync",
                )
            else:
                log.debug("[state-sync] HypO shows no active split — "
                          f"keeping InfluxDB record '{stored_fs}' for reference")
        except Exception as e:
            log.debug(f"[state-sync] Non-fatal: {e}")


_sync_thread = threading.Thread(target=_sync_state_store, daemon=True)
_sync_thread.start()


# ══════════════════════════════════════════════════════════════════════════════
#  HIGH-LEVEL TRANSITION — called by app.py for both operator + rApp intents
# ══════════════════════════════════════════════════════════════════════════════

def transition_split(target_fs: str, triggered_by: str = "operator",
                     reason: str = "", force: bool = False,
                     on_before_activate=None) -> tuple:
    """
    Make-before-break functional split transition via HypO.

    Flow (e.g. FS8 → FS2):
      1. Detect current split (live from HypO inventory)
      2. If current == target → NO_OP
      3. create_split_inactive(target) — create ALL target packages as
         INACTIVE services (requestedStartDate=null). No pods deploy yet.
      4. undeploy_split(current) — PATCH old services → terminated.
         Old pods are removed.
      5. activate_split(target) — PATCH new services → active, in deploy
         order (CU→DU, ptp→gnb). HypO helm-installs → new pods appear.
      6. Update InfluxDB state store.

    On failure after step 4 (old split already terminated): report the
    error, NO rollback — manual recovery.

    Protected by threading.Lock() — rejects concurrent transitions (HTTP 409).
    Same code path for operator + rApp intents (differentiated by triggered_by).
    """
    global _transition_in_progress

    if target_fs not in VALID_SPLITS:
        return False, {"error": f"Invalid target_split '{target_fs}'. "
                                f"Valid: {sorted(VALID_SPLITS)}"}

    if not _transition_lock.acquire(blocking=False):
        log.warning(f"Transition to '{target_fs}' rejected — already in progress")
        return False, {
            "error":               "Transition already in progress",
            "message":             "A transition is currently running. Retry in ~30s.",
            "retry_after_seconds": 30,
        }

    _transition_in_progress = True
    try:
        import state_store
        import time
        # ── Determine current split (live HypO inventory is ground truth) ──
        live_current = get_current_split()

        if force:
            current = live_current
        else:
            stored    = state_store.get_current_fs()
            stored_fs = stored.get("active_fs") if stored.get("found") else None
            if not stored_fs or stored_fs.lower() in ("none", "null", ""):
                stored_fs = None

            if live_current != stored_fs:
                log.warning(f"State mismatch: InfluxDB='{stored_fs}' vs "
                           f"HypO='{live_current}' — trusting live HypO state")
                if live_current:
                    state_store.set_current_fs(
                        live_current,
                        triggered_by="state-sync",
                        reason=f"Auto-corrected on transition: "
                               f"InfluxDB said '{stored_fs}', HypO shows '{live_current}'",
                        kind="sync",
                    )
            current = live_current

        if not current or current.lower() in ("none", "null", ""):
            current = None

        # ── NO-OP if already at target ──
        if current == target_fs and not force:
            return True, {
                "previous_split": current,
                "current_split":  current,
                "no_op":          True,
                "message":        f"Already running {target_fs} — no action taken",
            }

        log.info(f"═══ TRANSITION {current or 'none'} → {target_fs} "
                 f"(make-before-break) ═══")

        # ── STEP 1: Create target packages INACTIVE (no pods yet) ──
        log.info(f"[1/3] Creating {target_fs} services INACTIVE...")
        ok, result = create_split_inactive(target_fs)
        if not ok:
            return False, {
                "error":          f"INACTIVE creation of '{target_fs}' failed: "
                                  f"{result.get('error')}",
                "previous_split": current,
                "phase":          "create_inactive",
                "note":           "Old split still running — no changes made to it.",
            }
        created_services = result["services"]

        # ── STEP 2: Terminate the old split (if any) ──
        if current is not None:
            log.info(f"[2/3] Terminating old split {current}...")
            ok, msg = undeploy_split(current)
            if not ok:
                return False, {
                    "error":          f"Termination of old split '{current}' "
                                      f"failed: {msg}",
                    "previous_split": current,
                    "phase":          "terminate_old",
                    "note":           f"New {target_fs} services created INACTIVE "
                                      f"but not activated. Old split may be partial.",
                }
        else:
            log.info(f"[2/3] No current split to terminate — skipping")

        # ── STEP 2.5: Transport reconfiguration (between teardown and activate) ──
        # The old compute split is now terminated and the new one is created but
        # still INACTIVE. This is the window to reconfigure the transport network
        # so it matches the new split BEFORE the new compute pods come up.
        if on_before_activate is not None:
            try:
                log.info(f"[transport] Reconfiguring transport for "
                         f"{current or 'none'} → {target_fs} (pre-activation)")
                t_ok, t_info = on_before_activate(current, target_fs)
                if not t_ok:
                    # Transport failed, but per design we still ACTIVATE the new
                    # split — transport is non-fatal. Just log it and continue.
                    log.warning(f"[transport] Pre-activation transport failed "
                                f"(non-fatal, proceeding to activate): {t_info}")
                else:
                    log.info(f"[transport] Transport reconfigured for {target_fs}")
            except Exception as _te:
                # Even a hook exception is non-fatal — log and proceed to activate.
                log.exception("[transport] on_before_activate hook raised "
                              "(non-fatal, proceeding to activate)")

        # ── STEP 3: Activate the new split (pods deploy now) ──
        log.info(f"[3/3] Activating {target_fs}...")
        ok, msg = activate_split(target_fs, created_services)
        if not ok:
            return False, {
                "error":          f"Activation of '{target_fs}' failed: {msg}",
                "previous_split": current,
                "phase":          "activate_new",
                "warning":        "Old split terminated but new split not fully "
                                  "active — cluster in partial state, manual "
                                  "intervention required (NO automatic rollback).",
            }

        # ── STEP 4: Update InfluxDB ──
        state_store.set_current_fs(
            target_fs, triggered_by=triggered_by, reason=reason
        )

        log.info(f"═══ TRANSITION COMPLETE: {current or 'none'} → {target_fs} ═══")
        return True, {
            "previous_split": current,
            "current_split":  target_fs,
            "no_op":          False,
            "message":        msg,
        }

    finally:
        _transition_in_progress = False
        _transition_lock.release()