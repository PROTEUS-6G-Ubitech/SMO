"""
ubi_tfs_interface.py
────────────────────────────────────────────────────────────────────────────
Integration with the UBI TFS controller (ETSI TeraFlowSDN, P4/BMv2 backend)
at http://192.168.5.137.

COMPLETELY SEPARATE from the existing E2E controller path
(build_slice_payload / create_slice in transport_interface.py). The E2E
controller at 192.168.202.50 is untouched. A flag (TFS_CONTROLLER=e2e|ubi)
selects which controller the SMO drives — see deploy_transport_for_fs()
routing in transport_interface.py.

── PHASE 1 (this module): drive the partner's descriptor SCRIPTS ─────────────
The partner ships a tested descriptor/script bundle for each functional split:
    fsX-descriptors-apply-topo.sh      (context, topologies, devices, links)
    fsX-descriptors-apply-service.sh   (PUT INT + L3 services)
    fsX-descriptors-undeploy-service.sh
    undeploy-topo.sh
These scripts talk to TFS over HTTP (HOST=http://192.168.5.137 in common.sh),
so they do NOT need to run on the TFS VM — they can run anywhere that can
reach 192.168.5.137. We therefore run them LOCALLY on the SMO node after
copying the descriptors/ folder there (simplest, no SSH/password), OR over
SSH to the TFS VM if UBI_TFS_EXEC=ssh.

Per-FS transition (sequential, undeploy-old-then-deploy-new):
    undeploy old:  fs{OLD}-undeploy-service.sh ; undeploy-topo.sh
    deploy new:    fs{NEW}-apply-topo.sh ; fs{NEW}-apply-service.sh

── PHASE 2 (later): native Python TFS API calls ─────────────────────────────
Replace script execution with direct requests to the TFS REST NBI:
    PUT    /tfs-api/context/admin/service/{name}   (create service)
    DELETE /tfs-api/context/admin/service/{name}   (delete service)
    POST   /tfs-api/contexts | /devices | /links   (topology)
The endpoints + payloads are already known (see partner descriptors). This is
scaffolded at the bottom (build_ubi_service_* helpers) but NOT used in Phase 1.
────────────────────────────────────────────────────────────────────────────
"""

import logging
import os
import subprocess

log = logging.getLogger(__name__)

# ── UBI TFS config (from .env) ────────────────────────────────────────────────
UBI_TFS_HOST     = os.getenv("UBI_TFS_HOST", "http://192.168.5.137")
UBI_TFS_USERNAME = os.getenv("UBI_TFS_USERNAME", "admin")
UBI_TFS_PASSWORD = os.getenv("UBI_TFS_PASSWORD", "admin")

# Where the partner's descriptor scripts live, as seen by the SMO.
# PHASE 1 default: a local copy on the SMO node.
UBI_DESCRIPTORS_DIR = os.getenv(
    "UBI_DESCRIPTORS_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ubi-tfs", "descriptors"))

# Execution mode: "local" (run scripts on the SMO node — they reach TFS over
# HTTP) or "ssh" (run them on the TFS VM over SSH).
UBI_TFS_EXEC = os.getenv("UBI_TFS_EXEC", "local").strip().lower()

# SSH settings (only used when UBI_TFS_EXEC=ssh). Password SSH needs sshpass.
UBI_SSH_HOST = os.getenv("UBI_SSH_HOST", "192.168.5.137")
UBI_SSH_USER = os.getenv("UBI_SSH_USER", "ubuntu")
UBI_SSH_PASS = os.getenv("UBI_SSH_PASS", "")
UBI_SSH_DESCRIPTORS_DIR = os.getenv(
    "UBI_SSH_DESCRIPTORS_DIR",
    "/home/ubuntu/tfs-ctrl/src/tests/p4-oran-cnsm26/descriptors")

# Per-command timeout (topology + P4 provisioning can take a while)
UBI_SCRIPT_TIMEOUT_S = int(os.getenv("UBI_SCRIPT_TIMEOUT_S", "180"))


# ── Per-FS script sets (mirror the partner's naming) ──────────────────────────
# Each FS maps to the scripts that deploy / undeploy it. Deploy = topo + service;
# undeploy = service + topo (reverse). Script names follow the partner's bundle.
FS_SCRIPTS = {
    "fs8": {
        "deploy":   ["fs8-descriptors-apply-topo.sh",
                     "fs8-descriptors-apply-service.sh"],
        "undeploy": ["fs8-descriptors-undeploy-service.sh",
                     "undeploy-topo.sh"],
    },
    "fs2": {
        "deploy":   ["fs2-descriptors-apply-topo.sh",
                     "fs2-descriptors-apply-service.sh"],
        "undeploy": ["fs2-descriptors-undeploy-service.sh",
                     "undeploy-topo.sh"],
    },
    "fs72": {
        "deploy":   ["fs72-descriptors-apply-topo.sh",
                     "fs72-descriptors-apply-service.sh"],
        "undeploy": ["fs72-descriptors-undeploy-service.sh",
                     "undeploy-topo.sh"],
    },
}


def _run_script(script_name: str) -> tuple:
    """
    Run one descriptor script, locally or over SSH per UBI_TFS_EXEC.
    Returns (ok: bool, output: str).
    """
    if UBI_TFS_EXEC == "ssh":
        remote = f"cd {UBI_SSH_DESCRIPTORS_DIR} && bash {script_name}"
        if UBI_SSH_PASS:
            cmd = ["sshpass", "-p", UBI_SSH_PASS, "ssh",
                   "-o", "StrictHostKeyChecking=no",
                   f"{UBI_SSH_USER}@{UBI_SSH_HOST}", remote]
        else:
            cmd = ["ssh", "-o", "StrictHostKeyChecking=no",
                   f"{UBI_SSH_USER}@{UBI_SSH_HOST}", remote]
        run_desc = f"ssh {UBI_SSH_HOST}: {script_name}"
    else:
        script_path = os.path.join(UBI_DESCRIPTORS_DIR, script_name)
        if not os.path.isfile(script_path):
            return False, f"script not found: {script_path}"
        cmd = ["bash", script_name]
        run_desc = f"local: {script_name}"

    try:
        log.info(f"[UBI-TFS] running {run_desc}")
        result = subprocess.run(
            cmd,
            cwd=(UBI_DESCRIPTORS_DIR if UBI_TFS_EXEC != "ssh" else None),
            capture_output=True, text=True, timeout=UBI_SCRIPT_TIMEOUT_S,
        )
        out = (result.stdout or "") + (result.stderr or "")
        if result.returncode == 0:
            log.info(f"[UBI-TFS] {script_name} OK")
            return True, out
        log.error(f"[UBI-TFS] {script_name} FAILED rc={result.returncode}\n{out}")
        return False, out
    except subprocess.TimeoutExpired:
        log.error(f"[UBI-TFS] {script_name} timed out after {UBI_SCRIPT_TIMEOUT_S}s")
        return False, "timeout"
    except FileNotFoundError as e:
        # e.g. sshpass or ssh not installed
        log.error(f"[UBI-TFS] exec tool missing: {e}")
        return False, str(e)
    except Exception as e:
        log.error(f"[UBI-TFS] {script_name} error: {e}")
        return False, str(e)


def _run_scripts(script_list: list) -> tuple:
    """Run a list of scripts sequentially; stop on first failure."""
    outputs = []
    for s in script_list:
        ok, out = _run_script(s)
        outputs.append({"script": s, "ok": ok, "output": out[-500:]})
        if not ok:
            return False, outputs
    return True, outputs


# ══════════════════════════════════════════════════════════════════════════════
#  PUBLIC API — called by transport_interface.deploy/undeploy routing
# ══════════════════════════════════════════════════════════════════════════════
def deploy_ubi_transport(fs: str) -> tuple:
    """
    Deploy the transport for functional split `fs` on the UBI TFS controller:
    apply topology + services (via the partner's scripts).
    Returns (ok: bool, result: dict).
    """
    scripts = FS_SCRIPTS.get(fs)
    if not scripts:
        return False, {"error": f"No UBI scripts defined for '{fs}'"}
    ok, outputs = _run_scripts(scripts["deploy"])
    return ok, {"fs": fs, "action": "deploy", "controller": "ubi",
                "provisioned": ok, "steps": outputs}


def undeploy_ubi_transport(fs: str) -> tuple:
    """
    Undeploy the transport for functional split `fs` on the UBI TFS controller:
    remove services + topology (via the partner's scripts).
    Returns (ok: bool, result: dict).
    """
    scripts = FS_SCRIPTS.get(fs)
    if not scripts:
        return True, {"message": f"No UBI scripts for '{fs}' — nothing to undeploy"}
    ok, outputs = _run_scripts(scripts["undeploy"])
    return ok, {"fs": fs, "action": "undeploy", "controller": "ubi",
                "deleted": ok, "steps": outputs}


# ══════════════════════════════════════════════════════════════════════════════
#  PHASE 2 SCAFFOLD — native TFS REST API (NOT used in Phase 1)
# ──────────────────────────────────────────────────────────────────────────────
#  When ready to drop the shell scripts, use these against the real TFS NBI.
#  Endpoints/payloads are confirmed from the partner descriptors:
#    PUT    /tfs-api/context/admin/service/{name}   body = service JSON
#    DELETE /tfs-api/context/admin/service/{name}
#    POST   /tfs-api/contexts | /context/admin/topologies | /devices | /links
#  The service JSON files (fsX-service-p4-*-nbi.json) are sent AS-IS.
# ══════════════════════════════════════════════════════════════════════════════
def _tfs_url(path: str) -> str:
    return f"{UBI_TFS_HOST.rstrip('/')}{path}"


def put_ubi_service(service_name: str, service_json: dict) -> tuple:
    """PHASE 2: PUT a single service descriptor to TFS. Returns (dict|text, status)."""
    import requests
    from requests.auth import HTTPBasicAuth
    url = _tfs_url(f"/tfs-api/context/admin/service/{service_name}")
    try:
        r = requests.put(url, json=service_json,
                         auth=HTTPBasicAuth(UBI_TFS_USERNAME, UBI_TFS_PASSWORD),
                         headers={"Content-Type": "application/json"},
                         timeout=30, verify=False)
        try:    return r.json(), r.status_code
        except Exception: return r.text, r.status_code
    except Exception as e:
        return str(e), 500


def delete_ubi_service(service_name: str) -> tuple:
    """PHASE 2: DELETE a service from TFS. Returns (dict|text, status)."""
    import requests
    from requests.auth import HTTPBasicAuth
    url = _tfs_url(f"/tfs-api/context/admin/service/{service_name}")
    try:
        r = requests.delete(url,
                            auth=HTTPBasicAuth(UBI_TFS_USERNAME, UBI_TFS_PASSWORD),
                            timeout=30, verify=False)
        try:    return r.json(), r.status_code
        except Exception: return r.text, r.status_code
    except Exception as e:
        return str(e), 500