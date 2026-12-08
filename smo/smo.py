import os
import logging
from pathlib import Path
from flask import Flask, request, jsonify, send_from_directory
import os
from functools import wraps
import requests
from dotenv import load_dotenv
env_path = Path(__file__).resolve().parent.parent / ".env"
if env_path.exists():
    load_dotenv(dotenv_path=env_path, override=True)

from fs_interface import transition_split, is_transition_in_progress
import rapp_interface
import state_store
import urllib.request, urllib.parse

# Core tracking modules
from compute_interface import get_maestro_token, trigger_maestro_deployment
import transport_interface
from transport_interface import create_slice, delete_slice, get_all_slices, get_transport_summary, get_transport_intent, get_transport_slice_id


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(funcName)s - %(message)s'
)
log = logging.getLogger(__name__)

app = Flask(__name__)

# Fixed target parameters matching your dynamic config properties
TFS_HOST = os.getenv("TFS_HOST", "http://192.168.202.50:8085") 
TFS_USERNAME = os.getenv("TFS_USERNAME", "admin")
TFS_PASSWORD = os.getenv("TFS_PASSWORD", "admin")

# UBI descriptors folder (same as UBI_DESCRIPTORS_DIR used by ubi_tfs_interface)
UBI_DESCRIPTORS_DIR = os.getenv(
    "UBI_DESCRIPTORS_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ubi-tfs", "descriptors"))

# Per-FS P4 service descriptors — mirrors the L3 entries of the SERVICES
# array in each ubi-tfs/descriptors/fsX-descriptors-apply-service.sh script
# exactly: the (service name, JSON file) pairs that script PUTs to the TFS
# NBI when deploying that split's transport. This is the REAL request sent
# to the TFS controller, not an illustrative model.
# (INT/telemetry services are deliberately excluded — L3 forwarding only.)
FS_P4_DESCRIPTORS = {
    "fs8": [
        ("fs8-p4-service-l3-backhaul",   "fs8-service-p4-l3-nbi.json"),
    ],
    "fs2": [
        ("fs2-p4-service-l3-midhaul",    "fs2-service-p4-l3-nbi-mh.json"),
        ("fs2-p4-service-l3-backhaul",   "fs2-service-p4-l3-nbi-bh.json"),
    ],
    "fs72": [
        ("fs7.2-p4-service-l3-backhaul",  "fs72-service-p4-l3-nbi.json"),
    ],
}
# Matches CONTEXT="admin" in ubi-tfs/descriptors/common.sh
UBI_TFS_CONTEXT = "admin"


# Which package(s) to SHOW in the Compute tab per split.
# (FS8/FS72 show only the gNB order; FS2 shows CU + DU.)
COMPUTE_TAB_RELEASES = {
    "fs8":  ["ocudu-gnb-fs8"],
    "fs2":  ["ocudu-cu", "ocudu-du-fs2"],
    "fs72": ["ocudu-gnb-fs72"],
}

# Friendly per-split summary for the Compute tab header.
COMPUTE_TAB_SUMMARY = {
    "fs8":  {"role": "Monolithic gNB",
             "description": "Single monolithic gNB deployed as one Helm release."},
    "fs2":  {"role": "CU + DU split",
             "description": "CU/DU functional split — two Helm releases (CU and DU)."},
    "fs72": {"role": "gNB + Open Fronthaul (7.2x)",
             "description": "gNB with 7.2x Open Fronthaul; the gNB service order is shown."},
}


def _load_p4_descriptors(fs: str) -> list:
    """Read the exact JSON payload(s) PUT to the TFS NBI for this split's
    transport, as defined by the partner's fsX-descriptors-apply-service.sh
    script (FS_P4_DESCRIPTORS mirrors that script's SERVICES array).
    Returns the real request(s) actually sent — not an illustrative model.
    Non-fatal on missing/unreadable files."""
    import json as _json
    out = []
    for service_name, fname in FS_P4_DESCRIPTORS.get(fs, []):
        fpath = os.path.join(UBI_DESCRIPTORS_DIR, fname)
        try:
            with open(fpath, "r") as f:
                payload = _json.load(f)
        except Exception as e:
            payload = {"_error": f"Could not read {fname}: {e}"}
        out.append({
            "service_name": service_name,
            "method":       "PUT",
            "endpoint":     f"/tfs-api/context/{UBI_TFS_CONTEXT}/service/{service_name}",
            "file":         fname,
            "payload":      payload,
        })
    return out


# NBI Security Gateway Profiles
SMO_NBI_USER = os.getenv("SMO_NBI_USER", "smo_admin")
SMO_NBI_PASS = os.getenv("SMO_NBI_PASS", "smo_password")

def check_auth(username, password):
    return username == SMO_NBI_USER and password == SMO_NBI_PASS

def requires_auth(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        auth = request.authorization
        if not auth or not check_auth(auth.username, auth.password):
            log.warning("Unauthorized access blocked on secured NBI route.")
            return jsonify({"error": "Unauthorized Access", "message": "Invalid NBI credentials"}), 401
        return f(*args, **kwargs)
    return decorated


@app.route("/api/intents/slice", methods=["GET"])
@requires_auth
def list_ietf_slices():
    """
    NEW ENDPOINT: Contacts downstream TFS to poll and return all active slice definitions.
    """
    try:
        log.info("Processing authenticated request to retrieve all running slices.")
        tfs_response, status_code = get_all_slices(TFS_HOST, TFS_USERNAME, TFS_PASSWORD)
        
        if status_code not in [200, 201, 202, 204]:
            log.error(f"Downstream slice inventory extraction failed with status: {status_code}")
            return jsonify({
                "error": "Failed to pull slices from TFS controller",
                "details": tfs_response
            }), status_code
            
        return jsonify({
            "status": "SUCCESSFUL",
            "data": tfs_response
        }), 200
    except Exception as e:
        log.exception("Unexpected error raised while querying slice repository catalog")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500


@app.route("/api/intents/slice", methods=["POST"])
@requires_auth
def create_ietf_slice():
    try:
        data = request.json
        log.info("Processing southbound slice provisioning profile context.")
        
        tfs_response, status_code = create_slice(TFS_HOST, TFS_USERNAME, TFS_PASSWORD, data)
        
        if status_code not in [200, 201, 202, 204]:
            # This will expose the real reason why TFS returned a 500
            log.error(f"TFS rejected slice creation. Status: {status_code}, Body: {tfs_response}")
            return jsonify({
                "error": "Transport slice creation rejected by TFS controller",
                "details": tfs_response
            }), 500
            
        return jsonify({
            "status": "ACKNOWLEDGED",
            "intentId": data.get("metadata", {}).get("sliceId", "unknown"),
            "message": "Slice created successfully"
        }), 200
    except Exception as e:
        log.exception("Unexpected error occurred inside creation handler.")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500


@app.route("/api/intents/slice/<slice_id>", methods=["DELETE"])
@requires_auth
def delete_ietf_slice(slice_id):
    try:
        log.info(f"Processing authenticated slice deletion target profile for ID: {slice_id}")
        tfs_response, status_code = delete_slice(TFS_HOST, TFS_USERNAME, TFS_PASSWORD, slice_id)
        
        if status_code not in [200, 201, 202, 204]:
            log.error(f"TFS slice delete failed. Status: {status_code}, Body: {tfs_response}")
            return jsonify({
                "error": "Transport slice deletion failed downstream",
                "details": tfs_response
            }), 500
            
        return jsonify({
            "status": "ACKNOWLEDGED",
            "intentId": slice_id,
            "message": "Slice deleted successfully"
        }), 200
    except Exception as e:
        log.exception("Unexpected error raised during profile teardown sequence")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500

@app.route("/api/transport/config/<fs>", methods=["GET"])
@requires_auth
def get_transport_config(fs):
    """Return the representative transport config for a functional split:
    summary + full IETF intent + the P4 descriptors TFS translates it into.
    For the UI split-screen popup and Transport tab."""
    try:
        summary = transport_interface.get_transport_summary(fs)
        intent  = transport_interface.get_transport_intent(fs)
        if not summary:
            return jsonify({"error": f"No transport config for '{fs}'"}), 404
        full = transport_interface.build_slice_payload(intent) if intent else None
        return jsonify({
            "status": "SUCCESSFUL",
            "fs": fs,
            "slice_id": transport_interface.get_transport_slice_id(fs),
            "summary": summary,
            "ietf_payload": full,
            "p4_descriptors": _load_p4_descriptors(fs),
        }), 200
    except Exception as e:
        log.exception("Error building transport config")
        return jsonify({"error": str(e)}), 500
 
 
@app.route("/api/transport/current", methods=["GET"])
@requires_auth
def get_current_transport():
    """Transport config for the CURRENTLY active functional split."""
    try:
        import state_store
        cur = state_store.get_current_fs()
        fs  = cur.get("active_fs")
        if not fs:
            return jsonify({"status": "SUCCESSFUL", "fs": None, "summary": None}), 200
        summary = transport_interface.get_transport_summary(fs)
        return jsonify({
            "status": "SUCCESSFUL",
            "fs": fs,
            "slice_id": transport_interface.get_transport_slice_id(fs),
            "summary": summary,
        }), 200
    except Exception as e:
        log.exception("Error fetching current transport")
        return jsonify({"error": str(e)}), 500


@app.route("/api/compute/config/<fs>", methods=["GET"])
@requires_auth
def get_compute_config(fs):
    """Return the TMF641 service order(s) the SMO sends to HypO for a
    functional split, for the Compute tab. Static per split (built from
    FS_PACKAGES via build_fs_payload) — the real orders the SMO sends,
    filtered to the packages we want to display."""
    try:
        import fs_interface
        if fs not in fs_interface.FS_PACKAGES:
            return jsonify({"error": f"Unknown split '{fs}'"}), 404

        wanted = COMPUTE_TAB_RELEASES.get(fs, [])
        orders = []
        for pkg in fs_interface.FS_PACKAGES[fs]:
            if pkg["release"] not in wanted:
                continue
            payload = fs_interface.build_fs_payload(pkg, action="add")
            orders.append({
                "release":   pkg["release"],
                "spec_name": pkg.get("spec_name", pkg["release"]),
                "chart":     pkg.get("chart_name", ""),
                "version":   pkg.get("version", ""),
                "order":     payload,
            })

        return jsonify({
            "status":  "SUCCESSFUL",
            "fs":      fs,
            "summary": COMPUTE_TAB_SUMMARY.get(fs, {}),
            "cluster": "RAN (Kubernetes)",
            "orders":  orders,
        }), 200
    except Exception as e:
        log.exception("Error building compute config")
        return jsonify({"error": str(e)}), 500

# =============================================================================
# WIRE TRANSPORT INTO THE FS FLOW
# =============================================================================
# After a successful transition (operator OR rApp), also handle transport.
# Add this helper and call it from BOTH set_functional_split_operator() and
# the rApp intent handler, right after transition_split(...) returns success.
 
def _handle_transport_transition(previous_fs, target_fs):
    """
    Best-effort transport handling alongside a compute FS transition:
      - delete the old split's transport slice (if any)
      - create the new split's transport slice
      - record the transport state in InfluxDB
    Non-fatal: transport errors are logged but do NOT fail the FS transition.
    """
    import state_store
    try:
        # Tear down old transport slice
        if previous_fs and previous_fs != target_fs:
            transport_interface.undeploy_transport_for_fs(
                TFS_HOST, TFS_USERNAME, TFS_PASSWORD, previous_fs)
 
        # Provision new transport slice
        ok, result = transport_interface.deploy_transport_for_fs(
            TFS_HOST, TFS_USERNAME, TFS_PASSWORD, target_fs)
 
        # Record transport state for the UI
        summary = transport_interface.get_transport_summary(target_fs) or {}
        state_store.set_transport_state(
            fs=target_fs,
            slice_id=transport_interface.get_transport_slice_id(target_fs) or "",
            provisioned=bool(result.get("provisioned")),
            role=summary.get("role", ""),
            segment=summary.get("segment", ""),
        )
        return ok, result
    except Exception as e:
        log.exception("Transport handling failed (non-fatal)")
        return False, {"error": str(e)}


# ─────────────────────────────────────────────────────────────────────────────
#  FUNCTIONAL SPLIT — OPERATOR INTENT  (full payload: target_split + reason)
# ─────────────────────────────────────────────────────────────────────────────
 
@app.route("/api/intents/functional-split", methods=["POST"])
@requires_auth
def set_functional_split_operator():
    """
    OPERATOR-facing intent to change the active functional split.
 
    Body:
        {
          "target_split": "fs8" | "fs2" | "fs72",
          "reason": "<free text>"
        }
    """
    ## reject manual deploys while automation owns the split
    import state_store
    if state_store.get_active_rapp():
        return jsonify({
            "error": "Automation active — an rApp currently controls the "
                    "functional split. Delete the rApp to deploy manually.",
            "mode": "automated",
        }), 409

    try:
        data = request.json or {}
        target = data.get("target_split")
        reason = data.get("reason", "manual operator request")
 
        log.info(f"[OPERATOR] Functional split intent received: "
                 f"target={target} reason='{reason}'")
 
        if target not in ("fs8", "fs2", "fs72"):
            return jsonify({
                "error": "Invalid target_split",
                "valid_values": ["fs8", "fs2", "fs72"]
            }), 400
 
        # ok, details = transition_split(target, triggered_by="operator", reason=reason)
        ok, details = transition_split(
            target, triggered_by="operator", reason=reason,
            on_before_activate=_handle_transport_transition)
 
        if not ok:
            if "already in progress" in details.get("error", "").lower():
                log.warning("Transition rejected — already in progress")
                return jsonify({
                    "error": "Transition already in progress",
                    "details": details,
                    "retry_after_seconds": 30,
                }), 409
            log.error(f"[OPERATOR] Functional split transition FAILED: {details}")
            return jsonify({
                "error": "Functional split transition failed",
                "details": details
            }), 500
 
        status = "NO_OP" if details.get("no_op") else "ACKNOWLEDGED"
        log.info(f"[OPERATOR] Functional split transition {status}: "
                 f"{details.get('previous_split')} → {details.get('current_split')}")

        return jsonify({
            "status": status,
            "previous_split": details.get("previous_split"),
            "current_split": details.get("current_split"),
            "reason": reason,
            "triggered_by": "operator",
            "message": details.get("message", "")
        }), 200
 
    except Exception as e:
        log.exception("Unexpected error while processing operator functional-split intent")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500
 
 
# ─────────────────────────────────────────────────────────────────────────────
#  FUNCTIONAL SPLIT — rApp INTENT  (minimal payload: just the fs)
# ─────────────────────────────────────────────────────────────────────────────
 
@app.route("/api/intents/rapp/functional-split", methods=["POST"])
@requires_auth
def set_functional_split_rapp():
    """
    rApp-facing intent — structurally distinct from the operator intent.
    Minimal payload, no 'reason' field required (kept optional for demo
    logging only, per design decision).
 
    Body:
        {
          "fs": "fs8" | "fs2" | "fs72",
          "reason": "<optional free text, e.g. 'power=48.2W exceeded threshold'>"
        }
    """
    try:
        data = request.json or {}
        target = data.get("fs")
        reason = data.get("reason", "")
 
        log.info(f"[RAPP] Functional split intent received: fs={target} "
                 f"reason='{reason}'")
 
        if target not in ("fs8", "fs2", "fs72"):
            return jsonify({
                "error": "Invalid fs",
                "valid_values": ["fs8", "fs2", "fs72"]
            }), 400
 
        # ok, details = transition_split(target, triggered_by="energy-aware-rapp",
        #                                reason=reason)
        ok, details = transition_split(
            target, triggered_by="energy-aware-rapp", reason=reason,
            on_before_activate=_handle_transport_transition)
 
        if not ok:
            if "already in progress" in details.get("error", "").lower():
                log.warning("Transition rejected — already in progress")
                return jsonify({
                    "error": "Transition already in progress",
                    "details": details,
                    "retry_after_seconds": 30,
                }), 409
            log.error(f"[RAPP] Functional split transition FAILED: {details}")
            return jsonify({
                "error": "Functional split transition failed",
                "details": details
            }), 500
 
        status = "NO_OP" if details.get("no_op") else "ACKNOWLEDGED"
        log.info(f"[RAPP] Functional split transition {status}: "
                 f"{details.get('previous_split')} → {details.get('current_split')}")
        
 
        return jsonify({
            "status": status,
            "previous_split": details.get("previous_split"),
            "current_split": details.get("current_split"),
            "triggered_by": "energy-aware-rapp",
        }), 200
 
    except Exception as e:
        log.exception("Unexpected error while processing rApp functional-split intent")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500
 
 
# ─────────────────────────────────────────────────────────────────────────────
#  FUNCTIONAL SPLIT — GET current state (queries InfluxDB)
# ─────────────────────────────────────────────────────────────────────────────
 
@app.route("/api/intents/functional-split", methods=["GET"])
@requires_auth
def get_functional_split():
    """
    Returns the currently deployed functional split, as recorded in the
    InfluxDB state store (NOT a live helm/kubectl query — this is the
    fast path used by both operators and the rApp's polling loop).
    """
    try:
        result = state_store.get_current_fs()
        if not result.get("found"):
            return jsonify({
                "status": "UNKNOWN",
                "active_fs": None,
                "message": "No functional split has been deployed yet via the SMO"
            }), 200
 
        return jsonify({
            "status": "SUCCESSFUL",
            "active_fs": result["active_fs"],
            "triggered_by": result.get("triggered_by", ""),
            "reason": result.get("reason", ""),
            "updated_at": result.get("updated_at", ""),
        }), 200
    except Exception as e:
        log.exception("Unexpected error while querying current functional split")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500
 
 
# ─────────────────────────────────────────────────────────────────────────────
#  rApp LIFECYCLE — creation
# ─────────────────────────────────────────────────────────────────────────────
 
@app.route("/api/intents/rapp", methods=["POST"])
@requires_auth
def create_rapp_intent():
    """
    Create OR update an rApp.
      - If no rApp is currently running → create (deploy a new rApp).
      - If an rApp of this type is already running → update it in place
        (PATCH its Helm config; HypO re-applies, pod rolls with new values).
    This makes the UI "Deploy" button also serve as "re-tune / update".
    """
    try:
        intent = request.json or {}
        log.info(f"rApp intent received: {intent}")
 
        # Is there already an active rApp? If so, update in place.
        existing = rapp_interface.find_active_rapp_service()
        if existing:
            log.info(f"Active rApp found (id={existing.get('id')}) — "
                     f"updating in place via PATCH")
            body, status = rapp_interface.update_rapp(intent)
            return jsonify(body), status
 
        # Otherwise, create a new rApp.
        body, status = rapp_interface.create_rapp(intent)
        return jsonify(body), status
 
    except Exception as e:
        log.exception("Error processing rApp intent")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500

# ─────────────────────────────────────────────────────────────────────────────
#  rApp-list via HypO 
# ─────────────────────────────────────────────────────────────────────────────
 
@app.route("/api/rapps/available", methods=["GET"])
@requires_auth
def get_available_rapps_route():
    """
    Return the rApps available for deployment — HypO service specs that are
    present in the SMO's curated rApp catalog, enriched with friendly names,
    descriptions, and the tunable field schema the UI popup renders.
    """
    try:
        rapps, status = rapp_interface.get_available_rapps()
        if status != 200:
            return jsonify({
                "error": "Could not fetch rApp catalog from HypO",
                "rapps": [],
            }), status
        return jsonify({"status": "SUCCESSFUL", "rapps": rapps}), 200
    except Exception as e:
        log.exception("Error fetching available rApps")
        return jsonify({"error": str(e), "rapps": []}), 500
 
 
# ─────────────────────────────────────────────────────────────────────────────
#  rApp LIFECYCLE — deletion
# ─────────────────────────────────────────────────────────────────────────────
 
@app.route("/api/intents/rapp/<rapp_id>", methods=["DELETE"])
@requires_auth
def delete_rapp_intent(rapp_id):
    """High-level NBI intent to delete/stop an rApp instance."""
    try:
        log.info(f"rApp deletion intent received: rapp_id={rapp_id}")
        body, status_code = rapp_interface.delete_rapp(rapp_id)
 
        if status_code not in (200, 201, 202, 204):
            log.warning(f"rApp deletion failed: {body}")
            return jsonify(body), status_code
 
        log.info(f"rApp deleted: rapp_id={rapp_id}")
        return jsonify(body), status_code
 
    except Exception as e:
        log.exception("Unexpected error while processing rApp deletion intent")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500
 
 
# ─────────────────────────────────────────────────────────────────────────────
#  rApp LIFECYCLE — status of a specific instance
# ─────────────────────────────────────────────────────────────────────────────
 
@app.route("/api/intents/rapp/<rapp_id>", methods=["GET"])
@requires_auth
def get_rapp_intent(rapp_id):
    """Returns the current status of a specific rApp instance."""
    try:
        body, status_code = rapp_interface.get_rapp(rapp_id)
        return jsonify(body), status_code
    except Exception as e:
        log.exception("Unexpected error while querying rApp status")
        return jsonify({"error": "Internal server error", "details": str(e)}), 500

# ─────────────────────────────────────────────────────────────────────────────
#  influxDB LIFECYCLE — clean the database
# ─────────────────────────────────────────────────────────────────────────────

@app.route("/api/admin/state/reset", methods=["DELETE"])
@requires_auth
def reset_state_store():
    """Clear all SMO state from InfluxDB. For testing/demo resets only."""
    try:
        ok = state_store.clear_all()
        if ok:
            return jsonify({"status": "ACKNOWLEDGED", "message": "State store cleared"}), 200
        return jsonify({"error": "Failed to clear state store"}), 500
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/intents/functional-split/status", methods=["GET"])
@requires_auth
def get_transition_status():
    """Returns whether a functional split transition is currently running."""
    return jsonify({
        "transition_in_progress": is_transition_in_progress(),
        "message": "A transition is currently running — retry later"
                   if is_transition_in_progress() else "No transition in progress"
    }), 200



@app.route("/")
def serve_ui():
    """Serve the SMO operator dashboard."""
    ui_dir = os.path.join(os.path.dirname(__file__), "ui")
    return send_from_directory(ui_dir, "smo_ui.html")
 
 
# ── Transition history (reads last 50 fs_state points from InfluxDB) ──────────
@app.route("/api/intents/functional-split/history", methods=["GET"])
@requires_auth
def get_fs_history():
    """
    Returns the last N REAL transitions (sync corrections excluded) plus
    a today's-transition count computed from actual split changes.
    """
    try:
        import state_store
        entries = state_store.get_fs_history(limit=50)
        count   = state_store.count_transitions_today()
        return jsonify({
            "status": "SUCCESSFUL",
            "entries": entries,
            "transitions_today": count,
        }), 200
    except Exception as e:
        log.exception("Error fetching FS history")
        return jsonify({"error": str(e), "entries": [], "transitions_today": 0}), 500
 
 
# ── 2. NEW: rApp-active check — drives the UI mode indicator + hard lock ──
#    Returns whether an rApp is currently active (status CREATED, not DELETED).
 
@app.route("/api/intents/rapp/active", methods=["GET"])
@requires_auth
def get_rapp_active():
    """
    Report whether automation (an rApp) is currently active.
 
    UI uses this to:
      - show Mode: Automated (rApp) vs Manual
      - hard-lock the operator FS deploy buttons when automated
    """
    try:
        import state_store
        # get_active_rapp() returns the most recent rApp whose status is CREATED,
        # or None. Implemented in state_store (see snippet below). If you already
        # track a single rApp, adapt accordingly.
        active = state_store.get_active_rapp()
        if active:
            return jsonify({
                "active": True,
                "rapp_id":   active.get("rapp_id", ""),
                "rapp_type": active.get("rapp_type", "energy-aware-fs-rapp"),
                "since":     active.get("updated_at", ""),
            }), 200
        return jsonify({"active": False}), 200
    except Exception as e:
        log.exception("Error checking rApp active state")
        return jsonify({"active": False, "error": str(e)}), 200


@app.route("/api/metrics/power", methods=["GET"])
@requires_auth
def get_power_metrics():
    """
    Live power estimate for the single active functional split.
    Only one FS runs at a time, so each split is charged the full idle
    of every node it occupies, plus the dynamic CPU term of its pods:
        P_pod   = cpu_cores * DYN_COEFF
        P_split = sum(P_pod for pods in split) + sum(node_idle for nodes occupied)
    """
    import urllib.request, urllib.parse, json as _json

    PROM_URL   = os.getenv("PROM_URL", "http://192.168.5.216:9090")
    DYN_COEFF  = 4.375   # W per CPU core
    NODE_IDLE  = {"ran1": 13.125, "ran2": 10.500}  # W, full idle per node

    # Pod substring -> (fs, node). Order matters: more specific first.
    POD_MAP = [
        ("ocudu-gnb-fs72", "fs72", "ran2"),
        ("ocudu-gnb-fs8",  "fs8",  "ran1"),
        ("ocudu-du-fs2",   "fs2",  "ran1"),
        ("ocudu-cu",       "fs2",  "ran2"),
        ("ptp-client",     "fs72", "ran1"),
        ("ptp-master",     "fs72", "ran2"),
    ]
    # Pods that exist but must NOT count toward any split's energy
    EXCLUDE = ["ru-emulator", "proto-ru", "energy-aware-fs-rapp"]

    try:
        expr   = ('sum by (pod)(rate('
                  'container_cpu_usage_seconds_total{'
                  'container!="",container!="POD"}[5m]))')
        params = urllib.parse.urlencode({"query": expr})
        with urllib.request.urlopen(
            f"{PROM_URL}/api/v1/query?{params}", timeout=8
        ) as r:
            data = _json.loads(r.read())

        results = data.get("data", {}).get("result", [])

        pod_data = {}
        for res in results:
            pod = res["metric"].get("pod", "")
            cpu = float(res["value"][1]) if res.get("value") else 0.0
            pod_lower = pod.lower()

            if any(e in pod_lower for e in EXCLUDE):
                continue

            fs = node = None
            for pattern, pfs, pnode in POD_MAP:
                if pattern in pod_lower:
                    fs, node = pfs, pnode
                    break
            if not fs:
                continue

            pod_data[pod] = {"fs": fs, "node": node, "cpu_cores": round(cpu, 4)}

        # Dynamic term per pod
        for info in pod_data.values():
            info["power_w"] = round(info["cpu_cores"] * DYN_COEFF, 3)

        fs_power = {"fs8": 0.0, "fs2": 0.0, "fs72": 0.0}
        fs_seen  = {"fs8": False, "fs2": False, "fs72": False}
        fs_nodes = {"fs8": set(), "fs2": set(), "fs72": set()}

        # Sum dynamic per split; track which nodes each split occupies
        for info in pod_data.values():
            fs = info["fs"]
            if fs not in fs_power:
                continue
            fs_power[fs] += info["power_w"]
            fs_seen[fs]   = True
            fs_nodes[fs].add(info["node"])

        # Add full idle for each node the split actually occupies
        for fs in fs_power:
            if fs_seen[fs]:
                fs_power[fs] += sum(NODE_IDLE[n] for n in fs_nodes[fs])

        active_fs = state_store.get_current_fs().get("active_fs")

        return jsonify({
            "status": "SUCCESSFUL",
            "active_fs": active_fs,
            "power_w": {
                fs: round(w, 2) if fs_seen[fs] else None
                for fs, w in fs_power.items()
            },
            "active_power_w": round(fs_power.get(active_fs, 0), 2)
                if active_fs and fs_seen.get(active_fs) else None,
            "pods": pod_data,
        }), 200

    except Exception as e:
        log.exception("Error fetching power metrics")
        return jsonify({"error": str(e), "active_power_w": None}), 500

@app.route("/api/health", methods=["GET"])
def health_check():
    return jsonify({"status": "ACKNOWLEDGED", "message": "SMO Core Engine Health check OK"}), 200


if __name__ == "__main__":
    # threaded=True is required: transition_split() blocks the request thread
    # for 30-60+s (fs2<->fs72 especially, 4 sequential package polls). Without
    # it, the single-threaded dev server can't serve the UI's status polls
    # while a transition is running, so the "Transitioning..." elapsed timer
    # freezes mid-count even though the spinner (pure CSS) keeps animating.
    app.run(host="0.0.0.0", port=8080, threaded=True)