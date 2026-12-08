import json
import logging
import requests
from flask import jsonify
from requests.auth import HTTPBasicAuth

log = logging.getLogger(__name__)
# Each functional split has different transport demands. Only the segments the
# SMO provisions via TFS (P4/bmv2) are modelled here; fronthaul is not configured.
#   FS8   (monolithic gNB)                    → backhaul slice (N3)
#   FS2   (CU↔DU over F1, midhaul)            → midhaul slice (F1)
#   FS7.2 (gNB + Open FH O-RU)                → backhaul slice (N3)
# SLO bounds follow 3GPP TR 38.801 Table A-1 (100 MHz, 32 ports, 8 layers):
#   Option 2 (F1) ~4 Gbps, 1.5–10 ms; Option 1 (N3) ~4 Gbps, 10 ms → 5 Gbps w/ headroom.

TRANSPORT_INTENTS = {
    "fs8": {
        "metadata": {
            "sliceId": "fs8-backhaul",
            "endpoints": [
                {"id": "T1.1", "node": "PE-A", "ipv4": "192.0.2.1/26",
                 "vlan": "800", "interface": "GigabitEthernet5/0/0/2",
                 "role": "ietf-vpn-common:hub-role"},
                {"id": "T1.2", "node": "PE-B", "ipv4": "192.0.2.65/26",
                 "vlan": "801", "interface": "GigabitEthernet8/0/0/6",
                 "role": "ietf-vpn-common:spoke-role"},
            ],
        },
        "objectives": {
            "bandwidth":    {"bound": "5000"},   # 5 Gbps backhaul (TR 38.801 Opt. 1 ~4 Gbps)
            "latency":      {"bound": "10"},     # TR 38.801 Opt. 1 backhaul budget
            "connectivity": {"type": "hub-spoke"},
        },
        # UI-facing summary (human readable, shown in the popup / tab)
        "summary": {
            "role":        "Backhaul",
            "description": "Monolithic gNB — single backhaul path to the core network",
            "bandwidth":   "5 Gbps",
            "latency_slo": "≤ 10 ms",
            "segment":     "gNB → Core (N3)",
        },
    },

    "fs2": {
        "metadata": {
            "sliceId": "fs2-midhaul",
            "endpoints": [
                {"id": "T1.1", "node": "PE-A", "ipv4": "192.0.2.1/26",
                 "vlan": "200", "interface": "GigabitEthernet5/0/0/2",
                 "role": "ietf-vpn-common:hub-role"},
                {"id": "T1.2", "node": "PE-B", "ipv4": "198.51.100.1/26",
                 "vlan": "201", "interface": "GigabitEthernet7/0/0/5",
                 "role": "ietf-vpn-common:spoke-role"},
            ],
        },
        "objectives": {
            "bandwidth":    {"bound": "5000"},   # 5 Gbps midhaul (TR 38.801 Opt. 2 ~4 Gbps)
            "latency":      {"bound": "10"},     # TR 38.801 Opt. 2: 1.5–10 ms
            "connectivity": {"type": "hub-spoke"},
        },
        "summary": {
            "role":        "Midhaul (F1)",
            "description": "CU/DU split — F1 interface transport between CU and DU",
            "bandwidth":   "5 Gbps",
            "latency_slo": "≤ 10 ms",
            "segment":     "CU ↔ DU (F1)",
        },
    },

    "fs72": {
        "metadata": {
            "sliceId": "fs72-backhaul",
            "endpoints": [
                {"id": "T1.1", "node": "PE-A", "ipv4": "192.0.2.1/26",
                 "vlan": "100", "interface": "GigabitEthernet5/0/0/2",
                 "role": "ietf-vpn-common:hub-role"},
                {"id": "T1.2", "node": "PE-B", "ipv4": "192.0.2.65/26",
                 "vlan": "101", "interface": "GigabitEthernet8/0/0/6",
                 "role": "ietf-vpn-common:spoke-role"},
            ],
        },
        "objectives": {
            "bandwidth":    {"bound": "5000"},   # 5 Gbps backhaul (TR 38.801 Opt. 1 ~4 Gbps)
            "latency":      {"bound": "10"},     # TR 38.801 Opt. 1 backhaul budget
            "connectivity": {"type": "hub-spoke"},
        },
        "summary": {
            "role":        "Backhaul",
            "description": "gNB + Open Fronthaul O-RU — backhaul path to the core network",
            "bandwidth":   "5 Gbps",
            "latency_slo": "≤ 10 ms",
            "segment":     "gNB → Core (N3)",
        },
    },
}


def get_transport_intent(fs: str) -> dict | None:
    """Return the high-level transport intent for a functional split."""
    return TRANSPORT_INTENTS.get(fs)


def get_transport_summary(fs: str) -> dict | None:
    """Return the UI-facing transport summary for a functional split."""
    intent = TRANSPORT_INTENTS.get(fs)
    return intent.get("summary") if intent else None


def get_transport_slice_id(fs: str) -> str | None:
    """Return the TFS slice id used for a functional split's transport."""
    intent = TRANSPORT_INTENTS.get(fs)
    return intent.get("metadata", {}).get("sliceId") if intent else None


def _active_controller() -> str:
    """
    Which TFS controller the SMO drives, from the TFS_CONTROLLER flag.
      "e2e" (default) → existing E2E controller at 192.168.202.50 (unchanged)
      "ubi"           → UBI TFS controller at 192.168.5.137 (runs partner scripts)
    """
    import os
    return os.getenv("TFS_CONTROLLER", "e2e").strip().lower()


def deploy_transport_for_fs(tfs_host, username, password, fs: str) -> tuple:
    """
    Create the representative transport for functional split `fs`.

    Routes to the controller selected by TFS_CONTROLLER:
      - "e2e" → existing create_slice() + build_slice_payload() path (UNCHANGED)
      - "ubi" → ubi_tfs_interface.deploy_ubi_transport() (runs partner scripts)

    Returns (success: bool, result: dict).
    Guarded by TRANSPORT_ENABLED so the demo can show config without
    requiring a controller to actually provision (set TRANSPORT_ENABLED=false).
    """
    import os
    intent = TRANSPORT_INTENTS.get(fs)
    if not intent:
        return False, {"error": f"No transport intent defined for '{fs}'"}

    slice_id   = intent["metadata"]["sliceId"]
    controller = _active_controller()

    # Illustrative mode — skip the real call, just report the config
    if os.getenv("TRANSPORT_ENABLED", "true").lower() in ("false", "0", "no"):
        log.info(f"[transport] TRANSPORT_ENABLED=false — skipping call for "
                 f"'{fs}' (slice_id={slice_id}, controller={controller}), "
                 f"returning config only")
        return True, {"slice_id": slice_id, "provisioned": False,
                      "controller": controller,
                      "summary": intent.get("summary", {})}

    # ── UBI TFS controller (runs partner's descriptor scripts) ────────────
    if controller == "ubi":
        import ubi_tfs_interface
        log.info(f"[transport] UBI-TFS: deploying transport for {fs}")
        ok, result = ubi_tfs_interface.deploy_ubi_transport(fs)
        if ok:
            log.info(f"[transport] UBI-TFS transport for {fs} deployed")
            return True, {"slice_id": slice_id, "provisioned": True,
                          "controller": "ubi",
                          "summary": intent.get("summary", {}),
                          "tfs_response": result}
        log.error(f"[transport] UBI-TFS transport for {fs} failed: {result}")
        return False, {"slice_id": slice_id, "provisioned": False,
                       "controller": "ubi",
                       "error": "UBI-TFS script deploy failed",
                       "details": result}

    # ── E2E controller (existing behavior — UNCHANGED) ────────────────────
    log.info(f"[transport] Creating TFS slice '{slice_id}' for {fs}")
    resp, status = create_slice(tfs_host, username, password, intent)

    if status in (200, 201, 202, 204):
        log.info(f"[transport] TFS slice '{slice_id}' created (HTTP {status})")
        return True, {"slice_id": slice_id, "provisioned": True,
                      "controller": "e2e",
                      "summary": intent.get("summary", {}), "tfs_response": resp}
    else:
        log.error(f"[transport] TFS slice '{slice_id}' failed: HTTP {status} — {resp}")
        return False, {"slice_id": slice_id, "provisioned": False,
                       "controller": "e2e",
                       "error": f"TFS rejected slice (HTTP {status})",
                       "details": resp}


def undeploy_transport_for_fs(tfs_host, username, password, fs: str) -> tuple:
    """
    Delete the transport for functional split `fs`, routed to the controller
    selected by TFS_CONTROLLER. E2E path is UNCHANGED.
    Returns (success: bool, result: dict).
    """
    import os
    intent = TRANSPORT_INTENTS.get(fs)
    if not intent:
        return True, {"message": f"No transport intent for '{fs}' — nothing to delete"}

    slice_id   = intent["metadata"]["sliceId"]
    controller = _active_controller()

    if os.getenv("TRANSPORT_ENABLED", "true").lower() in ("false", "0", "no"):
        log.info(f"[transport] TRANSPORT_ENABLED=false — skipping delete for "
                 f"'{slice_id}' (controller={controller})")
        return True, {"slice_id": slice_id, "provisioned": False,
                      "controller": controller}

    # ── UBI TFS controller (runs partner's descriptor scripts) ────────────
    if controller == "ubi":
        import ubi_tfs_interface
        log.info(f"[transport] UBI-TFS: undeploying transport for {fs}")
        ok, result = ubi_tfs_interface.undeploy_ubi_transport(fs)
        if ok:
            return True, {"slice_id": slice_id, "deleted": True,
                          "controller": "ubi", "tfs_response": result}
        log.warning(f"[transport] UBI-TFS undeploy for {fs} failed: {result}")
        return False, {"slice_id": slice_id, "controller": "ubi",
                       "error": "UBI-TFS script undeploy failed", "details": result}

    # ── E2E controller (existing behavior — UNCHANGED) ────────────────────
    log.info(f"[transport] Deleting TFS slice '{slice_id}' for {fs}")
    resp, status = delete_slice(tfs_host, username, password, slice_id)

    if status in (200, 201, 202, 204, 404):
        return True, {"slice_id": slice_id, "deleted": True, "controller": "e2e"}
    else:
        log.warning(f"[transport] TFS delete '{slice_id}': HTTP {status} — {resp}")
        return False, {"slice_id": slice_id, "controller": "e2e",
                       "error": f"HTTP {status}", "details": resp}


def build_slice_payload(input_intent):
    """
    Dynamically maps high-level engine metadata and parameters into the new 
    IETF structural slice definition schema layout.
    """
    metadata = input_intent.get("metadata", {})
    objectives = input_intent.get("objectives", {})
    endpoints = metadata.get("endpoints", [])
    
    slice_id = metadata.get("sliceId", "slice")
    
    # Extract dynamic SLO thresholds or use safe structural defaults matching target schema
    latency_obj = objectives.get("latency", {})
    latency_val = str(latency_obj.get("bound", "100"))
    
    bandwidth_obj = objectives.get("bandwidth", {})
    bandwidth_val = str(bandwidth_obj.get("bound", "1000"))
    
    # Process connectivity constructs layout type
    conn = objectives.get("connectivity", {})
    raw_conn_type = conn.get("type", "hub-spoke")
    # Prefix mapping adaptation matching target requirement layout
    connectivity_type = f"ietf-vpn-common:{raw_conn_type}" if "ietf-vpn-common" not in raw_conn_type else raw_conn_type

    # Construct SDP List Engine Mapping
    sdp_list = []
    receiver_sdps = []
    sender_sdp = None

    for idx, ep in enumerate(endpoints):
        ep_id = ep.get("id", f"T1.{idx+1}")
        node_id = ep.get("node", "PE-A")
        raw_ip = ep.get("ipv4", "192.0.2.1/24")
        
        # Split prefix lengths gracefully
        ip_addr = raw_ip.split("/")[0] if "/" in raw_ip else raw_ip
        prefix_len = int(raw_ip.split("/")[1]) if "/" in raw_ip else 24
        
        # Handle dynamic tag matching structures
        vlan_id = str(ep.get("vlan", "100"))
        tp_id = ep.get("interface", "GigabitEthernet5/0/0/2")
        role = ep.get("role", "ietf-vpn-common:spoke-role")

        if "hub-role" in role:
            sender_sdp = ep_id
        else:
            receiver_sdps.append(ep_id)

        sdp_entry = {
            "id": ep_id,
            "node-id": node_id,
            "service-match-criteria": {
                "match-criterion": [
                    {
                        "index": 1,
                        "match-type": [{"type": "any"}],
                        "target-connection-group-id": f"matrix-{slice_id}",
                        "connection-group-sdp-role": role
                    }
                ]
            },
            "attachment-circuits": {
                "attachment-circuit": [
                    {
                        "id": f"ac{ep_id}",
                        "description": f"AC connected to device {ep_id}",
                        "ac-node-id": node_id,
                        "ac-tp-id": tp_id,
                        "ac-ipv4-address": ip_addr,
                        "ac-ipv4-prefix-length": prefix_len,
                        "ac-tags": {
                            "ac-tag": [
                                {
                                    "tag-type": "vlan-id",
                                    "tag-type-value": [vlan_id]
                                }
                            ]
                        }
                    }
                ]
            }
        }

        sdp_list.append(sdp_entry)

    # Fallback checking if identity configurations didn't pass operational roles explicitly
    if not sender_sdp and sdp_list:
        sender_sdp = sdp_list[0]["id"]
        if sender_sdp in receiver_sdps:
            receiver_sdps.remove(sender_sdp)

    payload = {
        "ietf-network-slice-service:network-slice-services": {
            "slo-sle-templates": {
                "slo-sle-template": [
                    {"id": "high-BW-template", "description": "take the highest BW forwarding path"},
                    {"id": "low-latency-template", "description": "lowest possible latency forwarding behavior"}
                ]
            },
            "slice-service": [
                {
                    "id": slice_id,
                    "description": f"Dynamic Engine slice {slice_id}",
                    "service-tags": {
                        "tag-type": [
                            {
                                "tag-type": "service",
                                "tag-type-value": ["L3"]
                            }
                        ]
                    },
                    "service-slo-sle-policy": {
                        "description": f"{slice_id}-policy",
                        "slo-policy": {
                            "metric-bound": [
                                {
                                    "metric-type": "one-way-bandwidth",
                                    "metric-unit": "Mbps",
                                    "bound": bandwidth_val
                                },
                                {
                                    "metric-type": "two-way-delay-maximum",
                                    "metric-unit": "milliseconds",
                                    "bound": latency_val
                                }
                            ],
                            "availability": "three-nines",
                            "mtu": 1500
                        }
                    },
                    "status": {
                        "admin-status": {
                            "status": "ietf-vpn-common:admin-up"
                        }
                    },
                    "sdps": {
                        "sdp": sdp_list
                    },
                    "connection-groups": {
                        "connection-group": [
                            {
                                "id": f"matrix-{slice_id}",
                                "connectivity-type": connectivity_type,
                                "connectivity-construct": [
                                    {
                                        "id": "1",
                                        "p2mp-sender-sdp": sender_sdp,
                                        "p2mp-receiver-sdp": receiver_sdps,
                                        "service-slo-sle-policy": {
                                            "slo-policy": {
                                                "metric-bound": [
                                                    {
                                                        "metric-type": "one-way-delay-maximum",
                                                        "metric-unit": "milliseconds",
                                                        "bound": "10"
                                                    }
                                                ]
                                            }
                                        }
                                    }
                                ]
                            }
                        ]
                    }
                }
            ]
        }
    }
    return payload


def create_slice(tfs_host, username, password, input_intent):
    try:
        payload_dict = build_slice_payload(input_intent)
        url = f"{tfs_host}/e2e/slice"
        files = {'file': ('slice.json', json.dumps(payload_dict), 'application/json')}
        
        response = requests.post(url, files=files, auth=HTTPBasicAuth(username, password), verify=False)
        
        try:
            return response.json(), response.status_code
        except Exception:
            return response.text, response.status_code
    except Exception as e:
        return str(e), 500


def delete_slice(tfs_host, username, password, slice_id):
    """Sends authenticated teardown parameters to clear active runtime slices."""
    try:
        url = f"{tfs_host}/e2e/slice/{slice_id}"
        log.info(f"Sending authenticated tracking deletion request downstream via: {url}")
        
        response = requests.delete(
            url, 
            auth=HTTPBasicAuth(username, password), 
            verify=False
        )
        
        try:
            return response.json(), response.status_code
        except Exception:
            return response.text, response.status_code
    except Exception as e:
        return str(e), 500


def get_all_slices(tfs_host, username, password):
    """
    NEW FUNCTION: Performs an authorized HTTP GET query to discover all 
    currently active network slices on the TFS side.
    """
    try:
        url = f"{tfs_host}/e2e/slice"
        log.info(f"Polling inventory metrics from target context location: {url}")
        
        response = requests.get(
            url,
            auth=HTTPBasicAuth(username, password),
            verify=False
        )
        
        try:
            return response.json(), response.status_code
        except Exception:
            return response.text, response.status_code
    except Exception as e:
        return str(e), 500