"""
state_store.py — InfluxDB-backed state store for SMO orchestration state
============================================================================
Stores the single source of truth for "what is currently deployed" so that
GET endpoints (current functional split, current rApp registry) don't need
to query Helm/Kubernetes/Maestro directly every time.

Uses the InfluxDB v2 HTTP API directly via `requests`, consistent with the
style already used in compute_interface.py and transport_interface.py
(no heavyweight client library dependency).

Two logical "measurements" (InfluxDB's equivalent of a table):
    fs_state    — current active functional split
    rapp_state  — registry of created/deleted rApp instances

Environment variables (set in .env):
    INFLUXDB_URL    e.g. http://192.168.5.216:32034
    INFLUXDB_TOKEN  API token with read/write access to the bucket
    INFLUXDB_ORG    org name — auto-resolved from orgID if unset
    INFLUXDB_ORGID  organisation ID (16 hex chars)
    INFLUXDB_BUCKET default: "default"
"""

import logging
import os
import time
from datetime import datetime, timezone

import requests

log = logging.getLogger(__name__)

INFLUXDB_URL    = os.getenv("INFLUXDB_URL",    "http://192.168.5.216:32034")
INFLUXDB_TOKEN  = os.getenv("INFLUXDB_TOKEN",  "")
INFLUXDB_ORG    = os.getenv("INFLUXDB_ORG",    "")
INFLUXDB_ORGID  = os.getenv("INFLUXDB_ORGID",  "f53976b89c56046c")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "default")

_resolved_org_name = None


def _headers():
    """Build auth headers at call time so .env token is always picked up."""
    return {"Authorization": f"Token {os.getenv('INFLUXDB_TOKEN', INFLUXDB_TOKEN)}"}


# ══════════════════════════════════════════════════════════════════════════════
#  ORG NAME RESOLUTION
# ══════════════════════════════════════════════════════════════════════════════

def _resolve_org_name() -> str:
    """
    InfluxDB write/query APIs need the org NAME (not ID).
    Resolved once from INFLUXDB_ORGID and cached for the process lifetime.
    """
    global _resolved_org_name

    if INFLUXDB_ORG:
        return INFLUXDB_ORG

    if _resolved_org_name:
        return _resolved_org_name

    try:
        resp = requests.get(f"{INFLUXDB_URL}/api/v2/orgs",
                            headers=_headers(), timeout=10)
        resp.raise_for_status()
        orgs = resp.json().get("orgs", [])

        if INFLUXDB_ORGID:
            match = next((o for o in orgs if o.get("id") == INFLUXDB_ORGID), None)
            if match:
                _resolved_org_name = match["name"]
                log.info(f"Resolved InfluxDB org name '{_resolved_org_name}' "
                         f"from orgID {INFLUXDB_ORGID}")
                return _resolved_org_name

        if orgs:
            _resolved_org_name = orgs[0]["name"]
            log.warning(f"INFLUXDB_ORG not matched — using first org: "
                       f"'{_resolved_org_name}'")
            return _resolved_org_name

    except Exception as e:
        log.error(f"Could not resolve InfluxDB org name: {e}")

    log.error("No InfluxDB org resolved — state store calls will fail")
    return ""


# ══════════════════════════════════════════════════════════════════════════════
#  LOW-LEVEL WRITE / QUERY
# ══════════════════════════════════════════════════════════════════════════════

def _write_point(measurement: str, tags: dict, fields: dict) -> bool:
    """Write a single point using InfluxDB line protocol."""
    org = _resolve_org_name()
    if not org:
        return False

    # InfluxDB rejects empty tag values ("missing tag value", HTTP 400).
    # Drop any tag whose value is empty/None so a missing rapp_type etc.
    # never breaks the whole write.
    safe_tags = {
        k: v for k, v in tags.items()
        if v is not None and str(v).strip() != ""
    }

    tag_str   = ",".join(f"{k}={_escape_tag(v)}"    for k, v in safe_tags.items())
    field_str = ",".join(f'{k}="{_escape_field(v)}"' for k, v in fields.items())

    # NOTE: We deliberately DO NOT append a client-side timestamp.
    # If we sent int(time.time()*1e9) from the SMO node and its clock were
    # ahead of the InfluxDB node's clock, the point would land in InfluxDB's
    # "future" and not appear in range(...now()) queries until the clocks
    # converged — causing a multi-minute visibility lag. Letting InfluxDB
    # stamp the point with its OWN clock guarantees write/read use the same
    # time reference, so new points are queryable immediately.
    line = (f"{measurement},{tag_str} {field_str}"
            if tag_str else f"{measurement} {field_str}")

    try:
        resp = requests.post(
            f"{INFLUXDB_URL}/api/v2/write",
            params={"org": org, "bucket": INFLUXDB_BUCKET},
            headers={**_headers(), "Content-Type": "text/plain; charset=utf-8"},
            data=line, timeout=10
        )
        if resp.status_code in (200, 204):
            log.debug(f"InfluxDB write OK: {line}")
            return True
        log.error(f"InfluxDB write failed ({resp.status_code}): {resp.text[:300]}")
        return False
    except Exception as e:
        log.error(f"InfluxDB write exception: {e}")
        return False


def _query_flux(flux_query: str) -> list:
    """
    Run a Flux query. Returns parsed CSV rows as list of dicts.
    Returns [] on any error.
    """
    org = _resolve_org_name()
    if not org:
        return []

    try:
        resp = requests.post(
            f"{INFLUXDB_URL}/api/v2/query",
            params={"org": org},
            headers={**_headers(),
                     "Content-Type": "application/vnd.flux",
                     "Accept": "application/csv"},
            data=flux_query, timeout=10
        )
        if resp.status_code != 200:
            log.error(f"InfluxDB query failed ({resp.status_code}): "
                     f"{resp.text[:300]}")
            return []
        return _parse_csv(resp.text)
    except Exception as e:
        log.error(f"InfluxDB query exception: {e}")
        return []


def _parse_csv(csv_text: str) -> list:
    """Minimal Flux annotated-CSV parser → list of row dicts."""
    rows = []
    lines = [l for l in csv_text.strip().split("\n")
             if l and not l.startswith("#")]
    if not lines:
        return rows
    header = lines[0].split(",")
    for line in lines[1:]:
        values = line.split(",")
        if len(values) != len(header):
            continue
        rows.append(dict(zip(header, values)))
    return rows


def _escape_tag(v) -> str:
    return str(v).replace(" ", "\\ ").replace(",", "\\,").replace("=", "\\=")


def _escape_field(v) -> str:
    return str(v).replace('"', '\\"')


# ══════════════════════════════════════════════════════════════════════════════
#  PUBLIC API — Functional Split state
# ══════════════════════════════════════════════════════════════════════════════

def set_current_fs(fs: str, triggered_by: str = "unknown",
                   reason: str = "", kind: str = "transition") -> bool:
    """
    Record the newly active functional split in InfluxDB.

    Args:
        fs:           the split now active ("fs8"|"fs2"|"fs72")
        triggered_by: "operator" | "energy-aware-rapp" | "state-sync"
        reason:       human-readable reason
        kind:         "transition" for real operator/rApp changes (shown in
                      UI history + counted), or "sync" for background
                      state-sync corrections (hidden from UI history/counter).

    Called after every successful transition_split(), and by the background
    sync thread (with kind="sync").
    """
    ok = _write_point(
        measurement="fs_state",
        tags={"component": "functional_split"},
        fields={
            "active_fs":    fs,
            "triggered_by": triggered_by,
            "reason":       reason,
            "kind":         kind,
            "updated_at":   datetime.now(timezone.utc).isoformat(),
        }
    )
    if ok:
        log.info(f"State store updated: active_fs={fs} "
                 f"(triggered_by={triggered_by}, kind={kind})")
    return ok


def get_current_fs() -> dict:
    """
    Query the most recent fs_state point.

    Queries each field separately to avoid pivot parsing issues with
    Flux CSV annotated responses (pivot column names depend on InfluxDB
    version and can vary, causing the merged-row approach to silently fail).

    Returns:
        {"active_fs": "fs2", "triggered_by": "...", "reason": "...",
         "updated_at": "...", "found": True}
        or {"active_fs": None, "found": False} if no record exists yet.
    """
    result = {
        "active_fs":    None,
        "triggered_by": "",
        "reason":       "",
        "updated_at":   "",
        "found":        False,
    }

    for field in ["active_fs", "triggered_by", "reason", "updated_at"]:
        flux = f'''
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -30d)
  |> filter(fn: (r) => r["_measurement"] == "fs_state")
  |> filter(fn: (r) => r["_field"] == "{field}")
  |> last()
'''
        rows = _query_flux(flux)
        for row in rows:
            val = row.get("_value", "").strip()
            if val:
                result[field] = val
                result["found"] = True
                break

    return result


# ══════════════════════════════════════════════════════════════════════════════
#  PUBLIC API — rApp registry state
# ══════════════════════════════════════════════════════════════════════════════

def register_rapp(rapp_id: str, rapp_type: str, status: str = "CREATED",
                  details: str = "") -> bool:
    """Record an rApp lifecycle event (created, deleted, etc.)."""
    return _write_point(
        measurement="rapp_state",
        tags={"rapp_id": rapp_id, "rapp_type": rapp_type},
        fields={
            # rapp_type also stored as a field so it always reads back
            # (tag columns are not reliably returned by every query shape)
            "rapp_type":  rapp_type,
            "status":     status,
            "details":    details,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
    )


def get_rapp_status(rapp_id: str) -> dict:
    """
    Return the latest known status for a given rApp ID.
    Queries each field separately (same reason as get_current_fs).
    """
    result = {
        "rapp_id":    rapp_id,
        "rapp_type":  "",
        "status":     None,
        "details":    "",
        "updated_at": "",
        "found":      False,
    }

    for field in ["status", "details", "rapp_type", "updated_at"]:
        flux = f'''
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -30d)
  |> filter(fn: (r) => r["_measurement"] == "rapp_state")
  |> filter(fn: (r) => r["rapp_id"] == "{rapp_id}")
  |> filter(fn: (r) => r["_field"] == "{field}")
  |> last()
'''
        rows = _query_flux(flux)
        for row in rows:
            val = row.get("_value", "").strip()
            if val:
                result[field] = val
                result["found"] = True
                # also grab rapp_type from tag column if present as fallback
                if "rapp_type" in row and not result["rapp_type"]:
                    result["rapp_type"] = row["rapp_type"].strip()
                break

    return result


def get_active_rapp() -> dict | None:
    """
    Return the most recently created rApp whose latest status is "CREATED"
    (i.e. currently active automation), or None if no rApp is active.

    Used by the UI to show Mode (Manual/Automated) and to hard-lock the
    operator's manual FS deploy while automation owns the split.

    Walks all rapp_state points, tracks the latest status per rapp_id, and
    returns the newest one still in CREATED state.
    """
    # Pull status + updated_at + rapp_type across all rApps, pivoted per point.
    # Drop the rapp_type TAG column first (the same name exists as a field),
    # otherwise pivot errors with a column-name collision.
    flux = f'''
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -30d)
  |> filter(fn: (r) => r["_measurement"] == "rapp_state")
  |> filter(fn: (r) => r["_field"] == "status" or r["_field"] == "updated_at"
                     or r["_field"] == "rapp_type")
  |> drop(columns: ["rapp_type"])
  |> pivot(rowKey: ["_time", "rapp_id"], columnKey: ["_field"], valueColumn: "_value")
  |> sort(columns: ["_time"], desc: false)
'''
    rows = _query_flux(flux)

    # Track latest status + metadata per rapp_id
    latest: dict = {}
    for row in rows:
        rid = row.get("rapp_id", "")
        if not rid:
            continue
        latest[rid] = {
            "rapp_id":    rid,
            "rapp_type":  row.get("rapp_type", "energy-aware-fs-rapp"),
            "status":     row.get("status", ""),
            "updated_at": row.get("updated_at", row.get("_time", "")),
        }

    # Among rApps whose latest status is CREATED, return the newest
    active = [r for r in latest.values() if r.get("status") == "CREATED"]
    if not active:
        return None
    active.sort(key=lambda r: r.get("updated_at", ""), reverse=True)
    return active[0]


# ══════════════════════════════════════════════════════════════════════════════
#  PUBLIC API — Admin / maintenance
# ══════════════════════════════════════════════════════════════════════════════

def clear_all() -> bool:
    """
    Delete ALL SMO state from InfluxDB (both fs_state and rapp_state).
    Use with caution — intended for testing/demo resets only.
    Exposed via DELETE /api/admin/state/reset in app.py.
    """
    org = _resolve_org_name()
    if not org:
        return False
    try:
        resp = requests.post(
            f"{INFLUXDB_URL}/api/v2/delete",
            params={"org": org, "bucket": INFLUXDB_BUCKET},
            headers={**_headers(), "Content-Type": "application/json"},
            json={
                "start": "1970-01-01T00:00:00Z",
                "stop":  "2099-01-01T00:00:00Z",
            },
            timeout=10
        )
        if resp.status_code in (200, 204):
            log.info("State store cleared successfully")
            return True
        log.error(f"Clear failed ({resp.status_code}): {resp.text[:200]}")
        return False
    except Exception as e:
        log.error(f"Clear exception: {e}")
        return False


def get_fs_history(limit: int = 50) -> list:
    """
    Return the last `limit` REAL transitions (kind="transition") as a list
    of dicts, newest first. Background sync corrections (kind="sync") are
    excluded so the UI history panel only shows genuine operator/rApp changes.
    """
    flux = f'''
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -30d)
  |> filter(fn: (r) => r["_measurement"] == "fs_state")
  |> filter(fn: (r) => r["_field"] == "active_fs" or r["_field"] == "triggered_by"
                     or r["_field"] == "reason" or r["_field"] == "kind")
  |> drop(columns: ["kind", "component"])
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> sort(columns: ["_time"], desc: true)
  |> limit(n: {limit})
'''
    rows = _query_flux(flux)
    clean = []
    for row in rows:
        # Exclude sync corrections — only real transitions in the UI history
        if row.get("kind", "transition") == "sync":
            continue
        clean.append({
            "_time":        row.get("_time", ""),
            "active_fs":    row.get("active_fs", ""),
            "triggered_by": row.get("triggered_by", ""),
            "reason":       row.get("reason", ""),
            "kind":         row.get("kind", "transition"),
        })
    return clean


def count_transitions_today() -> int:
    """
    Count REAL functional-split transitions that happened today, where a
    transition = a point whose active_fs differs from the immediately
    preceding point. Excludes sync corrections and no-change re-writes,
    so the UI counter reflects actual split changes only.
    """
    flux = f'''
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -24h)
  |> filter(fn: (r) => r["_measurement"] == "fs_state")
  |> filter(fn: (r) => r["_field"] == "active_fs" or r["_field"] == "kind")
  |> drop(columns: ["kind", "component"])
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> sort(columns: ["_time"], desc: false)
'''
    rows = _query_flux(flux)

    # Walk chronologically, count only when active_fs actually changes,
    # and only for kind="transition" points.
    count   = 0
    prev_fs = None
    today   = datetime.now(timezone.utc).date()
    for row in rows:
        if row.get("kind", "transition") == "sync":
            continue
        fs = row.get("active_fs", "")
        if not fs:
            continue
        if fs != prev_fs:
            # count it only if it happened today
            t = row.get("_time", "")
            try:
                point_date = datetime.fromisoformat(
                    t.replace("Z", "+00:00")).date()
            except Exception:
                point_date = today
            if point_date == today and prev_fs is not None:
                count += 1
            prev_fs = fs
    return count


def set_transport_state(fs: str, slice_id: str, provisioned: bool,
                        role: str = "", segment: str = "") -> bool:
    """
    Record the transport slice state that accompanies a functional split.
    Written alongside each FS transition so the UI can show the paired
    compute (HypO) + transport (TFS) configuration.
    """
    return _write_point(
        measurement="transport_state",
        tags={"component": "transport"},
        fields={
            "fs":          fs,
            "slice_id":    slice_id,
            "provisioned": "true" if provisioned else "false",
            "role":        role,
            "segment":     segment,
            "updated_at":  datetime.now(timezone.utc).isoformat(),
        }
    )


def get_transport_state() -> dict:
    """Return the most recent transport state, or {found: False}."""
    result = {"found": False, "fs": "", "slice_id": "", "provisioned": "",
              "role": "", "segment": "", "updated_at": ""}
    for field in ["fs", "slice_id", "provisioned", "role", "segment", "updated_at"]:
        flux = f'''
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -30d)
  |> filter(fn: (r) => r["_measurement"] == "transport_state")
  |> filter(fn: (r) => r["_field"] == "{field}")
  |> last()
'''
        rows = _query_flux(flux)
        for row in rows:
            val = row.get("_value", "")
            if val != "":
                result[field] = val
                result["found"] = True
                break
    return result


def health_check() -> bool:
    """Verify InfluxDB is reachable. Used by SMO startup checks."""
    try:
        resp = requests.get(f"{INFLUXDB_URL}/health",
                            headers=_headers(), timeout=5)
        return resp.status_code == 200
    except Exception:
        return False