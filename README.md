# Proteus-SMO: Intent-Based O-RAN Orchestrator

An intent-driven **Service Management and Orchestration (SMO)** component for 5G O-RAN, developed within the **PROTEUS-6G** EU project.

The SMO accepts high-level intents through a REST northbound interface (NBI) and turns them into concrete southbound requests:

- **Compute**: deploys and tears down the RAN functions (CU, DU, gNB, PTP, RU emulator) as Helm charts through **HypO / Maestro**, using TMF641 Service Orders authenticated with Keycloak.
- **Transport**: provisions the matching transport slice through **TeraFlowSDN (TFS)**. It can drive either the E2E TFS controller (IETF Network Slice model) or the UBI TFS controller (P4 descriptors).
- **Functional-split transitions**: switches the live RAN between **FS8**, **FS2** and **FS7.2**. The new split's compute and transport are brought up in one coordinated transition.
- **rApps**: deploys and configures closed-loop rApps (energy-aware, throughput-aware) that trigger split transitions automatically.
- **Operator dashboard**: a web UI for all of the above, with live power metrics and the transition history.

---

## Table of contents

- [Architecture](#architecture)
- [Repository layout](#repository-layout)
- [Functional splits](#functional-splits)
- [Operator UI](#operator-ui)
- [NBI API reference](#nbi-api-reference)
- [Examples](#examples)
- [Configuration](#configuration)
- [Running the SMO](#running-the-smo)
- [Testing and utilities](#testing-and-utilities)
- [KPI evaluation data](#kpi-evaluation-data)
- [Contributors](#contributors)
- [License](#license)
- [Acknowledgement](#acknowledgement)

---

## Architecture

```
            Operator (browser)                 rApp (energy / throughput aware)
                   │                                        │
                   │  GET /  +  NBI (HTTP Basic auth)       │  POST /api/intents/rapp/functional-split
                   ▼                                        ▼
        ┌───────────────────────────────────────────────────────────────┐
        │                    SMO  (Flask, port 8080)                    │
        │                          smo/smo.py                           │
        │                                                               │
        │  fs_interface ── rapp_interface ── transport_interface        │
        │        │               │             │        └─ ubi_tfs_interface
        │        │               │             │                        │
        │  compute_interface (Keycloak token)  │        state_store ────┼──┐
        └────────┼───────────────┼─────────────┼────────────────────────┘  │
                 ▼               ▼             ▼                           ▼
        HypO / Maestro (TMF641 Service Orders) TeraFlowSDN          InfluxDB (state)
          └─► Helm charts on RAN /            (E2E or UBI)          Prometheus (power)
              Control K8s clusters
```

A functional-split transition (`transition_split()` in `fs_interface.py`) is make-before-break and runs these steps:

1. Detect the current split from HypO's live service inventory. HypO is the source of truth: if InfluxDB disagrees, InfluxDB is corrected silently (`kind=sync`, hidden from the history). If the current split is already the target, the request is a no-op.
2. Create every package of the target split in HypO as an **INACTIVE** service (TMF641 order with `requestedStartDate=null`), and wait for each one to reach INACTIVE. Any leftover INACTIVE duplicates are terminated first. No pods start yet. If this step fails, the old split keeps running untouched.
3. Terminate the packages of the current split, in reverse deploy order, by PATCHing each ACTIVE service to `terminated`. HypO uninstalls the Helm releases.
4. Tear down the old transport slice and provision the new one through TFS. This runs in the window after the old compute is gone and before the new compute starts. It is best effort: a transport failure is logged but does not abort the transition.
5. Activate the target split's services in deploy order (e.g. CU before DU, PTP before gNB) by PATCHing each one to `active`. HypO installs the Helm releases. There is a short pause between packages (`FS_ACTIVATION_WAIT_S`).
6. Record the new state in InfluxDB, which drives the dashboard and the history.

A failure after step 3 is not rolled back automatically: the old split is already gone, so recovery is manual.

Only one transition can run at a time. A concurrent request gets `409 Conflict`. A background thread also checks HypO against InfluxDB every 60 s and corrects InfluxDB when the two disagree on two checks in a row.

---

## Repository layout

```
SMO/
├── smo/
│   ├── smo.py                     # Flask app: NBI routes, auth, UI serving
│   ├── fs_interface.py            # Functional-split orchestration via HypO (TMF641)
│   ├── rapp_interface.py          # rApp lifecycle + rApp catalog (via HypO)
│   ├── transport_interface.py     # Transport slices per split (E2E TFS / IETF model)
│   ├── ubi_tfs_interface.py       # UBI TFS controller driver (runs descriptor scripts)
│   ├── compute_interface.py       # Keycloak token + Maestro service-order helpers
│   ├── state_store.py             # InfluxDB-backed state (fs_state, rapp_state, transport)
│   ├── fs_test.py                 # CLI to deploy/undeploy splits directly (no NBI)
│   └── ui/smo_ui.html             # Operator dashboard (single-page app)
├── config/                        # Example intents + TFS request templates
├── service-specifications-hypo/   # HypO service specifications / candidates (CU, DU, PTP, rApps…)
├── ubi-tfs/
│   ├── descriptors/               # UBI TFS topology/service descriptors + apply/undeploy scripts
│   └── p4src/                     # P4 program (bmv2) used by the transport switches
├── evaluation/                    # KPI campaign raw data + analysis script (D5.3)
├── Dockerfile
├── deployment-smo.yaml            # K8s: Deployment + NodePort Service + ConfigMap (namespace smo)
├── ingress.yaml                   # Optional NGINX ingress (/smo/api)
├── requirements.txt
├── .env.example                   # Configuration template (copy to .env)
└── LICENSE                        # Apache License 2.0
```

For the TFS side, see [ubi-tfs/descriptors/README.md](ubi-tfs/descriptors/README.md) and [ubi-tfs/p4src/README.md](ubi-tfs/p4src/README.md).

---

## Functional splits

| Split  | ID     | Helm releases (via HypO)                                   | Transport slice(s)    |
|--------|--------|------------------------------------------------------------|-----------------------|
| FS8    | `fs8`  | `ocudu-gnb-fs8`                                            | backhaul              |
| FS2    | `fs2`  | `ocudu-cu`, `ocudu-du-fs2`                                 | midhaul + backhaul    |
| FS7.2  | `fs72` | `ptp-master`, `ptp-client`, `ru-emulator`, `ocudu-gnb-fs72` | backhaul (fronthaul)  |

The package definitions live in `FS_PACKAGES` in [smo/fs_interface.py](smo/fs_interface.py). The transport intents live in `TRANSPORT_INTENTS` in [smo/transport_interface.py](smo/transport_interface.py), and the P4 descriptors per split in `FS_P4_DESCRIPTORS` in [smo/smo.py](smo/smo.py).

---

## Operator UI

Open `http://<SMO_HOST>:8080/` (or `:30080` on Kubernetes). The dashboard has five tabs:

- **Dashboard**: the active split, manual or automated mode, a live power estimate, transition progress with timers, and the transition history.
- **rApp Management**: lists the available rApps from the catalog and lets you deploy, re-tune or delete them through a form generated from each rApp's tunable fields.
- **Transport**: transport summary per split, the IETF slice intent and the P4 descriptors sent to TFS.
- **Compute**: the TMF641 Service Orders the SMO sends to HypO for each split.
- **Grafana**: embedded monitoring dashboards.

While an rApp is active, the UI locks the manual split-deployment buttons, and the API rejects manual transitions with `409`.

---

## NBI API reference

All `/api/*` routes except `/api/health` require **HTTP Basic auth** with `SMO_NBI_USER` / `SMO_NBI_PASS`.

### Functional split

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/intents/functional-split` | Operator intent: transition to `target_split` (`fs8`/`fs2`/`fs72`). Returns `409` if a transition is running or an rApp is active. |
| `GET`  | `/api/intents/functional-split` | Current active split (from InfluxDB). |
| `GET`  | `/api/intents/functional-split/status` | Whether a transition is in progress. |
| `GET`  | `/api/intents/functional-split/history` | Last real transitions and today's transition count. |
| `POST` | `/api/intents/rapp/functional-split` | rApp-facing intent (minimal payload: `fs`, optional `reason`). |

### rApps

| Method | Path | Description |
|--------|------|-------------|
| `GET`    | `/api/rapps/available` | rApps available in HypO, enriched with catalog metadata and tunable fields. |
| `POST`   | `/api/intents/rapp` | Deploy an rApp, or update the running one in place (Helm config PATCH). |
| `GET`    | `/api/intents/rapp/active` | Whether automation is active (drives the UI lock). |
| `GET`    | `/api/intents/rapp/<rapp_id>` | Status of an rApp instance. |
| `DELETE` | `/api/intents/rapp/<rapp_id>` | Stop and delete an rApp. |

### Transport and compute

| Method | Path | Description |
|--------|------|-------------|
| `GET`    | `/api/intents/slice` | List slices on the TFS controller. |
| `POST`   | `/api/intents/slice` | Create a transport slice from a high-level `network-slice` intent. |
| `DELETE` | `/api/intents/slice/<slice_id>` | Delete a transport slice. |
| `GET`    | `/api/transport/config/<fs>` | Transport summary, IETF payload and P4 descriptors for a split. |
| `GET`    | `/api/transport/current` | Transport config of the currently active split. |
| `GET`    | `/api/compute/config/<fs>` | TMF641 service orders sent to HypO for a split. |

### Metrics, admin and health

| Method | Path | Description |
|--------|------|-------------|
| `GET`    | `/api/metrics/power` | Live power estimate per split (Prometheus CPU usage plus node idle model). |
| `DELETE` | `/api/admin/state/reset` | Clear all SMO state in InfluxDB (testing and demos only). |
| `GET`    | `/api/health` | Liveness/readiness probe (no auth). |
| `GET`    | `/` | Operator UI (no auth). |

---

## Examples

```bash
SMO=http://<SMO_HOST>:30080
AUTH="-u smo_admin:<password>"
```

**Transition to FS2 (operator)**

```bash
curl $AUTH -X POST $SMO/api/intents/functional-split \
  -H 'Content-Type: application/json' \
  -d '{"target_split": "fs2", "reason": "manual operator request"}'
```

```json
{ "status": "ACKNOWLEDGED", "previous_split": "fs8", "current_split": "fs2",
  "triggered_by": "operator", "reason": "manual operator request", "message": "..." }
```

If the target split is already active, `status` is `NO_OP`.

**Query the current split**

```bash
curl $AUTH $SMO/api/intents/functional-split
```

**Deploy the energy-aware rApp**

```bash
curl $AUTH -X POST $SMO/api/intents/rapp \
  -H 'Content-Type: application/json' \
  -d '{
        "rapp_type": "energy-aware-fs-rapp",
        "metadata":  {"name": "demo-rapp"},
        "policy":    {"p_high_watts": 35, "n_high": 2, "poll_interval_s": 60},
        "scope":     {"managed_functions": ["fs2", "fs72", "fs8"]}
      }'
```

**Create a transport slice**

Example intents are in [config/](config/), for example `high-level-input-create_3.json` (URLLC, point-to-multipoint, 3 leaves):

```bash
curl $AUTH -X POST $SMO/api/intents/slice \
  -H 'Content-Type: application/json' \
  -d @config/high-level-input-create_3.json
```

<details>
<summary>Intent structure</summary>

```json
{
  "intentId": "slice-long",
  "intentType": "network-slice",
  "objectives": {
    "serviceType": "URLLC",
    "latency": { "type": "two-way-delay-maximum", "bound": "2", "metric-unit": "milliseconds" },
    "connectivity": {
      "type": "point-to-multipoint",
      "id": "cg-long",
      "connectivity-construct": { "id": "cc-p2mp", "root": "T2.1", "leaves": ["T1.1", "T1.2", "T1.3"] }
    }
  },
  "constraints": { "orderDate": "2025-09-23T10:00:00Z", "testbed": "CNIT", "location": "Italy" },
  "metadata": {
    "sliceId": "slice-long",
    "endpoints": [
      { "id": "T1.1", "node": "T1.1", "ipv4": "10.10.2.1/24" },
      { "id": "T1.2", "node": "T1.2", "ipv4": "10.10.1.1/24" },
      { "id": "T1.3", "node": "T1.3", "ipv4": "10.10.4.1/24" },
      { "id": "T2.1", "node": "T2.1", "ipv4": "10.10.3.1/24" }
    ]
  }
}
```

The SMO translates this intent into the IETF Network Slice request for the E2E TFS controller. `config/create_slice_3.json` shows the resulting request.
</details>

**Delete a transport slice**

```bash
curl $AUTH -X DELETE $SMO/api/intents/slice/slice-long
```

**Health check**

```bash
curl $SMO/api/health
```

---

## Configuration

Locally, the SMO loads `.env` from the repository root. Copy [.env.example](.env.example) to `.env` and fill in your endpoints and credentials. On Kubernetes, the values come from the `smo-config` ConfigMap and the `smo-secrets` Secret (see [deployment-smo.yaml](deployment-smo.yaml)).

> Never commit real credentials. `.env` is git-ignored. On Kubernetes, keep secrets in the `smo-secrets` Secret.

| Group | Variables | Purpose |
|-------|-----------|---------|
| NBI auth | `SMO_NBI_USER`, `SMO_NBI_PASS` | Basic-auth credentials for the SMO API. |
| HypO / Maestro | `HYPO_API_URL`, `MAESTRO_API_URL`, `HYPO_INVENTORY_URL`, `HYPO_SPEC_URL`, `HYPO_K8S_SERVICE_ID` | TMF641 ordering, inventory and catalog endpoints; target K8s cluster service. |
| Keycloak | `KEYCLOAK_TOKEN_URL`, `KEYCLOAK_CLIENT_ID`, `KEYCLOAK_CLIENT_SECRET`, `KEYCLOAK_USERNAME`, `KEYCLOAK_PASSWORD` | Token used for HypO calls. |
| Helm | `HELM_REGISTRY_URL`, `HELM_REGISTRY_PATH`, `OCUDU_CHARTS_DIR` | OCI registry for the charts; local chart values directory. |
| rApps | `RAPP_K8S_SERVICE_ID`, `RAPP_SPEC_ID`, `RAPP_SPEC_NAME`, `RAPP_CHART_NAME`, `RAPP_CHART_VERSION`, `RAPP_RELEASE_NAME`, `SMO_INTERNAL_URL` | rApp deployment target, plus the SMO URL the rApp calls back. |
| Transport (common) | `TFS_CONTROLLER` (`e2e` \| `ubi`), `TRANSPORT_ENABLED` | Selects the controller. Set `TRANSPORT_ENABLED=false` to show the config without provisioning anything. |
| E2E TFS | `TFS_HOST`, `TFS_USERNAME`, `TFS_PASSWORD` | E2E TFS controller (IETF slices). |
| UBI TFS | `UBI_TFS_HOST`, `UBI_TFS_USERNAME`, `UBI_TFS_PASSWORD`, `UBI_TFS_NBI_BASE`, `UBI_DESCRIPTORS_DIR`, `UBI_TFS_EXEC` (`local` \| `ssh`), `UBI_SSH_HOST`, `UBI_SSH_USER`, `UBI_SSH_PASS`, `UBI_SSH_DESCRIPTORS_DIR`, `UBI_SCRIPT_TIMEOUT_S` | UBI controller and how its descriptor scripts are run. |
| State | `INFLUXDB_URL`, `INFLUXDB_TOKEN`, `INFLUXDB_ORG`, `INFLUXDB_ORGID`, `INFLUXDB_BUCKET` | InfluxDB v2 state store. |
| Metrics | `PROM_URL` | Prometheus used by `/api/metrics/power` and the rApp. |
| Tuning | `FS_INACTIVE_POLL_TIMEOUT_S`, `FS_INACTIVE_POLL_INTERVAL_S`, `FS_ACTIVATION_WAIT_S`, `FS_TERMINATION_WAIT_S`, `SBI_LOG_DIR` | Transition timing and where SBI request/response logs are written. |

---

## Running the SMO

### Locally

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # then edit it with your endpoints and credentials
python smo/smo.py    # listens on 0.0.0.0:8080
```

The server runs with `threaded=True` because a transition holds its request open for 30–60 s or more, and the UI keeps polling for status during that time.

### Docker

```bash
docker build -t smo .
docker run --rm -p 8080:8080 --env-file .env smo
```

### Kubernetes

```bash
docker build -t registry.ubitech.eu/nsit/eu-projects/proteus-6g/smo:latest .
docker push registry.ubitech.eu/nsit/eu-projects/proteus-6g/smo:latest

kubectl create namespace smo
kubectl -n smo create secret generic smo-secrets --from-env-file=<secrets.env>
kubectl apply -f deployment-smo.yaml
kubectl apply -f ingress.yaml    # optional, exposes /smo/api/*
```

The service is exposed as a NodePort on **30080**. The readiness and liveness probes call `/api/health`.

---

## Testing and utilities

- `smo/fs_test.py` deploys and undeploys splits directly against HypO, bypassing the NBI:
  ```bash
  cd smo
  python3 fs_test.py deploy fs8      # or fs2 / fs72
  python3 fs_test.py status
  python3 fs_test.py cycle fs2       # deploy, wait, undeploy
  python3 fs_test.py reset
  ```
- `DELETE /api/admin/state/reset` clears the InfluxDB state between demo runs.
- Every SBI call to HypO is logged as JSON under `SBI_LOG_DIR` (default `/tmp/sbi_requests`).

---

## KPI evaluation data

[evaluation/](evaluation/) contains the raw data of the final KPI campaign reported in PROTEUS-6G D5.3: the campaign timeline, Prometheus-derived results per functional split, transport-level throughput and latency measurements, and the script that computes the KPIs. See [evaluation/README.md](evaluation/README.md).

---

## Contributors

- Apostolis Prassas (UBITECH)
- Nikos Psaromanolakis (UBITECH)

---

## License

Released under the [Apache License 2.0](LICENSE).

---

## Acknowledgement

This work is developed within the **PROTEUS-6G** project. PROTEUS-6G is funded by the EU's HORIZON-JU-SNS-2024 program under Grant Agreement No. 101139134.
