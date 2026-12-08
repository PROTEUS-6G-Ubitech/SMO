# KPI evaluation campaign (2 December 2026)

Raw data and the analysis script behind the KPIs of Software Release 3 (PROTEUS-6G D5.3). The campaign deployed FS8, switched to FS7.2 and then to FS2. Each switch was an operator intent sent to the SMO northbound interface. Every split then ran in steady state while Prometheus collected metrics.

| File | Content |
|------|---------|
| `campaign.log` | Timeline of the campaign. For each split it records the time the intent was sent (`t0`), the time the SMO acknowledged it (`t1`), the orchestration time (`dur`, in seconds) and the SMO's JSON response. `window_end` marks the end of the split's steady-state window. Timestamps are Unix epoch seconds. |
| `analyze.py` | Reads `campaign.log`, queries Prometheus (cAdvisor, node-exporter and kube-state-metrics) for every window, and prints the KPIs per split as JSON: pod readiness time, CPU and memory per network function (mean, std, peak), node load and estimated power. |
| `results.json` | Output of `analyze.py` for this campaign (180 s settle time, 600 s window). |
| `netperf.log` | Transport-level measurements across the emulated P4 transport: ICMP RTT, plus iperf3 UDP and TCP between the functions that terminate each split's transport segment. The first entries are exploratory runs. The final measurements are the blocks headed `### <split> <segment>` that contain `RTT P4 transport` lines. |

## Reproducing `results.json`

```bash
PROM_URL=http://<prometheus-host>:9090 python3 analyze.py campaign.log 180 > results.json
```

The script needs only the Python standard library. Prometheus must still hold the campaign's time range, so on the original testbed the archived `results.json` is the reference output.

## Power model

`analyze.py` uses the same model as the SMO's `/api/metrics/power` endpoint and the energy-aware rApp:

```
P_split = 4.375 W × (CPU cores used by the split's pods) + Σ idle power of the nodes the split occupies
```

The idle powers are 13.125 W for `ran1` and 10.5 W for `ran2`. The RU emulator and the rApp are left out of the split's power.
