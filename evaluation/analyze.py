#!/usr/bin/env python3
"""Compute per-split KPIs from Prometheus for the windows in campaign.log.

Usage: PROM_URL=http://<prometheus>:9090 analyze.py campaign.log [settle_s] > results.json
"""
import json, os, re, sys, urllib.parse, urllib.request, statistics as st

PROM = os.getenv("PROM_URL", "http://192.168.5.216:9090")
NODES = {"192.168.5.216:9100": "ran1", "192.168.5.217:9100": "ran2"}
DYN, IDLE = 4.375, {"ran1": 13.125, "ran2": 10.5}
RAN_RE = "ocudu.*|.*gnb.*|.*cu.*|.*du.*|.*ptp.*|.*ru-emu.*|proto-ru.*"
POWER_EXCL = ("ru-emulator", "proto-ru", "rapp")


def rng(q, s, e, step=15):
    u = f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode(
        {"query": q, "start": s, "end": e, "step": step})
    return json.load(urllib.request.urlopen(u, timeout=60))["data"]["result"]


def series(res, key):
    out = {}
    for r in res:
        k = tuple(r["metric"].get(x, "") for x in key)
        out[k] = [float(v) for _, v in r["values"]]
    return out


def stats(v):
    return st.mean(v), (st.pstdev(v) if len(v) > 1 else 0.0), max(v)


log = open(sys.argv[1]).read()
settle = int(sys.argv[2]) if len(sys.argv) > 2 else 180
wins = {}
for m in re.finditer(r"^(fs\w+) t0=([\d.]+) t1=([\d.]+) dur=([\d.]+) resp=(.*)$", log, re.M):
    wins[m[1]] = {"t0": float(m[2]), "t1": float(m[3]), "dur": float(m[4]), "resp": m[5]}
for m in re.finditer(r"^(fs\w+) window_end=(\d+)", log, re.M):
    wins[m[1]]["end"] = int(m[2])

report = {}
for fs, w in wins.items():
    if "end" not in w:
        continue
    s, e = w["t1"] + settle, w["end"]
    pods_cpu = series(rng(f'sum by (pod,node)(rate(container_cpu_usage_seconds_total{{container!="",container!="POD",namespace!~"open5gs|influxdb|monitoring|kube-system",node=~"ran1|ran2",pod=~"{RAN_RE}"}}[1m]))', s, e), ("pod", "node"))
    pods_mem = series(rng(f'sum by (pod,node)(container_memory_working_set_bytes{{container!="",container!="POD",namespace!~"open5gs|influxdb|monitoring|kube-system",node=~"ran1|ran2",pod=~"{RAN_RE}"}})/2^20', s, e), ("pod", "node"))
    ncpu = series(rng('100*(1-avg by (instance)(rate(node_cpu_seconds_total{mode="idle"}[1m])))', s, e), ("instance",))
    nmem = series(rng('(node_memory_MemTotal_bytes-node_memory_MemAvailable_bytes)/2^30', s, e), ("instance",))
    pods = {}
    for (pod, node), v in pods_cpu.items():
        mv = pods_mem.get((pod, node), [0])
        pods[pod] = {"node": node, "cpu_cores": stats(v), "mem_mib": stats(mv)}
    # power per sample: dynamic of split pods + idle of occupied nodes
    split_pods = {k: v for k, v in pods_cpu.items() if not any(x in k[0] for x in POWER_EXCL)}
    occ = {k[1] for k in split_pods}
    n = min((len(v) for v in split_pods.values()), default=0)
    pw = [sum(v[i] for v in split_pods.values()) * DYN + sum(IDLE.get(o, 0) for o in occ) for i in range(n)]
    # readiness: first time each new split pod is Ready after t0
    rd = rng('max by (pod)(kube_pod_status_ready{namespace="ocudu",condition="true"})', int(w["t0"]) - 30, int(w["t0"]) + 900, 5)
    ready = {}
    for r in rd:
        ts = [float(t) for t, v in r["values"] if v == "1"]
        first = [float(t) for t, v in r["values"]][0]
        if ts and first > w["t0"] - 25 or (ts and ts[0] > w["t0"]):
            ready[r["metric"]["pod"]] = round(ts[0] - w["t0"], 1)
    report[fs] = {
        "ready_after_t0_s": ready,
        "orchestration_s": w["dur"], "resp": w["resp"], "window_s": e - s,
        "pods": pods,
        "node_cpu_pct": {NODES.get(k[0], k[0]): stats(v) for k, v in ncpu.items() if k[0] in NODES},
        "node_mem_gib": {NODES.get(k[0], k[0]): stats(v) for k, v in nmem.items() if k[0] in NODES},
        "power_w": stats(pw) if pw else None,
        "energy_wh_per_h": st.mean(pw) if pw else None,
        "occupied_nodes": sorted(occ),
    }
print(json.dumps(report, indent=1, default=lambda x: round(x, 3)))
