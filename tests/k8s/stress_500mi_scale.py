#!/usr/bin/env python3
"""
Kind Kubernetes 500 MiB Cgroup Memory-Saturation + Live 3 -> 5 -> 3 Scale Stress Test.

Deploys a real SolenCluster managed by solen-operator with:
  - resources.limits.memory: 500Mi (real Linux cgroup v2 memory.max!)
  - eviction: allkeys-lru (configurable), maxmemory auto-sized from cgroup v2 (or explicit)
  - proxyRedirects: true (so a standard ClusterIP Service client talks to solen-stress:6379)
  - 3 replicas -> fill to saturation -> scale 3 -> 5 under live load -> saturate 5 pods
    -> scale 5 -> 3 under live load -> post-scale-down verification

Continuously monitors every Solen pod's:
  - real Linux cgroup v2 memory.current / memory.peak / memory.events (oom_kill)
  - Prometheus /metrics (solen_used_memory_bytes, solen_evicted_keys_total, solen_keys_total,
    solen_reactor_tick_lag_ms)
  - Kubernetes container restartCount & OOMKilled status
  - In-cluster Service throughput (ops/s), p50/p99 latency, errors, and hot-key hit ratio
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


def kcmd(kcfg: str, ctx: str, *args: str) -> List[str]:
    return ["kubectl", f"--kubeconfig={kcfg}", f"--context={ctx}", *args]


def run(
    cmd: List[str],
    check: bool = True,
    capture: bool = False,
    input_str: Optional[str] = None,
) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, check=check, text=True, capture_output=capture, input=input_str)


def http_json(url: str, timeout: float = 30.0) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def get_pods_state(kcfg: str, ctx: str, ns: str, cluster_name: str) -> Dict[str, Any]:
    r = run(
        kcmd(kcfg, ctx, "-n", ns, "get", "pods", "-l", f"app.kubernetes.io/instance={cluster_name}", "-o", "json"),
        check=False,
        capture=True,
    )
    if r.returncode != 0:
        return {"ready": 0, "total": 0, "pods": {}}
    try:
        items = json.loads(r.stdout).get("items", [])
    except Exception:
        return {"ready": 0, "total": 0, "pods": {}}
    ready = 0
    pods: Dict[str, Any] = {}
    for p in items:
        name = p["metadata"]["name"]
        deleting = bool(p["metadata"].get("deletionTimestamp"))
        conds = p.get("status", {}).get("conditions", [])
        is_r = (not deleting) and any(c.get("type") == "Ready" and c.get("status") == "True" for c in conds)
        if is_r:
            ready += 1
        csts = p.get("status", {}).get("containerStatuses", [])
        restarts = int(csts[0].get("restartCount", 0)) if csts else 0
        last_reason = csts[0].get("lastState", {}).get("terminated", {}).get("reason", "") if csts else ""
        cur_reason = csts[0].get("state", {}).get("terminated", {}).get("reason", "") if csts else ""
        oom_killed = (last_reason == "OOMKilled") or (cur_reason == "OOMKilled")
        pods[name] = {
            "ready": is_r,
            "deleting": deleting,
            "restarts": restarts,
            "oom_killed": oom_killed,
            "last_reason": last_reason or cur_reason,
            "pod_ip": p.get("status", {}).get("podIP", ""),
        }
    return {"ready": ready, "total": len(items), "pods": pods}


def get_cluster_status(kcfg: str, ctx: str, ns: str, cluster_name: str) -> Dict[str, Any]:
    r = run(
        kcmd(kcfg, ctx, "-n", ns, "get", "solencluster", cluster_name, "-o", "json"),
        check=False,
        capture=True,
    )
    if r.returncode != 0:
        return {}
    try:
        return json.loads(r.stdout).get("status", {})
    except Exception:
        return {}


def probe_pod_memory_and_metrics(
    kcfg: str,
    ctx: str,
    ns: str,
    pod_name: str,
    probe_pod: str,
    cluster_name: str,
) -> Dict[str, Any]:
    """Reads live cgroup v2 memory stats via exec + Prometheus /metrics from inside the cluster."""
    out: Dict[str, Any] = {
        "cgroup_current_mib": None,
        "cgroup_peak_mib": None,
        "cgroup_max_mib": None,
        "cgroup_oom_kills": 0,
        "used_mem_mib": None,
        "max_mem_mib": None,
        "evicted_keys": None,
        "keys_total": None,
        "tick_lag_ms": None,
    }
    # 1. Read real Linux cgroup v2 files inside the Solen container
    cg = run(
        kcmd(
            kcfg, ctx, "-n", ns, "exec", pod_name, "--", "sh", "-c",
            "cat /sys/fs/cgroup/memory.current 2>/dev/null || echo 0; "
            "echo '---'; cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo 0; "
            "echo '---'; cat /sys/fs/cgroup/memory.max 2>/dev/null || echo 0; "
            "echo '---'; grep -E '^(oom_kill|oom) ' /sys/fs/cgroup/memory.events 2>/dev/null || true",
        ),
        check=False,
        capture=True,
    )
    if cg.returncode == 0 and "---" in cg.stdout:
        parts = [p.strip() for p in cg.stdout.split("---")]
        if len(parts) >= 4:
            try:
                out["cgroup_current_mib"] = round(int(parts[0]) / (1024 * 1024), 2)
            except Exception:
                pass
            try:
                out["cgroup_peak_mib"] = round(int(parts[1]) / (1024 * 1024), 2)
            except Exception:
                pass
            try:
                out["cgroup_max_mib"] = round(int(parts[2]) / (1024 * 1024), 2)
            except Exception:
                pass
            m_ok = re.search(r"oom_kill\s+(\d+)", parts[3])
            if m_ok:
                out["cgroup_oom_kills"] = int(m_ok.group(1))

    # 2. Scrape Solen /metrics from the client pod over headless DNS
    host = f"{pod_name}.{cluster_name}-headless.{ns}.svc.cluster.local"
    ms = run(
        kcmd(
            kcfg, ctx, "-n", ns, "exec", probe_pod, "--", "python3", "-c",
            f"import urllib.request; print(urllib.request.urlopen('http://{host}:9121/metrics', timeout=2).read().decode())",
        ),
        check=False,
        capture=True,
    )
    if ms.returncode == 0:
        txt = ms.stdout
        def _metric(name: str) -> Optional[float]:
            m = re.search(rf"^{name}\s+([0-9eE.+-]+)$", txt, re.M)
            return float(m.group(1)) if m else None
        def _first_metric(*names: str) -> Optional[float]:
            for nm in names:
                v = _metric(nm)
                if v is not None:
                    return v
            return None
        um = _first_metric("solen_memory_used_bytes", "solen_used_memory_bytes")
        mm = _first_metric("solen_memory_max_bytes", "solen_maxmemory_bytes")
        ev = _first_metric("solen_evicted_keys_total", "solen_evictions_total")
        kt = _metric("solen_keys_total")
        tl = _metric("solen_reactor_tick_lag_ms")
        if um is not None:
            out["used_mem_mib"] = round(um / (1024 * 1024), 2)
        if mm is not None:
            out["max_mem_mib"] = round(mm / (1024 * 1024), 2)
        if ev is not None:
            out["evicted_keys"] = int(ev)
        if kt is not None:
            out["keys_total"] = int(kt)
        if tl is not None:
            out["tick_lag_ms"] = round(tl, 1)
    return out


def wait_cluster_replicas(
    kcfg: str,
    ctx: str,
    ns: str,
    cluster_name: str,
    expected: int,
    timeout: float = 240.0,
    probe_pod: Optional[str] = None,
    require_balanced: bool = False,
) -> float:
    t0 = time.monotonic()
    dl = t0 + timeout
    want_names = sorted(f"{cluster_name}-{i}" for i in range(expected))
    while time.monotonic() < dl:
        ps = get_pods_state(kcfg, ctx, ns, cluster_name)
        st = get_cluster_status(kcfg, ctx, ns, cluster_name)
        # Fail fast if ANY pod was OOMKilled!
        for pname, pinfo in ps["pods"].items():
            if pinfo["oom_killed"] or pinfo["restarts"] > 0:
                raise RuntimeError(
                    f"FAIL FAST: pod {pname} restarted/OOMKilled during scale/wait: {pinfo}"
                )
        ready_names = sorted(k for k, v in ps["pods"].items() if v["ready"])
        if (
            ps["ready"] == expected
            and ps["total"] == expected
            and ready_names == want_names
            and int(st.get("readyReplicas", 0)) == expected
            and int(st.get("activeNodes", 0)) == expected
        ):
            if not require_balanced or not probe_pod:
                all_ok = True
                for nm in want_names:
                    rr = run(
                        kcmd(kcfg, ctx, "-n", ns, "exec", nm, "--", "/usr/local/bin/solen", "--check-ready", "127.0.0.1:6379"),
                        check=False,
                        capture=True,
                    )
                    if rr.returncode != 0:
                        all_ok = False
                        break
                if all_ok:
                    return round(time.monotonic() - t0, 2)
            else:
                hosts = ",".join(f"{cluster_name}-{i}.{cluster_name}-headless.{ns}.svc.cluster.local" for i in range(expected))
                rr = run(
                    kcmd(
                        kcfg, ctx, "-n", ns, "exec", probe_pod, "--",
                        "python3", "/usr/local/bin/solen_probe.py", "assert-topology",
                        "--hosts", hosts, "--pods", str(expected), "--groups", "12", "--rf", "3",
                        "--balanced-primaries", "--no-failed", "--wait", "5",
                    ),
                    check=False,
                    capture=True,
                )
                if rr.returncode == 0:
                    return round(time.monotonic() - t0, 2)
        time.sleep(0.5)
    ps = get_pods_state(kcfg, ctx, ns, cluster_name)
    st = get_cluster_status(kcfg, ctx, ns, cluster_name)
    raise TimeoutError(f"cluster did not converge to {expected} pods in {timeout}s: pods={ps}, status={st}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Solen Kind 500 MiB memory saturation + 3->5->3 scale stress test")
    ap.add_argument("--kubeconfig", required=True)
    ap.add_argument("--context", required=True)
    ap.add_argument("--namespace", default="solen-stress-500mi")
    ap.add_argument("--cluster-name", default="solen-stress")
    ap.add_argument("--image", default="solen:kind-test")
    ap.add_argument("--probe-image", default="solen-probe:kind-test")
    ap.add_argument("--memory-limit", default="500Mi")
    ap.add_argument("--maxmemory", default="", help="Empty = auto-size from Linux cgroup v2 memory.max")
    ap.add_argument("--eviction", default="allkeys-lru")
    ap.add_argument("--durability", default="quorum-ram")
    ap.add_argument("--cores", type=int, default=2)
    ap.add_argument("--payload-kb", type=int, default=16)
    ap.add_argument("--fill-hold-s", type=int, default=15)
    ap.add_argument("--out", default="/tmp/solen_stress_500mi.json")
    ap.add_argument("--keep-namespace", action="store_true")
    args = ap.parse_args()

    kcfg = args.kubeconfig
    ctx = args.context
    ns = args.namespace
    cname = args.cluster_name
    worker_script = Path(__file__).resolve().parent / "stress_500mi_worker.py"
    if not worker_script.exists():
        raise FileNotFoundError(f"missing {worker_script}")

    print(
        f"=== Solen Kind 500Mi Stress Test: limit={args.memory_limit} maxmemory={args.maxmemory or 'cgroup-auto'} "
        f"eviction={args.eviction} durability={args.durability} cores={args.cores} ===",
        flush=True,
    )

    run(kcmd(kcfg, ctx, "delete", "namespace", ns, "--ignore-not-found=true", "--wait=true"), check=False)
    run(kcmd(kcfg, ctx, "create", "namespace", ns))
    run(kcmd(kcfg, ctx, "-n", ns, "create", "configmap", "stress-worker-script", f"--from-file=stress_500mi_worker.py={worker_script}"))

    maxmem_line = f'  maxmemory: "{args.maxmemory}"\n' if args.maxmemory else ""
    cluster_yaml = f"""
apiVersion: solen.io/v1alpha1
kind: SolenCluster
metadata:
  name: {cname}
  namespace: {ns}
spec:
  replicas: 3
  replicationFactor: 3
  groups: 12
  cores: {args.cores}
  image: {args.image}
  durability: {args.durability}
  eviction: {args.eviction}
{maxmem_line}  proxyRedirects: true
  notReadyGraceSeconds: 30
  resources:
    requests:
      cpu: "250m"
      memory: "256Mi"
    limits:
      memory: "{args.memory_limit}"
  metrics:
    enabled: true
    port: 9121
"""
    run(kcmd(kcfg, ctx, "apply", "-f", "-"), input_str=cluster_yaml)
    boot_s = wait_cluster_replicas(kcfg, ctx, ns, cname, expected=3, timeout=180.0)
    print(f"[ok] 3-pod cluster bootstrapped in {boot_s}s", flush=True)

    svc_host = f"{cname}.{ns}.svc.cluster.local"
    client_pod = f"{cname}-client"
    client_yaml = f"""
apiVersion: v1
kind: Pod
metadata:
  name: {client_pod}
  namespace: {ns}
spec:
  restartPolicy: Never
  containers:
    - name: client
      image: {args.probe_image}
      imagePullPolicy: IfNotPresent
      command:
        - python3
        - /stress/stress_500mi_worker.py
        - --service-host
        - {svc_host}
        - --service-port
        - "6379"
        - --service-workers
        - "8"
        - --fill-workers
        - "4"
        - --hot-keys
        - "200"
        - --payload-kb
        - "{args.payload_kb}"
        - --http-port
        - "8080"
      ports:
        - containerPort: 8080
      volumeMounts:
        - name: script
          mountPath: /stress
          readOnly: true
  volumes:
    - name: script
      configMap:
        name: stress-worker-script
"""
    run(kcmd(kcfg, ctx, "apply", "-f", "-"), input_str=client_yaml)
    run(kcmd(kcfg, ctx, "-n", ns, "wait", "--for=condition=Ready", f"pod/{client_pod}", "--timeout=90s"))

    local_port = 18980
    pf = subprocess.Popen(
        kcmd(kcfg, ctx, "-n", ns, "port-forward", f"pod/{client_pod}", f"{local_port}:8080"),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    base_url = f"http://127.0.0.1:{local_port}"

    stop_monitor = threading.Event()
    pod_telemetry_samples: List[Dict[str, Any]] = []
    phase_ref = ["init"]
    oom_detected: List[str] = []
    t_start = time.monotonic()

    def _monitor_loop() -> None:
        while not stop_monitor.is_set():
            ts = round(time.monotonic() - t_start, 2)
            ps = get_pods_state(kcfg, ctx, ns, cname)
            snap: Dict[str, Any] = {"t_s": ts, "phase": phase_ref[0], "ready": ps["ready"], "total": ps["total"], "pods": {}}
            for pname in sorted(ps["pods"].keys()):
                pinfo = ps["pods"][pname]
                if pinfo["oom_killed"] or pinfo["restarts"] > 0:
                    oom_detected.append(f"t={ts}s {pname} restarts={pinfo['restarts']} reason={pinfo['last_reason']}")
                m = probe_pod_memory_and_metrics(kcfg, ctx, ns, pname, client_pod, cname) if pinfo["ready"] else {}
                if m.get("cgroup_oom_kills", 0) > 0:
                    oom_detected.append(f"t={ts}s {pname} cgroup oom_kill={m['cgroup_oom_kills']}")
                snap["pods"][pname] = {**pinfo, **m}
            pod_telemetry_samples.append(snap)
            stop_monitor.wait(2.5)

    mon_th = threading.Thread(target=_monitor_loop, daemon=True)
    phase_timings: Dict[str, Any] = {}
    worker_report: Dict[str, Any] = {}

    try:
        # Wait for service client HTTP & initial traffic
        dl = time.monotonic() + 30.0
        while time.monotonic() < dl:
            try:
                st = http_json(f"{base_url}/status", timeout=2.0)
                if st["totals"]["service_reads_ok"] >= 50 and st["totals"]["service_writes_ok"] >= 20:
                    break
            except Exception:
                pass
            time.sleep(0.3)
        else:
            raise RuntimeError("stress client pod never started service traffic")

        mon_th.start()

        # Phase 1: Baseline 3 pods
        phase_ref[0] = "1_baseline_3pods"
        http_json(f"{base_url}/phase?name=1_baseline_3pods&fill=0")
        print("[phase 1] baseline 3 pods under continuous ClusterIP Service traffic (10s)...", flush=True)
        time.sleep(10.0)

        # Phase 2: Fill 3 pods to memory saturation (wait until eviction starts, then hold saturation)
        phase_ref[0] = "2_fill_3pods_saturate"
        http_json(f"{base_url}/phase?name=2_fill_3pods_saturate&fill=1&payload_kb={args.payload_kb}&fill_pause_ms=1")
        print(f"[phase 2] filling 3 pods ({args.memory_limit} cgroup limit) until LRU eviction kicks in...", flush=True)
        sat_dl = time.monotonic() + 180.0
        eviction_started_t: Optional[float] = None
        while time.monotonic() < sat_dl:
            if oom_detected:
                raise RuntimeError(f"OOM detected during phase 2: {oom_detected}")
            if pod_telemetry_samples:
                last = pod_telemetry_samples[-1]
                tot_ev = sum((p.get("evicted_keys") or 0) for p in last["pods"].values())
                max_cg = max(((p.get("cgroup_current_mib") or 0.0) for p in last["pods"].values()), default=0.0)
                max_um = max(((p.get("used_mem_mib") or 0.0) for p in last["pods"].values()), default=0.0)
                st = http_json(f"{base_url}/status", timeout=3.0)
                fill_mib = round(st["totals"]["fill_bytes_written"] / (1024 * 1024), 1)
                print(
                    f"  [fill 3p] written={fill_mib}MiB max_used={max_um}MiB max_cgroup={max_cg}MiB "
                    f"evicted={tot_ev} svc_w={st['last_sec']['svc_w_ok']}/s svc_r={st['last_sec']['svc_r_ok']}/s "
                    f"w_p99={st['last_sec']['w_p99_ms']}ms err={st['last_sec']['svc_err']}",
                    flush=True,
                )
                if tot_ev > 0:
                    if eviction_started_t is None:
                        eviction_started_t = time.monotonic()
                        print(f"  [ok] LRU eviction active at {fill_mib} MiB written! Holding saturation {args.fill_hold_s}s...", flush=True)
                    elif time.monotonic() - eviction_started_t >= args.fill_hold_s:
                        break
            time.sleep(2.5)
        if eviction_started_t is None:
            raise RuntimeError("3-pod cluster never reached eviction within 180s")
        phase_timings["phase2_fill_3pods_reached_eviction"] = True

        # Phase 3: Scale UP 3 -> 5 WHILE FULL AND UNDER LIVE FILL + SERVICE TRAFFIC!
        phase_ref[0] = "3_scale_3_to_5_full"
        http_json(f"{base_url}/phase?name=3_scale_3_to_5_full&fill=1&payload_kb={args.payload_kb}&fill_pause_ms=3")
        print("[phase 3] scaling 3 -> 5 pods WHILE SATURATED & UNDER LIVE SERVICE LOAD...", flush=True)
        run(kcmd(kcfg, ctx, "-n", ns, "patch", "solencluster", cname, "--type=merge", "-p", '{"spec":{"replicas":5}}'))
        scale_up_s = wait_cluster_replicas(kcfg, ctx, ns, cname, expected=5, timeout=300.0, probe_pod=client_pod, require_balanced=True)
        phase_timings["scale_3_to_5_s"] = scale_up_s
        print(f"  [ok] scaled 3 -> 5 pods (balanced primaries, 0 OOMKills) in {scale_up_s}s!", flush=True)

        # Phase 4: Fill & saturate 5 pods under continuous Service load
        phase_ref[0] = "4_saturate_5pods"
        http_json(f"{base_url}/phase?name=4_saturate_5pods&fill=1&payload_kb={args.payload_kb}&fill_pause_ms=1")
        print("[phase 4] saturating 5-pod cluster under live Service traffic (20s)...", flush=True)
        for _ in range(8):
            if oom_detected:
                raise RuntimeError(f"OOM detected during phase 4: {oom_detected}")
            time.sleep(2.5)
            if pod_telemetry_samples:
                last = pod_telemetry_samples[-1]
                tot_ev = sum((p.get("evicted_keys") or 0) for p in last["pods"].values())
                max_cg = max(((p.get("cgroup_current_mib") or 0.0) for p in last["pods"].values()), default=0.0)
                min_cg = min(((p.get("cgroup_current_mib") or 9999.0) for p in last["pods"].values()), default=0.0)
                print(f"  [fill 5p] cgroup_mib=[{min_cg}..{max_cg}] evicted={tot_ev}", flush=True)

        # Phase 5: Scale DOWN 5 -> 3 WHILE FULL AND UNDER LIVE SERVICE TRAFFIC!
        phase_ref[0] = "5_scale_5_to_3_full"
        http_json(f"{base_url}/phase?name=5_scale_5_to_3_full&fill=1&payload_kb={args.payload_kb}&fill_pause_ms=4")
        print("[phase 5] scaling 5 -> 3 pods WHILE FULL (draining 2 pods onto 3 full 500Mi pods!)...", flush=True)
        run(kcmd(kcfg, ctx, "-n", ns, "patch", "solencluster", cname, "--type=merge", "-p", '{"spec":{"replicas":3}}'))
        scale_down_s = wait_cluster_replicas(kcfg, ctx, ns, cname, expected=3, timeout=300.0, probe_pod=client_pod, require_balanced=True)
        phase_timings["scale_5_to_3_s"] = scale_down_s
        print(f"  [ok] scaled 5 -> 3 pods (balanced primaries, 0 OOMKills) in {scale_down_s}s!", flush=True)

        # Phase 6: Final steady 3-pod Service traffic verification
        phase_ref[0] = "6_steady_3pods_final"
        http_json(f"{base_url}/phase?name=6_steady_3pods_final&fill=0")
        print("[phase 6] final steady 3-pod Service traffic check (10s)...", flush=True)
        time.sleep(10.0)

        stop_monitor.set()
        mon_th.join(timeout=10.0)
        worker_report = http_json(f"{base_url}/finish", timeout=60.0)
    finally:
        stop_monitor.set()
        mon_th.join(timeout=5.0)
        if pod_telemetry_samples:
            print("[diag] last 3 telemetry samples before teardown:", flush=True)
            for smp in pod_telemetry_samples[-3:]:
                print(f"  phase={smp['phase']} pods={smp['pods']}", flush=True)
        pf.terminate()
        try:
            pf.wait(timeout=5.0)
        except Exception:
            pf.kill()
        if not args.keep_namespace:
            run(kcmd(kcfg, ctx, "delete", "namespace", ns, "--ignore-not-found=true", "--wait=true"), check=False)

    # Aggregate memory & OOM stats per phase
    phase_mem: Dict[str, Dict[str, Any]] = {}
    max_cg_overall = 0.0
    max_peak_overall = 0.0
    max_used_overall = 0.0
    max_evicted_overall = 0
    max_tick_lag_overall = 0.0
    for s in pod_telemetry_samples:
        ph = s["phase"]
        pm = phase_mem.setdefault(ph, {"max_cgroup_mib": 0.0, "max_peak_mib": 0.0, "max_used_mib": 0.0, "max_evicted": 0, "max_tick_lag_ms": 0.0})
        tot_ev = 0
        for p in s["pods"].values():
            cg = p.get("cgroup_current_mib") or 0.0
            pk = p.get("cgroup_peak_mib") or 0.0
            um = p.get("used_mem_mib") or 0.0
            tl = p.get("tick_lag_ms") or 0.0
            ev = p.get("evicted_keys") or 0
            tot_ev += ev
            pm["max_cgroup_mib"] = max(pm["max_cgroup_mib"], cg)
            pm["max_peak_mib"] = max(pm["max_peak_mib"], pk)
            pm["max_used_mib"] = max(pm["max_used_mib"], um)
            pm["max_tick_lag_ms"] = max(pm["max_tick_lag_ms"], tl)
            max_cg_overall = max(max_cg_overall, cg)
            max_peak_overall = max(max_peak_overall, pk)
            max_used_overall = max(max_used_overall, um)
            max_tick_lag_overall = max(max_tick_lag_overall, tl)
        pm["max_evicted"] = max(pm["max_evicted"], tot_ev)
        max_evicted_overall = max(max_evicted_overall, tot_ev)

    report = {
        "config": {
            "memory_limit": args.memory_limit,
            "maxmemory": args.maxmemory or "cgroup-auto",
            "eviction": args.eviction,
            "durability": args.durability,
            "cores": args.cores,
            "payload_kb": args.payload_kb,
        },
        "timings": phase_timings,
        "overall": {
            "oom_detected": oom_detected,
            "max_cgroup_current_mib": round(max_cg_overall, 2),
            "max_cgroup_peak_mib": round(max_peak_overall, 2),
            "max_used_memory_mib": round(max_used_overall, 2),
            "max_evicted_keys_sum": max_evicted_overall,
            "max_reactor_tick_lag_ms": round(max_tick_lag_overall, 1),
        },
        "phase_memory": phase_mem,
        "worker": worker_report,
        "pod_telemetry_samples": pod_telemetry_samples,
    }
    Path(args.out).write_text(json.dumps(report, indent=2))

    print("\n================ 500Mi KIND STRESS TEST SUMMARY ================")
    print(f"{'Phase':24s} | {'Svc ops/s':>9s} | {'W p50/p99ms':>13s} | {'R p50/p99ms':>13s} | {'Err':>5s} | {'Hot%':>6s} | {'MaxCgrpMiB':>10s} | {'MaxUsedMiB':>10s} | {'Evicted':>8s}")
    print("-" * 120)
    psumm = worker_report.get("phase_summary", {})
    for ph in [
        "1_baseline_3pods",
        "2_fill_3pods_saturate",
        "3_scale_3_to_5_full",
        "4_saturate_5pods",
        "5_scale_5_to_3_full",
        "6_steady_3pods_final",
    ]:
        ws = psumm.get(ph, {})
        ms = phase_mem.get(ph, {})
        print(
            f"{ph:24s} | {ws.get('svc_ops_s', 0):9.1f} | "
            f"{ws.get('w_p50_ms', 0):5.2f}/{ws.get('w_p99_ms', 0):6.2f} | "
            f"{ws.get('r_p50_ms', 0):5.2f}/{ws.get('r_p99_ms', 0):6.2f} | "
            f"{ws.get('svc_err', 0):5d} | {ws.get('hot_hit_pct', 0):5.1f}% | "
            f"{ms.get('max_cgroup_mib', 0):10.1f} | {ms.get('max_used_mib', 0):10.1f} | "
            f"{ms.get('max_evicted', 0):8d}"
        )
    print(
        f"\nOVERALL: max_cgroup={max_cg_overall:.1f} MiB (peak={max_peak_overall:.1f} MiB / 500 MiB) | "
        f"max_used={max_used_overall:.1f} MiB | evicted={max_evicted_overall} | "
        f"scale 3->5={phase_timings.get('scale_3_to_5_s')}s | scale 5->3={phase_timings.get('scale_5_to_3_s')}s | "
        f"OOMKills={len(oom_detected)} | report={args.out}"
    )

    if oom_detected:
        print(f"FAIL: OOM/restarts detected: {oom_detected}", file=sys.stderr)
        sys.exit(1)
    if max_evicted_overall <= 0:
        print("FAIL: expected LRU eviction to trigger under 500Mi saturation", file=sys.stderr)
        sys.exit(1)
    # Guard against cache-wipe regressions: final steady 3-pod phase must retain both hot keys and live data!
    final_hot = psumm.get("6_steady_3pods_final", {}).get("hot_hit_pct", 0.0)
    final_samples = [s for s in pod_telemetry_samples if s["phase"] == "6_steady_3pods_final"]
    min_final_keys = 0
    if final_samples:
        last_pods = final_samples[-1].get("pods", {})
        ks = [int(p.get("keys_total") or 0) for p in last_pods.values() if p.get("ready")]
        min_final_keys = min(ks) if ks else 0
    if final_hot < 80.0:
        print(f"FAIL: hot-key hit ratio collapsed to {final_hot}% (< 80%) after 3->5->3 saturation", file=sys.stderr)
        sys.exit(1)
    if min_final_keys < 500:
        print(f"FAIL: final surviving pod retained only {min_final_keys} keys (< 500); possible over-eviction/wipe", file=sys.stderr)
        sys.exit(1)
    print(f"PASS: 500Mi cgroup memory saturation + 3->5->3 live Service stress test PASSED! (final_hot={final_hot:.1f}%, min_final_keys={min_final_keys})", flush=True)


if __name__ == "__main__":
    main()
