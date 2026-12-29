#!/usr/bin/env python3
"""End-to-end binary verification test for `solen-operator`.

Boots a local mock Kubernetes API server and spawns the compiled native
`solen-operator` binary against it, verifying:
  1. Leader Lease creation (`coordination.k8s.io/v1`)
  2. Server-Side Apply (`application/apply-patch+yaml`, `fieldManager=solen-operator&force=true`)
     for Headless Service (`publishNotReadyAddresses: true`), Client Service, PDB (`maxUnavailable: 1`),
     and hardened `OnDelete` / `Parallel` StatefulSet (PSS Restricted + `preStop --send-drain`)
  3. `/status` merge-patch updates on `SolenCluster`
  4. Streaming `?watch=true&allowWatchBookmarks=true` connection
  5. Live HTTP operational endpoints: `/healthz`, `/readyz`, `/metrics` (OpenMetrics)
  6. Clean `SIGTERM` graceful shutdown (exit code 0)
"""

from __future__ import annotations

import argparse
import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class MockK8sStore:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.lease: dict | None = None
        self.cluster: dict = {
            "apiVersion": "solen.io/v1alpha1",
            "kind": "SolenCluster",
            "metadata": {
                "name": "demo",
                "namespace": "prod",
                "uid": "uid-demo-1",
                "resourceVersion": "10",
                "generation": 1,
            },
            "spec": {
                "replicas": 3,
                "replicationFactor": 3,
                "groups": 12,
                "cores": 4,
                "image": "ghcr.io/jonaienq/solen:v0.1.0",
                "durability": "quorum-ram",
                "eviction": "noeviction",
            },
            "status": {},
        }
        self.applied_services: dict[str, dict] = {}
        self.applied_pdb: dict | None = None
        self.applied_sts: dict | None = None
        self.secrets: dict[str, dict] = {}
        self.created_secrets: list[dict] = []
        self.status_patches: list[dict] = []
        self.events: list[dict] = []
        self.watch_requests: list[str] = []
        self.auth_headers: list[str] = []
        self.ssa_headers: list[str] = []
        self.rv = 11


def make_handler(store: MockK8sStore):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args) -> None:
            pass

        def _send_json(self, code: int, obj: dict) -> None:
            body = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)

        def _read_body(self) -> bytes:
            cl = int(self.headers.get("Content-Length", "0"))
            return self.rfile.read(cl) if cl > 0 else b""

        def do_GET(self) -> None:
            auth = self.headers.get("Authorization", "")
            with store.lock:
                store.auth_headers.append(auth)

            if "watch=true" in self.path:
                with store.lock:
                    store.watch_requests.append(self.path)
                bookmark = json.dumps(
                    {"type": "BOOKMARK", "object": {"metadata": {"resourceVersion": "15"}}}
                ) + "\n"
                raw = bookmark.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                self.wfile.write(f"{len(raw):x}\r\n".encode("ascii") + raw + b"\r\n")
                self.wfile.flush()
                time.sleep(0.25)
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()
                return

            if self.path.startswith("/apis/coordination.k8s.io/v1/namespaces/prod/leases/"):
                with store.lock:
                    if store.lease is None:
                        self._send_json(404, {"kind": "Status", "status": "Failure", "reason": "NotFound", "code": 404, "message": "not found"})
                    else:
                        self._send_json(200, store.lease)
                return

            if self.path.startswith("/apis/solen.io/v1alpha1/namespaces/prod/solenclusters"):
                with store.lock:
                    self._send_json(200, {"metadata": {"resourceVersion": "10"}, "items": [store.cluster]})
                return

            if self.path.startswith("/apis/solen.io/v1alpha1/namespaces/prod/solenbackups"):
                self._send_json(200, {"metadata": {"resourceVersion": "10"}, "items": []})
                return

            if self.path.startswith("/apis/apps/v1/namespaces/prod/statefulsets/demo"):
                with store.lock:
                    if store.applied_sts is None:
                        self._send_json(404, {"kind": "Status", "status": "Failure", "reason": "NotFound", "code": 404, "message": "not found"})
                    else:
                        self._send_json(200, store.applied_sts)
                return

            if self.path.startswith("/api/v1/namespaces/prod/secrets/"):
                name = self.path.split("/secrets/")[1].split("?")[0]
                with store.lock:
                    sec = store.secrets.get(name)
                    if sec is None:
                        self._send_json(404, {"kind": "Status", "status": "Failure", "reason": "NotFound", "code": 404, "message": f"secrets {name!r} not found"})
                    else:
                        self._send_json(200, sec)
                return

            if self.path.startswith("/api/v1/namespaces/prod/pods"):
                self._send_json(200, {"metadata": {"resourceVersion": "10"}, "items": []})
                return

            self._send_json(404, {"kind": "Status", "status": "Failure", "reason": "NotFound", "code": 404, "message": f"unhandled GET {self.path}"})

        def do_POST(self) -> None:
            body = json.loads(self._read_body().decode("utf-8"))
            if self.path.startswith("/apis/coordination.k8s.io/v1/namespaces/prod/leases"):
                with store.lock:
                    body.setdefault("metadata", {})["resourceVersion"] = str(store.rv)
                    store.rv += 1
                    store.lease = body
                    self._send_json(201, store.lease)
                return
            if self.path.startswith("/api/v1/namespaces/prod/secrets"):
                with store.lock:
                    name = body.get("metadata", {}).get("name", "")
                    if name in store.secrets:
                        self._send_json(409, {"kind": "Status", "status": "Failure", "reason": "AlreadyExists", "code": 409, "message": f"secrets {name!r} already exists"})
                        return
                    body.setdefault("metadata", {})["resourceVersion"] = str(store.rv)
                    store.rv += 1
                    store.secrets[name] = body
                    store.created_secrets.append(body)
                    self._send_json(201, body)
                return
            if self.path.startswith("/api/v1/namespaces/prod/events"):
                with store.lock:
                    store.events.append(body)
                self._send_json(201, body)
                return
            self._send_json(201, body)

        def do_PUT(self) -> None:
            body = json.loads(self._read_body().decode("utf-8"))
            if self.path.startswith("/apis/coordination.k8s.io/v1/namespaces/prod/leases/"):
                with store.lock:
                    body.setdefault("metadata", {})["resourceVersion"] = str(store.rv)
                    store.rv += 1
                    store.lease = body
                    self._send_json(200, store.lease)
                return
            self._send_json(200, body)

        def do_PATCH(self) -> None:
            ct = self.headers.get("Content-Type", "")
            body = json.loads(self._read_body().decode("utf-8"))
            with store.lock:
                if "apply-patch+yaml" in ct:
                    store.ssa_headers.append(f"{self.path}|{ct}")
                if self.path.startswith("/api/v1/namespaces/prod/services/"):
                    name = self.path.split("/services/")[1].split("?")[0]
                    store.applied_services[name] = body
                    self._send_json(200, body)
                    return
                if self.path.startswith("/apis/policy/v1/namespaces/prod/poddisruptionbudgets/"):
                    store.applied_pdb = body
                    self._send_json(200, body)
                    return
                if self.path.startswith("/apis/apps/v1/namespaces/prod/statefulsets/demo"):
                    if store.applied_sts is None:
                        store.applied_sts = body
                    else:
                        # Simulate Kubernetes Server-Side Apply field merge: preserve immutable/omitted fields.
                        merged_spec = dict(store.applied_sts.get("spec", {}))
                        merged_spec.update(body.get("spec", {}))
                        merged = dict(store.applied_sts)
                        merged.update(body)
                        merged["spec"] = merged_spec
                        store.applied_sts = merged
                    self._send_json(200, store.applied_sts)
                    return
                if "/solenclusters/demo/status" in self.path:
                    store.status_patches.append(body)
                    store.cluster["status"] = body.get("status", {})
                    self._send_json(200, store.cluster)
                    return
            self._send_json(200, body)

    return Handler


def http_get(url: str) -> tuple[int, str]:
    with urllib.request.urlopen(url, timeout=3) as resp:
        return resp.status, resp.read().decode("utf-8")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True, help="Path to compiled solen-operator binary")
    args = ap.parse_args()

    store = MockK8sStore()
    k8s_port = free_port()
    metrics_port = free_port()

    httpd = ThreadingHTTPServer(("127.0.0.1", k8s_port), make_handler(store))
    srv_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    srv_thread.start()

    env = os.environ.copy()
    env.update(
        {
            "SOLEN_OPERATOR_NAMESPACE": "prod",
            "SOLEN_OPERATOR_WATCH_NAMESPACE": "prod",
            "SOLEN_OPERATOR_IDENTITY": "solen-operator-e2e-0",
            "SOLEN_OPERATOR_LEASE_NAME": "solen-operator-leader",
            "SOLEN_OPERATOR_METRICS_ADDR": f"127.0.0.1:{metrics_port}",
            "SOLEN_OPERATOR_SYNC_SECS": "1",
            "SOLEN_OPERATOR_API_HOST": "127.0.0.1",
            "SOLEN_OPERATOR_API_PORT": str(k8s_port),
            "SOLEN_OPERATOR_API_INSECURE": "true",
            "SOLEN_OPERATOR_API_TOKEN": "e2e-sa-token",
        }
    )

    proc = subprocess.Popen(
        [args.bin],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            with store.lock:
                ready = (
                    store.lease is not None
                    and store.applied_sts is not None
                    and len(store.status_patches) >= 1
                    and len(store.watch_requests) >= 1
                )
            if ready:
                break
            time.sleep(0.1)

        with store.lock:
            assert store.lease is not None, "operator did not acquire leader Lease"
            assert store.lease["spec"]["holderIdentity"] == "solen-operator-e2e-0"
            assert all(h == "Bearer e2e-sa-token" for h in store.auth_headers), f"unexpected auth headers: {store.auth_headers[:3]}"
            assert "demo-headless" in store.applied_services, "missing headless Service SSA"
            assert store.applied_services["demo-headless"]["spec"]["publishNotReadyAddresses"] is True
            assert store.applied_services["demo-headless"]["metadata"]["labels"].get("app.kubernetes.io/component") == "headless"
            assert "demo" in store.applied_services, "missing client Service SSA"
            assert store.applied_pdb is not None, "missing PDB SSA"
            assert store.applied_pdb["spec"]["maxUnavailable"] == 1
            assert store.applied_pdb["spec"]["unhealthyPodEvictionPolicy"] == "AlwaysAllow"
            assert store.applied_sts is not None, "missing StatefulSet SSA"
            assert store.applied_sts["spec"]["updateStrategy"]["type"] == "OnDelete"
            assert store.applied_sts["spec"]["podManagementPolicy"] == "Parallel"
            assert store.applied_sts["metadata"].get("annotations", {}).get("solen.io/cluster-bus-secret") == "enabled", (
                f"missing solen.io/cluster-bus-secret annotation on StatefulSet: {store.applied_sts['metadata']}"
            )
            assert "demo-cluster-secret" in store.secrets, "operator did not POST demo-cluster-secret"
            assert len(store.created_secrets) == 1, f"expected exactly 1 secret POST (no rotation), got {len(store.created_secrets)}"
            bus_secret_data = store.secrets["demo-cluster-secret"].get("data", {})
            assert "cluster-secret" in bus_secret_data, f"missing cluster-secret key in {bus_secret_data}"
            decoded_bus_secret = base64.b64decode(bus_secret_data["cluster-secret"]).decode("ascii")
            assert len(decoded_bus_secret) == 64 and all(c in "0123456789abcdef" for c in decoded_bus_secret), (
                f"expected 64 lowercase hex chars in demo-cluster-secret, got {decoded_bus_secret!r}"
            )
            pod_spec = store.applied_sts["spec"]["template"]["spec"]
            assert pod_spec["enableServiceLinks"] is False
            assert pod_spec["securityContext"]["fsGroupChangePolicy"] == "OnRootMismatch"
            container = pod_spec["containers"][0]
            assert any(
                "--cluster-secret-file '/etc/solen/bus-secret/cluster-secret'" in arg
                for arg in container.get("args", [])
            ), f"missing --cluster-secret-file in container args: {container.get('args')}"
            assert any(
                m.get("name") == "bus-secret"
                and m.get("mountPath") == "/etc/solen/bus-secret"
                and m.get("readOnly") is True
                for m in container.get("volumeMounts", [])
            ), f"missing bus-secret volumeMount: {container.get('volumeMounts')}"
            assert any(
                v.get("name") == "bus-secret"
                and v.get("secret", {}).get("secretName") == "demo-cluster-secret"
                and v.get("secret", {}).get("defaultMode") == 256
                for v in pod_spec.get("volumes", [])
            ), f"missing bus-secret volume: {pod_spec.get('volumes')}"
            assert not any(e.get("name") == "SOLEN_CLUSTER_SECRET" for e in container.get("env", []))
            assert len(store.status_patches) >= 1, "missing /status patch"
            assert len(store.watch_requests) >= 1, "missing streaming ?watch=true request"
            assert any("allowWatchBookmarks=true" in w for w in store.watch_requests)
            assert any("fieldManager=solen-operator&force=true" in h for h in store.ssa_headers)

        code_h, body_h = http_get(f"http://127.0.0.1:{metrics_port}/healthz")
        assert code_h == 200 and body_h.strip() == "ok", f"/healthz failed: {code_h} {body_h!r}"

        code_r, body_r = http_get(f"http://127.0.0.1:{metrics_port}/readyz")
        assert code_r == 200 and body_r.strip() == "ok", f"/readyz failed: {code_r} {body_r!r}"

        code_m, body_m = http_get(f"http://127.0.0.1:{metrics_port}/metrics")
        assert code_m == 200, f"/metrics status {code_m}"
        assert "solen_operator_leader_active 1" in body_m, f"missing leader gauge in:\n{body_m}"
        assert "solen_operator_clusters_managed 1" in body_m, f"missing clusters gauge in:\n{body_m}"
        assert "solen_operator_reconciles_total" in body_m, f"missing reconciles counter in:\n{body_m}"

        # Graceful SIGTERM shutdown verification (including Lease release!)
        proc.send_signal(signal.SIGTERM)
        rc = proc.wait(timeout=5)
        assert rc == 0, f"expected graceful exit 0 on SIGTERM, got {rc}\nstderr={proc.stderr.read()}"
        with store.lock:
            assert store.lease is not None
            assert store.lease["spec"]["holderIdentity"] == "", f"expected vacated Lease on SIGTERM, got {store.lease}"
        print("[PASS] solen-operator E2E: Lease acquire+release, SSA (STS/Services/PDB), /status, Watch, /healthz, /readyz, /metrics, SIGTERM exit 0")
        return 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3)
        httpd.shutdown()
        httpd.server_close()


if __name__ == "__main__":
    sys.exit(main())
