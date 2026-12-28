#!/usr/bin/env python3
"""Zero-dependency Kubernetes StatefulSet autoscaler/reconciler for solen clusters.

Reconciles an solen StatefulSet safely across elastic scale-up and scale-down without
losing quorum or acked data:

  * Tracks live cluster membership via `CLUSTER NODES` and replica balance via
    `CLUSTER SLOTS` against pod 0 (`<sts>-0.<headless>:<client_port>`).
  * Scale-up (`desired > active`):
      1. Ensures StatefulSet `spec.replicas >= desired` (when driven by annotation
         `solen.io/target-replicas`).
      2. Waits for every joining pod (`active..desired-1`) to pass `PING`.
      3. Computes the joining peers CSV (`<id>=<sts>-<id>.<headless>:6379:16379`)
         and issues `CLUSTER SCALEUP <csv>` on pod 0.
      4. Waits until all `0..desired-1` pods are active, balanced across all
         Multi-VSR+ groups, and `CLUSTER READY` succeeds.
  * Safe scale-down (`desired < active` and `desired >= RF`):
      1. Fail-closed guard: NEVER drains or shrinks below `SOLEN_RF`.
      2. Issues `CLUSTER DRAINNODE <departing_ids>` on pod 0 BEFORE shrinking the
         StatefulSet (skipping re-issue if departing pods are already draining).
      3. Polls `CLUSTER SAFETOEXIT <id>` for every departing pod until ALL return `:1`.
      4. ONLY AFTER every departing pod reports `:1`, patches StatefulSet
         `spec.replicas` down to `desired`.

Run `python3 solen_autoscaler.py --self-test` to execute the built-in test suite.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from enum import Enum
import io
import json
import logging
import os
import signal
import socket
import ssl
import sys
import threading
import time
from typing import Any, Callable, Optional, Protocol
import unittest
import urllib.error
import urllib.request

LOG = logging.getLogger("solen-autoscaler")

# Safety caps preventing unbounded allocations when decoding RESP responses.
MAX_RESP_LINE_BYTES = 1 * 1024 * 1024
MAX_RESP_BULK_BYTES = 16 * 1024 * 1024
MAX_RESP_ARRAY_LEN = 65_536

SA_TOKEN_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/token"
SA_CA_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
SA_NAMESPACE_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

DEFAULT_TARGET_ANNOTATION = "solen.io/target-replicas"


class RespError(RuntimeError):
    """Error reply (`-...`) returned by an solen server."""


class RespProtocolError(RuntimeError):
    """Malformed or truncated RESP wire payload."""


class K8sApiError(RuntimeError):
    """Kubernetes API request failure."""


class ReconcileAction(str, Enum):
    NOOP = "noop"
    SCALED_UP = "scaled_up"
    SCALED_DOWN = "scaled_down"
    DRY_RUN = "dry_run"
    REFUSED_BELOW_RF = "refused_below_rf"
    DEGRADED_WAIT = "degraded_wait"
    TIMEOUT = "timeout"
    ERROR = "error"


@dataclass(frozen=True)
class ClusterNodeInfo:
    hex_id: str
    node_id: int
    host: str
    client_port: int
    cluster_port: int
    flags: frozenset[str]
    epoch: int
    link_state: str
    slot_ranges: tuple[str, ...]

    @property
    def is_draining(self) -> bool:
        return "nofailover" in self.flags

    @property
    def is_failed(self) -> bool:
        return "fail" in self.flags

    @property
    def is_active(self) -> bool:
        return (
            not self.is_draining
            and not self.is_failed
            and self.link_state == "connected"
        )


@dataclass(frozen=True)
class SlotGroupInfo:
    slot_start: int
    slot_end: int
    primary_id: int
    voter_ids: tuple[int, ...]


@dataclass(frozen=True)
class StatefulSetState:
    name: str
    namespace: str
    spec_replicas: int
    ready_replicas: int
    annotations: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ReconcileResult:
    action: ReconcileAction
    detail: str
    desired: Optional[int] = None
    active_count: Optional[int] = None


@dataclass(frozen=True)
class AutoscalerConfig:
    statefulset: str = "solen"
    namespace: str = "default"
    headless_service: str = "solen-headless"
    client_port: int = 6379
    cluster_port: int = 16379
    rf: int = 3
    poll_interval: float = 5.0
    op_timeout: float = 300.0
    step_poll_interval: float = 1.0
    socket_timeout: float = 5.0
    target_annotation: str = DEFAULT_TARGET_ANNOTATION
    requirepass: str = ""
    dry_run: bool = False
    pod_host_template: str = "{sts}-{id}.{headless}"

    def pod_host(self, node_id: int) -> str:
        return self.pod_host_template.format(
            sts=self.statefulset,
            id=node_id,
            headless=self.headless_service,
            namespace=self.namespace,
        )


# ---------------------------------------------------------------------------
# RESP2 Wire Codec & Socket Client
# ---------------------------------------------------------------------------


def encode_resp_command(*args: Any) -> bytes:
    """Encodes a RESP2 array of bulk strings."""
    parts: list[bytes] = [f"*{len(args)}\r\n".encode("ascii")]
    for arg in args:
        if isinstance(arg, bytes):
            raw = arg
        else:
            raw = str(arg).encode("utf-8")
        parts.append(f"${len(raw)}\r\n".encode("ascii"))
        parts.append(raw)
        parts.append(b"\r\n")
    return b"".join(parts)


class RespReader:
    """Streaming RESP2 response parser backed by a buffered binary reader."""

    def __init__(self, stream: io.BufferedIOBase) -> None:
        self._stream = stream

    def _read_line(self) -> bytes:
        line = self._stream.readline(MAX_RESP_LINE_BYTES + 2)
        if not line:
            raise RespProtocolError("unexpected EOF reading RESP line")
        if not line.endswith(b"\r\n"):
            raise RespProtocolError(f"unterminated or oversized RESP line: {line[:64]!r}")
        return line[:-2]

    def _read_exact(self, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = self._stream.read(n - len(buf))
            if not chunk:
                raise RespProtocolError(
                    f"unexpected EOF reading bulk payload ({len(buf)}/{n} bytes)"
                )
            buf.extend(chunk)
        return bytes(buf)

    def read_value(self) -> Any:
        prefix = self._stream.read(1)
        if not prefix:
            raise RespProtocolError("unexpected EOF waiting for RESP type prefix")

        if prefix == b"+":
            return self._read_line().decode("utf-8", errors="replace")

        if prefix == b"-":
            msg = self._read_line().decode("utf-8", errors="replace")
            raise RespError(msg)

        if prefix == b":":
            raw = self._read_line()
            try:
                return int(raw)
            except ValueError as exc:
                raise RespProtocolError(f"invalid RESP integer: {raw!r}") from exc

        if prefix == b"$":
            raw_len = self._read_line()
            try:
                length = int(raw_len)
            except ValueError as exc:
                raise RespProtocolError(f"invalid RESP bulk length: {raw_len!r}") from exc
            if length == -1:
                return None
            if length < 0 or length > MAX_RESP_BULK_BYTES:
                raise RespProtocolError(f"RESP bulk length out of bounds: {length}")
            payload = self._read_exact(length)
            crlf = self._read_exact(2)
            if crlf != b"\r\n":
                raise RespProtocolError("RESP bulk string missing CRLF terminator")
            return payload.decode("utf-8", errors="replace")

        if prefix == b"*":
            raw_count = self._read_line()
            try:
                count = int(raw_count)
            except ValueError as exc:
                raise RespProtocolError(f"invalid RESP array length: {raw_count!r}") from exc
            if count == -1:
                return None
            if count < 0 or count > MAX_RESP_ARRAY_LEN:
                raise RespProtocolError(f"RESP array length out of bounds: {count}")
            return [self.read_value() for _ in range(count)]

        raise RespProtocolError(f"unknown RESP type prefix: {prefix!r}")


def parse_resp_bytes(data: bytes) -> tuple[Any, bytes]:
    """Parses one RESP2 value from `data` and returns `(value, remaining_bytes)`."""
    stream = io.BytesIO(data)
    value = RespReader(stream).read_value()
    return value, stream.read()


class SolenClientProtocol(Protocol):
    def ping(self, host: str, port: int) -> bool: ...
    def cluster_nodes(self, host: str, port: int) -> list[ClusterNodeInfo]: ...
    def cluster_slots(self, host: str, port: int) -> list[SlotGroupInfo]: ...
    def cluster_ready(self, host: str, port: int) -> bool: ...
    def cluster_scaleup(self, host: str, port: int, peers_csv: str) -> int: ...
    def cluster_drainnode(self, host: str, port: int, departing_csv: str) -> int: ...
    def cluster_safetoexit(self, host: str, port: int, node_id: int) -> bool: ...


class RespClient:
    """Short-lived TCP RESP2 client with optional AUTH support."""

    def __init__(self, timeout: float = 5.0, requirepass: str = "") -> None:
        self.timeout = timeout
        self.requirepass = requirepass

    def command(self, host: str, port: int, *args: Any) -> Any:
        with socket.create_connection((host, port), timeout=self.timeout) as sock:
            sock.settimeout(self.timeout)
            reader = RespReader(sock.makefile("rb"))
            if self.requirepass:
                sock.sendall(encode_resp_command("AUTH", self.requirepass))
                auth_reply = reader.read_value()
                if auth_reply != "OK":
                    raise RespError(f"unexpected AUTH reply: {auth_reply!r}")
            sock.sendall(encode_resp_command(*args))
            return reader.read_value()

    def ping(self, host: str, port: int) -> bool:
        try:
            reply = self.command(host, port, "PING")
            return reply == "PONG"
        except (OSError, RespError, RespProtocolError):
            return False

    def cluster_nodes(self, host: str, port: int) -> list[ClusterNodeInfo]:
        raw = self.command(host, port, "CLUSTER", "NODES")
        if not isinstance(raw, str):
            raise RespProtocolError(f"expected bulk string from CLUSTER NODES, got {type(raw)}")
        return parse_cluster_nodes(raw)

    def cluster_slots(self, host: str, port: int) -> list[SlotGroupInfo]:
        raw = self.command(host, port, "CLUSTER", "SLOTS")
        if not isinstance(raw, list):
            raise RespProtocolError(f"expected array from CLUSTER SLOTS, got {type(raw)}")
        return parse_cluster_slots(raw)

    def cluster_ready(self, host: str, port: int) -> bool:
        try:
            return self.command(host, port, "CLUSTER", "READY") == "OK"
        except (OSError, RespError, RespProtocolError):
            return False

    def cluster_scaleup(self, host: str, port: int, peers_csv: str) -> int:
        reply = self.command(host, port, "CLUSTER", "SCALEUP", peers_csv)
        if not isinstance(reply, int):
            raise RespProtocolError(f"expected integer from CLUSTER SCALEUP, got {reply!r}")
        return reply

    def cluster_drainnode(self, host: str, port: int, departing_csv: str) -> int:
        reply = self.command(host, port, "CLUSTER", "DRAINNODE", departing_csv)
        if not isinstance(reply, int):
            raise RespProtocolError(f"expected integer from CLUSTER DRAINNODE, got {reply!r}")
        return reply

    def cluster_safetoexit(self, host: str, port: int, node_id: int) -> bool:
        reply = self.command(host, port, "CLUSTER", "SAFETOEXIT", str(node_id))
        if not isinstance(reply, int):
            raise RespProtocolError(f"expected integer from CLUSTER SAFETOEXIT, got {reply!r}")
        return reply == 1


# ---------------------------------------------------------------------------
# Cluster Topology & Balance Parsing
# ---------------------------------------------------------------------------


def parse_node_hex_id(hex_id: str) -> int:
    """Decodes an solen 40-char hex node ID (low 16 bits hold the numeric node_id)."""
    raw = hex_id.strip()
    if not raw:
        raise ValueError("empty hex node ID")
    return int(raw, 16) & 0xFFFF


def parse_cluster_nodes(raw: str) -> list[ClusterNodeInfo]:
    """Parses Valkey/Redis `CLUSTER NODES` lines emitted by solen."""
    nodes: list[ClusterNodeInfo] = []
    for line in raw.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        fields = stripped.split()
        if len(fields) < 8:
            raise ValueError(f"malformed CLUSTER NODES line ({len(fields)} fields): {stripped!r}")
        hex_id = fields[0]
        node_id = parse_node_hex_id(hex_id)

        endpoint = fields[1]
        if "@" in endpoint:
            host_client, cluster_port_str = endpoint.rsplit("@", 1)
            cluster_port = int(cluster_port_str)
        else:
            host_client = endpoint
            cluster_port = 0
        host_part, client_port_str = host_client.rsplit(":", 1)
        host = host_part.strip("[]")
        client_port = int(client_port_str)

        flags = frozenset(tok for tok in fields[2].split(",") if tok)
        epoch = int(fields[6])
        link_state = fields[7]
        slot_ranges = tuple(fields[8:])
        nodes.append(
            ClusterNodeInfo(
                hex_id=hex_id,
                node_id=node_id,
                host=host,
                client_port=client_port,
                cluster_port=cluster_port,
                flags=flags,
                epoch=epoch,
                link_state=link_state,
                slot_ranges=slot_ranges,
            )
        )
    return nodes


def parse_cluster_slots(raw: list[Any]) -> list[SlotGroupInfo]:
    """Parses Valkey/Redis `CLUSTER SLOTS` nested array into `SlotGroupInfo` records."""
    groups: list[SlotGroupInfo] = []
    for entry in raw:
        if not isinstance(entry, list) or len(entry) < 3:
            raise ValueError(f"malformed CLUSTER SLOTS entry: {entry!r}")
        slot_start = int(entry[0])
        slot_end = int(entry[1])
        voter_ids: list[int] = []
        for node_tuple in entry[2:]:
            if not isinstance(node_tuple, list) or len(node_tuple) < 3:
                raise ValueError(f"malformed CLUSTER SLOTS node entry: {node_tuple!r}")
            voter_ids.append(parse_node_hex_id(str(node_tuple[2])))
        groups.append(
            SlotGroupInfo(
                slot_start=slot_start,
                slot_end=slot_end,
                primary_id=voter_ids[0],
                voter_ids=tuple(voter_ids),
            )
        )
    return groups


def groups_are_balanced(
    slots: list[SlotGroupInfo],
    expected_ids: list[int],
    rf: int,
) -> bool:
    """Returns True iff every Multi-VSR+ group has RF voters strictly within `expected_ids`
    and voter counts are evenly distributed across all expected pods (spread <= 1)."""
    if not slots or not expected_ids or len(expected_ids) < rf:
        return False
    expected_set = set(expected_ids)
    counts: dict[int, int] = {nid: 0 for nid in expected_ids}

    for grp in slots:
        unique_voters = set(grp.voter_ids)
        if len(grp.voter_ids) != rf or len(unique_voters) != rf:
            return False
        if not unique_voters.issubset(expected_set):
            return False
        for vid in grp.voter_ids:
            counts[vid] += 1

    min_count = min(counts.values())
    max_count = max(counts.values())
    expected_floor = (len(slots) * rf) // len(expected_ids)
    return min_count >= expected_floor and (max_count - min_count) <= 1


def build_peers_csv(
    node_ids: list[int],
    cfg: AutoscalerConfig,
) -> str:
    """Formats `<id>=<pod_host>:<client_port>:<cluster_port>,...` for `CLUSTER SCALEUP`."""
    return ",".join(
        f"{nid}={cfg.pod_host(nid)}:{cfg.client_port}:{cfg.cluster_port}"
        for nid in sorted(node_ids)
    )


def parse_target_replicas(
    sts: StatefulSetState,
    annotation_key: str,
) -> tuple[int, bool]:
    """Resolves desired replica count from annotation (if set) or StatefulSet `spec.replicas`.

    Returns `(desired_replicas, from_annotation)`. Raises `ValueError` on malformed annotation.
    """
    raw = sts.annotations.get(annotation_key)
    if raw is None or not raw.strip():
        return sts.spec_replicas, False
    cleaned = raw.strip()
    if not cleaned.isdigit():
        raise ValueError(
            f"invalid {annotation_key} annotation value {raw!r} (expected non-negative integer)"
        )
    return int(cleaned), True


# ---------------------------------------------------------------------------
# Kubernetes API Client (zero external dependencies)
# ---------------------------------------------------------------------------


class K8sClientProtocol(Protocol):
    def get_statefulset(self, namespace: str, name: str) -> StatefulSetState: ...
    def patch_statefulset_replicas(self, namespace: str, name: str, replicas: int) -> None: ...


class InClusterK8sClient:
    """Minimal Kubernetes API client using the mounted ServiceAccount credentials."""

    def __init__(
        self,
        api_server: Optional[str] = None,
        token_path: str = SA_TOKEN_PATH,
        ca_path: str = SA_CA_PATH,
        timeout: float = 10.0,
    ) -> None:
        if api_server is None:
            host = os.environ.get("KUBERNETES_SERVICE_HOST", "")
            port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
            if not host:
                raise K8sApiError(
                    "KUBERNETES_SERVICE_HOST not set; run inside a cluster or pass --local-sts-replicas"
                )
            if ":" in host and not host.startswith("["):
                host = f"[{host}]"
            api_server = f"https://{host}:{port}"
        self.api_server = api_server.rstrip("/")
        self.token_path = token_path
        self.ca_path = ca_path
        self.timeout = timeout
        self._ssl_ctx = ssl.create_default_context(cafile=self.ca_path)

    def _read_token(self) -> str:
        # Re-read projected ServiceAccount token per request so automatic rotations work seamlessly.
        with open(self.token_path, "r", encoding="utf-8") as fh:
            token = fh.read().strip()
        if not token:
            raise K8sApiError(f"empty ServiceAccount token at {self.token_path}")
        return token

    def _request(
        self,
        method: str,
        path: str,
        body: Optional[dict[str, Any]] = None,
        content_type: str = "application/json",
    ) -> dict[str, Any]:
        url = f"{self.api_server}{path}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {
            "Authorization": f"Bearer {self._read_token()}",
            "Accept": "application/json",
        }
        if data is not None:
            headers["Content-Type"] = content_type
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout, context=self._ssl_ctx) as resp:
                payload = resp.read().decode("utf-8")
                return json.loads(payload) if payload else {}
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")[:512]
            raise K8sApiError(f"K8s API {method} {path} returned HTTP {exc.code}: {err_body}") from exc
        except urllib.error.URLError as exc:
            raise K8sApiError(f"K8s API {method} {path} failed: {exc.reason}") from exc

    def get_statefulset(self, namespace: str, name: str) -> StatefulSetState:
        path = f"/apis/apps/v1/namespaces/{namespace}/statefulsets/{name}"
        obj = self._request("GET", path)
        spec = obj.get("spec") or {}
        status = obj.get("status") or {}
        meta = obj.get("metadata") or {}
        annotations = {
            str(k): str(v) for k, v in (meta.get("annotations") or {}).items()
        }
        return StatefulSetState(
            name=name,
            namespace=namespace,
            spec_replicas=int(spec.get("replicas", 0)),
            ready_replicas=int(status.get("readyReplicas", 0)),
            annotations=annotations,
        )

    def patch_statefulset_replicas(self, namespace: str, name: str, replicas: int) -> None:
        path = f"/apis/apps/v1/namespaces/{namespace}/statefulsets/{name}"
        self._request(
            "PATCH",
            path,
            body={"spec": {"replicas": replicas}},
            content_type="application/merge-patch+json",
        )


class LocalK8sClient:
    """In-memory StatefulSet stub for `--dry-run` / local development outside Kubernetes."""

    def __init__(
        self,
        name: str,
        namespace: str,
        spec_replicas: int,
        target_replicas: Optional[int] = None,
        annotation_key: str = DEFAULT_TARGET_ANNOTATION,
    ) -> None:
        self._name = name
        self._namespace = namespace
        self._spec_replicas = spec_replicas
        self._annotations: dict[str, str] = {}
        if target_replicas is not None:
            self._annotations[annotation_key] = str(target_replicas)

    def get_statefulset(self, namespace: str, name: str) -> StatefulSetState:
        return StatefulSetState(
            name=name,
            namespace=namespace,
            spec_replicas=self._spec_replicas,
            ready_replicas=self._spec_replicas,
            annotations=dict(self._annotations),
        )

    def patch_statefulset_replicas(self, namespace: str, name: str, replicas: int) -> None:
        LOG.info(
            "[local-mode] updated StatefulSet %s/%s spec.replicas %d -> %d",
            namespace,
            name,
            self._spec_replicas,
            replicas,
        )
        self._spec_replicas = replicas


# ---------------------------------------------------------------------------
# Reconciliation Controller
# ---------------------------------------------------------------------------


class SolenAutoscaler:
    """StatefulSet reconciler guaranteeing RF-preserving scale-up and safe drain scale-down."""

    def __init__(
        self,
        cfg: AutoscalerConfig,
        k8s: K8sClientProtocol,
        solen: SolenClientProtocol,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.cfg = cfg
        self.k8s = k8s
        self.solen = solen
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn

    def _pod0(self) -> tuple[str, int]:
        return self.cfg.pod_host(0), self.cfg.client_port

    def _wait_until(
        self,
        description: str,
        predicate: Callable[[], bool],
    ) -> bool:
        deadline = self._monotonic() + self.cfg.op_timeout
        while True:
            if predicate():
                return True
            if self._monotonic() >= deadline:
                LOG.error("Timed out after %.1fs waiting for: %s", self.cfg.op_timeout, description)
                return False
            self._sleep(self.cfg.step_poll_interval)

    def reconcile_once(self) -> ReconcileResult:
        try:
            sts = self.k8s.get_statefulset(self.cfg.namespace, self.cfg.statefulset)
        except Exception as exc:
            LOG.error("Failed to fetch StatefulSet %s/%s: %s", self.cfg.namespace, self.cfg.statefulset, exc)
            return ReconcileResult(ReconcileAction.ERROR, f"k8s get_statefulset failed: {exc}")

        try:
            desired, from_annotation = parse_target_replicas(sts, self.cfg.target_annotation)
        except ValueError as exc:
            LOG.error("Fail-closed on invalid scaling annotation: %s", exc)
            return ReconcileResult(ReconcileAction.ERROR, str(exc))

        # Fail-closed RF floor guard: never allow scaling below replication factor.
        if desired < self.cfg.rf:
            msg = (
                f"refusing to scale below RF={self.cfg.rf} "
                f"(desired={desired}, spec.replicas={sts.spec_replicas}, from_annotation={from_annotation})"
            )
            LOG.error(msg)
            return ReconcileResult(ReconcileAction.REFUSED_BELOW_RF, msg, desired=desired)

        pod0_host, pod0_port = self._pod0()
        try:
            nodes = self.solen.cluster_nodes(pod0_host, pod0_port)
        except Exception as exc:
            LOG.warning("Unable to query CLUSTER NODES on %s:%d: %s", pod0_host, pod0_port, exc)
            return ReconcileResult(ReconcileAction.ERROR, f"CLUSTER NODES failed: {exc}", desired=desired)

        active_ids = sorted(n.node_id for n in nodes if n.is_active)
        draining_ids = sorted(n.node_id for n in nodes if n.is_draining)
        failed_ids = sorted(n.node_id for n in nodes if n.is_failed)
        target_ids = list(range(desired))

        # Fail closed if any surviving member in 0..min(desired, spec.replicas)-1 is currently failed.
        surviving_failed = [nid for nid in failed_ids if nid < min(desired, max(sts.spec_replicas, desired))]
        if surviving_failed:
            msg = f"cluster degraded (failed pods {surviving_failed}); postponing topology change"
            LOG.warning(msg)
            return ReconcileResult(
                ReconcileAction.DEGRADED_WAIT,
                msg,
                desired=desired,
                active_count=len(active_ids),
            )

        # ---- Scale-Up: desired > active (or missing ordinals in 0..desired-1) ----
        joining_ids = [nid for nid in target_ids if nid not in active_ids]
        if joining_ids:
            return self._reconcile_scale_up(sts, desired, active_ids, joining_ids)

        # ---- Safe Scale-Down: active pods >= desired OR StatefulSet still wider than desired ----
        departing_active = sorted((nid for nid in active_ids if nid >= desired), reverse=True)
        if departing_active or sts.spec_replicas > desired:
            departing_draining = sorted((nid for nid in draining_ids if nid >= desired), reverse=True)
            extra_sts_ordinals = list(range(sts.spec_replicas - 1, desired - 1, -1))
            departing_all = sorted(
                set(departing_active) | set(departing_draining) | set(extra_sts_ordinals),
                reverse=True,
            )
            return self._reconcile_scale_down(
                sts,
                desired,
                active_ids,
                departing_active,
                departing_all,
            )

        # ---- Steady State ----
        return ReconcileResult(
            ReconcileAction.NOOP,
            f"steady state: desired={desired}, spec.replicas={sts.spec_replicas}, active={active_ids}",
            desired=desired,
            active_count=len(active_ids),
        )

    def _reconcile_scale_up(
        self,
        sts: StatefulSetState,
        desired: int,
        active_ids: list[int],
        joining_ids: list[int],
    ) -> ReconcileResult:
        peers_csv = build_peers_csv(joining_ids, self.cfg)
        pod0_host, pod0_port = self._pod0()

        if self.cfg.dry_run:
            steps = []
            if sts.spec_replicas < desired:
                steps.append(f"PATCH StatefulSet replicas {sts.spec_replicas} -> {desired}")
            steps.append(f"wait PING on pods {joining_ids}")
            steps.append(f"CLUSTER SCALEUP {peers_csv}")
            steps.append(f"wait balanced groups across 0..{desired - 1}")
            detail = "[dry-run] scale-up plan: " + " -> ".join(steps)
            LOG.info(detail)
            return ReconcileResult(
                ReconcileAction.DRY_RUN,
                detail,
                desired=desired,
                active_count=len(active_ids),
            )

        if sts.spec_replicas < desired:
            LOG.info(
                "Scaling up StatefulSet %s/%s replicas %d -> %d before CLUSTER SCALEUP",
                self.cfg.namespace,
                self.cfg.statefulset,
                sts.spec_replicas,
                desired,
            )
            self.k8s.patch_statefulset_replicas(self.cfg.namespace, self.cfg.statefulset, desired)

        LOG.info("Waiting for joining pods %s to pass PING...", joining_ids)
        ping_ok = self._wait_until(
            f"PING on joining pods {joining_ids}",
            lambda: all(
                self.solen.ping(self.cfg.pod_host(nid), self.cfg.client_port)
                for nid in joining_ids
            ),
        )
        if not ping_ok:
            return ReconcileResult(
                ReconcileAction.TIMEOUT,
                f"timed out waiting for PING on joining pods {joining_ids}",
                desired=desired,
                active_count=len(active_ids),
            )

        LOG.info("Issuing CLUSTER SCALEUP %s on %s:%d", peers_csv, pod0_host, pod0_port)
        try:
            swaps = self.solen.cluster_scaleup(pod0_host, pod0_port, peers_csv)
        except Exception as exc:
            LOG.error("CLUSTER SCALEUP failed: %s", exc)
            return ReconcileResult(
                ReconcileAction.ERROR,
                f"CLUSTER SCALEUP failed: {exc}",
                desired=desired,
                active_count=len(active_ids),
            )
        LOG.info("CLUSTER SCALEUP scheduled %d voter swap(s); waiting for balanced groups...", swaps)

        target_ids = list(range(desired))

        def _is_balanced_and_ready() -> bool:
            try:
                cur_nodes = self.solen.cluster_nodes(pod0_host, pod0_port)
                cur_active = {n.node_id for n in cur_nodes if n.is_active}
                if not set(target_ids).issubset(cur_active):
                    return False
                slots = self.solen.cluster_slots(pod0_host, pod0_port)
                if not groups_are_balanced(slots, target_ids, self.cfg.rf):
                    return False
                return self.solen.cluster_ready(pod0_host, pod0_port)
            except Exception as exc:
                LOG.debug("Balance poll error (retrying): %s", exc)
                return False

        if not self._wait_until(f"balanced groups across {target_ids}", _is_balanced_and_ready):
            return ReconcileResult(
                ReconcileAction.TIMEOUT,
                f"timed out waiting for balanced groups across {target_ids}",
                desired=desired,
                active_count=len(active_ids),
            )

        detail = f"scaled up cluster from {len(active_ids)} to {desired} pods (added {joining_ids}, swaps={swaps})"
        LOG.info(detail)
        return ReconcileResult(
            ReconcileAction.SCALED_UP,
            detail,
            desired=desired,
            active_count=desired,
        )

    def _reconcile_scale_down(
        self,
        sts: StatefulSetState,
        desired: int,
        active_ids: list[int],
        departing_active: list[int],
        departing_all: list[int],
    ) -> ReconcileResult:
        # Second fail-closed RF check verifying surviving active nodes remain >= RF.
        surviving_active = [nid for nid in active_ids if nid < desired]
        if desired < self.cfg.rf or len(surviving_active) < self.cfg.rf:
            msg = (
                f"refusing scale-down: surviving active pods {surviving_active} "
                f"fewer than RF={self.cfg.rf}"
            )
            LOG.error(msg)
            return ReconcileResult(
                ReconcileAction.REFUSED_BELOW_RF,
                msg,
                desired=desired,
                active_count=len(active_ids),
            )

        pod0_host, pod0_port = self._pod0()
        departing_csv = ",".join(str(nid) for nid in departing_active)

        if self.cfg.dry_run:
            steps = []
            if departing_active:
                steps.append(f"CLUSTER DRAINNODE {departing_csv}")
            steps.append(f"poll CLUSTER SAFETOEXIT for {departing_all} until :1")
            if sts.spec_replicas > desired:
                steps.append(f"PATCH StatefulSet replicas {sts.spec_replicas} -> {desired}")
            detail = "[dry-run] safe scale-down plan: " + " -> ".join(steps)
            LOG.info(detail)
            return ReconcileResult(
                ReconcileAction.DRY_RUN,
                detail,
                desired=desired,
                active_count=len(active_ids),
            )

        if departing_active:
            LOG.info(
                "Issuing CLUSTER DRAINNODE %s on %s:%d BEFORE shrinking StatefulSet",
                departing_csv,
                pod0_host,
                pod0_port,
            )
            try:
                swaps = self.solen.cluster_drainnode(pod0_host, pod0_port, departing_csv)
            except Exception as exc:
                LOG.error("CLUSTER DRAINNODE failed (StatefulSet untouched): %s", exc)
                return ReconcileResult(
                    ReconcileAction.ERROR,
                    f"CLUSTER DRAINNODE failed: {exc}",
                    desired=desired,
                    active_count=len(active_ids),
                )
            LOG.info(
                "CLUSTER DRAINNODE scheduled %d voter swap(s); polling SAFETOEXIT for %s...",
                swaps,
                departing_all,
            )
        else:
            LOG.info(
                "Departing pods %s already draining; polling CLUSTER SAFETOEXIT before shrink...",
                departing_all,
            )

        def _all_safe_to_exit() -> bool:
            for nid in departing_all:
                try:
                    if not self.solen.cluster_safetoexit(pod0_host, pod0_port, nid):
                        return False
                except Exception as exc:
                    LOG.debug("SAFETOEXIT poll error for node %d (retrying): %s", nid, exc)
                    return False
            return True

        if not self._wait_until(f"CLUSTER SAFETOEXIT=1 for {departing_all}", _all_safe_to_exit):
            # Fail closed: NEVER shrink StatefulSet if any departing pod is not safe to exit.
            return ReconcileResult(
                ReconcileAction.TIMEOUT,
                f"timed out waiting for CLUSTER SAFETOEXIT=1 on {departing_all}; StatefulSet NOT shrunk",
                desired=desired,
                active_count=len(active_ids),
            )

        if sts.spec_replicas > desired:
            LOG.info(
                "All departing pods %s confirmed SAFETOEXIT=1; patching StatefulSet %s/%s replicas %d -> %d",
                departing_all,
                self.cfg.namespace,
                self.cfg.statefulset,
                sts.spec_replicas,
                desired,
            )
            self.k8s.patch_statefulset_replicas(self.cfg.namespace, self.cfg.statefulset, desired)

        detail = f"safely drained pods {departing_all} (SAFETOEXIT=1) and converged StatefulSet to {desired} replicas"
        LOG.info(detail)
        return ReconcileResult(
            ReconcileAction.SCALED_DOWN,
            detail,
            desired=desired,
            active_count=desired,
        )


# ---------------------------------------------------------------------------
# Built-in Unit Test Suite (`--self-test`)
# ---------------------------------------------------------------------------


def _make_hex_id(node_id: int) -> str:
    return f"{node_id:040x}"


def _build_cluster_nodes_text(
    node_states: list[tuple[int, str, str, list[str]]],
    headless: str = "solen-headless",
    sts: str = "solen",
    epoch: int = 1,
) -> str:
    """Helper producing authentic solen `CLUSTER NODES` text for tests."""
    lines = []
    for nid, flags, link_state, slots in node_states:
        slot_str = (" " + " ".join(slots)) if slots else ""
        lines.append(
            f"{_make_hex_id(nid)} {sts}-{nid}.{headless}:6379@16379 "
            f"{flags} - 0 0 {epoch} {link_state}{slot_str}"
        )
    return "\n".join(lines) + "\n"


def _build_balanced_slots(node_ids: list[int], num_groups: int = 12, rf: int = 3) -> list[SlotGroupInfo]:
    slots: list[SlotGroupInfo] = []
    n = len(node_ids)
    step = 16384 // num_groups
    for g in range(num_groups):
        start = g * step
        end = (g + 1) * step - 1 if g + 1 < num_groups else 16383
        voters = tuple(node_ids[(g + k) % n] for k in range(rf))
        slots.append(SlotGroupInfo(slot_start=start, slot_end=end, primary_id=voters[0], voter_ids=voters))
    return slots


class _FakeK8s:
    def __init__(self, spec_replicas: int, annotations: Optional[dict[str, str]] = None) -> None:
        self.spec_replicas = spec_replicas
        self.annotations = dict(annotations or {})
        self.patch_history: list[int] = []

    def get_statefulset(self, namespace: str, name: str) -> StatefulSetState:
        return StatefulSetState(
            name=name,
            namespace=namespace,
            spec_replicas=self.spec_replicas,
            ready_replicas=self.spec_replicas,
            annotations=dict(self.annotations),
        )

    def patch_statefulset_replicas(self, namespace: str, name: str, replicas: int) -> None:
        self.patch_history.append(replicas)
        self.spec_replicas = replicas


class _FakeSolen:
    """Programmable in-memory solen cluster mock verifying exact command order."""

    def __init__(self, active_ids: list[int], rf: int = 3, num_groups: int = 12) -> None:
        self.active_ids: set[int] = set(active_ids)
        self.draining_ids: set[int] = set()
        self.failed_ids: set[int] = set()
        self.rf = rf
        self.num_groups = num_groups
        self.slots: list[SlotGroupInfo] = _build_balanced_slots(sorted(active_ids), num_groups, rf)
        self.ready = True
        self.ping_ready_after: dict[int, int] = {}
        self.ping_calls: dict[int, int] = {}
        self.safetoexit_polls_needed: dict[int, int] = {}
        self.safetoexit_polls: dict[int, int] = {}
        self.balance_polls_needed = 0
        self.balance_polls = 0
        self.events: list[str] = []

    def ping(self, host: str, port: int) -> bool:
        nid = int(host.split(".")[0].rsplit("-", 1)[1])
        self.ping_calls[nid] = self.ping_calls.get(nid, 0) + 1
        self.events.append(f"PING:{nid}")
        return self.ping_calls[nid] >= self.ping_ready_after.get(nid, 1)

    def cluster_nodes(self, host: str, port: int) -> list[ClusterNodeInfo]:
        entries: list[tuple[int, str, str, list[str]]] = []
        all_ids = sorted(self.active_ids | self.draining_ids | self.failed_ids)
        for nid in all_ids:
            flags = ["myself"] if nid == 0 else []
            if nid in self.failed_ids:
                flags.extend(["master", "fail"])
                link = "disconnected"
            elif nid in self.draining_ids:
                flags.extend(["slave", "nofailover"])
                link = "connected"
            else:
                flags.append("master")
                link = "connected"
            entries.append((nid, ",".join(flags), link, ["0-1364"] if nid in self.active_ids else []))
        return parse_cluster_nodes(_build_cluster_nodes_text(entries))

    def cluster_slots(self, host: str, port: int) -> list[SlotGroupInfo]:
        self.balance_polls += 1
        if self.balance_polls < self.balance_polls_needed:
            # Return unbalanced 4-voter transitional state while swaps are still in flight.
            unbalanced = list(self.slots)
            first = unbalanced[0]
            unbalanced[0] = SlotGroupInfo(
                first.slot_start,
                first.slot_end,
                first.primary_id,
                first.voter_ids + (max(self.active_ids),),
            )
            return unbalanced
        return list(self.slots)

    def cluster_ready(self, host: str, port: int) -> bool:
        return self.ready

    def cluster_scaleup(self, host: str, port: int, peers_csv: str) -> int:
        self.events.append(f"SCALEUP:{peers_csv}")
        for entry in peers_csv.split(","):
            nid = int(entry.split("=", 1)[0])
            self.active_ids.add(nid)
            self.draining_ids.discard(nid)
        self.slots = _build_balanced_slots(sorted(self.active_ids), self.num_groups, self.rf)
        return 18

    def cluster_drainnode(self, host: str, port: int, departing_csv: str) -> int:
        self.events.append(f"DRAINNODE:{departing_csv}")
        for tok in departing_csv.split(","):
            nid = int(tok)
            self.active_ids.discard(nid)
            self.draining_ids.add(nid)
        self.slots = _build_balanced_slots(sorted(self.active_ids), self.num_groups, self.rf)
        return 18

    def cluster_safetoexit(self, host: str, port: int, node_id: int) -> bool:
        self.safetoexit_polls[node_id] = self.safetoexit_polls.get(node_id, 0) + 1
        needed = self.safetoexit_polls_needed.get(node_id, 1)
        safe = self.safetoexit_polls[node_id] >= needed
        self.events.append(f"SAFETOEXIT:{node_id}->{int(safe)}")
        return safe


class AutoscalerSelfTests(unittest.TestCase):
    def _make_clock(self) -> tuple[Callable[[float], None], Callable[[], float]]:
        now = [0.0]

        def _sleep(dt: float) -> None:
            now[0] += dt

        def _monotonic() -> float:
            return now[0]

        return _sleep, _monotonic

    def test_resp_wire_encode_and_parse(self) -> None:
        cmd = encode_resp_command("CLUSTER", "SCALEUP", "3=solen-3.solen-headless:6379:16379")
        self.assertEqual(
            cmd,
            b"*3\r\n$7\r\nCLUSTER\r\n$7\r\nSCALEUP\r\n$35\r\n3=solen-3.solen-headless:6379:16379\r\n",
        )
        self.assertEqual(parse_resp_bytes(b"+PONG\r\n")[0], "PONG")
        self.assertEqual(parse_resp_bytes(b":1\r\n")[0], 1)
        self.assertEqual(parse_resp_bytes(b"$5\r\nhello\r\n")[0], "hello")
        self.assertIsNone(parse_resp_bytes(b"$-1\r\n")[0])
        self.assertIsNone(parse_resp_bytes(b"*-1\r\n")[0])

        nested = (
            b"*1\r\n*5\r\n:0\r\n:1364\r\n"
            b"*3\r\n$14\r\nsolen-0.hl\r\n:6379\r\n$40\r\n"
            + _make_hex_id(0).encode("ascii")
            + b"\r\n*3\r\n$14\r\nsolen-1.hl\r\n:6379\r\n$40\r\n"
            + _make_hex_id(1).encode("ascii")
            + b"\r\n*3\r\n$14\r\nsolen-2.hl\r\n:6379\r\n$40\r\n"
            + _make_hex_id(2).encode("ascii")
            + b"\r\n"
        )
        # Fix bulk string lengths for "solen-0.hl" (10 bytes)
        nested = nested.replace(b"$14\r\nsolen-", b"$10\r\nsolen-")
        val, rem = parse_resp_bytes(nested)
        self.assertEqual(rem, b"")
        parsed_slots = parse_cluster_slots(val)
        self.assertEqual(len(parsed_slots), 1)
        self.assertEqual(parsed_slots[0].voter_ids, (0, 1, 2))

        with self.assertRaises(RespError):
            parse_resp_bytes(b"-ERR NOTREADY\r\n")

    def test_cluster_nodes_parsing_and_balance(self) -> None:
        raw = _build_cluster_nodes_text(
            [
                (0, "myself,master", "connected", ["0-1364", "4096-5460"]),
                (1, "master", "connected", ["1365-2729"]),
                (2, "master,fail", "disconnected", ["2730-4095"]),
                (3, "slave,nofailover", "connected", []),
            ]
        )
        nodes = parse_cluster_nodes(raw)
        self.assertEqual([n.node_id for n in nodes], [0, 1, 2, 3])
        self.assertTrue(nodes[0].is_active)
        self.assertTrue(nodes[1].is_active)
        self.assertTrue(nodes[2].is_failed and not nodes[2].is_active)
        self.assertTrue(nodes[3].is_draining and not nodes[3].is_active)

        bal6 = _build_balanced_slots([0, 1, 2, 3, 4, 5], num_groups=12, rf=3)
        self.assertTrue(groups_are_balanced(bal6, [0, 1, 2, 3, 4, 5], rf=3))
        self.assertFalse(groups_are_balanced(bal6, [0, 1, 2], rf=3))

        # Unbalanced 3-pod assignment cannot satisfy 6-pod balance check.
        bal3 = _build_balanced_slots([0, 1, 2], num_groups=12, rf=3)
        self.assertFalse(groups_are_balanced(bal3, [0, 1, 2, 3, 4, 5], rf=3))

    def test_scale_up_3_to_6_state_machine(self) -> None:
        sleep_fn, mono_fn = self._make_clock()
        k8s = _FakeK8s(spec_replicas=3, annotations={DEFAULT_TARGET_ANNOTATION: "6"})
        solen = _FakeSolen(active_ids=[0, 1, 2], rf=3)
        solen.ping_ready_after = {3: 1, 4: 2, 5: 2}
        solen.balance_polls_needed = 2

        ctl = SolenAutoscaler(
            AutoscalerConfig(rf=3, op_timeout=60.0, step_poll_interval=1.0),
            k8s=k8s,
            solen=solen,
            sleep_fn=sleep_fn,
            monotonic_fn=mono_fn,
        )
        res = ctl.reconcile_once()
        self.assertEqual(res.action, ReconcileAction.SCALED_UP)
        self.assertEqual(k8s.patch_history, [6])
        self.assertEqual(k8s.spec_replicas, 6)
        self.assertIn(
            "SCALEUP:3=solen-3.solen-headless:6379:16379,"
            "4=solen-4.solen-headless:6379:16379,"
            "5=solen-5.solen-headless:6379:16379",
            solen.events,
        )
        # Steady-state second pass must be a no-op.
        res2 = ctl.reconcile_once()
        self.assertEqual(res2.action, ReconcileAction.NOOP)

    def test_safe_scale_down_6_to_3_waits_for_safetoexit_before_patch(self) -> None:
        sleep_fn, mono_fn = self._make_clock()
        k8s = _FakeK8s(spec_replicas=6, annotations={DEFAULT_TARGET_ANNOTATION: "3"})
        solen = _FakeSolen(active_ids=[0, 1, 2, 3, 4, 5], rf=3)
        solen.safetoexit_polls_needed = {5: 2, 4: 3, 3: 2}

        # Assert StatefulSet has NOT been shrunk during any SAFETOEXIT poll.
        orig_safe = solen.cluster_safetoexit

        def _guarded_safe(host: str, port: int, nid: int) -> bool:
            self.assertEqual(k8s.spec_replicas, 6, "StatefulSet shrunk before SAFETOEXIT=1!")
            return orig_safe(host, port, nid)

        solen.cluster_safetoexit = _guarded_safe  # type: ignore[method-assign]

        ctl = SolenAutoscaler(
            AutoscalerConfig(rf=3, op_timeout=60.0, step_poll_interval=1.0),
            k8s=k8s,
            solen=solen,
            sleep_fn=sleep_fn,
            monotonic_fn=mono_fn,
        )
        res = ctl.reconcile_once()
        self.assertEqual(res.action, ReconcileAction.SCALED_DOWN)
        self.assertEqual(k8s.patch_history, [3])
        self.assertEqual(k8s.spec_replicas, 3)
        self.assertEqual(solen.events[0], "DRAINNODE:5,4,3")
        self.assertIn("SAFETOEXIT:4->0", solen.events)
        self.assertIn("SAFETOEXIT:4->1", solen.events)

        # Next pass is steady state even while draining pods remain in CLUSTER NODES with nofailover.
        res2 = ctl.reconcile_once()
        self.assertEqual(res2.action, ReconcileAction.NOOP)

    def test_scale_down_crash_recovery_skips_duplicate_drainnode(self) -> None:
        sleep_fn, mono_fn = self._make_clock()
        k8s = _FakeK8s(spec_replicas=6, annotations={DEFAULT_TARGET_ANNOTATION: "3"})
        solen = _FakeSolen(active_ids=[0, 1, 2], rf=3)
        solen.draining_ids = {3, 4, 5}
        solen.safetoexit_polls_needed = {5: 1, 4: 1, 3: 1}

        ctl = SolenAutoscaler(
            AutoscalerConfig(rf=3, op_timeout=60.0, step_poll_interval=1.0),
            k8s=k8s,
            solen=solen,
            sleep_fn=sleep_fn,
            monotonic_fn=mono_fn,
        )
        res = ctl.reconcile_once()
        self.assertEqual(res.action, ReconcileAction.SCALED_DOWN)
        self.assertFalse(any(ev.startswith("DRAINNODE:") for ev in solen.events))
        self.assertEqual(k8s.patch_history, [3])

    def test_fail_closed_below_rf_and_on_safetoexit_timeout(self) -> None:
        sleep_fn, mono_fn = self._make_clock()
        k8s_low = _FakeK8s(spec_replicas=3, annotations={DEFAULT_TARGET_ANNOTATION: "2"})
        solen = _FakeSolen(active_ids=[0, 1, 2], rf=3)
        ctl = SolenAutoscaler(
            AutoscalerConfig(rf=3, op_timeout=5.0, step_poll_interval=1.0),
            k8s=k8s_low,
            solen=solen,
            sleep_fn=sleep_fn,
            monotonic_fn=mono_fn,
        )
        res_low = ctl.reconcile_once()
        self.assertEqual(res_low.action, ReconcileAction.REFUSED_BELOW_RF)
        self.assertEqual(k8s_low.patch_history, [])
        self.assertEqual(solen.events, [])

        # Timeout while draining must NOT shrink StatefulSet.
        k8s_to = _FakeK8s(spec_replicas=6, annotations={DEFAULT_TARGET_ANNOTATION: "3"})
        solen_stuck = _FakeSolen(active_ids=[0, 1, 2, 3, 4, 5], rf=3)
        solen_stuck.safetoexit_polls_needed = {5: 999, 4: 999, 3: 999}
        ctl_to = SolenAutoscaler(
            AutoscalerConfig(rf=3, op_timeout=3.0, step_poll_interval=1.0),
            k8s=k8s_to,
            solen=solen_stuck,
            sleep_fn=sleep_fn,
            monotonic_fn=mono_fn,
        )
        res_to = ctl_to.reconcile_once()
        self.assertEqual(res_to.action, ReconcileAction.TIMEOUT)
        self.assertEqual(k8s_to.patch_history, [])
        self.assertEqual(k8s_to.spec_replicas, 6)

    def test_dry_run_performs_zero_mutations(self) -> None:
        sleep_fn, mono_fn = self._make_clock()
        k8s = _FakeK8s(spec_replicas=6, annotations={DEFAULT_TARGET_ANNOTATION: "3"})
        solen = _FakeSolen(active_ids=[0, 1, 2, 3, 4, 5], rf=3)
        ctl = SolenAutoscaler(
            AutoscalerConfig(rf=3, dry_run=True),
            k8s=k8s,
            solen=solen,
            sleep_fn=sleep_fn,
            monotonic_fn=mono_fn,
        )
        res = ctl.reconcile_once()
        self.assertEqual(res.action, ReconcileAction.DRY_RUN)
        self.assertEqual(k8s.patch_history, [])
        self.assertEqual(solen.events, [])

    def test_live_tcp_resp_client_with_auth(self) -> None:
        """Exercises RespClient over a real loopback TCP socket with AUTH + PING + SAFETOEXIT."""
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.bind(("127.0.0.1", 0))
        port = server.getsockname()[1]
        server.listen(4)
        stop = threading.Event()

        def _serve() -> None:
            server.settimeout(0.2)
            while not stop.is_set():
                try:
                    conn, _ = server.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                with conn:
                    rdr = RespReader(conn.makefile("rb"))
                    authed = False
                    while True:
                        try:
                            req = rdr.read_value()
                        except RespProtocolError:
                            break
                        if not isinstance(req, list) or not req:
                            break
                        cmd = str(req[0]).upper()
                        if cmd == "AUTH":
                            if len(req) == 2 and req[1] == "s3cr3t":
                                authed = True
                                conn.sendall(b"+OK\r\n")
                            else:
                                conn.sendall(b"-WRONGPASS invalid password\r\n")
                        elif not authed:
                            conn.sendall(b"-NOAUTH Authentication required\r\n")
                        elif cmd == "PING":
                            conn.sendall(b"+PONG\r\n")
                        elif cmd == "CLUSTER" and len(req) >= 3 and str(req[1]).upper() == "SAFETOEXIT":
                            conn.sendall(b":1\r\n")
                        else:
                            conn.sendall(b"-ERR unknown\r\n")

        thread = threading.Thread(target=_serve, daemon=True)
        thread.start()
        try:
            good = RespClient(timeout=2.0, requirepass="s3cr3t")
            bad = RespClient(timeout=2.0, requirepass="wrong")
            self.assertTrue(good.ping("127.0.0.1", port))
            self.assertTrue(good.cluster_safetoexit("127.0.0.1", port, 5))
            self.assertFalse(bad.ping("127.0.0.1", port))
        finally:
            stop.set()
            server.close()
            thread.join(timeout=2.0)


def _run_self_test() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(AutoscalerSelfTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


# ---------------------------------------------------------------------------
# Entrypoint & Configuration Loading
# ---------------------------------------------------------------------------


def _default_namespace() -> str:
    env_ns = os.environ.get("SOLEN_NAMESPACE", "").strip()
    if env_ns:
        return env_ns
    if os.path.exists(SA_NAMESPACE_PATH):
        with open(SA_NAMESPACE_PATH, "r", encoding="utf-8") as fh:
            ns = fh.read().strip()
            if ns:
                return ns
    return "default"


def _load_requirepass(cli_val: Optional[str]) -> str:
    if cli_val:
        return cli_val
    pw_file = os.environ.get("SOLEN_REQUIREPASS_FILE", "").strip()
    if pw_file and os.path.exists(pw_file):
        with open(pw_file, "r", encoding="utf-8") as fh:
            return fh.read().strip()
    return os.environ.get("SOLEN_REQUIREPASS", "").strip()


def _parse_args(argv: list[str]) -> argparse.Namespace:
    sts_default = os.environ.get("SOLEN_STATEFULSET", "solen").strip() or "solen"
    headless_default = os.environ.get("SOLEN_HEADLESS_SERVICE", f"{sts_default}-headless").strip()

    parser = argparse.ArgumentParser(
        description="Safe StatefulSet elastic autoscaler for solen Multi-VSR+ clusters."
    )
    parser.add_argument("--statefulset", default=sts_default)
    parser.add_argument("--namespace", default=_default_namespace())
    parser.add_argument("--headless-service", default=headless_default)
    parser.add_argument(
        "--client-port",
        type=int,
        default=int(os.environ.get("SOLEN_CLIENT_PORT", "6379")),
    )
    parser.add_argument(
        "--cluster-port",
        type=int,
        default=int(os.environ.get("SOLEN_CLUSTER_PORT", "16379")),
    )
    parser.add_argument(
        "--rf",
        type=int,
        default=int(os.environ.get("SOLEN_RF", "3")),
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=float(os.environ.get("SOLEN_POLL_INTERVAL", "5.0")),
    )
    parser.add_argument(
        "--op-timeout",
        type=float,
        default=float(os.environ.get("SOLEN_OP_TIMEOUT", "300.0")),
    )
    parser.add_argument(
        "--target-annotation",
        default=os.environ.get("SOLEN_TARGET_ANNOTATION", DEFAULT_TARGET_ANNOTATION),
    )
    parser.add_argument(
        "--pod-host-template",
        default=os.environ.get("SOLEN_POD_HOST_TEMPLATE", "{sts}-{id}.{headless}"),
    )
    parser.add_argument("--requirepass", default=None)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=os.environ.get("SOLEN_DRY_RUN", "").lower() in ("1", "true", "yes"),
    )
    parser.add_argument("--once", action="store_true", help="Run one reconciliation cycle and exit")
    parser.add_argument(
        "--local-sts-replicas",
        type=int,
        default=None,
        help="Run without Kubernetes API using a local simulated StatefulSet replica count",
    )
    parser.add_argument(
        "--local-target-replicas",
        type=int,
        default=None,
        help="Optional target replica annotation when running with --local-sts-replicas",
    )
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit tests and exit")
    parser.add_argument(
        "--log-level",
        default=os.environ.get("SOLEN_LOG_LEVEL", "INFO"),
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = _parse_args(sys.argv[1:] if argv is None else argv)

    if args.self_test:
        return _run_self_test()

    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    if args.rf < 1:
        LOG.error("SOLEN_RF must be >= 1, got %d", args.rf)
        return 2

    cfg = AutoscalerConfig(
        statefulset=args.statefulset,
        namespace=args.namespace,
        headless_service=args.headless_service,
        client_port=args.client_port,
        cluster_port=args.cluster_port,
        rf=args.rf,
        poll_interval=args.poll_interval,
        op_timeout=args.op_timeout,
        target_annotation=args.target_annotation,
        requirepass=_load_requirepass(args.requirepass),
        dry_run=args.dry_run,
        pod_host_template=args.pod_host_template,
    )

    k8s: K8sClientProtocol
    if args.local_sts_replicas is not None:
        k8s = LocalK8sClient(
            name=cfg.statefulset,
            namespace=cfg.namespace,
            spec_replicas=args.local_sts_replicas,
            target_replicas=args.local_target_replicas,
            annotation_key=cfg.target_annotation,
        )
    else:
        k8s = InClusterK8sClient()

    solen = RespClient(timeout=cfg.socket_timeout, requirepass=cfg.requirepass)
    ctl = SolenAutoscaler(cfg=cfg, k8s=k8s, solen=solen)

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: Any) -> None:
        LOG.info("Received signal %d; shutting down gracefully", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    LOG.info(
        "Starting solen-autoscaler for StatefulSet %s/%s (headless=%s, rf=%d, dry_run=%s, poll=%.1fs)",
        cfg.namespace,
        cfg.statefulset,
        cfg.headless_service,
        cfg.rf,
        cfg.dry_run,
        cfg.poll_interval,
    )

    if args.once:
        res = ctl.reconcile_once()
        LOG.info("Reconcile result: %s (%s)", res.action.value, res.detail)
        return 0 if res.action not in (ReconcileAction.ERROR, ReconcileAction.TIMEOUT) else 1

    while not stop_event.is_set():
        res = ctl.reconcile_once()
        if res.action == ReconcileAction.NOOP:
            LOG.debug("%s", res.detail)
        else:
            LOG.info("Reconcile result: %s (%s)", res.action.value, res.detail)
        stop_event.wait(cfg.poll_interval)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
