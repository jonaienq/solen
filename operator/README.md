# solen-operator

Kubernetes Operator for [Solen](../README.md), written in Blood (`0.0.26+`).

## What it manages

`solen-operator` reconciles two namespaced CRDs in API group `solen.io/v1alpha1`:

- **`SolenCluster`** (`sc`, `solen`): manages the StatefulSet, headless and client Services, `PodDisruptionBudget`, and optional Prometheus `ServiceMonitor`. Orchestrates elastic scale-up (`CLUSTER SCALEUP`), safe scale-down (`CLUSTER DRAINNODE` + `CLUSTER SAFETOEXIT`), quorum-safe rolling upgrades, NotReady pod healing, live TLS/ACL secret reloads (`ACL LOAD`), and `/scale` subresource status updates for HPA and KEDA.
- **`SolenBackup`** (`sb`): triggers on-demand or cron-scheduled `BGSAVE` snapshots on a healthy pod of the target `SolenCluster` and tracks bounded execution history up to `spec.retentionCount`.

## Safety guarantees

- **Zero-data-loss elastic scaling**: scale-down drains slot groups via `CLUSTER DRAINNODE` and waits for `CLUSTER SAFETOEXIT` before decrementing StatefulSet replicas.
- **Admission invariants via Kubernetes CEL**: `SolenCluster` and `SolenBackup` enforce invariants directly in the CRD OpenAPI v3 schema (`x-kubernetes-validations`) with no webhook server or TLS certificate bootstrap:
  - `spec.replicas >= spec.replicationFactor`
  - `spec.replicationFactor in [1, 3, 5]` (immutable after creation)
  - `spec.groups`, `spec.cores`, `spec.clientPort`, `spec.clusterBasePort`, `spec.storage.enabled`, and `spec.storage.storageClassName` are immutable after creation
  - `spec.clusterBasePort + spec.cores - 1 <= 65535`
  - `spec.tls.secretName != ''` when `spec.tls.enabled == true`
  - `spec.tls.caSecretName != ''` when `spec.tls.requireClientCert == true`
  - `spec.clusterName != ''` and `spec.retentionCount >= 1` on `SolenBackup`
- **Active-passive HA leader election**: runs `replicas: 2` by default using a `coordination.k8s.io/v1` `Lease` (`SOLEN_OPERATOR_LEASE_NAME`) with per-pod identity (`SOLEN_OPERATOR_IDENTITY`) and graceful `SIGTERM` Lease vacation for fast standby takeover.
- **PSS Restricted and file-mounted secrets**: runs as non-root UID/GID `10001`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `RuntimeDefault` seccomp profile, `enableServiceLinks: false`, and read-only `0400` file-mounted TLS/auth/ACL secrets. The operator automatically materializes per-cluster TLS Secrets into `/tmp/solen-op-tls` for multi-cluster TLS/mTLS admin connections.
- **Observability**: serves `/metrics` (Prometheus), `/healthz` (liveness), and `/readyz` (readiness) on `SOLEN_OPERATOR_METRICS_ADDR` (default `:8080`).

## CRD examples

### SolenCluster

```yaml
apiVersion: solen.io/v1alpha1
kind: SolenCluster
metadata:
  name: prod-cache
  namespace: default
spec:
  replicas: 3
  replicationFactor: 3
  groups: 12
  cores: 4
  image: ghcr.io/jonaienq/solen:v0.1.0
  durability: quorum-ram-wal
  eviction: noeviction
  storage:
    enabled: true
    size: 20Gi
  tls:
    enabled: true
    secretName: prod-cache-tls
  auth:
    secretName: prod-cache-auth
    passwordKey: password
  metrics:
    enabled: true
    port: 9121
    serviceMonitor: true
```

### HorizontalPodAutoscaler targeting `SolenCluster /scale`

`SolenCluster` implements the `/scale` subresource (`specReplicasPath: .spec.replicas`, `statusReplicasPath: .status.readyReplicas`, `labelSelectorPath: .status.selector`), allowing HPA and KEDA to target the cluster directly instead of mutating the underlying StatefulSet:

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: prod-cache
  namespace: default
spec:
  scaleTargetRef:
    apiVersion: solen.io/v1alpha1
    kind: SolenCluster
    name: prod-cache
  minReplicas: 3
  maxReplicas: 12
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70
```

### SolenBackup

```yaml
apiVersion: solen.io/v1alpha1
kind: SolenBackup
metadata:
  name: prod-cache-nightly
  namespace: default
spec:
  clusterName: prod-cache
  schedule: "0 2 * * *"
  targetPath: /var/lib/solen/backups
  retentionCount: 7
```

## Build and test

From `operator/`:

```bash
blood pkg fetch
blood check --all-errors
blood lint
blood test --guard
blood build solen_operator.main -o target/solen-operator --opt 3 --lto full
```

Build the multi-stage container image:

```bash
docker build -t ghcr.io/jonaienq/solen-operator:v0.1.0 operator/
```

### Kyverno Chainsaw Kind E2E suite

Run the declarative [Kyverno Chainsaw](https://github.com/kyverno/chainsaw) end-to-end test suite against an isolated Kind cluster (6 scenarios covering 1-pod WAL recovery, CRD CEL admission & immutability, 3-pod HA hard/graceful pod kills under continuous dual-mode VIP+Cluster client load, `3 -> 4 -> 5 -> 3 -> 4` elastic scaling + primary leadership rebalancing + PVC cleanup, rolling upgrade & broken-image rollback, mTLS + ACL zero-restart rotation, multi-pod backups, and HA operator Lease failover):

```bash
operator/tests/run_chainsaw_kind.sh
```

Run a single Chainsaw scenario (e.g. elastic scaling):

```bash
TEST_FILTER=03-elastic-scale-rebalance operator/tests/run_chainsaw_kind.sh
```

Run across the multi-version Kubernetes compatibility matrix (`v1.27` through `v1.37`):

```bash
operator/tests/run_chainsaw_k8s_matrix.sh
```

## Helm installation

Install the CRDs and operator (cluster-wide RBAC, 2 HA replicas with Lease leader election):

```bash
helm upgrade --install solen deploy/charts/solen \
  --namespace solen-system --create-namespace \
  --set operator.enabled=true \
  --set auth.autoGenerateClusterSecret=true
```

Restrict the operator to a single namespace (switches RBAC from `ClusterRole`/`ClusterRoleBinding` to namespaced `Role`/`RoleBinding`):

```bash
helm upgrade --install solen deploy/charts/solen \
  --namespace solen-system --create-namespace \
  --set operator.enabled=true \
  --set operator.watchNamespace=prod \
  --set auth.autoGenerateClusterSecret=true
```

Apply CRDs standalone:

```bash
kubectl apply -f operator/crds/
```

### Operator environment variables

| Variable | Description | Default |
|---|---|---|
| `SOLEN_OPERATOR_NAMESPACE` | Namespace used for reconciliation and Lease storage | Pod namespace (`metadata.namespace`) or `operator.watchNamespace` |
| `SOLEN_OPERATOR_WATCH_NAMESPACE` | Explicit single watched namespace when `operator.watchNamespace` is set | Unset (cluster-wide) |
| `SOLEN_OPERATOR_IDENTITY` | Unique holder identity for Lease leader election | Pod name (`metadata.name`) |
| `SOLEN_OPERATOR_METRICS_ADDR` | HTTP bind address for `/metrics`, `/healthz`, `/readyz` | `:8080` |
| `SOLEN_OPERATOR_LEASE_NAME` | `coordination.k8s.io/v1` Lease name | `<fullname>-operator-leader` |
