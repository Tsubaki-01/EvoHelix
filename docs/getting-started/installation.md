# Kubernetes & KEDA Installation Guide

This guide explains how to deploy EvoHelix on **K3s** or any standard Kubernetes `1.30+` cluster with **KEDA `v2.16+`** using the full-stack Kustomize bundle under `deploy/k8s/` (39 resources: 9 Deployments including 2-replica HA `scheduler` & `release-controller`, KEDA `0→8→0` `eval-worker`, hardened `evohelix-sandboxes`, 7 PDBs, 3 HPAs, and an optional `gvisor` overlay).

---

## Architecture of the K8s Deployment

The Kustomize layout under `deploy/k8s/` establishes strict namespace, RBAC, network, and resilience boundaries:

| File | Resource(s) | Purpose |
| :--- | :--- | :--- |
| `deploy/k8s/kustomization.yaml` | Root Kustomization | Entrypoint rendering `deploy/k8s/base` (39 Kubernetes resources) |
| `deploy/k8s/base/namespaces.yaml` | `Namespace/evohelix`, `Namespace/evohelix-sandboxes` | Separates control/worker workloads from untrusted code-execution pods |
| `deploy/k8s/base/access.yaml` | `ServiceAccount`, `Role`, `RoleBinding` | Least-privilege RBAC: `scheduler` (`warm-pool`: `get/list/watch/create/delete` pods), `worker` (`sandbox-lease`: adds `update` + `pods/exec`) |
| `deploy/k8s/base/sandbox-policy.yaml` | `NetworkPolicy/sandbox-egress`, `LimitRange/sandbox-resources` | Blocks **all** pod egress (`egress: []`) and enforces container limits (`50m/32Mi` request, `500m/128Mi` limit) in `evohelix-sandboxes` |
| `deploy/k8s/base/evaluation.yaml` | `ConfigMap/eval-services`, `Deployment/scheduler` (`replicas: 2` + anti-affinity + PDB), `Service/scheduler`, `Deployment/eval-worker` (`terminationGracePeriodSeconds: 120`, `WORKER_DRAIN_TIMEOUT=90s`, zero shell `preStop`) | HA etcd-elected evaluation scheduler and distroless-compatible KEDA workers with `/healthz` + `/readyz` probes and `resources` |
| `deploy/k8s/base/services.yaml` | 7 Deployments, 7 Services, 6 PDBs, 3 HPAs | Production workloads for `gateway` (HPA `2..10`, Downward API `GATEWAY_ID`), `replay-proxy` (HPA `2..6`), `inference-proxy` (HPA `2..6`), `model-consumer`, `release-controller` (`replicas: 2` + anti-affinity), `benchmark-service`, and `trace-ingester` |
| `deploy/k8s/base/scaler.yaml` | `ScaledObject/eval-workers` | KEDA `0 → 8 → 0` autoscaling triggered by PostgreSQL (`PENDING`/`RUNNING` count) AND Kafka (`llm.reply.events` partitions `2,3` lag) |
| `deploy/k8s/overlays/gvisor/` | Kustomize overlay | Patches `ConfigMap/eval-services` to set `SANDBOX_RUNTIME_CLASS: gvisor` for kernel-level sandbox isolation |
| `deploy/k8s/apply.py` | Python helper | Binds running Compose middleware & testbed IPs into `evohelix` Service/Endpoints and applies `kubectl apply -k deploy/k8s` |

---

## Prerequisites

- A Kubernetes cluster (tested with single-node **K3s `v1.32.4-k3s1`** / **k3d**) with a NetworkPolicy-enforcing CNI (K3s includes `kube-router` / Flannel network policy enforcement out of the box)
- `kubectl` configured against your target cluster
- **KEDA `v2.16.1+`** installed in namespace `keda` (`keda-operator`, `keda-metrics-apiserver`, `keda-admission` Running)
- Docker (for building local service and sandbox images)

### Install KEDA (If Not Already Installed)

```bash
kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v2.16.1/keda-2.16.1.yaml
kubectl -n keda rollout status deploy/keda-operator
kubectl -n keda rollout status deploy/keda-metrics-apiserver
```

---

## Step 1: Build & Load Images

Build all Go service images (`gateway`, `inference-proxy`, `replay-proxy`, `scheduler`, `worker`, `model-consumer`, `release-controller`, `benchmark-service`, `trace-ingester`) and the Python code sandbox image (`evohelix/sandbox:local`):

```bash
# Build all 9 runtime Go distroless service images
for svc in gateway inference-proxy replay-proxy scheduler worker model-consumer release-controller benchmark-service trace-ingester; do
  docker build -f deploy/Dockerfile --build-arg COMMAND="$svc" -t "evohelix/$svc:local" .
done

# Build hardened non-root Python 3.12 sandbox image (UID 1000)
docker build -t evohelix/sandbox:local deploy/k8s/sandbox
```

### Importing Local Images into K3s / k3d

Because `deploy/k8s/base/evaluation.yaml`, `deploy/k8s/base/services.yaml`, and `internal/sandbox/pool.go` set `ImagePullPolicy: IfNotPresent`, import local images into your cluster's containerd runtime (or push them to a private registry and update `image:` / `SANDBOX_IMAGE`):

```bash
IMAGES="evohelix/gateway:local evohelix/inference-proxy:local evohelix/replay-proxy:local evohelix/scheduler:local evohelix/worker:local evohelix/model-consumer:local evohelix/release-controller:local evohelix/benchmark-service:local evohelix/trace-ingester:local evohelix/sandbox:local"

# If using k3d (replace <cluster-name> with your cluster name):
k3d image import $IMAGES -c <cluster-name>

# If using native K3s on Linux:
docker save $IMAGES | sudo k3s ctr images import -
```

---

## Step 2: Deploy to Kubernetes

### Option A: Hybrid Local Setup (K3s + Compose Middleware)

If PostgreSQL, Kafka, etcd, MinIO, Redis, and `replay-proxy` are already running in Docker Compose (attached to `evohelix_default`), run `deploy/k8s/apply.py` from the repository root. It inspects container IPs on `evohelix_default`, creates matching headless `Service`/`Endpoints` in namespace `evohelix` (plus an `ExternalName` service for `kafka` in namespace `keda`), and applies all manifests in order:

```bash
# Stop Compose scheduler/worker replicas first to avoid double-consuming with K8s
docker compose -p evohelix -f deploy/docker-compose.yml -f deploy/apps.yml stop scheduler scheduler-peer worker

# Bind Compose middleware IPs into K3s and apply all manifests
python deploy/k8s/apply.py
```

### Option B: Standalone Production Cluster

For a full Kubernetes deployment backed by managed PostgreSQL, Kafka, Redis, etcd, and MinIO:

1. Update `ConfigMap/evohelix-config` in `deploy/k8s/base/config.yaml` (`models.json`, `tools.json`, `bootstrap-agent.json`) and `ConfigMap/eval-services` in `deploy/k8s/base/evaluation.yaml` (or replace sensitive API keys and DB credentials with a Kubernetes `Secret`) with your cluster endpoints, `TARGET_AGENT_URL`, `UPSTREAM_URL`, and `TOOLS_URL`.
2. Update `triggers[1].metadata.bootstrapServers` in `deploy/k8s/base/scaler.yaml` to match your Kafka bootstrap address.
3. Apply the Kustomize bundle directly (or the `gvisor` overlay when a gVisor `RuntimeClass` is installed):

```bash
# Preview rendered manifests (40 resources)
kubectl kustomize deploy/k8s

# Apply full-stack base bundle
kubectl apply -k deploy/k8s

# Or apply with gVisor RuntimeClass enabled for sandbox pods
kubectl apply -k deploy/k8s/overlays/gvisor
```

---

## Step 3: Verify Deployment, Warm Pool & Scale-to-Zero

1. **Check `scheduler` and warm sandbox pods:**

```bash
kubectl -n evohelix get deploy,pods
kubectl -n evohelix-sandboxes get pods -l app=evohelix-sandbox
```

Within a few seconds, `scheduler` acquires etcd leadership (`/evohelix/scheduler/leader`) and reconciles `SANDBOX_CAPACITY` (`4`) pre-warmed `eval-*` pods in `evohelix-sandboxes` to `Running (1/1 Ready)`.

2. **Verify KEDA `ScaledObject` readiness:**

```bash
kubectl -n evohelix get scaledobject eval-workers
kubectl -n evohelix describe scaledobject eval-workers
```

When idle, `eval-worker` sits at `0` replicas (`minReplicaCount: 0`). Submitting an evaluation job with `code` assertions wakes `eval-worker` within ~3–5 seconds via either the PostgreSQL trigger (`PENDING`/`RUNNING` rows) or the Kafka trigger (`llm.reply.events` partitions `2,3` lag), runs each untrusted script inside a freshly leased one-shot sandbox pod, deletes the pod immediately on completion, and scales `eval-worker` back to `0` after the 30-second cooldown window.

---

## Production Hardening Checklist

Before exposing EvoHelix to production workloads, review these operational controls:

- **Secrets & TLS**: Replace plaintext credentials in `ConfigMap/eval-services` with Kubernetes `Secret` objects, enable TLS on PostgreSQL (`sslmode=require`), Kafka, etcd, Redis, and MinIO, and authenticate internal HTTP APIs via ingress / service mesh mTLS.
- **Stronger Sandbox Runtime (Optional)**: `deploy/k8s/base/sandbox-policy.yaml`, `deploy/k8s/sandbox/run.py`, and `internal/sandbox/pool.go` enforce UID `1000`, read-only rootfs, dropped `ALL` Linux capabilities, `RuntimeDefault` seccomp, `64 MiB` `/tmp` `emptyDir`, `128 MiB / 500m` `LimitRange`, zero egress, `ProtectedPaths` stripping, and read-only `overlay_files` (`0444`). For multi-tenant untrusted code, deploy `deploy/k8s/overlays/gvisor` (`SANDBOX_RUNTIME_CLASS: gvisor`) or Kata Containers.
- **Multi-Replica Control-Plane HA**: Keep `Deployment/scheduler` and `Deployment/release-controller` at `replicas: 2` with pod anti-affinity and PDBs (`minAvailable: 1`) for sub-6s etcd leader failover.
- **Graceful Worker Termination**: Keep `terminationGracePeriodSeconds: 120` aligned with `WORKER_DRAIN_TIMEOUT: "90s"` so `eval-worker` finishes draining in-flight `TargetAgent`/sandbox invocations and its 4-second PG lease release cleanly during KEDA scale-down or rolling deploys.
