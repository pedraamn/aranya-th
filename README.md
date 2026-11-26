# ClusterView Operator

A Kubernetes operator, written in Go with [controller-runtime](https://github.com/kubernetes-sigs/controller-runtime), that watches a cluster's **Nodes** and **Pods**, publishes an aggregated summary into a `ClusterView` custom resource's status, and serves a web UI showing node health, capacity and how pods are distributed across nodes.

**Live deployment:** <http://68.183.249.19> (DigitalOcean LoadBalancer, plain HTTP. If your browser insists on HTTPS-only mode, click through or use the port-forward below.)

![features](https://img.shields.io/badge/live_updates-SSE-2f6feb) ![features](https://img.shields.io/badge/pod_logs-streaming-2f6feb) ![features](https://img.shields.io/badge/events-per_node%2Fpod-2f6feb) ![features](https://img.shields.io/badge/tests-unit_%2B_envtest-1f9d55)

| | |
|---|---|
| **CRD** | `ClusterView` (`observability.aranya.tech/v1alpha1`, cluster-scoped, short name `cv`). The spec sets a namespace filter and a refresh interval. The status holds node counts, ready/not-ready nodes, pods per node, pod phases, restarts and conditions. |
| **Controller** | Watches ClusterViews, Nodes and Pods through shared informers, reconciles in a level-triggered way and writes status through the status subresource, throttled by the refresh interval. |
| **API** | JSON over HTTP, served straight from the informer cache: nodes with conditions, capacity, allocatable and requested resources, plus pods per node with phase, status and restarts. Also events, pod logs (with follow) and an SSE change stream. |
| **UI** | Plain HTML/CSS/JS embedded in the binary with `go:embed`, no build step. Shows a cluster summary and a node grid with each node's pods as colored squares. Clicking a node lists its pods, conditions, resources and events. Clicking a pod shows its details, live logs and events. Updates live. |
| **Deploy** | Multi-arch distroless image, kustomize manifests, least-privilege RBAC, 2 replicas with leader election and a LoadBalancer Service. |

---

## Quick start (deploy to a cluster)

Requirements: `kubectl` ≥ 1.27 (for `-k` and `--server-side`), `make`, and a kubeconfig for the target cluster.

```bash
export KUBECONFIG=/path/to/kubeconfig

make deploy   # CRD → wait Established → RBAC + operator + Service → sample ClusterViews
make demo     # optional: demo workloads (healthy, crash-looping, completed, unschedulable pods)
make url      # prints http://<load-balancer-ip> (allow ~1–2 min for DigitalOcean to provision it)
```

The image `docker.io/pedraamy/clusterview-operator:v0.2.0` is public and built for `linux/amd64` and `linux/arm64`, so you don't need to build anything to deploy.

**Without a LoadBalancer** (kind, minikube, or if you'd rather not expose it):

```bash
kubectl -n clusterview-system port-forward svc/clusterview-ui 8090:80
open http://localhost:8090
```

**Check it's working:**

```bash
kubectl get clusterviews
# NAME      NODES   READY   PODS   RUNNING   UPDATED   AGE
# cluster   3       3       29     27        24s       63s
# demo      3       3       9      7         27s       63s

kubectl get cv cluster -o yaml          # full status: per-node pods, phases, conditions
```

**Clean up:** `make undeploy`. This removes the demo, samples, operator, RBAC and CRD.

## Local development

Requirements: Go 1.27+, Docker (for images), `kubectl`. Tool binaries (`controller-gen`, `setup-envtest`) are installed into `./bin` automatically.

```bash
make generate   # regenerate deepcopy, CRD and ClusterRole from Go types and +kubebuilder markers
make test       # unit tests + envtest (real kube-apiserver + etcd, downloaded on first run)
make run        # install the CRD, then run the operator locally against $KUBECONFIG
                # UI: http://localhost:8090   probes: :8081   metrics: :8080
kubectl apply -k config/samples   # create ClusterViews to reconcile
```

`make run` runs with `--leader-elect=false` and uses your kubeconfig's identity. To try it on a throwaway local cluster: `kind create cluster && make run`.

To build and deploy your own image:

```bash
make docker-push IMG=docker.io/<you>/clusterview-operator:dev   # buildx, amd64 + arm64
make deploy      IMG=docker.io/<you>/clusterview-operator:dev
```

### Flags

| Flag | Default | |
|---|---|---|
| `--ui-bind-address` | `:8090` | Web UI and JSON API |
| `--health-probe-bind-address` | `:8081` | `/healthz` (liveness; readiness is probed on the UI port, which opens only after the cache syncs) |
| `--metrics-bind-address` | `:8080` | Prometheus metrics from controller-runtime (`0` disables) |
| `--leader-elect` | `true` | Only the leader reconciles; every replica serves the UI |
| `--enable-pod-logs` | `true` | Turn off to stop serving logs (you can then drop `pods/log` from RBAC) |

---

## Architecture

```
                         ┌──────────────────────── operator pod (x2) ────────────────────────┐
                         │                                                                    │
  kube-apiserver ──watch──▶  Shared informer cache  (Nodes, Pods, ClusterViews;               │
        ▲                │   managedFields stripped)                                         │
        │                │      │            │                         │                     │
        │                │      │ events     │ list (in-memory)        │ event handlers      │
        │                │      ▼            ▼                         ▼                     │
        │                │  ┌─────────────────────────┐        ┌────────────────────────┐    │
        │                │  │ ClusterView reconciler  │        │ HTTP server            │    │
        │                │  │ (leader only)           │        │ (all replicas)         │    │
        │                │  │  Node/Pod → map → all   │        │  /api/state  ◀─ cache  │    │
        │   status       │  │  affected ClusterViews  │        │  /api/stream ◀─ counter│◀── browser
        └──update────────┼──│  clusterstate.Build()   │        │  /api/…/events ─┐      │    │
        │                │  │  diff → throttle → write│        │  /api/…/logs ───┤      │    │
        │                │  └─────────────────────────┘        └─────────────────┼──────┘    │
        │                │                                                       │           │
        └────────────────┼──── uncached GET events / pods/log (on demand) ───────┘           │
                         └────────────────────────────────────────────────────────────────────┘
```

**Code layout**

```
api/v1alpha1/            ClusterView types + kubebuilder markers (CRD schema, printer columns, defaults)
internal/clusterstate/   Pure aggregation: []Node + []Pod + filter → Snapshot. No I/O; shared by status and API
internal/controller/     Reconciler, watches, predicates, event fan-out, status/conditions
internal/server/         HTTP API, SSE stream, events, log streaming; runs as a manager Runnable
web/static/              index.html, app.js, style.css (embedded via go:embed in web/embed.go)
cmd/main.go              Wires the manager, controller, server, probes
config/                  crd/ rbac/ manager/ default/ samples/ demo/ (kustomize)
```

### How reconciliation works

1. **Watches.** The controller watches `ClusterView` (`For`), plus `Node` and `Pod` (`Watches` with `EnqueueRequestsFromMapFunc`). A Node event enqueues every ClusterView. A Pod event enqueues only the ClusterViews whose namespace filter includes that pod's namespace.
2. **Predicates drop noise before it reaches the queue.**
   - ClusterViews use `GenerationChangedPredicate`, so our own status writes don't retrigger the reconciler.
   - Nodes only pass on create, delete, Ready-condition flips or cordon changes. Kubelet heartbeat updates are dropped.
   - Pods only pass on create, delete, phase changes, node binding or restart-count changes.
3. **Level-triggered reconcile.** Each reconcile lists all Nodes and Pods from the cache, which is cheap because it's in memory, and recomputes the whole summary. It never applies deltas, so a dropped or coalesced event can't leave the status permanently wrong.
4. **Write only on change.** The computed status is compared semantically with the existing one, ignoring `lastUpdated`. If nothing changed, there is no API write.
5. **Throttle.** `spec.refreshInterval` is both the periodic resync and the minimum time between status writes. If state changes sooner, the reconciler returns `RequeueAfter: remaining`. The workqueue deduplicates, so any number of events in that window become one write. Spec changes (new generation) skip the throttle and apply immediately.
6. **Status.** The reconciler writes with `Status().Update()` through the status subresource. Optimistic-lock conflicts cause a quiet requeue rather than an error.
7. **Conditions.** `Ready` (summary computed) and `NodesHealthy` (False with the list of not-ready nodes) follow `metav1.Condition` semantics. `lastTransitionTime` only moves when the status value actually changes. `observedGeneration` is set on both the status and each condition.
8. **No finalizer.** The operator creates nothing outside the CR, so deleting a ClusterView needs no cleanup.

### How the UI stays live

The HTTP server registers event handlers on the same shared informers. Every Node, Pod or ClusterView change increments an atomic version counter, which is cheap and can never block an informer. Each `/api/stream` (Server-Sent Events) connection checks that counter once a second and sends `changed` if it moved, so a burst of 500 pod updates becomes one message. It also sends heartbeats so load-balancer idle timeouts don't cut the connection. The browser then re-fetches `/api/state`. If SSE is blocked, the UI falls back to polling every 10s.

## Design decisions and tradeoffs

| Decision | Why | Tradeoff |
|---|---|---|
| **Summary in CR status, details from the cache** | The status is for `kubectl`, GitOps and alerting: counts, per-node pod counts and phases. Per-pod detail would blow past etcd's ~1.5 MiB object limit on a real cluster and make every pod restart an etcd write. | Two read paths. Both use the same `clusterstate.Build`, so they can't disagree on the rules, only on timing: the status is throttled and the API is live. The UI states this. |
| **API served from the informer cache** | UI traffic costs the apiserver nothing, and the API sees exactly the state the controller sees. | Each replica holds every Pod and Node in memory. `managedFields` are stripped with a cache transform, roughly halving that. On a very large cluster you'd use metadata-only informers or a namespace-scoped cache. |
| **Events and logs are *not* cached** | Events are high-churn and only needed when someone opens a drawer. Logs are a subresource that can't be cached. Both are fetched on demand with field selectors (`involvedObject.kind/name`). | One apiserver call per drawer open. The UI refreshes events at most every 5s. |
| **Status write throttled by `refreshInterval`** | Avoids write storms during rollouts while still converging within one interval. | `kubectl get cv` can lag reality by up to `refreshInterval`. The live UI does not lag. |
| **`Status().Update()` instead of a merge patch** | Counters are required in the CRD schema. A JSON merge patch leaves out fields that are zero in both the old and new object, which the apiserver rejects. The envtest suite caught this. Update always sends the full status, and `resourceVersion` gives optimistic locking. | Occasional conflicts when the cache is stale; handled as a quiet requeue. |
| **Cluster-scoped CRD** | A ClusterView describes the whole cluster: nodes are cluster-scoped, and it may span namespaces. | Creating one requires cluster-level RBAC, which is appropriate here. |
| **Namespace filter applies to pods, not nodes or `requested`** | Nodes are cluster-wide. A node's *requested* CPU and memory include every pod on it, because hiding other teams' pods shouldn't make a full node look empty. | Documented in the node drawer's Details tab. |
| **2 replicas, leader election, UI on every replica** | The server's `NeedLeaderElection()` returns `false`. The standby replica serves traffic from its own warm cache and takes over reconciling within seconds if the leader dies. `LeaderElectionReleaseOnCancel` makes rolling updates hand off quickly. | Two caches' worth of memory and watches. |
| **SSE "invalidate" signal instead of pushing state** | Simple, stateless per client, works through every proxy, and the client always renders a consistent full snapshot. | One extra GET per change (at most 1/s per client). For huge clusters you'd push per-view diffs. |
| **Vanilla JS, no framework** | No toolchain, a single binary, easy to review. DOM is built with `createElement` and `textContent`, never `innerHTML`, so pod names and event messages can't inject markup. | More verbose than React for the drawer and tabs. |
| **kustomize instead of Helm** | Needs nothing beyond `kubectl`; the manifests are plain and reviewable. | No templated values; the image is overridden through `IMG=` in the Makefile. |
| **Requests computed with `k8s.io/component-helpers/resource.PodRequests`** | Same effective-request maths as the scheduler: init containers, sidecars, pod overhead, pod-level resources. | Requested values, not live usage. Usage would need metrics-server, which isn't guaranteed to exist. |

### Least-privilege RBAC

The ClusterRole is generated from `+kubebuilder:rbac` markers next to the code that needs each permission. The effective permissions were verified on the live cluster with `kubectl auth can-i --list --as=system:serviceaccount:clusterview-system:clusterview-operator`.

| Resource | Verbs | Used by |
|---|---|---|
| `nodes`, `pods` | `list`, `watch` | Informers. Every read, including single-object lookups, is served from the cache, so no `get`. |
| `clusterviews` | `list`, `watch` | Informer |
| `clusterviews/status` | `update` | Status writes. The operator can't modify a ClusterView's spec. |
| `events` | `list` | On-demand event lookup for the UI. No `watch` because they're not cached. |
| `pods/log` | `get` | Log viewer. Disable with `--enable-pod-logs=false` and remove this rule. |
| `leases` *(Role, own namespace)* | `get`, `create`, `update` | Leader election |
| `events` *(Role, own namespace)* | `create`, `patch` | Leader-election events |

The pod runs as non-root on a distroless image with a read-only root filesystem, all capabilities dropped and the `RuntimeDefault` seccomp profile. The namespace enforces Pod Security `restricted`.

### Security note on the public UI

The task asks for a reachable frontend, so the Service is a public LoadBalancer with **no authentication**. Anyone with the URL can read cluster topology, events and pod logs, including `kube-system` logs, because the sample `cluster` view watches all namespaces. That's acceptable for a throwaway review cluster but not for production. There you would put it behind an authenticating proxy (oauth2-proxy or an Ingress with SSO), use a `ClusterIP` Service with port-forward, or run with `--enable-pod-logs=false`.

---

## HTTP API

| Endpoint | Returns |
|---|---|
| `GET /api/views` | All ClusterViews: name, namespaces, refresh interval and status |
| `GET /api/state?view=<name>` | Full snapshot filtered by that view's namespaces (defaults to the first view, or all namespaces when none exist): summary, every node (conditions, capacity, allocatable, requested, pods by phase, pods with phase, status and restarts) and unscheduled pods |
| `GET /api/stream` | `text/event-stream`: `hello` on connect, then `changed` (≤1/s) whenever a Node, Pod or ClusterView changes |
| `GET /api/nodes/{name}/events` | Events for a node, newest first |
| `GET /api/namespaces/{ns}/pods/{name}/events` | Events for a pod |
| `GET /api/namespaces/{ns}/pods/{name}/logs` | `text/plain` logs. Query: `container`, `tailLines` (default 500, max 5000), `previous=true`, `follow=true` (streams). |

Errors are JSON: `{"error": "..."}`, with 404 for an unknown view, 403 when logs are disabled, and the API server's own status code for log errors (for example, pod not found).

```bash
curl -s http://<ip>/api/state?view=demo | jq '.summary'
curl -sN "http://<ip>/api/namespaces/demo/pods/<pod>/logs?follow=true"
```

## Testing

```
make test
ok  internal/clusterstate   coverage: 97.6%   aggregation rules, namespace filtering, kubectl-style status
ok  internal/controller     coverage: 86.8%   reconcile with fake client + fake clock: summary, filtering,
                                              no-op writes, throttling, spec-change bypass, fan-out,
                                              predicates; plus envtest (real apiserver)
ok  internal/server         coverage: 55.0%   handlers on a fake client: view selection, 404, events,
                                              logs disabled, SSE "changed" delivery
```

The **envtest** suite (`internal/controller/envtest_test.go`) starts a real kube-apiserver and etcd, installs the generated CRD and runs the real manager. It then checks the following against the real API:
- the initial summary
- that pod status updates, node readiness flips, spec changes (`observedGeneration`) and pod deletions all reach the status through the watches
- that the CRD defaults `refreshInterval` to 30s

It's skipped when `KUBEBUILDER_ASSETS` is unset, so plain `go test ./...` runs the fast unit tests only.

## What I'd do next

- An authenticating proxy, or SSO through an Ingress, in front of the UI, and RBAC-aware log access, such as impersonating the viewer or a SubjectAccessReview per request.
- Live CPU and memory usage from metrics-server, next to requests.
- A `nodeSelector` in the spec, and pod label filters.
- A Helm chart and a CI pipeline (lint, test, envtest, image build, kind e2e).
- Metadata-only informers plus targeted GETs to cut memory on clusters with 10k+ pods.
