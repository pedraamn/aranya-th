# ClusterView Operator

A small Kubernetes operator that keeps an eye on your cluster's nodes and pods and shows you what's going on.

You get two things:

- **A web UI.** Every node, whether it's healthy, how full it is, and which pods are running on it. It updates live, and you can click any node or pod to see its events and logs.
- **A `ClusterView` resource.** A custom resource whose status holds a summary of the cluster (node counts, pod phases, restarts and so on), so you can check it with `kubectl get cv`.

Live demo: <http://68.183.249.19>

## Quick start

You'll need `kubectl` (1.27+), `make`, and access to a cluster. You don't have to build anything; the image is already public.

```bash
export KUBECONFIG=/path/to/kubeconfig

make deploy   # installs the CRD, the operator and two sample ClusterViews
make demo     # optional: some sample apps, including a few deliberately broken pods
make url      # prints the UI address
```

The load balancer can take a minute or two to get an IP. If your cluster doesn't have load balancers (kind, minikube, etc.), port-forward instead:

```bash
kubectl -n clusterview-system port-forward svc/clusterview-ui 8090:80
```

Then open <http://localhost:8090>.

To check it from the terminal:

```bash
kubectl get cv
# NAME      NODES   READY   PODS   RUNNING   UPDATED   AGE
# cluster   3       3       29     27        24s       63s
```

To remove everything: `make undeploy`.

## Local development

You'll need Go 1.27+, `kubectl`, and a cluster to point at. A throwaway [kind](https://kind.sigs.k8s.io/) cluster works well:

```bash
kind create cluster
make run      # installs the CRD, then runs the operator on your machine
```

`make run` uses your current kubeconfig and serves the UI at <http://localhost:8090>. In another terminal, create some ClusterViews for it to fill in:

```bash
kubectl apply -k config/samples
```

Other useful commands:

```bash
make test       # unit tests, plus envtest against a real API server (downloaded the first time)
make generate   # regenerate the CRD, RBAC and deepcopy code after changing the Go types
```

The tools it needs (`controller-gen`, `setup-envtest`) are installed into `./bin` automatically.

## Building and deploying your own image

Build and push a multi-arch image (amd64 and arm64), then deploy with it:

```bash
make docker-push IMG=docker.io/<you>/clusterview-operator:dev
make deploy      IMG=docker.io/<you>/clusterview-operator:dev
```

For a local-only build, use `make docker-build IMG=...`. `make deploy` applies the plain kustomize manifests in `config/`, so you can also apply them yourself with `kubectl apply -k config/default`.

## How it works

The operator is a single Go binary running in your cluster. When it starts, it begins watching nodes, pods and ClusterViews, and keeps an up-to-date copy of them in memory.

Two parts read from that copy:

1. **The controller.** For each ClusterView, it counts up the nodes and pods and writes the totals into the ClusterView's `status`. It writes at most once per `refreshInterval` (30s by default), so a busy rollout doesn't turn into hundreds of updates.
2. **The web server.** It serves the UI and a small JSON API. Each time the page asks for data, the server works out the numbers fresh from memory. The browser keeps a connection open, and the server tells it when something changed, so the page stays live without refreshing.

Both parts use the same counting code, so the UI and `kubectl` always agree. The only difference is that `kubectl` may be up to one refresh interval behind.

Events and logs are the exception. They aren't kept in memory; the server fetches them from the API only when you open a node or pod.

A ClusterView only has two settings:

```yaml
apiVersion: observability.aranya.tech/v1alpha1
kind: ClusterView
metadata:
  name: my-team
spec:
  namespaces: [team-a, team-b]   # leave empty to watch every namespace
  refreshInterval: 30s           # how often the status gets updated
```

The namespace filter only applies to pods. Nodes always show up, since they belong to the whole cluster.

## Design decisions

- **Keep the status small and put the details in the UI.** The ClusterView status holds counts and per-node totals, not every pod. A full pod list would get too big for a single Kubernetes object on a real cluster, and every pod restart would mean another write.
- **Serve the UI from memory.** Opening the UI costs the API server nothing, and it shows exactly what the controller sees. The tradeoff is memory: each replica holds every node and pod, so to save space I drop the bulky `managedFields` from each object.
- **Recompute everything, every time.** The controller doesn't track changes one by one. It recounts from scratch on each run, so a missed event can't leave the numbers wrong for good.
- **Only write when something changed, and not too often.** Status updates are skipped when nothing moved and limited to one per `refreshInterval`. Spec changes skip that limit and apply right away.
- **"Something changed" pings instead of pushing data.** The server tells the browser something changed, and the browser fetches a fresh snapshot. It's simple, works through any proxy, and the page never shows a half-updated state. If the live connection is blocked, the page refreshes every 10 seconds instead.
- **Two replicas.** Only the leader runs the controller, but both serve the UI. If the leader dies, the other takes over within seconds.
- **Minimal permissions.** The operator can read nodes, pods, events and logs, and can only update a ClusterView's status, never its spec. It runs as non-root with a read-only filesystem.
- **No frameworks.** The UI is plain HTML, CSS and JavaScript built into the binary, and deployment is plain kustomize. There's no build step and nothing extra to install.

## A note on security

The UI has no login. Anyone who has the URL can see your cluster's nodes, pods and logs. That's fine for a demo, but in a real cluster put it behind auth or only reach it through port-forward. You can also turn logs off with `--enable-pod-logs=false`.

The full architecture diagram, the RBAC table, the HTTP API and the test details are in [docs/DESIGN.md](docs/DESIGN.md).
