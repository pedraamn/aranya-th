// Package clusterstate turns raw Node and Pod objects into the aggregated view
// shared by the ClusterView status and the HTTP API. It is pure (no client, no
// I/O) so the aggregation rules can be unit-tested in isolation.
package clusterstate

import (
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcehelper "k8s.io/component-helpers/resource"
)

// NamespaceFilter reports whether pods in a namespace are in scope.
type NamespaceFilter func(namespace string) bool

// AllNamespaces is a filter that accepts every namespace.
func AllNamespaces(string) bool { return true }

// Snapshot is a point-in-time, filtered view of the cluster.
type Snapshot struct {
	GeneratedAt time.Time `json:"generatedAt"`
	Summary     Summary   `json:"summary"`
	Nodes       []Node    `json:"nodes"`
	// Unscheduled holds in-scope pods that are not bound to any node.
	Unscheduled []Pod `json:"unscheduled"`
}

// Summary holds cluster-wide counters.
type Summary struct {
	Nodes         int            `json:"nodes"`
	ReadyNodes    int            `json:"readyNodes"`
	NotReadyNodes int            `json:"notReadyNodes"`
	Pods          int            `json:"pods"`
	Unscheduled   int            `json:"unscheduled"`
	PodPhases     map[string]int `json:"podPhases"`
	Restarts      int            `json:"restarts"`
	Capacity      Resources      `json:"capacity"`
	Allocatable   Resources      `json:"allocatable"`
	Requested     Resources      `json:"requested"`
}

// Resources is a compact, JSON-friendly resource triple.
type Resources struct {
	CPUMilli    int64 `json:"cpuMilli"`
	MemoryBytes int64 `json:"memoryBytes"`
	Pods        int64 `json:"pods"`
}

func (r *Resources) add(o Resources) {
	r.CPUMilli += o.CPUMilli
	r.MemoryBytes += o.MemoryBytes
	r.Pods += o.Pods
}

func resourcesFrom(l corev1.ResourceList) Resources {
	var r Resources
	if q, ok := l[corev1.ResourceCPU]; ok {
		r.CPUMilli = q.MilliValue()
	}
	if q, ok := l[corev1.ResourceMemory]; ok {
		r.MemoryBytes = q.Value()
	}
	if q, ok := l[corev1.ResourcePods]; ok {
		r.Pods = q.Value()
	}
	return r
}

// Node is the API representation of a node and the in-scope pods bound to it.
type Node struct {
	Name             string            `json:"name"`
	Ready            bool              `json:"ready"`
	Unschedulable    bool              `json:"unschedulable"`
	Roles            []string          `json:"roles"`
	InternalIP       string            `json:"internalIP,omitempty"`
	ExternalIP       string            `json:"externalIP,omitempty"`
	KubeletVersion   string            `json:"kubeletVersion"`
	OSImage          string            `json:"osImage"`
	Architecture     string            `json:"architecture"`
	ContainerRuntime string            `json:"containerRuntime"`
	CreatedAt        time.Time         `json:"createdAt"`
	Labels           map[string]string `json:"labels,omitempty"`
	Taints           []string          `json:"taints"`
	Conditions       []Condition       `json:"conditions"`
	Capacity         Resources         `json:"capacity"`
	Allocatable      Resources         `json:"allocatable"`
	// Requested is the sum of effective requests of non-terminal pods bound to
	// the node, across all namespaces (scheduling pressure is not filtered).
	Requested Resources      `json:"requested"`
	PodPhases map[string]int `json:"podPhases"`
	Pods      []Pod          `json:"pods"`
}

// Condition mirrors a node condition.
type Condition struct {
	Type               string    `json:"type"`
	Status             string    `json:"status"`
	Reason             string    `json:"reason,omitempty"`
	Message            string    `json:"message,omitempty"`
	LastTransitionTime time.Time `json:"lastTransitionTime"`
}

// Pod is the API representation of a pod.
type Pod struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	NodeName  string `json:"nodeName,omitempty"`
	Phase     string `json:"phase"`
	// Status is a kubectl-style display status (e.g. CrashLoopBackOff,
	// Terminating) that is more informative than the phase alone.
	Status          string    `json:"status"`
	PodIP           string    `json:"podIP,omitempty"`
	Restarts        int       `json:"restarts"`
	ReadyContainers int       `json:"readyContainers"`
	TotalContainers int       `json:"totalContainers"`
	Containers      []string  `json:"containers"`
	Owner           string    `json:"owner,omitempty"`
	CreatedAt       time.Time `json:"createdAt"`
	Requests        Resources `json:"requests"`
	// Terminal is true for Succeeded/Failed pods, which no longer hold
	// node resources.
	Terminal bool `json:"-"`
}

// Build aggregates nodes and pods into a Snapshot. Pods outside the filter are
// excluded from counts and pod lists, but still contribute to each node's
// Requested resources so the capacity picture stays truthful.
func Build(nodes []corev1.Node, pods []corev1.Pod, inScope NamespaceFilter, now time.Time) Snapshot {
	if inScope == nil {
		inScope = AllNamespaces
	}
	snap := Snapshot{
		GeneratedAt: now,
		Summary:     Summary{PodPhases: map[string]int{}},
		Nodes:       make([]Node, 0, len(nodes)),
		Unscheduled: []Pod{},
	}

	byName := make(map[string]int, len(nodes))
	for i := range nodes {
		n := toNode(&nodes[i])
		byName[n.Name] = len(snap.Nodes)
		snap.Nodes = append(snap.Nodes, n)

		snap.Summary.Nodes++
		if n.Ready {
			snap.Summary.ReadyNodes++
		} else {
			snap.Summary.NotReadyNodes++
		}
		snap.Summary.Capacity.add(n.Capacity)
		snap.Summary.Allocatable.add(n.Allocatable)
	}

	for i := range pods {
		p := toPod(&pods[i])
		idx, bound := byName[p.NodeName]

		if bound && !p.Terminal {
			snap.Nodes[idx].Requested.add(p.Requests)
			snap.Summary.Requested.add(p.Requests)
		}
		if !inScope(p.Namespace) {
			continue
		}

		snap.Summary.Pods++
		snap.Summary.PodPhases[p.Phase]++
		snap.Summary.Restarts += p.Restarts

		switch {
		case p.NodeName == "":
			snap.Summary.Unscheduled++
			snap.Unscheduled = append(snap.Unscheduled, p)
		case bound:
			n := &snap.Nodes[idx]
			n.Pods = append(n.Pods, p)
			n.PodPhases[p.Phase]++
		default:
			// Bound to a node we have not observed (e.g. node just deleted):
			// still counted in the summary, not attributed to any node.
		}
	}

	sort.Slice(snap.Nodes, func(i, j int) bool { return snap.Nodes[i].Name < snap.Nodes[j].Name })
	for i := range snap.Nodes {
		sortPods(snap.Nodes[i].Pods)
	}
	sortPods(snap.Unscheduled)
	return snap
}

func sortPods(ps []Pod) {
	sort.Slice(ps, func(i, j int) bool {
		if ps[i].Namespace != ps[j].Namespace {
			return ps[i].Namespace < ps[j].Namespace
		}
		return ps[i].Name < ps[j].Name
	})
}

func toNode(n *corev1.Node) Node {
	out := Node{
		Name:             n.Name,
		Unschedulable:    n.Spec.Unschedulable,
		Roles:            nodeRoles(n.Labels),
		KubeletVersion:   n.Status.NodeInfo.KubeletVersion,
		OSImage:          n.Status.NodeInfo.OSImage,
		Architecture:     n.Status.NodeInfo.Architecture,
		ContainerRuntime: n.Status.NodeInfo.ContainerRuntimeVersion,
		CreatedAt:        n.CreationTimestamp.Time,
		Labels:           n.Labels,
		Taints:           make([]string, 0, len(n.Spec.Taints)),
		Conditions:       make([]Condition, 0, len(n.Status.Conditions)),
		Capacity:         resourcesFrom(n.Status.Capacity),
		Allocatable:      resourcesFrom(n.Status.Allocatable),
		PodPhases:        map[string]int{},
		Pods:             []Pod{},
	}
	for _, a := range n.Status.Addresses {
		switch a.Type {
		case corev1.NodeInternalIP:
			out.InternalIP = a.Address
		case corev1.NodeExternalIP:
			out.ExternalIP = a.Address
		}
	}
	for _, t := range n.Spec.Taints {
		s := t.Key
		if t.Value != "" {
			s += "=" + t.Value
		}
		out.Taints = append(out.Taints, s+":"+string(t.Effect))
	}
	for _, c := range n.Status.Conditions {
		out.Conditions = append(out.Conditions, Condition{
			Type:               string(c.Type),
			Status:             string(c.Status),
			Reason:             c.Reason,
			Message:            c.Message,
			LastTransitionTime: c.LastTransitionTime.Time,
		})
		if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
			out.Ready = true
		}
	}
	return out
}

func nodeRoles(labels map[string]string) []string {
	roles := []string{}
	for k := range labels {
		if r, ok := strings.CutPrefix(k, "node-role.kubernetes.io/"); ok && r != "" {
			roles = append(roles, r)
		}
	}
	sort.Strings(roles)
	return roles
}

func toPod(p *corev1.Pod) Pod {
	out := Pod{
		Name:            p.Name,
		Namespace:       p.Namespace,
		NodeName:        p.Spec.NodeName,
		Phase:           string(p.Status.Phase),
		PodIP:           p.Status.PodIP,
		TotalContainers: len(p.Spec.Containers),
		Containers:      make([]string, 0, len(p.Spec.Containers)),
		CreatedAt:       p.CreationTimestamp.Time,
		Requests:        resourcesFrom(resourcehelper.PodRequests(p, resourcehelper.PodResourcesOptions{})),
		Terminal:        p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed,
	}
	if out.Phase == "" {
		out.Phase = string(corev1.PodPending)
	}
	out.Requests.Pods = 1
	for _, c := range p.Spec.Containers {
		out.Containers = append(out.Containers, c.Name)
	}
	if len(p.OwnerReferences) > 0 {
		out.Owner = p.OwnerReferences[0].Kind + "/" + p.OwnerReferences[0].Name
	}
	for _, cs := range p.Status.InitContainerStatuses {
		out.Restarts += int(cs.RestartCount)
	}
	for _, cs := range p.Status.ContainerStatuses {
		out.Restarts += int(cs.RestartCount)
		if cs.Ready {
			out.ReadyContainers++
		}
	}
	out.Status = displayStatus(p)
	return out
}

// displayStatus approximates the STATUS column of `kubectl get pods`.
func displayStatus(p *corev1.Pod) string {
	if p.DeletionTimestamp != nil {
		return "Terminating"
	}
	status := string(p.Status.Phase)
	if p.Status.Reason != "" {
		status = p.Status.Reason
	}
	for _, cs := range p.Status.InitContainerStatuses {
		if w := cs.State.Waiting; w != nil && w.Reason != "" && w.Reason != "PodInitializing" {
			return "Init:" + w.Reason
		}
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			return "Init:Error"
		}
	}
	for _, cs := range p.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil && w.Reason != "" {
			return w.Reason
		}
		if t := cs.State.Terminated; t != nil && t.Reason != "" && p.Status.Phase != corev1.PodSucceeded {
			status = t.Reason
		}
	}
	if status == "" {
		status = string(corev1.PodPending)
	}
	return status
}
