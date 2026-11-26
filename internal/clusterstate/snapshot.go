// Package clusterstate turns Nodes and Pods into the aggregated view used by
// both the ClusterView status and the HTTP API. It is pure (no I/O), so the
// counting rules live in one place and are easy to test.
package clusterstate

import (
	"sort"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcehelper "k8s.io/component-helpers/resource"
)

// Snapshot is a point-in-time view of the cluster.
type Snapshot struct {
	GeneratedAt time.Time `json:"generatedAt"`
	Summary     Summary   `json:"summary"`
	Nodes       []Node    `json:"nodes"`
	Unscheduled []Pod     `json:"unscheduled"` // in-scope pods not bound to a node
}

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

type Resources struct {
	CPUMilli    int64 `json:"cpuMilli"`
	MemoryBytes int64 `json:"memoryBytes"`
	Pods        int64 `json:"pods"`
}

type Node struct {
	Name           string      `json:"name"`
	Ready          bool        `json:"ready"`
	Unschedulable  bool        `json:"unschedulable"`
	InternalIP     string      `json:"internalIP"`
	KubeletVersion string      `json:"kubeletVersion"`
	CreatedAt      time.Time   `json:"createdAt"`
	Conditions     []Condition `json:"conditions"`
	Capacity       Resources   `json:"capacity"`
	Allocatable    Resources   `json:"allocatable"`
	// Requested sums requests of all running pods on the node, in every
	// namespace: a namespace filter should not make a full node look empty.
	Requested Resources      `json:"requested"`
	PodPhases map[string]int `json:"podPhases"`
	Pods      []Pod          `json:"pods"`
}

type Condition struct {
	Type    string    `json:"type"`
	Status  string    `json:"status"`
	Reason  string    `json:"reason"`
	Message string    `json:"message"`
	Since   time.Time `json:"since"`
}

type Pod struct {
	Name       string    `json:"name"`
	Namespace  string    `json:"namespace"`
	NodeName   string    `json:"nodeName"`
	Phase      string    `json:"phase"`
	Status     string    `json:"status"` // kubectl-style, e.g. CrashLoopBackOff
	Restarts   int       `json:"restarts"`
	Ready      string    `json:"ready"` // e.g. "1/2"
	Containers []string  `json:"containers"`
	CreatedAt  time.Time `json:"createdAt"`
}

// Build aggregates nodes and pods. inScope decides which namespaces' pods are
// counted and listed (nil means all).
func Build(nodes []corev1.Node, pods []corev1.Pod, inScope func(namespace string) bool, now time.Time) Snapshot {
	s := Snapshot{
		GeneratedAt: now,
		Summary:     Summary{PodPhases: map[string]int{}},
		Nodes:       []Node{},
		Unscheduled: []Pod{},
	}

	index := map[string]int{} // node name -> position in s.Nodes
	for i := range nodes {
		n := toNode(&nodes[i])
		index[n.Name] = len(s.Nodes)
		s.Nodes = append(s.Nodes, n)

		s.Summary.Nodes++
		if n.Ready {
			s.Summary.ReadyNodes++
		} else {
			s.Summary.NotReadyNodes++
		}
		s.Summary.Capacity = add(s.Summary.Capacity, n.Capacity)
		s.Summary.Allocatable = add(s.Summary.Allocatable, n.Allocatable)
	}

	for i := range pods {
		p := &pods[i]
		idx, onKnownNode := index[p.Spec.NodeName]

		// Running/pending pods hold node resources, whatever their namespace.
		finished := p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
		if onKnownNode && !finished {
			req := requests(p)
			s.Nodes[idx].Requested = add(s.Nodes[idx].Requested, req)
			s.Summary.Requested = add(s.Summary.Requested, req)
		}

		if inScope != nil && !inScope(p.Namespace) {
			continue
		}
		pod := toPod(p)
		s.Summary.Pods++
		s.Summary.PodPhases[pod.Phase]++
		s.Summary.Restarts += pod.Restarts

		switch {
		case p.Spec.NodeName == "":
			s.Summary.Unscheduled++
			s.Unscheduled = append(s.Unscheduled, pod)
		case onKnownNode:
			s.Nodes[idx].Pods = append(s.Nodes[idx].Pods, pod)
			s.Nodes[idx].PodPhases[pod.Phase]++
		}
	}

	sort.Slice(s.Nodes, func(i, j int) bool { return s.Nodes[i].Name < s.Nodes[j].Name })
	for i := range s.Nodes {
		sortPods(s.Nodes[i].Pods)
	}
	sortPods(s.Unscheduled)
	return s
}

func toNode(n *corev1.Node) Node {
	out := Node{
		Name:           n.Name,
		Unschedulable:  n.Spec.Unschedulable,
		KubeletVersion: n.Status.NodeInfo.KubeletVersion,
		CreatedAt:      n.CreationTimestamp.Time,
		Conditions:     []Condition{},
		Capacity:       resources(n.Status.Capacity),
		Allocatable:    resources(n.Status.Allocatable),
		PodPhases:      map[string]int{},
		Pods:           []Pod{},
	}
	for _, a := range n.Status.Addresses {
		if a.Type == corev1.NodeInternalIP {
			out.InternalIP = a.Address
		}
	}
	for _, c := range n.Status.Conditions {
		out.Conditions = append(out.Conditions, Condition{
			Type: string(c.Type), Status: string(c.Status),
			Reason: c.Reason, Message: c.Message, Since: c.LastTransitionTime.Time,
		})
		if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
			out.Ready = true
		}
	}
	return out
}

func toPod(p *corev1.Pod) Pod {
	out := Pod{
		Name:      p.Name,
		Namespace: p.Namespace,
		NodeName:  p.Spec.NodeName,
		Phase:     string(p.Status.Phase),
		Restarts:  Restarts(p),
		CreatedAt: p.CreationTimestamp.Time,
	}
	if out.Phase == "" {
		out.Phase = string(corev1.PodPending)
	}
	ready := 0
	for _, c := range p.Status.ContainerStatuses {
		if c.Ready {
			ready++
		}
	}
	for _, c := range p.Spec.Containers {
		out.Containers = append(out.Containers, c.Name)
	}
	out.Ready = strconv.Itoa(ready) + "/" + strconv.Itoa(len(p.Spec.Containers))
	out.Status = displayStatus(p, out.Phase)
	return out
}

// Restarts sums container restarts (including init containers).
func Restarts(p *corev1.Pod) int {
	total := 0
	for _, c := range p.Status.InitContainerStatuses {
		total += int(c.RestartCount)
	}
	for _, c := range p.Status.ContainerStatuses {
		total += int(c.RestartCount)
	}
	return total
}

// displayStatus approximates kubectl's STATUS column, which is more useful
// than the phase (a crash-looping pod is still phase "Running").
func displayStatus(p *corev1.Pod, phase string) string {
	if p.DeletionTimestamp != nil {
		return "Terminating"
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.State.Waiting != nil && c.State.Waiting.Reason != "" {
			return c.State.Waiting.Reason // CrashLoopBackOff, ImagePullBackOff, ...
		}
		if c.State.Terminated != nil && c.State.Terminated.Reason != "" && phase != string(corev1.PodSucceeded) {
			return c.State.Terminated.Reason // Error, OOMKilled, ...
		}
	}
	if p.Status.Reason != "" {
		return p.Status.Reason // Evicted, ...
	}
	return phase
}

// requests uses the scheduler's own maths (init containers, overhead, ...).
func requests(p *corev1.Pod) Resources {
	r := resources(resourcehelper.PodRequests(p, resourcehelper.PodResourcesOptions{}))
	r.Pods = 1
	return r
}

func resources(l corev1.ResourceList) Resources {
	return Resources{
		CPUMilli:    l.Cpu().MilliValue(),
		MemoryBytes: l.Memory().Value(),
		Pods:        l.Pods().Value(),
	}
}

func add(a, b Resources) Resources {
	return Resources{a.CPUMilli + b.CPUMilli, a.MemoryBytes + b.MemoryBytes, a.Pods + b.Pods}
}

func sortPods(ps []Pod) {
	sort.Slice(ps, func(i, j int) bool {
		if ps[i].Namespace != ps[j].Namespace {
			return ps[i].Namespace < ps[j].Namespace
		}
		return ps[i].Name < ps[j].Name
	})
}
