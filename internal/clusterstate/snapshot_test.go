package clusterstate

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/pedraamn/aranya-th/internal/testutil"
)

func fixture() ([]corev1.Node, []corev1.Pod) {
	nodes := []corev1.Node{
		*testutil.Node("node-b", true),
		*testutil.Node("node-a", true),
		*testutil.Node("node-c", false),
	}
	pods := []corev1.Pod{
		*testutil.Pod("default", "web-1", "node-a", corev1.PodRunning, 0),
		*testutil.Pod("default", "web-2", "node-a", corev1.PodRunning, 2),
		*testutil.Pod("kube-system", "dns", "node-b", corev1.PodRunning, 1),
		*testutil.Pod("default", "job-1", "node-b", corev1.PodSucceeded, 0),
		*testutil.Pod("default", "pending-1", "", corev1.PodPending, 0),
		*testutil.Pod("default", "orphan", "node-gone", corev1.PodFailed, 0),
	}
	return nodes, pods
}

func TestBuildAllNamespaces(t *testing.T) {
	nodes, pods := fixture()
	s := Build(nodes, pods, nil, time.Unix(0, 0))

	if got, want := s.Summary.Nodes, 3; got != want {
		t.Errorf("nodes = %d, want %d", got, want)
	}
	if s.Summary.ReadyNodes != 2 || s.Summary.NotReadyNodes != 1 {
		t.Errorf("ready/notReady = %d/%d, want 2/1", s.Summary.ReadyNodes, s.Summary.NotReadyNodes)
	}
	if got, want := s.Summary.Pods, 6; got != want {
		t.Errorf("pods = %d, want %d", got, want)
	}
	wantPhases := map[string]int{"Running": 3, "Succeeded": 1, "Pending": 1, "Failed": 1}
	for k, v := range wantPhases {
		if s.Summary.PodPhases[k] != v {
			t.Errorf("phase %s = %d, want %d", k, s.Summary.PodPhases[k], v)
		}
	}
	if s.Summary.Restarts != 3 {
		t.Errorf("restarts = %d, want 3", s.Summary.Restarts)
	}
	if s.Summary.Unscheduled != 1 || len(s.Unscheduled) != 1 || s.Unscheduled[0].Name != "pending-1" {
		t.Errorf("unscheduled = %d %+v", s.Summary.Unscheduled, s.Unscheduled)
	}

	// Nodes are sorted by name and pods are attributed to their node.
	if names := []string{s.Nodes[0].Name, s.Nodes[1].Name, s.Nodes[2].Name}; names[0] != "node-a" || names[1] != "node-b" || names[2] != "node-c" {
		t.Errorf("node order = %v", names)
	}
	if len(s.Nodes[0].Pods) != 2 || len(s.Nodes[1].Pods) != 2 || len(s.Nodes[2].Pods) != 0 {
		t.Errorf("pods per node = %d/%d/%d, want 2/2/0", len(s.Nodes[0].Pods), len(s.Nodes[1].Pods), len(s.Nodes[2].Pods))
	}
	// Pods within a node are sorted by namespace then name.
	if s.Nodes[1].Pods[0].Namespace != "default" || s.Nodes[1].Pods[1].Namespace != "kube-system" {
		t.Errorf("pod order on node-b = %+v", s.Nodes[1].Pods)
	}

	// Requested excludes terminal pods: node-b has dns (running) + job (succeeded).
	if got := s.Nodes[1].Requested.CPUMilli; got != 100 {
		t.Errorf("node-b requested cpu = %dm, want 100m (terminal pods excluded)", got)
	}
	if got := s.Nodes[0].Requested.MemoryBytes; got != 2*128<<20 {
		t.Errorf("node-a requested memory = %d, want %d", got, 2*128<<20)
	}
	if got := s.Nodes[0].Requested.Pods; got != 2 {
		t.Errorf("node-a requested pod slots = %d, want 2", got)
	}
	if s.Nodes[0].Allocatable.CPUMilli != 3500 || s.Nodes[0].Capacity.CPUMilli != 4000 {
		t.Errorf("node-a alloc/cap cpu = %d/%d", s.Nodes[0].Allocatable.CPUMilli, s.Nodes[0].Capacity.CPUMilli)
	}
	if s.Summary.Allocatable.CPUMilli != 3*3500 {
		t.Errorf("summary allocatable cpu = %d", s.Summary.Allocatable.CPUMilli)
	}
}

func TestBuildNamespaceFilter(t *testing.T) {
	nodes, pods := fixture()
	s := Build(nodes, pods, func(ns string) bool { return ns == "kube-system" }, time.Now())

	if s.Summary.Pods != 1 || s.Summary.PodPhases["Running"] != 1 {
		t.Fatalf("filtered summary = %+v", s.Summary)
	}
	if len(s.Nodes[0].Pods) != 0 || len(s.Nodes[1].Pods) != 1 {
		t.Errorf("filtered pods per node = %d/%d, want 0/1", len(s.Nodes[0].Pods), len(s.Nodes[1].Pods))
	}
	// Out-of-scope pods still consume node resources.
	if got := s.Nodes[0].Requested.CPUMilli; got != 200 {
		t.Errorf("node-a requested cpu = %dm, want 200m even though its pods are filtered out", got)
	}
	if s.Summary.Unscheduled != 0 {
		t.Errorf("unscheduled pod in default ns leaked through filter")
	}
}

func TestDisplayStatus(t *testing.T) {
	now := metav1.Now()
	crash := testutil.Pod("d", "crash", "n", corev1.PodRunning, 5)
	crash.Status.ContainerStatuses[0].State.Waiting = &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}

	terminating := testutil.Pod("d", "term", "n", corev1.PodRunning, 0)
	terminating.DeletionTimestamp = &now

	initWait := testutil.Pod("d", "init", "n", corev1.PodPending, 0)
	initWait.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: "init", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
	}}

	evicted := testutil.Pod("d", "evicted", "n", corev1.PodFailed, 0)
	evicted.Status.Reason = "Evicted"

	noPhase := testutil.Pod("d", "new", "", "", 0)

	for _, tc := range []struct {
		pod  *corev1.Pod
		want string
	}{
		{testutil.Pod("d", "ok", "n", corev1.PodRunning, 0), "Running"},
		{crash, "CrashLoopBackOff"},
		{terminating, "Terminating"},
		{initWait, "Init:ImagePullBackOff"},
		{evicted, "Evicted"},
		{noPhase, "Pending"},
	} {
		if got := toPod(tc.pod).Status; got != tc.want {
			t.Errorf("%s: status = %q, want %q", tc.pod.Name, got, tc.want)
		}
	}
	if got := toPod(noPhase).Phase; got != "Pending" {
		t.Errorf("empty phase should normalise to Pending, got %q", got)
	}
}

func TestNodeRolesAndTaints(t *testing.T) {
	n := testutil.Node("cp", true)
	n.Labels["node-role.kubernetes.io/control-plane"] = ""
	n.Spec.Taints = []corev1.Taint{{Key: "node-role.kubernetes.io/control-plane", Effect: corev1.TaintEffectNoSchedule}}
	got := toNode(n)
	if len(got.Roles) != 1 || got.Roles[0] != "control-plane" {
		t.Errorf("roles = %v", got.Roles)
	}
	if len(got.Taints) != 1 || got.Taints[0] != "node-role.kubernetes.io/control-plane:NoSchedule" {
		t.Errorf("taints = %v", got.Taints)
	}
	if got.InternalIP != "10.0.0.1" || !got.Ready {
		t.Errorf("ip/ready = %s/%v", got.InternalIP, got.Ready)
	}
}
