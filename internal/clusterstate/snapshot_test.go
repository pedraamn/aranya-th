package clusterstate

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/pedraamn/aranya-th/internal/testutil"
)

func fixture() ([]corev1.Node, []corev1.Pod) {
	nodes := []corev1.Node{*testutil.Node("node-b", true), *testutil.Node("node-a", true), *testutil.Node("node-c", false)}
	pods := []corev1.Pod{
		*testutil.Pod("default", "web-1", "node-a", corev1.PodRunning, 0),
		*testutil.Pod("default", "web-2", "node-a", corev1.PodRunning, 2),
		*testutil.Pod("kube-system", "dns", "node-b", corev1.PodRunning, 1),
		*testutil.Pod("default", "job", "node-b", corev1.PodSucceeded, 0),
		*testutil.Pod("default", "pending", "", corev1.PodPending, 0),
	}
	return nodes, pods
}

func TestBuild(t *testing.T) {
	nodes, pods := fixture()
	s := Build(nodes, pods, nil, time.Now())
	sum := s.Summary

	if sum.Nodes != 3 || sum.ReadyNodes != 2 || sum.NotReadyNodes != 1 {
		t.Errorf("nodes = %d/%d/%d, want 3/2/1", sum.Nodes, sum.ReadyNodes, sum.NotReadyNodes)
	}
	if sum.Pods != 5 || sum.Unscheduled != 1 || sum.Restarts != 3 {
		t.Errorf("pods/unscheduled/restarts = %d/%d/%d, want 5/1/3", sum.Pods, sum.Unscheduled, sum.Restarts)
	}
	if sum.PodPhases["Running"] != 3 || sum.PodPhases["Succeeded"] != 1 || sum.PodPhases["Pending"] != 1 {
		t.Errorf("phases = %v", sum.PodPhases)
	}
	if s.Nodes[0].Name != "node-a" || len(s.Nodes[0].Pods) != 2 || len(s.Nodes[1].Pods) != 2 || len(s.Nodes[2].Pods) != 0 {
		t.Errorf("nodes not sorted or pods misattributed: %+v", s.Nodes)
	}
	// Finished pods don't hold resources: node-b only counts dns.
	if got := s.Nodes[1].Requested.CPUMilli; got != 100 {
		t.Errorf("node-b requested = %dm, want 100m", got)
	}
	if s.Nodes[0].Allocatable.CPUMilli != 3500 || s.Nodes[0].Capacity.CPUMilli != 4000 {
		t.Errorf("node-a allocatable/capacity = %+v / %+v", s.Nodes[0].Allocatable, s.Nodes[0].Capacity)
	}
}

func TestBuildNamespaceFilter(t *testing.T) {
	nodes, pods := fixture()
	s := Build(nodes, pods, func(ns string) bool { return ns == "kube-system" }, time.Now())

	if s.Summary.Pods != 1 || len(s.Nodes[0].Pods) != 0 || s.Summary.Unscheduled != 0 {
		t.Errorf("filter not applied: %+v", s.Summary)
	}
	// Filtered-out pods still use node resources.
	if got := s.Nodes[0].Requested.CPUMilli; got != 200 {
		t.Errorf("node-a requested = %dm, want 200m", got)
	}
}

func TestDisplayStatus(t *testing.T) {
	crash := testutil.Pod("d", "crash", "n", corev1.PodRunning, 5)
	crash.Status.ContainerStatuses[0].State.Waiting = &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}
	deleting := testutil.Pod("d", "deleting", "n", corev1.PodRunning, 0)
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	evicted := testutil.Pod("d", "evicted", "n", corev1.PodFailed, 0)
	evicted.Status.Reason = "Evicted"

	for pod, want := range map[*corev1.Pod]string{
		testutil.Pod("d", "ok", "n", corev1.PodRunning, 0): "Running",
		testutil.Pod("d", "new", "", "", 0):                "Pending",
		crash:                                              "CrashLoopBackOff",
		deleting:                                           "Terminating",
		evicted:                                            "Evicted",
	} {
		if got := toPod(pod).Status; got != want {
			t.Errorf("%s: status %q, want %q", pod.Name, got, want)
		}
	}
}
