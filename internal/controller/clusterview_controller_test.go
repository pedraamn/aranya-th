package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	cvv1 "github.com/pedraamn/aranya-th/api/v1alpha1"
	"github.com/pedraamn/aranya-th/internal/testutil"
)

func newScheme(t *testing.T) *runtime.Scheme {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := cvv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

// harness wires a reconciler to a fake client and a controllable clock.
type harness struct {
	t   *testing.T
	r   *ClusterViewReconciler
	c   client.Client
	now time.Time
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	h := &harness{t: t, now: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	h.c = fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&cvv1.ClusterView{}).WithObjects(objs...).Build()
	h.r = &ClusterViewReconciler{Client: h.c, Now: func() time.Time { return h.now }}
	return h
}

func (h *harness) reconcile(name string) ctrl.Result {
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: name}})
	if err != nil {
		h.t.Fatalf("reconcile: %v", err)
	}
	return res
}

func (h *harness) get(name string) *cvv1.ClusterView {
	var cv cvv1.ClusterView
	if err := h.c.Get(context.Background(), types.NamespacedName{Name: name}, &cv); err != nil {
		h.t.Fatal(err)
	}
	return &cv
}

func view(name string, interval time.Duration, namespaces ...string) *cvv1.ClusterView {
	return &cvv1.ClusterView{
		ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1},
		Spec:       cvv1.ClusterViewSpec{Namespaces: namespaces, RefreshInterval: &metav1.Duration{Duration: interval}},
	}
}

func TestReconcileWritesSummary(t *testing.T) {
	h := newHarness(t, view("all", 30*time.Second),
		testutil.Node("n1", true), testutil.Node("n2", false),
		testutil.Pod("a", "p1", "n1", corev1.PodRunning, 1),
		testutil.Pod("a", "p2", "n1", corev1.PodPending, 0),
		testutil.Pod("b", "p3", "n2", corev1.PodRunning, 2))

	if res := h.reconcile("all"); res.RequeueAfter != 30*time.Second {
		t.Errorf("RequeueAfter = %v, want 30s", res.RequeueAfter)
	}
	st := h.get("all").Status
	if st.NodeCount != 2 || st.ReadyNodes != 1 || st.PodCount != 3 || st.TotalRestarts != 3 {
		t.Errorf("counts wrong: %+v", st)
	}
	if st.PodPhases["Running"] != 2 || st.Nodes[0].Pods != 2 || st.LastUpdated == nil || st.ObservedGeneration != 1 {
		t.Errorf("details wrong: %+v", st)
	}
	if c := meta.FindStatusCondition(st.Conditions, cvv1.ConditionNodesHealthy); c == nil || c.Message != "Not ready: n2" {
		t.Errorf("NodesHealthy = %+v", c)
	}
}

func TestReconcileNamespaceFilter(t *testing.T) {
	h := newHarness(t, view("v", time.Minute, "a"), testutil.Node("n1", true),
		testutil.Pod("a", "p1", "n1", corev1.PodRunning, 0), testutil.Pod("b", "p2", "n1", corev1.PodRunning, 0))
	h.reconcile("v")
	if got := h.get("v").Status.PodCount; got != 1 {
		t.Errorf("pods = %d, want 1", got)
	}
}

func TestReconcileSkipsUnchangedWrites(t *testing.T) {
	h := newHarness(t, view("v", 30*time.Second), testutil.Node("n1", true))
	h.reconcile("v")
	before := h.get("v").ResourceVersion

	h.now = h.now.Add(time.Hour)
	h.reconcile("v")
	if after := h.get("v").ResourceVersion; after != before {
		t.Error("unchanged state caused a status write")
	}
}

func TestReconcileThrottlesWrites(t *testing.T) {
	h := newHarness(t, view("v", 30*time.Second), testutil.Node("n1", true))
	h.reconcile("v")

	// A change 10s after the last write is deferred for the remaining 20s...
	if err := h.c.Create(context.Background(), testutil.Pod("a", "p", "n1", corev1.PodRunning, 0)); err != nil {
		t.Fatal(err)
	}
	h.now = h.now.Add(10 * time.Second)
	if res := h.reconcile("v"); res.RequeueAfter != 20*time.Second {
		t.Errorf("RequeueAfter = %v, want 20s", res.RequeueAfter)
	}
	if h.get("v").Status.PodCount != 0 {
		t.Error("status written inside the throttle window")
	}

	// ...and written once the interval has passed.
	h.now = h.now.Add(20 * time.Second)
	h.reconcile("v")
	if h.get("v").Status.PodCount != 1 {
		t.Error("status not written after the throttle window")
	}
}

func TestSpecChangeSkipsThrottle(t *testing.T) {
	h := newHarness(t, view("v", time.Hour), testutil.Node("n1", true), testutil.Pod("a", "p", "n1", corev1.PodRunning, 0))
	h.reconcile("v")

	cv := h.get("v")
	cv.Spec.Namespaces, cv.Generation = []string{"b"}, 2 // fake client doesn't bump generation
	if err := h.c.Update(context.Background(), cv); err != nil {
		t.Fatal(err)
	}
	h.now = h.now.Add(time.Second)
	h.reconcile("v")
	if st := h.get("v").Status; st.ObservedGeneration != 2 || st.PodCount != 0 {
		t.Errorf("spec change not applied immediately: %+v", st)
	}
}

func TestAffectedViews(t *testing.T) {
	h := newHarness(t, view("all", time.Minute), view("a-only", time.Minute, "a"), view("b-only", time.Minute, "b"))
	ctx := context.Background()
	if got := h.r.affectedViews(ctx, testutil.Pod("a", "p", "", "", 0)); len(got) != 2 {
		t.Errorf("pod in ns a enqueued %v, want all + a-only", got)
	}
	if got := h.r.affectedViews(ctx, testutil.Node("n", true)); len(got) != 3 {
		t.Errorf("node enqueued %v, want all 3", got)
	}
}

func TestPredicates(t *testing.T) {
	update := func(p interface{ Update(event.UpdateEvent) bool }, o, n client.Object) bool {
		return p.Update(event.UpdateEvent{ObjectOld: o, ObjectNew: n})
	}
	nodes := onUpdateIf(nodeChanged)
	ready := testutil.Node("n", true)
	heartbeat := ready.DeepCopy()
	heartbeat.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
	if update(nodes, ready, heartbeat) {
		t.Error("node heartbeat should be ignored")
	}
	if !update(nodes, ready, testutil.Node("n", false)) {
		t.Error("node readiness flip should trigger")
	}

	pods := onUpdateIf(podChanged)
	running := testutil.Pod("d", "p", "n", corev1.PodRunning, 0)
	labelled := running.DeepCopy()
	labelled.Labels = map[string]string{"x": "y"}
	if update(pods, running, labelled) {
		t.Error("pod label change should be ignored")
	}
	if !update(pods, running, testutil.Pod("d", "p", "n", corev1.PodRunning, 1)) {
		t.Error("pod restart should trigger")
	}
}
