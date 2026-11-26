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
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := cvv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func setup(t *testing.T, objs ...client.Object) (*ClusterViewReconciler, client.Client, *fakeClock) {
	t.Helper()
	c := fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithStatusSubresource(&cvv1.ClusterView{}).
		WithObjects(objs...).
		Build()
	clk := &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	return &ClusterViewReconciler{Client: c, Now: clk.Now}, c, clk
}

func view(name string, interval time.Duration, namespaces ...string) *cvv1.ClusterView {
	return &cvv1.ClusterView{
		ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1},
		Spec: cvv1.ClusterViewSpec{
			Namespaces:      namespaces,
			RefreshInterval: &metav1.Duration{Duration: interval},
		},
	}
}

func doReconcile(t *testing.T, r *ClusterViewReconciler, name string) ctrl.Result {
	t.Helper()
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: name}})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return res
}

func get(t *testing.T, c client.Client, name string) *cvv1.ClusterView {
	t.Helper()
	var cv cvv1.ClusterView
	if err := c.Get(context.Background(), types.NamespacedName{Name: name}, &cv); err != nil {
		t.Fatal(err)
	}
	return &cv
}

func TestReconcileWritesSummary(t *testing.T) {
	r, c, _ := setup(t,
		view("all", 30*time.Second),
		testutil.Node("n1", true), testutil.Node("n2", false),
		testutil.Pod("default", "a", "n1", corev1.PodRunning, 1),
		testutil.Pod("default", "b", "n1", corev1.PodPending, 0),
		testutil.Pod("other", "c", "n2", corev1.PodRunning, 2),
		testutil.Pod("default", "d", "", corev1.PodPending, 0),
	)

	res := doReconcile(t, r, "all")
	if res.RequeueAfter != 30*time.Second {
		t.Errorf("RequeueAfter = %v, want 30s", res.RequeueAfter)
	}

	st := get(t, c, "all").Status
	if st.NodeCount != 2 || st.ReadyNodes != 1 || st.NotReadyNodes != 1 {
		t.Errorf("node counts = %d/%d/%d", st.NodeCount, st.ReadyNodes, st.NotReadyNodes)
	}
	if st.PodCount != 4 || st.UnscheduledPods != 1 || st.TotalRestarts != 3 {
		t.Errorf("pod counts = %d/%d/%d", st.PodCount, st.UnscheduledPods, st.TotalRestarts)
	}
	if st.PodPhases["Running"] != 2 || st.PodPhases["Pending"] != 2 {
		t.Errorf("phases = %v", st.PodPhases)
	}
	if len(st.Nodes) != 2 || st.Nodes[0].Name != "n1" || st.Nodes[0].Pods != 2 || st.Nodes[1].Pods != 1 {
		t.Errorf("nodes = %+v", st.Nodes)
	}
	if st.ObservedGeneration != 1 || st.LastUpdated == nil {
		t.Errorf("observedGeneration/lastUpdated = %d/%v", st.ObservedGeneration, st.LastUpdated)
	}
	if !meta.IsStatusConditionTrue(st.Conditions, cvv1.ConditionReady) {
		t.Errorf("Ready condition not true: %+v", st.Conditions)
	}
	h := meta.FindStatusCondition(st.Conditions, cvv1.ConditionNodesHealthy)
	if h == nil || h.Status != metav1.ConditionFalse || h.Message != "Not ready: n2" {
		t.Errorf("NodesHealthy = %+v", h)
	}
}

func TestReconcileNamespaceFilter(t *testing.T) {
	r, c, _ := setup(t,
		view("one", time.Minute, "team-a"),
		view("two", time.Minute, "team-a", "team-b"),
		testutil.Node("n1", true),
		testutil.Pod("team-a", "a", "n1", corev1.PodRunning, 0),
		testutil.Pod("team-b", "b", "n1", corev1.PodRunning, 0),
		testutil.Pod("team-c", "c", "n1", corev1.PodRunning, 0),
	)
	doReconcile(t, r, "one")
	doReconcile(t, r, "two")
	if got := get(t, c, "one").Status.PodCount; got != 1 {
		t.Errorf("single-namespace view pods = %d, want 1", got)
	}
	if got := get(t, c, "two").Status.PodCount; got != 2 {
		t.Errorf("two-namespace view pods = %d, want 2", got)
	}
}

func TestReconcileSkipsNoopWrites(t *testing.T) {
	r, c, clk := setup(t, view("all", 30*time.Second), testutil.Node("n1", true))
	doReconcile(t, r, "all")
	before := get(t, c, "all")

	clk.Advance(time.Hour)
	res := doReconcile(t, r, "all")
	after := get(t, c, "all")
	if after.ResourceVersion != before.ResourceVersion {
		t.Errorf("unchanged state caused a write (rv %s -> %s)", before.ResourceVersion, after.ResourceVersion)
	}
	if res.RequeueAfter != 30*time.Second {
		t.Errorf("RequeueAfter = %v, want periodic resync of 30s", res.RequeueAfter)
	}
}

func TestReconcileThrottlesWrites(t *testing.T) {
	r, c, clk := setup(t, view("all", 30*time.Second), testutil.Node("n1", true))
	doReconcile(t, r, "all")

	// State changes 10s after the last write: the write must be deferred.
	if err := c.Create(context.Background(), testutil.Pod("default", "new", "n1", corev1.PodRunning, 0)); err != nil {
		t.Fatal(err)
	}
	clk.Advance(10 * time.Second)
	res := doReconcile(t, r, "all")
	if res.RequeueAfter != 20*time.Second {
		t.Errorf("RequeueAfter = %v, want remaining 20s of the interval", res.RequeueAfter)
	}
	if got := get(t, c, "all").Status.PodCount; got != 0 {
		t.Errorf("status written during throttle window (pods=%d)", got)
	}

	// Once the interval has elapsed the change is written.
	clk.Advance(20 * time.Second)
	doReconcile(t, r, "all")
	st := get(t, c, "all").Status
	if st.PodCount != 1 {
		t.Errorf("pods = %d after throttle window, want 1", st.PodCount)
	}
	if !st.LastUpdated.Time.Equal(clk.Now()) {
		t.Errorf("lastUpdated = %v, want %v", st.LastUpdated.Time, clk.Now())
	}
}

func TestReconcileSpecChangeBypassesThrottle(t *testing.T) {
	r, c, clk := setup(t, view("v", time.Hour),
		testutil.Node("n1", true),
		testutil.Pod("a", "p", "n1", corev1.PodRunning, 0))
	doReconcile(t, r, "v")

	cv := get(t, c, "v")
	cv.Spec.Namespaces = []string{"b"}
	cv.Generation = 2 // the fake client does not bump generation itself
	if err := c.Update(context.Background(), cv); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	doReconcile(t, r, "v")
	st := get(t, c, "v").Status
	if st.ObservedGeneration != 2 || st.PodCount != 0 {
		t.Errorf("spec change not applied immediately: gen=%d pods=%d", st.ObservedGeneration, st.PodCount)
	}
}

func TestReconcileDeletedViewIsNoop(t *testing.T) {
	r, _, _ := setup(t)
	if res := doReconcile(t, r, "missing"); res.RequeueAfter != 0 {
		t.Errorf("RequeueAfter = %v for deleted view", res.RequeueAfter)
	}
}

func TestDefaultRefreshInterval(t *testing.T) {
	cv := view("v", 0)
	cv.Spec.RefreshInterval = nil
	r, _, _ := setup(t, cv)
	if res := doReconcile(t, r, "v"); res.RequeueAfter != cvv1.DefaultRefreshInterval {
		t.Errorf("RequeueAfter = %v, want default %v", res.RequeueAfter, cvv1.DefaultRefreshInterval)
	}
}

func TestConditionTransitionTimePreserved(t *testing.T) {
	r, c, clk := setup(t, view("v", time.Second), testutil.Node("n1", true))
	doReconcile(t, r, "v")
	first := meta.FindStatusCondition(get(t, c, "v").Status.Conditions, cvv1.ConditionReady).LastTransitionTime

	if err := c.Create(context.Background(), testutil.Pod("default", "p", "n1", corev1.PodRunning, 0)); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	doReconcile(t, r, "v")
	st := get(t, c, "v").Status
	if st.PodCount != 1 {
		t.Fatalf("expected write, pods=%d", st.PodCount)
	}
	if got := meta.FindStatusCondition(st.Conditions, cvv1.ConditionReady).LastTransitionTime; !got.Equal(&first) {
		t.Errorf("Ready lastTransitionTime moved from %v to %v without a status change", first, got)
	}
}

func TestEventFanOut(t *testing.T) {
	r, _, _ := setup(t, view("all", time.Minute), view("a-only", time.Minute, "a"), view("b-only", time.Minute, "b"))
	ctx := context.Background()

	names := func(reqs []ctrl.Request) map[string]bool {
		m := map[string]bool{}
		for _, r := range reqs {
			m[r.Name] = true
		}
		return m
	}
	if got := names(r.viewsForPod(ctx, testutil.Pod("a", "p", "", "", 0))); len(got) != 2 || !got["all"] || !got["a-only"] {
		t.Errorf("pod in ns a enqueued %v, want all + a-only", got)
	}
	if got := names(r.viewsForNode(ctx, testutil.Node("n", true))); len(got) != 3 {
		t.Errorf("node event enqueued %v, want all 3 views", got)
	}
}

func TestPredicates(t *testing.T) {
	ready, notReady := testutil.Node("n", true), testutil.Node("n", false)
	heartbeat := ready.DeepCopy()
	heartbeat.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
	np := nodeSummaryChanged()
	if np.Update(event.UpdateEvent{ObjectOld: ready, ObjectNew: heartbeat}) {
		t.Error("heartbeat-only node update should be filtered")
	}
	if !np.Update(event.UpdateEvent{ObjectOld: ready, ObjectNew: notReady}) {
		t.Error("readiness change should pass")
	}
	cordoned := ready.DeepCopy()
	cordoned.Spec.Unschedulable = true
	if !np.Update(event.UpdateEvent{ObjectOld: ready, ObjectNew: cordoned}) {
		t.Error("cordon should pass")
	}

	pp := podSummaryChanged()
	running := testutil.Pod("d", "p", "n", corev1.PodRunning, 0)
	labelled := running.DeepCopy()
	labelled.Labels = map[string]string{"x": "y"}
	if pp.Update(event.UpdateEvent{ObjectOld: running, ObjectNew: labelled}) {
		t.Error("label-only pod update should be filtered")
	}
	restarted := running.DeepCopy()
	restarted.Status.ContainerStatuses[0].RestartCount = 1
	if !pp.Update(event.UpdateEvent{ObjectOld: running, ObjectNew: restarted}) {
		t.Error("restart should pass")
	}
	failed := running.DeepCopy()
	failed.Status.Phase = corev1.PodFailed
	if !pp.Update(event.UpdateEvent{ObjectOld: running, ObjectNew: failed}) {
		t.Error("phase change should pass")
	}
	if !pp.Create(event.CreateEvent{Object: running}) || !pp.Delete(event.DeleteEvent{Object: running}) {
		t.Error("create/delete should pass")
	}
}
