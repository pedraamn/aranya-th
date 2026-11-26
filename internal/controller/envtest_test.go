package controller

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	cvv1 "github.com/pedraamn/aranya-th/api/v1alpha1"
	"github.com/pedraamn/aranya-th/internal/testutil"
)

// TestEnvtest runs the real manager (informers, watches, predicates, status
// subresource) against a real kube-apiserver + etcd. It is skipped unless
// KUBEBUILDER_ASSETS points at the envtest binaries (`make test` sets it).
func TestEnvtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; run `make test` to include envtest")
	}
	ctrl.SetLogger(zap.New(zap.UseDevMode(true), zap.WriteTo(testWriter{t})))

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("starting envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	scheme := newScheme(t)
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := (&ClusterViewReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("manager: %v", err)
		}
	})

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}

	// Nodes: status is a subresource, so create then set status.
	for _, n := range []*corev1.Node{testutil.Node("worker-1", true), testutil.Node("worker-2", false)} {
		st := n.Status
		mustDo(t, c.Create(ctx, n))
		n.Status = st
		mustDo(t, c.Status().Update(ctx, n))
	}
	for _, ns := range []string{"team-a", "team-b"} {
		mustDo(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	}
	createPod := func(ns, name, node string, phase corev1.PodPhase) *corev1.Pod {
		p := testutil.Pod(ns, name, node, phase, 0)
		st := p.Status
		mustDo(t, c.Create(ctx, p))
		p.Status = st
		mustDo(t, c.Status().Update(ctx, p))
		return p
	}
	createPod("team-a", "a1", "worker-1", corev1.PodRunning)
	createPod("team-a", "a2", "worker-2", corev1.PodPending)
	b1 := createPod("team-b", "b1", "worker-1", corev1.PodRunning)

	cv := &cvv1.ClusterView{
		ObjectMeta: metav1.ObjectMeta{Name: "envtest"},
		Spec:       cvv1.ClusterViewSpec{RefreshInterval: &metav1.Duration{Duration: time.Second}},
	}
	mustDo(t, c.Create(ctx, cv))

	t.Run("initial summary", func(t *testing.T) {
		eventually(t, c, "envtest", func(st cvv1.ClusterViewStatus) error {
			switch {
			case st.NodeCount != 2 || st.ReadyNodes != 1 || st.NotReadyNodes != 1:
				return fmt.Errorf("nodes %d/%d/%d", st.NodeCount, st.ReadyNodes, st.NotReadyNodes)
			case st.PodCount != 3 || st.PodPhases["Running"] != 2 || st.PodPhases["Pending"] != 1:
				return fmt.Errorf("pods %d phases %v", st.PodCount, st.PodPhases)
			case len(st.Nodes) != 2 || st.Nodes[0].Pods != 2 || st.Nodes[1].Pods != 1:
				return fmt.Errorf("per-node %+v", st.Nodes)
			case !meta.IsStatusConditionTrue(st.Conditions, cvv1.ConditionReady):
				return fmt.Errorf("not Ready: %+v", st.Conditions)
			case !meta.IsStatusConditionFalse(st.Conditions, cvv1.ConditionNodesHealthy):
				return fmt.Errorf("NodesHealthy should be False: %+v", st.Conditions)
			}
			return nil
		})
	})

	t.Run("pod watch updates status", func(t *testing.T) {
		b1.Status.Phase = corev1.PodFailed
		b1.Status.ContainerStatuses[0].RestartCount = 4
		mustDo(t, c.Status().Update(ctx, b1))
		eventually(t, c, "envtest", func(st cvv1.ClusterViewStatus) error {
			if st.PodPhases["Failed"] != 1 || st.TotalRestarts != 4 {
				return fmt.Errorf("phases %v restarts %d", st.PodPhases, st.TotalRestarts)
			}
			return nil
		})
	})

	t.Run("node watch updates status", func(t *testing.T) {
		var n corev1.Node
		mustDo(t, c.Get(ctx, types.NamespacedName{Name: "worker-2"}, &n))
		n.Status.Conditions[0].Status = corev1.ConditionTrue
		mustDo(t, c.Status().Update(ctx, &n))
		eventually(t, c, "envtest", func(st cvv1.ClusterViewStatus) error {
			if st.ReadyNodes != 2 || !meta.IsStatusConditionTrue(st.Conditions, cvv1.ConditionNodesHealthy) {
				return fmt.Errorf("ready %d conditions %+v", st.ReadyNodes, st.Conditions)
			}
			return nil
		})
	})

	t.Run("spec change re-filters", func(t *testing.T) {
		mustDo(t, c.Get(ctx, types.NamespacedName{Name: "envtest"}, cv))
		cv.Spec.Namespaces = []string{"team-b"}
		mustDo(t, c.Update(ctx, cv))
		eventually(t, c, "envtest", func(st cvv1.ClusterViewStatus) error {
			if st.ObservedGeneration != 2 || st.PodCount != 1 {
				return fmt.Errorf("gen %d pods %d", st.ObservedGeneration, st.PodCount)
			}
			return nil
		})
	})

	t.Run("pod delete updates status", func(t *testing.T) {
		mustDo(t, c.Delete(ctx, b1, client.GracePeriodSeconds(0)))
		eventually(t, c, "envtest", func(st cvv1.ClusterViewStatus) error {
			if st.PodCount != 0 {
				return fmt.Errorf("pods %d", st.PodCount)
			}
			return nil
		})
	})

	t.Run("crd defaults refreshInterval", func(t *testing.T) {
		d := &cvv1.ClusterView{ObjectMeta: metav1.ObjectMeta{Name: "defaulted"}}
		mustDo(t, c.Create(ctx, d))
		if d.Spec.RefreshInterval == nil || d.Spec.RefreshInterval.Duration != 30*time.Second {
			t.Errorf("refreshInterval = %v, want CRD default 30s", d.Spec.RefreshInterval)
		}
	})
}

func eventually(t *testing.T, c client.Client, name string, check func(cvv1.ClusterViewStatus) error) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		var cv cvv1.ClusterView
		if err := c.Get(context.Background(), types.NamespacedName{Name: name}, &cv); err != nil {
			last = err
		} else if last = check(cv.Status); last == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("condition not met within 15s: %v", last)
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	if testing.Verbose() {
		w.t.Log(string(p))
	}
	return len(p), nil
}
