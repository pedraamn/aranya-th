// Package controller contains the ClusterView reconciler.
package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cvv1 "github.com/pedraamn/aranya-th/api/v1alpha1"
	"github.com/pedraamn/aranya-th/internal/clusterstate"
)

// ClusterViewReconciler writes an aggregated Node/Pod summary into each
// ClusterView's status.
type ClusterViewReconciler struct {
	client.Client
	Now func() time.Time // injectable clock for tests
}

// All reads come from the informer cache, which only needs list+watch.
// +kubebuilder:rbac:groups=observability.aranya.tech,resources=clusterviews,verbs=list;watch
// +kubebuilder:rbac:groups=observability.aranya.tech,resources=clusterviews/status,verbs=update
// +kubebuilder:rbac:groups="",resources=nodes;pods,verbs=list;watch

// Reconcile is level-triggered: it recomputes the whole summary from the
// cache every time, so a missed or duplicated event can't leave it wrong.
func (r *ClusterViewReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// 1. Load the ClusterView (gone = nothing to do; we own nothing external,
	//    so no finalizer is needed).
	var cv cvv1.ClusterView
	if err := r.Get(ctx, req.NamespacedName, &cv); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	interval := cv.RefreshIntervalOrDefault()
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}

	// 2. Read current state from the cache.
	var nodes corev1.NodeList
	var pods corev1.PodList
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing nodes: %w", err)
	}
	if err := r.List(ctx, &pods); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing pods: %w", err)
	}

	// 3. Compute the desired status.
	snap := clusterstate.Build(nodes.Items, pods.Items, cv.WatchesNamespace, now)
	desired := buildStatus(snap, cv.Status.Conditions, cv.Generation, now)

	// 4. Nothing changed: don't write, just resync later.
	if sameStatus(cv.Status, desired) {
		return ctrl.Result{RequeueAfter: interval}, nil
	}

	// 5. Throttle: at most one write per refreshInterval (spec changes skip
	//    this). Events arriving meanwhile collapse into this one request.
	if last := cv.Status.LastUpdated; last != nil && cv.Status.ObservedGeneration == cv.Generation {
		if wait := interval - now.Sub(last.Time); wait > 0 {
			return ctrl.Result{RequeueAfter: wait}, nil
		}
	}

	// 6. Write via the status subresource. Update (not patch) always sends
	//    every counter, and resourceVersion protects against stale writes.
	desired.LastUpdated = &metav1.Time{Time: now}
	cv.Status = desired
	if err := r.Status().Update(ctx, &cv); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil // stale cache; retry
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{RequeueAfter: interval}, nil
}

// buildStatus converts a snapshot into ClusterView status. Existing
// conditions are passed in so unchanged ones keep their lastTransitionTime.
func buildStatus(s clusterstate.Snapshot, conditions []metav1.Condition, generation int64, now time.Time) cvv1.ClusterViewStatus {
	st := cvv1.ClusterViewStatus{
		ObservedGeneration: generation,
		NodeCount:          int32(s.Summary.Nodes),
		ReadyNodes:         int32(s.Summary.ReadyNodes),
		NotReadyNodes:      int32(s.Summary.NotReadyNodes),
		PodCount:           int32(s.Summary.Pods),
		UnscheduledPods:    int32(s.Summary.Unscheduled),
		TotalRestarts:      int32(s.Summary.Restarts),
		PodPhases:          int32Map(s.Summary.PodPhases),
		Conditions:         append([]metav1.Condition(nil), conditions...),
	}
	var notReady []string
	for _, n := range s.Nodes {
		st.Nodes = append(st.Nodes, cvv1.NodeSummary{
			Name: n.Name, Ready: n.Ready, Unschedulable: n.Unschedulable,
			Pods: int32(len(n.Pods)), PodPhases: int32Map(n.PodPhases),
		})
		if !n.Ready {
			notReady = append(notReady, n.Name)
		}
	}

	meta.SetStatusCondition(&st.Conditions, metav1.Condition{
		Type: cvv1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Aggregated",
		Message: "Status reflects the current cluster state", ObservedGeneration: generation,
		LastTransitionTime: metav1.NewTime(now),
	})
	healthy := metav1.Condition{
		Type: cvv1.ConditionNodesHealthy, Status: metav1.ConditionTrue, Reason: "AllNodesReady",
		Message: fmt.Sprintf("%d/%d nodes ready", st.ReadyNodes, st.NodeCount), ObservedGeneration: generation,
		LastTransitionTime: metav1.NewTime(now),
	}
	if len(notReady) > 0 {
		healthy.Status, healthy.Reason = metav1.ConditionFalse, "NodesNotReady"
		healthy.Message = "Not ready: " + strings.Join(notReady, ", ")
	}
	meta.SetStatusCondition(&st.Conditions, healthy)
	return st
}

func sameStatus(a, b cvv1.ClusterViewStatus) bool {
	a.LastUpdated, b.LastUpdated = nil, nil
	return equality.Semantic.DeepEqual(a, b)
}

func int32Map(m map[string]int) map[string]int32 {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]int32, len(m))
	for k, v := range m {
		out[k] = int32(v)
	}
	return out
}

// SetupWithManager declares what triggers a reconcile:
//   - ClusterView: spec changes only (our own status writes are ignored)
//   - Node: create/delete, Ready flips, cordon/uncordon      → every ClusterView
//   - Pod:  create/delete, phase/node/restart-count changes  → ClusterViews covering its namespace
func (r *ClusterViewReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&cvv1.ClusterView{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.affectedViews),
			builder.WithPredicates(onUpdateIf(nodeChanged))).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.affectedViews),
			builder.WithPredicates(onUpdateIf(podChanged))).
		Named("clusterview").
		Complete(r)
}

// affectedViews maps a Node or Pod event to the ClusterViews to reconcile.
// Nodes (no namespace) affect every view; pods only views covering their namespace.
func (r *ClusterViewReconciler) affectedViews(ctx context.Context, obj client.Object) []reconcile.Request {
	var views cvv1.ClusterViewList
	if err := r.List(ctx, &views); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "listing ClusterViews")
		return nil
	}
	var reqs []reconcile.Request
	for _, v := range views.Items {
		if obj.GetNamespace() == "" || v.WatchesNamespace(obj.GetNamespace()) {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&v)})
		}
	}
	return reqs
}

// onUpdateIf passes all creates/deletes, and updates only when changed() says
// a field the summary depends on changed.
func onUpdateIf[T client.Object](changed func(old, new T) bool) predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		o, ok1 := e.ObjectOld.(T)
		n, ok2 := e.ObjectNew.(T)
		return !ok1 || !ok2 || changed(o, n)
	}}
}

func nodeChanged(o, n *corev1.Node) bool {
	return isReady(o) != isReady(n) || o.Spec.Unschedulable != n.Spec.Unschedulable
}

func podChanged(o, n *corev1.Pod) bool {
	return o.Status.Phase != n.Status.Phase || o.Spec.NodeName != n.Spec.NodeName ||
		clusterstate.Restarts(o) != clusterstate.Restarts(n)
}

func isReady(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}
