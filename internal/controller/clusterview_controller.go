// Package controller contains the ClusterView reconciler.
package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cvv1 "github.com/pedraamn/aranya-th/api/v1alpha1"
	"github.com/pedraamn/aranya-th/internal/clusterstate"
)

// ClusterViewReconciler aggregates Nodes and Pods into ClusterView status.
//
// It is level-triggered: every reconcile recomputes the full summary from the
// informer cache rather than applying deltas, so a missed or coalesced event
// can never leave the status permanently wrong.
type ClusterViewReconciler struct {
	client.Client
	// Now is injectable for tests; defaults to time.Now.
	Now func() time.Time
}

// RBAC is deliberately minimal: every read goes through the informer cache,
// which only needs list+watch (no direct "get"), and status is only ever
// written with Update.
//
// +kubebuilder:rbac:groups=observability.aranya.tech,resources=clusterviews,verbs=list;watch
// +kubebuilder:rbac:groups=observability.aranya.tech,resources=clusterviews/status,verbs=update
// +kubebuilder:rbac:groups="",resources=nodes,verbs=list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=list;watch

// Reconcile recomputes the summary for one ClusterView and writes it to
// status if (and only if) it changed, rate-limited to one write per
// spec.refreshInterval.
func (r *ClusterViewReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var cv cvv1.ClusterView
	if err := r.Get(ctx, req.NamespacedName, &cv); err != nil {
		// Deleted: nothing to clean up (we own no external resources, so no
		// finalizer is needed).
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	interval := cv.RefreshIntervalOrDefault()
	now := r.now()

	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing nodes: %w", err)
	}
	pods, err := r.listPods(ctx, &cv)
	if err != nil {
		return ctrl.Result{}, err
	}

	snap := clusterstate.Build(nodes.Items, pods, cv.WatchesNamespace, now)
	desired := StatusFromSnapshot(snap, cv.Status.Conditions, cv.Generation, now)

	if statusEqual(cv.Status, desired) {
		// Nothing changed; just make sure we come back for a periodic resync.
		return ctrl.Result{RequeueAfter: interval}, nil
	}

	// Throttle: if we wrote recently and only observed state (not the spec)
	// changed, defer the write. Events arriving in the meantime are coalesced
	// by the workqueue into this single delayed request.
	if last := cv.Status.LastUpdated; last != nil && cv.Status.ObservedGeneration == cv.Generation {
		if wait := interval - now.Sub(last.Time); wait > 0 {
			log.V(1).Info("status changed, throttling write", "after", wait)
			return ctrl.Result{RequeueAfter: wait}, nil
		}
	}

	// A full Update (rather than a merge patch) guarantees every counter is
	// present even when it is zero, and resourceVersion gives us optimistic
	// locking against a stale cache.
	desired.LastUpdated = &metav1.Time{Time: now}
	cv.Status = desired
	if err := r.Status().Update(ctx, &cv); err != nil {
		switch {
		case apierrors.IsNotFound(err):
			return ctrl.Result{}, nil
		case apierrors.IsConflict(err):
			// Our cached copy was stale; the watch event for the newer
			// version is already on its way, but requeue to be safe.
			log.V(1).Info("status update conflict, requeueing")
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, fmt.Errorf("updating status: %w", err)
	}
	log.V(1).Info("status updated", "nodes", desired.NodeCount, "pods", desired.PodCount)
	return ctrl.Result{RequeueAfter: interval}, nil
}

func (r *ClusterViewReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// listPods lists in-scope pods from the cache. A single-namespace view uses a
// namespaced list (served from the cache's namespace index); otherwise we
// list everything and let the snapshot filter.
func (r *ClusterViewReconciler) listPods(ctx context.Context, cv *cvv1.ClusterView) ([]corev1.Pod, error) {
	var opts []client.ListOption
	if len(cv.Spec.Namespaces) == 1 {
		opts = append(opts, client.InNamespace(cv.Spec.Namespaces[0]))
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, opts...); err != nil {
		return nil, fmt.Errorf("listing pods: %w", err)
	}
	return pods.Items, nil
}

// StatusFromSnapshot converts a snapshot into ClusterView status. Existing
// conditions are passed in so unchanged conditions keep their
// lastTransitionTime.
func StatusFromSnapshot(snap clusterstate.Snapshot, existing []metav1.Condition, generation int64, now time.Time) cvv1.ClusterViewStatus {
	st := cvv1.ClusterViewStatus{
		ObservedGeneration: generation,
		NodeCount:          int32(snap.Summary.Nodes),
		ReadyNodes:         int32(snap.Summary.ReadyNodes),
		NotReadyNodes:      int32(snap.Summary.NotReadyNodes),
		PodCount:           int32(snap.Summary.Pods),
		UnscheduledPods:    int32(snap.Summary.Unscheduled),
		PodPhases:          toInt32Map(snap.Summary.PodPhases),
		TotalRestarts:      int32(snap.Summary.Restarts),
		Conditions:         append([]metav1.Condition(nil), existing...),
	}
	var notReady []string
	for _, n := range snap.Nodes {
		st.Nodes = append(st.Nodes, cvv1.NodeSummary{
			Name:          n.Name,
			Ready:         n.Ready,
			Unschedulable: n.Unschedulable,
			Pods:          int32(len(n.Pods)),
			PodPhases:     toInt32Map(n.PodPhases),
		})
		if !n.Ready {
			notReady = append(notReady, n.Name)
		}
	}

	meta.SetStatusCondition(&st.Conditions, metav1.Condition{
		Type:               cvv1.ConditionReady,
		Status:             metav1.ConditionTrue,
		Reason:             "Aggregated",
		Message:            "Status reflects the current cluster state",
		ObservedGeneration: generation,
		LastTransitionTime: metav1.NewTime(now),
	})
	healthy := metav1.Condition{
		Type:               cvv1.ConditionNodesHealthy,
		Status:             metav1.ConditionTrue,
		Reason:             "AllNodesReady",
		Message:            fmt.Sprintf("%d/%d nodes ready", st.ReadyNodes, st.NodeCount),
		ObservedGeneration: generation,
		LastTransitionTime: metav1.NewTime(now),
	}
	switch {
	case st.NodeCount == 0:
		healthy.Status, healthy.Reason, healthy.Message = metav1.ConditionUnknown, "NoNodes", "No nodes observed"
	case len(notReady) > 0:
		sort.Strings(notReady)
		healthy.Status, healthy.Reason = metav1.ConditionFalse, "NodesNotReady"
		healthy.Message = "Not ready: " + strings.Join(notReady, ", ")
	}
	meta.SetStatusCondition(&st.Conditions, healthy)
	return st
}

func toInt32Map(m map[string]int) map[string]int32 {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]int32, len(m))
	for k, v := range m {
		out[k] = int32(v)
	}
	return out
}

// statusEqual compares two statuses ignoring LastUpdated.
func statusEqual(a, b cvv1.ClusterViewStatus) bool {
	a.LastUpdated, b.LastUpdated = nil, nil
	return apiequality.Semantic.DeepEqual(a, b)
}

// SetupWithManager wires the controller's watches.
//
// ClusterView changes trigger a reconcile of that object (generation changes
// only: our own status writes must not loop back). Node and Pod events fan out
// to every ClusterView that could be affected; predicates drop the noisy
// updates (e.g. heartbeat-only node status changes) that cannot alter the
// summary.
func (r *ClusterViewReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&cvv1.ClusterView{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.viewsForNode),
			builder.WithPredicates(nodeSummaryChanged())).
		Watches(&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.viewsForPod),
			builder.WithPredicates(podSummaryChanged())).
		Named("clusterview").
		Complete(r)
}

func (r *ClusterViewReconciler) viewsForNode(ctx context.Context, _ client.Object) []reconcile.Request {
	return r.matchingViews(ctx, func(*cvv1.ClusterView) bool { return true })
}

func (r *ClusterViewReconciler) viewsForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	ns := obj.GetNamespace()
	return r.matchingViews(ctx, func(cv *cvv1.ClusterView) bool { return cv.WatchesNamespace(ns) })
}

func (r *ClusterViewReconciler) matchingViews(ctx context.Context, match func(*cvv1.ClusterView) bool) []reconcile.Request {
	var views cvv1.ClusterViewList
	if err := r.List(ctx, &views); err != nil {
		logf.FromContext(ctx).Error(err, "listing ClusterViews for event fan-out")
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(views.Items))
	for i := range views.Items {
		if match(&views.Items[i]) {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: views.Items[i].Name}})
		}
	}
	return reqs
}

// nodeSummaryChanged passes create/delete and updates that change a field the
// summary depends on (Ready condition or cordon state).
func nodeSummaryChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*corev1.Node)
			n, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return true
			}
			return nodeReady(o) != nodeReady(n) || o.Spec.Unschedulable != n.Spec.Unschedulable
		},
	}
}

func nodeReady(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// podSummaryChanged passes create/delete and updates that change the pod's
// phase, node binding or restart count.
func podSummaryChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*corev1.Pod)
			n, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return true
			}
			return o.Status.Phase != n.Status.Phase ||
				o.Spec.NodeName != n.Spec.NodeName ||
				restarts(o) != restarts(n)
		},
	}
}

func restarts(p *corev1.Pod) int32 {
	var total int32
	for _, cs := range p.Status.InitContainerStatuses {
		total += cs.RestartCount
	}
	for _, cs := range p.Status.ContainerStatuses {
		total += cs.RestartCount
	}
	return total
}
