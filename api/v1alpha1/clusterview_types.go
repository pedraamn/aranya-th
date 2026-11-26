package v1alpha1

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DefaultRefreshInterval is used when spec.refreshInterval is unset.
const DefaultRefreshInterval = 30 * time.Second

// Condition types reported on a ClusterView.
const (
	// ConditionReady is True when the status reflects a successful aggregation.
	ConditionReady = "Ready"
	// ConditionNodesHealthy is True when every observed node reports Ready=True.
	ConditionNodesHealthy = "NodesHealthy"
)

// ClusterViewSpec configures what the operator observes.
type ClusterViewSpec struct {
	// Namespaces restricts pod aggregation to these namespaces.
	// An empty list means all namespaces. Nodes are always cluster-wide.
	// +optional
	// +listType=set
	Namespaces []string `json:"namespaces,omitempty"`

	// RefreshInterval is both the periodic resync period and the minimum
	// interval between two status writes. Watch events that arrive sooner are
	// coalesced into a single write once the interval has elapsed.
	// +optional
	// +kubebuilder:default="30s"
	RefreshInterval *metav1.Duration `json:"refreshInterval,omitempty"`
}

// NodeSummary is the per-node aggregate stored in status.
type NodeSummary struct {
	Name string `json:"name"`
	// Ready mirrors the node's Ready condition.
	Ready bool `json:"ready"`
	// Unschedulable is true when the node is cordoned.
	// +optional
	Unschedulable bool `json:"unschedulable,omitempty"`
	// Pods is the number of observed pods bound to this node.
	Pods int32 `json:"pods"`
	// PodPhases counts observed pods on this node by phase.
	// +optional
	PodPhases map[string]int32 `json:"podPhases,omitempty"`
}

// ClusterViewStatus is the aggregated state of the observed cluster.
type ClusterViewStatus struct {
	// ObservedGeneration is the spec generation the status was computed for.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// LastUpdated is when the summary was last written.
	// +optional
	LastUpdated *metav1.Time `json:"lastUpdated,omitempty"`

	NodeCount     int32 `json:"nodeCount"`
	ReadyNodes    int32 `json:"readyNodes"`
	NotReadyNodes int32 `json:"notReadyNodes"`

	// PodCount is the number of observed pods (after namespace filtering).
	PodCount int32 `json:"podCount"`
	// UnscheduledPods are observed pods not yet bound to a node.
	UnscheduledPods int32 `json:"unscheduledPods"`
	// PodPhases counts observed pods by phase across the cluster.
	// +optional
	PodPhases map[string]int32 `json:"podPhases,omitempty"`
	// TotalRestarts is the sum of container restarts across observed pods.
	TotalRestarts int32 `json:"totalRestarts"`

	// Nodes holds one entry per node, sorted by name.
	// +optional
	// +listType=map
	// +listMapKey=name
	Nodes []NodeSummary `json:"nodes,omitempty"`

	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// ClusterView observes the cluster's nodes and pods and publishes an
// aggregated summary in its status.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=cv
// +kubebuilder:printcolumn:name="Nodes",type=integer,JSONPath=`.status.nodeCount`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyNodes`
// +kubebuilder:printcolumn:name="Pods",type=integer,JSONPath=`.status.podCount`
// +kubebuilder:printcolumn:name="Running",type=integer,JSONPath=`.status.podPhases.Running`
// +kubebuilder:printcolumn:name="Updated",type=date,JSONPath=`.status.lastUpdated`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type ClusterView struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ClusterViewSpec   `json:"spec,omitempty"`
	Status ClusterViewStatus `json:"status,omitempty"`
}

// RefreshIntervalOrDefault returns the configured refresh interval, falling
// back to DefaultRefreshInterval for nil or non-positive values.
func (cv *ClusterView) RefreshIntervalOrDefault() time.Duration {
	if cv.Spec.RefreshInterval == nil || cv.Spec.RefreshInterval.Duration <= 0 {
		return DefaultRefreshInterval
	}
	return cv.Spec.RefreshInterval.Duration
}

// WatchesNamespace reports whether pods in ns are in scope for this view.
func (cv *ClusterView) WatchesNamespace(ns string) bool {
	if len(cv.Spec.Namespaces) == 0 {
		return true
	}
	for _, n := range cv.Spec.Namespaces {
		if n == ns {
			return true
		}
	}
	return false
}

// +kubebuilder:object:root=true

// ClusterViewList contains a list of ClusterView.
type ClusterViewList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ClusterView `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ClusterView{}, &ClusterViewList{})
}
