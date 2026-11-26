package server

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cvv1 "github.com/pedraamn/aranya-th/api/v1alpha1"
	"github.com/pedraamn/aranya-th/internal/testutil"
)

func newServer(t *testing.T) *Server {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = cvv1.AddToScheme(scheme)
	index := func(get func(*corev1.Event) string) func(client.Object) []string {
		return func(o client.Object) []string { return []string{get(o.(*corev1.Event))} }
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&corev1.Event{}, "involvedObject.kind", index(func(e *corev1.Event) string { return e.InvolvedObject.Kind })).
		WithIndex(&corev1.Event{}, "involvedObject.name", index(func(e *corev1.Event) string { return e.InvolvedObject.Name })).
		WithObjects(
			&cvv1.ClusterView{ObjectMeta: metav1.ObjectMeta{Name: "b-all"}},
			&cvv1.ClusterView{ObjectMeta: metav1.ObjectMeta{Name: "a-team"}, Spec: cvv1.ClusterViewSpec{Namespaces: []string{"team"}}},
			testutil.Node("n1", true),
			testutil.Pod("team", "p1", "n1", corev1.PodRunning, 3),
			testutil.Pod("other", "p2", "n1", corev1.PodRunning, 0),
			&corev1.Event{
				ObjectMeta:     metav1.ObjectMeta{Namespace: "team", Name: "e1"},
				InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: "p1"},
				Type:           "Warning", Reason: "BackOff", Count: 3,
			},
		).Build()
	return &Server{Reader: c, APIReader: c, Log: logr.Discard()}
}

func get[T any](t *testing.T, s *Server, path string, wantCode int) T {
	t.Helper()
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	if rec.Code != wantCode {
		t.Fatalf("GET %s = %d, want %d (%s)", path, rec.Code, wantCode, rec.Body)
	}
	var v T
	_ = json.Unmarshal(rec.Body.Bytes(), &v)
	return v
}

type stateResp struct {
	View    *View `json:"view"`
	Summary struct {
		Pods int `json:"pods"`
	} `json:"summary"`
}

func TestState(t *testing.T) {
	s := newServer(t)

	// Defaults to the first view by name, applying its namespace filter.
	st := get[stateResp](t, s, "/api/state", http.StatusOK)
	if st.View == nil || st.View.Name != "a-team" || st.Summary.Pods != 1 {
		t.Errorf("default view state = %+v", st)
	}
	if st := get[stateResp](t, s, "/api/state?view=b-all", http.StatusOK); st.Summary.Pods != 2 {
		t.Errorf("b-all pods = %d, want 2", st.Summary.Pods)
	}
	get[any](t, s, "/api/state?view=nope", http.StatusNotFound)
}

func TestViews(t *testing.T) {
	views := get[[]View](t, newServer(t), "/api/views", http.StatusOK)
	if len(views) != 2 || views[0].Name != "a-team" || views[1].RefreshInterval != "30s" {
		t.Errorf("views = %+v", views)
	}
}

func TestEvents(t *testing.T) {
	events := get[[]Event](t, newServer(t), "/api/namespaces/team/pods/p1/events", http.StatusOK)
	if len(events) != 1 || events[0].Reason != "BackOff" || events[0].Count != 3 {
		t.Errorf("events = %+v", events)
	}
}

func TestLogsDisabled(t *testing.T) {
	get[any](t, newServer(t), "/api/namespaces/team/pods/p1/logs", http.StatusForbidden)
}

func TestStreamSendsChanged(t *testing.T) {
	s := newServer(t)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	lines := bufio.NewScanner(resp.Body)
	next := func() string {
		for lines.Scan() {
			if strings.HasPrefix(lines.Text(), "event:") {
				return lines.Text()
			}
		}
		return ""
	}
	if got := next(); got != "event: hello" {
		t.Fatalf("first event %q", got)
	}
	s.version.Add(1) // simulate an informer change
	done := make(chan string)
	go func() { done <- next() }()
	select {
	case got := <-done:
		if got != "event: changed" {
			t.Errorf("got %q, want changed", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no changed event within 3s")
	}
}
