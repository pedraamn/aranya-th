package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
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

func newTestServer(t *testing.T, objs ...client.Object) *Server {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = cvv1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithIndex(&corev1.Event{}, "involvedObject.kind", func(o client.Object) []string {
			return []string{o.(*corev1.Event).InvolvedObject.Kind}
		}).
		WithIndex(&corev1.Event{}, "involvedObject.name", func(o client.Object) []string {
			return []string{o.(*corev1.Event).InvolvedObject.Name}
		}).
		Build()
	return New(Options{
		Reader:    c,
		APIReader: c,
		Static:    fstest.MapFS{"index.html": {Data: []byte("<h1>ui</h1>")}},
		Log:       logr.Discard(),
	})
}

func do(t *testing.T, s *Server, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.NewDecoder(rec.Body).Decode(&v); err != nil {
		t.Fatalf("decoding %q: %v", rec.Body.String(), err)
	}
	return v
}

func fixtures() []client.Object {
	return []client.Object{
		&cvv1.ClusterView{ObjectMeta: metav1.ObjectMeta{Name: "b-all"}},
		&cvv1.ClusterView{ObjectMeta: metav1.ObjectMeta{Name: "a-team"}, Spec: cvv1.ClusterViewSpec{Namespaces: []string{"team"}}},
		testutil.Node("n1", true),
		testutil.Pod("team", "p1", "n1", corev1.PodRunning, 3),
		testutil.Pod("other", "p2", "n1", corev1.PodRunning, 0),
		&corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Namespace: "team", Name: "e1"},
			InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: "p1", Namespace: "team"},
			Type:           "Warning", Reason: "BackOff", Message: "Back-off restarting failed container",
			Count: 3, LastTimestamp: metav1.NewTime(time.Now()),
		},
		&corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Namespace: "default", Name: "e2"},
			InvolvedObject: corev1.ObjectReference{Kind: "Node", Name: "n1"},
			Type:           "Normal", Reason: "NodeReady",
			EventTime: metav1.NewMicroTime(time.Now()),
		},
	}
}

func TestViewsSortedByName(t *testing.T) {
	rec := do(t, newTestServer(t, fixtures()...), "/api/views")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	views := decode[[]View](t, rec)
	if len(views) != 2 || views[0].Name != "a-team" || views[1].Name != "b-all" {
		t.Errorf("views = %+v", views)
	}
	if views[1].RefreshInterval != "30s" || len(views[1].Namespaces) != 0 {
		t.Errorf("defaults not applied: %+v", views[1])
	}
}

func TestStateDefaultsToFirstView(t *testing.T) {
	rec := do(t, newTestServer(t, fixtures()...), "/api/state")
	st := decode[StateResponse](t, rec)
	if st.View == nil || st.View.Name != "a-team" {
		t.Fatalf("view = %+v", st.View)
	}
	if st.Summary.Pods != 1 || len(st.Nodes) != 1 || len(st.Nodes[0].Pods) != 1 || st.Nodes[0].Pods[0].Restarts != 3 {
		t.Errorf("filtered state = %+v", st.Snapshot)
	}
	// Requested still accounts for the out-of-scope pod.
	if st.Nodes[0].Requested.CPUMilli != 200 {
		t.Errorf("requested cpu = %d", st.Nodes[0].Requested.CPUMilli)
	}
}

func TestStateSelectView(t *testing.T) {
	s := newTestServer(t, fixtures()...)
	st := decode[StateResponse](t, do(t, s, "/api/state?view=b-all"))
	if st.Summary.Pods != 2 {
		t.Errorf("b-all pods = %d, want 2", st.Summary.Pods)
	}
	if rec := do(t, s, "/api/state?view=nope"); rec.Code != http.StatusNotFound {
		t.Errorf("unknown view status = %d, want 404", rec.Code)
	}
}

func TestStateWithoutViews(t *testing.T) {
	st := decode[StateResponse](t, do(t, newTestServer(t, testutil.Node("n1", true), testutil.Pod("x", "p", "n1", corev1.PodRunning, 0)), "/api/state"))
	if st.View != nil || st.Summary.Pods != 1 {
		t.Errorf("no-view state = view %+v pods %d", st.View, st.Summary.Pods)
	}
}

func TestEvents(t *testing.T) {
	s := newTestServer(t, fixtures()...)

	pod := decode[[]Event](t, do(t, s, "/api/namespaces/team/pods/p1/events"))
	if len(pod) != 1 || pod[0].Reason != "BackOff" || pod[0].Count != 3 {
		t.Errorf("pod events = %+v", pod)
	}
	node := decode[[]Event](t, do(t, s, "/api/nodes/n1/events"))
	if len(node) != 1 || node[0].Reason != "NodeReady" || node[0].Count != 1 || node[0].LastSeen.IsZero() {
		t.Errorf("node events = %+v (eventTime fallback)", node)
	}
	if rec := do(t, s, "/api/nodes/ghost/events"); rec.Code != http.StatusNotFound {
		t.Errorf("unknown node = %d, want 404", rec.Code)
	}
	if rec := do(t, s, "/api/namespaces/team/pods/ghost/events"); rec.Code != http.StatusNotFound {
		t.Errorf("unknown pod = %d, want 404", rec.Code)
	}
}

func TestLogsDisabled(t *testing.T) {
	rec := do(t, newTestServer(t, fixtures()...), "/api/namespaces/team/pods/p1/logs")
	if rec.Code != http.StatusForbidden {
		t.Errorf("logs with EnableLogs=false: %d, want 403", rec.Code)
	}
}

func TestStaticAndUnknownAPI(t *testing.T) {
	s := newTestServer(t)
	if rec := do(t, s, "/"); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "ui") {
		t.Errorf("index: %d %q", rec.Code, rec.Body.String())
	}
	rec := do(t, s, "/api/nope")
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Header().Get("Content-Type"), "json") {
		t.Errorf("unknown api: %d %s", rec.Code, rec.Header().Get("Content-Type"))
	}
}

func TestBrokerCoalesces(t *testing.T) {
	b := NewBroker()
	ch, unsub := b.Subscribe()
	for range 100 {
		b.Notify() // must never block
	}
	<-ch
	select {
	case <-ch:
		t.Fatal("burst of notifications was not coalesced into one")
	default:
	}
	unsub()
	if b.Subscribers() != 0 {
		t.Errorf("subscribers = %d after unsubscribe", b.Subscribers())
	}
}

func TestStreamSendsChanged(t *testing.T) {
	s := newTestServer(t)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}
	buf := make([]byte, 4096)
	read := func() string {
		n, err := resp.Body.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		return string(buf[:n])
	}
	if got := read(); !strings.Contains(got, "event: hello") {
		t.Fatalf("first frame %q", got)
	}
	deadline := time.Now().Add(2 * time.Second)
	for s.broker.Subscribers() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	s.broker.Notify()
	if got := read(); !strings.Contains(got, "event: changed") {
		t.Errorf("expected changed event, got %q", got)
	}
}
