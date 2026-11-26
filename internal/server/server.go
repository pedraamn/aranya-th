// Package server serves the JSON API and the embedded web UI.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cvv1 "github.com/pedraamn/aranya-th/api/v1alpha1"
	"github.com/pedraamn/aranya-th/internal/clusterstate"
)

// Beyond the cached Nodes/Pods/ClusterViews (RBAC on the controller), the UI needs:
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=list

// Server is a manager.Runnable serving the UI and API.
type Server struct {
	Addr       string
	Reader     client.Reader        // cached reads: Nodes, Pods, ClusterViews
	APIReader  client.Reader        // uncached reads: Events (high churn, needed rarely)
	Informers  cache.Informers      // change notifications for live updates (nil in tests)
	Clientset  kubernetes.Interface // pod logs (a subresource the cache can't serve)
	EnableLogs bool
	Static     fs.FS
	Log        logr.Logger

	version atomic.Uint64 // bumped on every Node/Pod/ClusterView change
}

// NeedLeaderElection is false: every replica serves the UI; only the
// reconciler needs to be the leader.
func (s *Server) NeedLeaderElection() bool { return false }

// Start waits for the cache, subscribes to changes and serves until ctx ends.
func (s *Server) Start(ctx context.Context) error {
	if s.Informers != nil {
		if !s.Informers.WaitForCacheSync(ctx) {
			return errors.New("cache did not sync")
		}
		bump := func(any) { s.version.Add(1) }
		onChange := toolscache.ResourceEventHandlerFuncs{
			AddFunc: bump, DeleteFunc: bump, UpdateFunc: func(_, n any) { bump(n) },
		}
		for _, obj := range []client.Object{&corev1.Node{}, &corev1.Pod{}, &cvv1.ClusterView{}} {
			inf, err := s.Informers.GetInformer(ctx, obj)
			if err != nil {
				return err
			}
			if _, err := inf.AddEventHandler(onChange); err != nil {
				return err
			}
		}
	}

	// No WriteTimeout: the stream and log-follow responses are long-lived.
	srv := &http.Server{Addr: s.Addr, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	s.Log.Info("serving UI", "addr", s.Addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/views", s.views)
	mux.HandleFunc("GET /api/state", s.state)
	mux.HandleFunc("GET /api/stream", s.stream)
	mux.HandleFunc("GET /api/nodes/{name}/events", s.events)
	mux.HandleFunc("GET /api/namespaces/{ns}/pods/{name}/events", s.events)
	mux.HandleFunc("GET /api/namespaces/{ns}/pods/{name}/logs", s.logs)
	if s.Static != nil {
		mux.Handle("GET /", http.FileServerFS(s.Static))
	}
	return mux
}

// View is a ClusterView as shown in the UI.
type View struct {
	Name            string                 `json:"name"`
	Namespaces      []string               `json:"namespaces"`
	RefreshInterval string                 `json:"refreshInterval"`
	Status          cvv1.ClusterViewStatus `json:"status"`
}

func (s *Server) listViews(ctx context.Context) ([]cvv1.ClusterView, error) {
	var list cvv1.ClusterViewList
	if err := s.Reader.List(ctx, &list); err != nil {
		return nil, err
	}
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
	return list.Items, nil
}

func toView(cv *cvv1.ClusterView) *View {
	return &View{cv.Name, append([]string{}, cv.Spec.Namespaces...), cv.RefreshIntervalOrDefault().String(), cv.Status}
}

// GET /api/views
func (s *Server) views(w http.ResponseWriter, r *http.Request) {
	items, err := s.listViews(r.Context())
	if err != nil {
		s.fail(w, http.StatusInternalServerError, err)
		return
	}
	out := []*View{}
	for i := range items {
		out = append(out, toView(&items[i]))
	}
	writeJSON(w, http.StatusOK, out)
}

// GET /api/state?view=<name>: the full snapshot, filtered by that view's
// namespaces (default: the first view; all namespaces if none exist).
func (s *Server) state(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	items, err := s.listViews(ctx)
	if err != nil {
		s.fail(w, http.StatusInternalServerError, err)
		return
	}
	var view *cvv1.ClusterView
	want := r.URL.Query().Get("view")
	for i := range items {
		if want == "" || items[i].Name == want {
			view = &items[i]
			break
		}
	}
	if want != "" && view == nil {
		s.fail(w, http.StatusNotFound, fmt.Errorf("ClusterView %q not found", want))
		return
	}

	var nodes corev1.NodeList
	var pods corev1.PodList
	if err := s.Reader.List(ctx, &nodes); err != nil {
		s.fail(w, http.StatusInternalServerError, err)
		return
	}
	if err := s.Reader.List(ctx, &pods); err != nil {
		s.fail(w, http.StatusInternalServerError, err)
		return
	}

	resp := struct {
		View *View `json:"view"`
		clusterstate.Snapshot
	}{}
	var filter func(string) bool
	if view != nil {
		resp.View, filter = toView(view), view.WatchesNamespace
	}
	resp.Snapshot = clusterstate.Build(nodes.Items, pods.Items, filter, time.Now())
	writeJSON(w, http.StatusOK, resp)
}

// GET /api/stream: Server-Sent Events. Once a second, if anything changed,
// send "changed" and the browser re-fetches /api/state.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	rc := http.NewResponseController(w)
	send := func(msg string) bool {
		_, err := fmt.Fprint(w, msg)
		return err == nil && rc.Flush() == nil
	}
	if !send("event: hello\ndata: {}\n\n") {
		return
	}

	seen := s.version.Load()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for i := 1; ; i++ {
		select {
		case <-r.Context().Done():
			return
		case <-tick.C:
		}
		msg := ""
		if v := s.version.Load(); v != seen {
			seen, msg = v, "event: changed\ndata: {}\n\n"
		} else if i%20 == 0 {
			msg = ": keepalive\n\n" // stops load balancers closing an idle stream
		}
		if msg != "" && !send(msg) {
			return
		}
	}
}

// Event is a Kubernetes Event as shown in the UI.
type Event struct {
	Type     string    `json:"type"`
	Reason   string    `json:"reason"`
	Message  string    `json:"message"`
	Count    int32     `json:"count"`
	LastSeen time.Time `json:"lastSeen"`
}

// GET /api/nodes/{name}/events and /api/namespaces/{ns}/pods/{name}/events
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	ns, kind := r.PathValue("ns"), "Pod"
	if ns == "" {
		kind = "Node"
	}
	var list corev1.EventList
	err := s.APIReader.List(r.Context(), &list, client.InNamespace(ns),
		client.MatchingFields{"involvedObject.kind": kind, "involvedObject.name": r.PathValue("name")})
	if err != nil {
		s.fail(w, http.StatusInternalServerError, err)
		return
	}
	out := []Event{}
	for _, e := range list.Items {
		last := e.LastTimestamp.Time
		if last.IsZero() {
			last = e.EventTime.Time // newer events.k8s.io writers
		}
		if last.IsZero() {
			last = e.CreationTimestamp.Time
		}
		out = append(out, Event{e.Type, e.Reason, e.Message, max(e.Count, 1), last})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LastSeen.After(out[j].LastSeen) })
	writeJSON(w, http.StatusOK, out)
}

// GET /api/namespaces/{ns}/pods/{name}/logs?container=&tailLines=&previous=true&follow=true
func (s *Server) logs(w http.ResponseWriter, r *http.Request) {
	if !s.EnableLogs || s.Clientset == nil {
		s.fail(w, http.StatusForbidden, errors.New("pod logs are disabled"))
		return
	}
	q := r.URL.Query()
	tail, err := strconv.ParseInt(q.Get("tailLines"), 10, 64)
	if err != nil || tail < 1 {
		tail = 500
	}
	tail = min(tail, 5000)
	opts := &corev1.PodLogOptions{
		Container: q.Get("container"),
		TailLines: &tail,
		Previous:  q.Get("previous") == "true",
		Follow:    q.Get("follow") == "true",
	}

	logs, err := s.Clientset.CoreV1().Pods(r.PathValue("ns")).GetLogs(r.PathValue("name"), opts).Stream(r.Context())
	if err != nil {
		code := http.StatusBadGateway
		if status, ok := err.(apierrors.APIStatus); ok { // e.g. pod not found, no previous container
			code = int(status.Status().Code)
		}
		s.fail(w, code, err)
		return
	}
	defer logs.Close()

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	rc := http.NewResponseController(w)
	buf := make([]byte, 32*1024)
	for {
		n, err := logs.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			_ = rc.Flush() // deliver followed lines immediately
		}
		if err != nil {
			return
		}
	}
}

func (s *Server) fail(w http.ResponseWriter, code int, err error) {
	if code >= 500 {
		s.Log.Error(err, "request failed")
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
