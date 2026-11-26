// Package server exposes the cluster state over HTTP and serves the embedded
// web UI.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cvv1 "github.com/pedraamn/aranya-th/api/v1alpha1"
	"github.com/pedraamn/aranya-th/internal/clusterstate"
)

// The UI server reads Nodes, Pods and ClusterViews from the shared cache (RBAC
// declared on the reconciler). Beyond that it needs only these:
//
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=list

const (
	defaultTailLines = 500
	maxTailLines     = 5000
	maxLogBytes      = 2 << 20 // non-follow responses are capped at 2 MiB
	maxEvents        = 100
	sseMinInterval   = time.Second
	sseHeartbeat     = 20 * time.Second
)

// Options configures a Server.
type Options struct {
	Addr string
	// Reader reads Nodes, Pods and ClusterViews. In production this is the
	// manager's shared informer cache, so API requests never hit the
	// apiserver.
	Reader client.Reader
	// Informers is the same cache, used to wait for sync and to subscribe to
	// change notifications for live updates. May be nil in tests.
	Informers Informers
	// APIReader is an uncached reader used for Events. Events are high-churn
	// and only needed on demand, so caching them cluster-wide is not worth it.
	APIReader client.Reader
	// Clientset is used for the pod log subresource, which the
	// controller-runtime client does not support.
	Clientset kubernetes.Interface
	// EnableLogs toggles the pod log endpoint.
	EnableLogs bool
	// Static is the UI file system served at "/".
	Static fs.FS
	Log    logr.Logger
}

// Informers is the subset of cache.Cache the server needs.
type Informers interface {
	WaitForCacheSync(ctx context.Context) bool
	GetInformer(ctx context.Context, obj client.Object, opts ...cache.InformerGetOption) (cache.Informer, error)
}

// Server is a manager.Runnable that serves the API and UI.
type Server struct {
	opts   Options
	broker *Broker
	ready  atomic.Bool
	now    func() time.Time
}

// New returns a Server.
func New(opts Options) *Server {
	return &Server{opts: opts, broker: NewBroker(), now: time.Now}
}

// NeedLeaderElection returns false: every replica serves the UI from its own
// cache, only the reconciler needs to be the leader.
func (s *Server) NeedLeaderElection() bool { return false }

// ReadyCheck is a healthz.Checker that passes once the cache has synced and
// the listener is up.
func (s *Server) ReadyCheck(*http.Request) error {
	if !s.ready.Load() {
		return errors.New("ui server not ready")
	}
	return nil
}

// Start blocks until ctx is cancelled.
func (s *Server) Start(ctx context.Context) error {
	if s.opts.Informers != nil {
		if !s.opts.Informers.WaitForCacheSync(ctx) {
			return errors.New("cache did not sync")
		}
		if err := s.registerInformerHandlers(ctx); err != nil {
			return err
		}
	}

	ln, err := net.Listen("tcp", s.opts.Addr)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", s.opts.Addr, err)
	}
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// No WriteTimeout: SSE and log-follow responses are long-lived.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	s.ready.Store(true)
	s.opts.Log.Info("serving UI and API", "addr", s.opts.Addr)

	select {
	case <-ctx.Done():
		s.ready.Store(false)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}

// registerInformerHandlers hooks the broker into the shared informers so the
// UI is notified of any change to the objects it displays.
func (s *Server) registerInformerHandlers(ctx context.Context) error {
	notify := toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { s.broker.Notify() },
		UpdateFunc: func(any, any) { s.broker.Notify() },
		DeleteFunc: func(any) { s.broker.Notify() },
	}
	for _, obj := range []client.Object{&corev1.Node{}, &corev1.Pod{}, &cvv1.ClusterView{}} {
		inf, err := s.opts.Informers.GetInformer(ctx, obj)
		if err != nil {
			return fmt.Errorf("getting informer for %T: %w", obj, err)
		}
		if _, err := inf.AddEventHandler(notify); err != nil {
			return fmt.Errorf("adding event handler for %T: %w", obj, err)
		}
	}
	return nil
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/views", s.handleViews)
	mux.HandleFunc("GET /api/state", s.handleState)
	mux.HandleFunc("GET /api/stream", s.handleStream)
	mux.HandleFunc("GET /api/nodes/{name}/events", s.handleNodeEvents)
	mux.HandleFunc("GET /api/namespaces/{ns}/pods/{name}/events", s.handlePodEvents)
	mux.HandleFunc("GET /api/namespaces/{ns}/pods/{name}/logs", s.handlePodLogs)
	mux.HandleFunc("GET /api/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "no such endpoint")
	})
	if s.opts.Static != nil {
		mux.Handle("GET /", http.FileServerFS(s.opts.Static))
	}
	return withRecover(s.opts.Log, mux)
}

// View describes a ClusterView for the UI.
type View struct {
	Name            string                 `json:"name"`
	Namespaces      []string               `json:"namespaces"`
	RefreshInterval string                 `json:"refreshInterval"`
	Status          cvv1.ClusterViewStatus `json:"status"`
	filter          clusterstate.NamespaceFilter
}

func toView(cv *cvv1.ClusterView) View {
	ns := cv.Spec.Namespaces
	if ns == nil {
		ns = []string{}
	}
	return View{
		Name:            cv.Name,
		Namespaces:      ns,
		RefreshInterval: cv.RefreshIntervalOrDefault().String(),
		Status:          cv.Status,
		filter:          cv.WatchesNamespace,
	}
}

func (s *Server) listViews(ctx context.Context) ([]View, error) {
	var list cvv1.ClusterViewList
	if err := s.opts.Reader.List(ctx, &list); err != nil {
		return nil, err
	}
	views := make([]View, 0, len(list.Items))
	for i := range list.Items {
		views = append(views, toView(&list.Items[i]))
	}
	sort.Slice(views, func(i, j int) bool { return views[i].Name < views[j].Name })
	return views, nil
}

func (s *Server) handleViews(w http.ResponseWriter, r *http.Request) {
	views, err := s.listViews(r.Context())
	if err != nil {
		s.internalError(w, "listing ClusterViews", err)
		return
	}
	writeJSON(w, http.StatusOK, views)
}

// StateResponse is the payload of GET /api/state.
type StateResponse struct {
	// View is the ClusterView whose namespace filter was applied, or nil when
	// no ClusterView exists (then all namespaces are shown).
	View *View `json:"view"`
	clusterstate.Snapshot
}

// handleState returns the full snapshot filtered by ?view=<name>. Without the
// parameter the first ClusterView (by name) is used.
func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	views, err := s.listViews(ctx)
	if err != nil {
		s.internalError(w, "listing ClusterViews", err)
		return
	}

	var selected *View
	if name := r.URL.Query().Get("view"); name != "" {
		for i := range views {
			if views[i].Name == name {
				selected = &views[i]
			}
		}
		if selected == nil {
			writeError(w, http.StatusNotFound, fmt.Sprintf("ClusterView %q not found", name))
			return
		}
	} else if len(views) > 0 {
		selected = &views[0]
	}

	var nodes corev1.NodeList
	if err := s.opts.Reader.List(ctx, &nodes); err != nil {
		s.internalError(w, "listing nodes", err)
		return
	}
	var pods corev1.PodList
	if err := s.opts.Reader.List(ctx, &pods); err != nil {
		s.internalError(w, "listing pods", err)
		return
	}
	filter := clusterstate.AllNamespaces
	if selected != nil {
		filter = selected.filter
	}
	writeJSON(w, http.StatusOK, StateResponse{
		View:     selected,
		Snapshot: clusterstate.Build(nodes.Items, pods.Items, filter, s.now()),
	})
}

// handleStream is a Server-Sent Events endpoint emitting a "changed" event
// whenever a watched object changes, at most once per sseMinInterval.
func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")

	ch, unsubscribe := s.broker.Subscribe()
	defer unsubscribe()

	fmt.Fprint(w, "retry: 3000\nevent: hello\ndata: {}\n\n")
	flusher.Flush()

	heartbeat := time.NewTicker(sseHeartbeat)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case <-ch:
			fmt.Fprintf(w, "event: changed\ndata: {\"at\":%q}\n\n", s.now().UTC().Format(time.RFC3339Nano))
			flusher.Flush()
			// Rate limit: any signals arriving during the pause collapse
			// into the single pending slot of ch.
			select {
			case <-r.Context().Done():
				return
			case <-time.After(sseMinInterval):
			}
		}
	}
}

// Event is the API representation of a Kubernetes Event.
type Event struct {
	Type      string    `json:"type"`
	Reason    string    `json:"reason"`
	Message   string    `json:"message"`
	Source    string    `json:"source,omitempty"`
	Count     int32     `json:"count"`
	FirstSeen time.Time `json:"firstSeen"`
	LastSeen  time.Time `json:"lastSeen"`
}

func (s *Server) handleNodeEvents(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var node corev1.Node
	if err := s.opts.Reader.Get(r.Context(), types.NamespacedName{Name: name}, &node); err != nil {
		s.lookupError(w, "node", err)
		return
	}
	// Node events are recorded in the "default" namespace by convention, but
	// list across all namespaces to be safe.
	s.writeEvents(w, r, "", "Node", name)
}

func (s *Server) handlePodEvents(w http.ResponseWriter, r *http.Request) {
	ns, name := r.PathValue("ns"), r.PathValue("name")
	var pod corev1.Pod
	if err := s.opts.Reader.Get(r.Context(), types.NamespacedName{Namespace: ns, Name: name}, &pod); err != nil {
		s.lookupError(w, "pod", err)
		return
	}
	s.writeEvents(w, r, ns, "Pod", name)
}

func (s *Server) writeEvents(w http.ResponseWriter, r *http.Request, ns, kind, name string) {
	var list corev1.EventList
	opts := []client.ListOption{client.MatchingFields{
		"involvedObject.kind": kind,
		"involvedObject.name": name,
	}}
	if ns != "" {
		opts = append(opts, client.InNamespace(ns))
	}
	if err := s.opts.APIReader.List(r.Context(), &list, opts...); err != nil {
		s.internalError(w, "listing events", err)
		return
	}
	events := make([]Event, 0, len(list.Items))
	for i := range list.Items {
		events = append(events, toEvent(&list.Items[i]))
	}
	sort.Slice(events, func(i, j int) bool { return events[i].LastSeen.After(events[j].LastSeen) })
	if len(events) > maxEvents {
		events = events[:maxEvents]
	}
	writeJSON(w, http.StatusOK, events)
}

func toEvent(e *corev1.Event) Event {
	first, last := e.FirstTimestamp.Time, e.LastTimestamp.Time
	// events.k8s.io/v1 writers populate eventTime/series instead of the
	// legacy timestamps.
	if first.IsZero() {
		first = e.EventTime.Time
	}
	if last.IsZero() && e.Series != nil {
		last = e.Series.LastObservedTime.Time
	}
	if last.IsZero() {
		last = first
	}
	if last.IsZero() {
		last = e.CreationTimestamp.Time
	}
	count := e.Count
	if e.Series != nil && e.Series.Count > count {
		count = e.Series.Count
	}
	if count == 0 {
		count = 1
	}
	source := e.Source.Component
	if source == "" {
		source = e.ReportingController
	}
	return Event{
		Type: e.Type, Reason: e.Reason, Message: e.Message, Source: source,
		Count: count, FirstSeen: first, LastSeen: last,
	}
}

// handlePodLogs streams a container's logs as text/plain.
//
// Query parameters: container, tailLines (default 500, max 5000),
// previous=true, follow=true.
func (s *Server) handlePodLogs(w http.ResponseWriter, r *http.Request) {
	if !s.opts.EnableLogs || s.opts.Clientset == nil {
		writeError(w, http.StatusForbidden, "pod logs are disabled on this server")
		return
	}
	ns, name := r.PathValue("ns"), r.PathValue("name")
	q := r.URL.Query()

	// Only serve logs for pods we know about (and are therefore allowed to
	// see); this also gives a clean 404 instead of an apiserver error.
	var pod corev1.Pod
	if err := s.opts.Reader.Get(r.Context(), types.NamespacedName{Namespace: ns, Name: name}, &pod); err != nil {
		s.lookupError(w, "pod", err)
		return
	}
	container := q.Get("container")
	if container == "" && len(pod.Spec.Containers) > 0 {
		container = pod.Spec.Containers[0].Name
	}
	if !hasContainer(&pod, container) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("pod has no container %q", container))
		return
	}

	tail := int64(defaultTailLines)
	if v := q.Get("tailLines"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "tailLines must be a positive integer")
			return
		}
		tail = min(n, maxTailLines)
	}
	follow := q.Get("follow") == "true"
	opts := &corev1.PodLogOptions{
		Container: container,
		TailLines: &tail,
		Previous:  q.Get("previous") == "true",
		Follow:    follow,
	}
	if !follow {
		limit := int64(maxLogBytes)
		opts.LimitBytes = &limit
	}

	stream, err := s.opts.Clientset.CoreV1().Pods(ns).GetLogs(name, opts).Stream(r.Context())
	if err != nil {
		var status apierrors.APIStatus
		if errors.As(err, &status) {
			// e.g. "previous terminated container not found", container
			// still creating: surface the apiserver's message.
			writeError(w, int(status.Status().Code), status.Status().Message)
			return
		}
		s.internalError(w, "opening log stream", err)
		return
	}
	defer stream.Close()

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)

	if _, err := io.Copy(flushWriter{w}, stream); err != nil && r.Context().Err() == nil {
		s.opts.Log.V(1).Info("log stream ended with error", "pod", ns+"/"+name, "err", err.Error())
	}
}

func hasContainer(p *corev1.Pod, name string) bool {
	for _, list := range [][]corev1.Container{p.Spec.Containers, p.Spec.InitContainers} {
		for _, c := range list {
			if c.Name == name {
				return true
			}
		}
	}
	return false
}

// flushWriter flushes after every write so followed logs arrive promptly.
type flushWriter struct{ w http.ResponseWriter }

func (f flushWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if fl, ok := f.w.(http.Flusher); ok {
		fl.Flush()
	}
	return n, err
}

func (s *Server) lookupError(w http.ResponseWriter, kind string, err error) {
	if apierrors.IsNotFound(err) {
		writeError(w, http.StatusNotFound, kind+" not found")
		return
	}
	s.internalError(w, "getting "+kind, err)
}

func (s *Server) internalError(w http.ResponseWriter, what string, err error) {
	s.opts.Log.Error(err, what)
	writeError(w, http.StatusInternalServerError, what+" failed")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func withRecover(log logr.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				log.Error(fmt.Errorf("panic: %v", v), "handler panicked", "path", r.URL.Path)
				writeError(w, http.StatusInternalServerError, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}
