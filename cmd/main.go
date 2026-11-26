// Command manager runs the ClusterView operator: the reconciler plus the web
// UI/API, both reading from one shared informer cache.
package main

import (
	"flag"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	cvv1 "github.com/pedraamn/aranya-th/api/v1alpha1"
	"github.com/pedraamn/aranya-th/internal/controller"
	"github.com/pedraamn/aranya-th/internal/server"
	"github.com/pedraamn/aranya-th/web"
)

func main() {
	uiAddr := flag.String("ui-bind-address", ":8090", "Address for the web UI and JSON API.")
	probeAddr := flag.String("health-probe-bind-address", ":8081", "Address for /healthz.")
	metricsAddr := flag.String("metrics-bind-address", ":8080", "Address for Prometheus metrics (\"0\" disables).")
	leaderElect := flag.Bool("leader-elect", true, "Only one replica reconciles at a time.")
	enableLogs := flag.Bool("enable-pod-logs", true, "Serve pod logs through the API.")
	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))

	scheme := runtime.NewScheme()
	must(clientgoscheme.AddToScheme(scheme), "registering core types")
	must(cvv1.AddToScheme(scheme), "registering ClusterView")

	cfg := ctrl.GetConfigOrDie()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsserver.Options{BindAddress: *metricsAddr},
		HealthProbeBindAddress:        *probeAddr,
		LeaderElection:                *leaderElect,
		LeaderElectionID:              "clusterview-operator.observability.aranya.tech",
		LeaderElectionReleaseOnCancel: true,
		// managedFields are never read and roughly double cached Pod size.
		Cache: cache.Options{DefaultTransform: cache.TransformStripManagedFields()},
	})
	must(err, "creating manager")

	must((&controller.ClusterViewReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr), "setting up controller")

	clientset, err := kubernetes.NewForConfig(cfg)
	must(err, "creating clientset")
	must(mgr.Add(&server.Server{
		Addr:       *uiAddr,
		Reader:     mgr.GetCache(), // same informer cache as the controller
		Informers:  mgr.GetCache(),
		APIReader:  mgr.GetAPIReader(),
		Clientset:  clientset,
		EnableLogs: *enableLogs,
		Static:     web.Static(),
		Log:        ctrl.Log.WithName("ui"),
	}), "adding UI server")

	// Readiness is probed on the UI port (it only opens after the cache syncs).
	must(mgr.AddHealthzCheck("ping", healthz.Ping), "adding health check")

	ctrl.Log.Info("starting manager", "ui", *uiAddr, "leaderElection", *leaderElect)
	must(mgr.Start(ctrl.SetupSignalHandler()), "running manager")
}

func must(err error, what string) {
	if err != nil {
		ctrl.Log.Error(err, what)
		os.Exit(1)
	}
}
