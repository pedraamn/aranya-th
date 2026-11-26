// Command manager runs the ClusterView operator: the reconciler plus the
// HTTP API / web UI, both backed by one shared informer cache.
package main

import (
	"flag"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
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
	var (
		metricsAddr string
		probeAddr   string
		uiAddr      string
		leaderElect bool
		enableLogs  bool
	)
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "Address for the Prometheus metrics endpoint (\"0\" disables it).")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address for the /healthz and /readyz probes.")
	flag.StringVar(&uiAddr, "ui-bind-address", ":8090", "Address for the web UI and JSON API.")
	flag.BoolVar(&leaderElect, "leader-elect", true, "Use leader election so only one replica reconciles at a time.")
	flag.BoolVar(&enableLogs, "enable-pod-logs", true, "Serve pod logs through the API (requires pods/log RBAC).")
	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))
	log := ctrl.Log.WithName("setup")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(cvv1.AddToScheme(scheme))

	cfg := ctrl.GetConfigOrDie()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress:        probeAddr,
		LeaderElection:                leaderElect,
		LeaderElectionID:              "clusterview-operator.observability.aranya.tech",
		LeaderElectionReleaseOnCancel: true,
		Cache: cache.Options{
			// managedFields are never read and roughly double the memory
			// footprint of cached Pods.
			DefaultTransform: cache.TransformStripManagedFields(),
		},
	})
	if err != nil {
		log.Error(err, "unable to create manager")
		os.Exit(1)
	}

	if err := (&controller.ClusterViewReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		log.Error(err, "unable to set up controller")
		os.Exit(1)
	}

	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Error(err, "unable to create clientset")
		os.Exit(1)
	}
	ui := server.New(server.Options{
		Addr:       uiAddr,
		Reader:     mgr.GetCache(),
		Informers:  mgr.GetCache(),
		APIReader:  mgr.GetAPIReader(),
		Clientset:  clientset,
		EnableLogs: enableLogs,
		Static:     web.Static(),
		Log:        ctrl.Log.WithName("ui"),
	})
	if err := mgr.Add(ui); err != nil {
		log.Error(err, "unable to add UI server")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		log.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("ui", ui.ReadyCheck); err != nil {
		log.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	log.Info("starting manager", "ui", uiAddr, "leaderElection", leaderElect)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "manager exited with error")
		os.Exit(1)
	}
}
