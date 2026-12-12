package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/kubeoperator"
)

type reconcileOptions struct {
	namespace            string
	resyncPeriod         time.Duration
	metricsAddr          string
	kubeconfig           string
	inCluster            bool
	leaderElect          bool
	leaderElectNamespace string
	leaderElectLeaseName string
	workers              int
	adminScheme          string
	adminPort            int
}

func parseReconcileOptions(arguments []string) (reconcileOptions, error) {
	flags := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	var opts reconcileOptions
	flags.StringVar(&opts.namespace, "namespace", "", "Kubernetes namespace to watch (empty watches all namespaces)")
	flags.DurationVar(&opts.resyncPeriod, "resync-period", 30*time.Second, "periodic full resync interval")
	flags.StringVar(&opts.metricsAddr, "metrics-addr", ":8080", "listen address for /healthz, /readyz, and /metrics")
	flags.StringVar(&opts.kubeconfig, "kubeconfig", "", "path to kubeconfig file (falls back to $KUBECONFIG or ~/.kube/config)")
	flags.BoolVar(&opts.inCluster, "in-cluster", false, "load Kubernetes API credentials from in-cluster service account mount")
	flags.BoolVar(&opts.leaderElect, "leader-elect", false, "enable coordination.k8s.io/v1 Lease leader election")
	flags.StringVar(&opts.leaderElectNamespace, "leader-elect-namespace", "vibedb-system", "namespace for leader election Lease")
	flags.StringVar(&opts.leaderElectLeaseName, "leader-elect-lease", "vibedb-operator-leader", "Lease name for leader election")
	flags.IntVar(&opts.workers, "workers", 2, "concurrent reconciliation workers")
	flags.StringVar(&opts.adminScheme, "admin-scheme", "http", "scheme for cluster admin HTTP endpoint (http or https)")
	flags.IntVar(&opts.adminPort, "admin-port", 7401, "TCP port for VibeDB gateway admin control endpoint")

	if err := flags.Parse(arguments); err != nil {
		return reconcileOptions{}, err
	}
	if flags.NArg() != 0 {
		return reconcileOptions{}, errors.New("reconcile accepts no positional arguments")
	}
	if opts.inCluster && opts.kubeconfig != "" {
		return reconcileOptions{}, errors.New("--in-cluster and --kubeconfig are mutually exclusive")
	}
	if opts.resyncPeriod <= 0 {
		return reconcileOptions{}, errors.New("--resync-period must be positive")
	}
	if opts.workers < 1 {
		return reconcileOptions{}, errors.New("--workers must be >= 1")
	}
	if opts.adminScheme != "http" && opts.adminScheme != "https" {
		return reconcileOptions{}, fmt.Errorf("invalid --admin-scheme %q (expected http or https)", opts.adminScheme)
	}
	if opts.adminPort < 1 || opts.adminPort > 65535 {
		return reconcileOptions{}, fmt.Errorf("invalid --admin-port %d", opts.adminPort)
	}
	return opts, nil
}

func reconcile(arguments []string) error {
	opts, err := parseReconcileOptions(arguments)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runReconcile(ctx, opts)
}

func runReconcile(ctx context.Context, opts reconcileOptions) error {
	var (
		kubeCfg kubeoperator.KubeClientConfig
		err     error
	)
	if opts.inCluster {
		kubeCfg, err = kubeoperator.LoadInClusterConfig()
	} else {
		kubeCfg, err = kubeoperator.LoadKubeconfig(opts.kubeconfig)
	}
	if err != nil {
		return err
	}
	client, err := kubeoperator.NewHTTPKubeClient(kubeCfg)
	if err != nil {
		return err
	}
	admin := kubeoperator.NewHTTPClusterAdminClient(kubeoperator.HTTPClusterAdminConfig{
		Scheme: opts.adminScheme,
		Port:   opts.adminPort,
	})
	metrics := kubeoperator.NewOperatorMetrics()
	reconciler := kubeoperator.NewReconciler(client, admin, metrics)
	ctrl := kubeoperator.NewController(client, reconciler, kubeoperator.ControllerConfig{
		Namespace:               opts.namespace,
		ResyncPeriod:            opts.resyncPeriod,
		Workers:                 opts.workers,
		MetricsAddr:             opts.metricsAddr,
		LeaderElect:             opts.leaderElect,
		LeaderElectionNamespace: opts.leaderElectNamespace,
		LeaderElectionLeaseName: opts.leaderElectLeaseName,
	})
	return ctrl.Run(ctx)
}
