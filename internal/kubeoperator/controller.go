package kubeoperator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultResyncPeriod    = 30 * time.Second
	defaultWorkerCount     = 2
	defaultWatchBackoffMin = 200 * time.Millisecond
	defaultWatchBackoffMax = 15 * time.Second
	defaultLeaseDuration   = 15 * time.Second
	defaultLeaseRenewEvery = 5 * time.Second
)

// ControllerConfig configures the VibeDBCluster reconciling controller loop.
type ControllerConfig struct {
	Namespace               string
	ResyncPeriod            time.Duration
	Workers                 int
	MetricsAddr             string
	LeaderElect             bool
	LeaderElectionNamespace string
	LeaderElectionLeaseName string
	LeaderElectionIdentity  string
	LeaseDuration           time.Duration
	LeaseRenewInterval      time.Duration
	WatchBackoffMin         time.Duration
	WatchBackoffMax         time.Duration
	QueueBaseDelay          time.Duration
	QueueMaxDelay           time.Duration
}

// Controller manages watch streams, periodic resync, deduplicated workqueue
// dispatch, optional lease leader election, and observability endpoints.
type Controller struct {
	cfg        ControllerConfig
	client     KubeClient
	reconciler *Reconciler
	metrics    *OperatorMetrics
	queue      *WorkQueue

	boundAddr atomic.Pointer[string]
}

// NewController constructs a reconciling Controller for VibeDBCluster objects.
func NewController(client KubeClient, reconciler *Reconciler, cfg ControllerConfig) *Controller {
	cfg.ResyncPeriod = cmp.Or(cfg.ResyncPeriod, defaultResyncPeriod)
	cfg.Workers = cmp.Or(cfg.Workers, defaultWorkerCount)
	cfg.WatchBackoffMin = cmp.Or(cfg.WatchBackoffMin, defaultWatchBackoffMin)
	if cfg.WatchBackoffMax < cfg.WatchBackoffMin {
		cfg.WatchBackoffMax = defaultWatchBackoffMax
	}
	cfg.LeaseDuration = cmp.Or(cfg.LeaseDuration, defaultLeaseDuration)
	if cfg.LeaseRenewInterval <= 0 {
		cfg.LeaseRenewInterval = max(min(defaultLeaseRenewEvery, cfg.LeaseDuration/3), 10*time.Millisecond)
	}
	cfg.LeaderElectionNamespace = cmp.Or(cfg.LeaderElectionNamespace, cfg.Namespace, "vibedb-system")
	cfg.LeaderElectionLeaseName = cmp.Or(cfg.LeaderElectionLeaseName, "vibedb-operator-leader")
	if cfg.LeaderElectionIdentity == "" {
		host, _ := os.Hostname()
		cfg.LeaderElectionIdentity = cmp.Or(host, "vibedb-operator")
	}
	metrics := reconciler.Metrics
	if metrics == nil {
		metrics = NewOperatorMetrics()
		reconciler.Metrics = metrics
	}
	return &Controller{
		cfg: cfg, client: client, reconciler: reconciler, metrics: metrics,
		queue: NewWorkQueue(cfg.QueueBaseDelay, cfg.QueueMaxDelay),
	}
}

// Metrics returns the controller's Prometheus metrics collector.
func (c *Controller) Metrics() *OperatorMetrics { return c.metrics }

// Handler exposes the /healthz, /readyz, and /metrics HTTP handler.
func (c *Controller) Handler() http.Handler { return c.metrics.Handler() }

// BoundMetricsAddr returns the actual bound TCP address of the observability server.
func (c *Controller) BoundMetricsAddr() string {
	if addr := c.boundAddr.Load(); addr != nil {
		return *addr
	}
	return ""
}

// Run starts the observability server, optional leader election, watch stream,
// resync loop, and worker pool, blocking until ctx is canceled.
func (c *Controller) Run(ctx context.Context) error {
	if c.client == nil || c.reconciler == nil {
		return errors.New("controller: client and reconciler are required")
	}

	c.metrics.SetAlive(true)
	c.metrics.SetReady(false)
	defer func() {
		c.metrics.SetReady(false)
		c.metrics.SetAlive(false)
	}()

	var metricsServer *http.Server
	var metricsErrCh chan error
	if c.cfg.MetricsAddr != "" {
		ln, err := net.Listen("tcp", c.cfg.MetricsAddr)
		if err != nil {
			return fmt.Errorf("controller: listen metrics %q: %w", c.cfg.MetricsAddr, err)
		}
		addr := ln.Addr().String()
		c.boundAddr.Store(&addr)
		metricsServer = &http.Server{
			Handler:           c.metrics.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       30 * time.Second,
		}
		metricsErrCh = make(chan error, 1)
		go func() {
			if serveErr := metricsServer.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				metricsErrCh <- serveErr
			}
			close(metricsErrCh)
		}()
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = metricsServer.Shutdown(shutCtx)
			<-metricsErrCh
		}()
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var leaderWg sync.WaitGroup
	if c.cfg.LeaderElect {
		if err := c.waitForLeadership(runCtx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		leaderWg.Go(func() { c.renewLeadershipLoop(runCtx, cancelRun) })
	}

	// Perform initial list to seed the queue and establish a watch resourceVersion.
	rv, err := c.listAndEnqueue(runCtx)
	if err != nil {
		if ctx.Err() != nil {
			cancelRun()
			leaderWg.Wait()
			return nil
		}
		// Keep going and allow the watch loop to retry with backoff if API is transiently down.
		rv = ""
	}
	c.metrics.SetReady(true)

	var wg sync.WaitGroup
	for range c.cfg.Workers {
		wg.Go(func() { c.workerLoop(runCtx) })
	}
	wg.Go(func() { c.watchLoop(runCtx, rv) })
	wg.Go(func() { c.resyncLoop(runCtx) })

	<-runCtx.Done()
	c.metrics.SetReady(false)
	c.queue.ShutDown()
	wg.Wait()
	leaderWg.Wait()
	return nil
}

func (c *Controller) listAndEnqueue(ctx context.Context) (string, error) {
	list, err := c.client.ListClusters(ctx, c.cfg.Namespace)
	if err != nil {
		return "", err
	}
	for _, item := range list.Items {
		c.queue.Add(NamespacedName{Namespace: item.Metadata.Namespace, Name: item.Metadata.Name})
	}
	return list.Metadata.ResourceVersion, nil
}

func (c *Controller) watchLoop(ctx context.Context, initialRV string) {
	rv := initialRV
	backoff := c.cfg.WatchBackoffMin
	firstConnect := true

	for {
		if ctx.Err() != nil {
			return
		}
		if !firstConnect {
			c.metrics.IncWatchReconnect()
			if !sleepContext(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, c.cfg.WatchBackoffMax)
		}
		firstConnect = false

		if rv == "" {
			if listedRV, err := c.listAndEnqueue(ctx); err == nil {
				rv = listedRV
				c.metrics.SetReady(true)
			} else if ctx.Err() != nil {
				return
			} else {
				continue
			}
		}

		events, err := c.client.WatchClusters(ctx, c.cfg.Namespace, rv)
		if err != nil {
			if IsGone(err) {
				rv = ""
			}
			continue
		}

		// Connected successfully; reset backoff once at least one frame or clean read occurs.
		receivedAny := false
	watch:
		for {
			var ev WatchEvent
			var ok bool
			select {
			case <-ctx.Done():
				return
			case ev, ok = <-events:
				if !ok {
					break watch
				}
			}
			receivedAny = true
			switch ev.Type {
			case WatchAdded, WatchModified, WatchDeleted:
				if ev.Cluster != nil {
					if ev.Cluster.Metadata.ResourceVersion != "" {
						rv = ev.Cluster.Metadata.ResourceVersion
					}
					c.queue.Add(NamespacedName{
						Namespace: ev.Cluster.Metadata.Namespace,
						Name:      ev.Cluster.Metadata.Name,
					})
				}
			case WatchBookmark:
				if ev.Cluster != nil && ev.Cluster.Metadata.ResourceVersion != "" {
					rv = ev.Cluster.Metadata.ResourceVersion
				}
			case WatchError:
				if IsGone(ev.Err) || (ev.Status != nil && ev.Status.Code == http.StatusGone) {
					rv = ""
				}
			}
		}
		if receivedAny {
			backoff = c.cfg.WatchBackoffMin
		}
	}
}

func runTicker(ctx context.Context, d time.Duration, fn func() bool) {
	ticker := time.NewTicker(d)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !fn() {
				return
			}
		}
	}
}

func (c *Controller) resyncLoop(ctx context.Context) {
	runTicker(ctx, c.cfg.ResyncPeriod, func() bool {
		_, _ = c.listAndEnqueue(ctx)
		return true
	})
}

func (c *Controller) workerLoop(ctx context.Context) {
	for {
		key, ok := c.queue.Get(ctx)
		if !ok {
			return
		}
		c.processNext(ctx, key)
	}
}

func (c *Controller) processNext(ctx context.Context, key NamespacedName) {
	defer c.queue.Done(key)
	res, err := c.reconciler.Reconcile(ctx, key)
	if err != nil {
		if ctx.Err() == nil {
			c.queue.AddRateLimited(key)
		}
		return
	}
	c.queue.Forget(key)
	if res.RequeueAfter > 0 {
		c.queue.AddAfter(key, res.RequeueAfter)
	} else if res.Requeue {
		c.queue.Add(key)
	}
}

// --- Optional coordination.k8s.io/v1 Lease Leader Election ---

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	select {
	case <-ctx.Done():
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

func (c *Controller) waitForLeadership(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		acquired, err := c.tryAcquireOrRenewLease(ctx)
		if err == nil && acquired {
			return nil
		}
		if !sleepContext(ctx, c.cfg.LeaseRenewInterval) {
			return ctx.Err()
		}
	}
}

func (c *Controller) renewLeadershipLoop(ctx context.Context, cancel context.CancelFunc) {
	runTicker(ctx, c.cfg.LeaseRenewInterval, func() bool {
		if ok, err := c.tryAcquireOrRenewLease(ctx); err != nil || !ok {
			cancel()
			return false
		}
		return true
	})
}

func (c *Controller) tryAcquireOrRenewLease(ctx context.Context) (bool, error) {
	now := time.Now().UTC()
	ns := c.cfg.LeaderElectionNamespace
	name := c.cfg.LeaderElectionLeaseName
	durSec := max(int32(c.cfg.LeaseDuration.Seconds()), 1)
	stamp := func(spec *LeaseSpec) {
		spec.LeaseDurationSeconds = int32Ptr(durSec)
		spec.RenewTime = &now
	}

	lease, err := c.client.GetLease(ctx, ns, name)
	if err != nil {
		if !IsNotFound(err) {
			return false, err
		}
		newLease := &Lease{
			TypeMeta: TypeMeta{APIVersion: "coordination.k8s.io/v1", Kind: "Lease"},
			Metadata: ObjectMeta{Name: name, Namespace: ns},
			Spec: LeaseSpec{
				HolderIdentity:   strPtr(c.cfg.LeaderElectionIdentity),
				AcquireTime:      &now,
				LeaseTransitions: int32Ptr(0),
			},
		}
		stamp(&newLease.Spec)
		if _, createErr := c.client.CreateLease(ctx, newLease); createErr != nil {
			if IsAlreadyExists(createErr) {
				return false, nil
			}
			return false, createErr
		}
		return true, nil
	}

	holder := ""
	if lease.Spec.HolderIdentity != nil {
		holder = *lease.Spec.HolderIdentity
	}
	if holder == c.cfg.LeaderElectionIdentity {
		stamp(&lease.Spec)
		_, updateErr := c.client.UpdateLease(ctx, lease)
		return updateErr == nil, updateErr
	}

	// Another holder owns the lease; check if it expired.
	leaseDur := c.cfg.LeaseDuration
	if lease.Spec.LeaseDurationSeconds != nil && *lease.Spec.LeaseDurationSeconds > 0 {
		leaseDur = time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second
	}
	if lease.Spec.RenewTime != nil && now.Before(lease.Spec.RenewTime.Add(leaseDur)) {
		return false, nil
	}

	transitions := int32(0)
	if lease.Spec.LeaseTransitions != nil {
		transitions = *lease.Spec.LeaseTransitions
	}
	lease.Spec.HolderIdentity = strPtr(c.cfg.LeaderElectionIdentity)
	lease.Spec.AcquireTime = &now
	lease.Spec.LeaseTransitions = int32Ptr(transitions + 1)
	stamp(&lease.Spec)
	if _, updateErr := c.client.UpdateLease(ctx, lease); updateErr != nil {
		if IsConflict(updateErr) {
			return false, nil
		}
		return false, updateErr
	}
	return true, nil
}
