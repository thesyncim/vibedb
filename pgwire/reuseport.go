package pgwire

import (
	"net"
	"runtime"
	"sync"
)

// ReactorShardCount returns the number of active reactor shards owned by s,
// or 0 when reactors are disabled or unavailable.
func (s *Server) ReactorShardCount() int {
	if s == nil || s.reactors == nil {
		return 0
	}
	return s.reactors.shardCount()
}

// ListenAndServeReusePort binds one listener per reactor shard (or GOMAXPROCS
// when reactors are unavailable) via ListenReusePort and serves them via
// ServeListeners.
func (s *Server) ListenAndServeReusePort(network, addr string) error {
	shards := s.ReactorShardCount()
	if shards <= 0 {
		shards = max(runtime.GOMAXPROCS(0), 1)
	}
	lns, err := ListenReusePort(network, addr, shards)
	if err != nil {
		return err
	}
	return s.ServeListeners(lns)
}

// ServeListeners accepts connections on each listener in lns on its own
// goroutine. When multiple listeners are supplied (such as from
// ListenReusePort), admitted connections are handed to the matching reactor
// shard with affinity; a single listener uses round-robin handoff.
//
// It takes ownership of all listeners and integrates with BeginDrain and Close
// identically to Serve, closing all listeners and returning ErrServerDraining
// or ErrServerClosed accordingly.
func (s *Server) ServeListeners(lns []net.Listener) error {
	if len(lns) == 0 {
		return errNilListener
	}
	for _, ln := range lns {
		if ln == nil {
			for _, open := range lns {
				if open != nil {
					_ = open.Close()
				}
			}
			return errNilListener
		}
	}
	for i, ln := range lns {
		if !s.addListener(ln) {
			for j := range i {
				s.removeListener(lns[j])
			}
			for j := i; j < len(lns); j++ {
				_ = lns[j].Close()
			}
			switch s.lifecycleState() {
			case serverClosed:
				return ErrServerClosed
			case serverDraining, serverAdmissionDrained:
				return ErrServerDraining
			default:
				return ErrServerClosed
			}
		}
	}

	var (
		wg        sync.WaitGroup
		errOnce   sync.Once
		firstErr  error
		closeOnce sync.Once
	)
	closeAll := func() {
		closeOnce.Do(func() {
			for _, ln := range lns {
				_ = ln.Close()
			}
		})
	}
	useAffinity := len(lns) > 1
	wg.Add(len(lns))
	for i, ln := range lns {
		shardIdx := -1
		if useAffinity {
			shardIdx = i
		}
		go func(shard int, listener net.Listener) {
			defer wg.Done()
			defer s.removeListener(listener)
			for {
				conn, acceptErr := listener.Accept()
				if acceptErr != nil {
					switch s.lifecycleState() {
					case serverClosed:
						errOnce.Do(func() { firstErr = ErrServerClosed })
					case serverDraining, serverAdmissionDrained:
						errOnce.Do(func() { firstErr = ErrServerDraining })
					default:
						errOnce.Do(func() { firstErr = acceptErr })
						closeAll()
					}
					return
				}
				slot, ok := s.admitConnection(conn)
				if !ok {
					_ = conn.Close()
					continue
				}
				go s.serveAdmittedConnectionShard(conn, slot, shard)
			}
		}(shardIdx, ln)
	}
	wg.Wait()
	switch s.lifecycleState() {
	case serverClosed:
		return ErrServerClosed
	case serverDraining, serverAdmissionDrained:
		return ErrServerDraining
	default:
		return firstErr
	}
}
