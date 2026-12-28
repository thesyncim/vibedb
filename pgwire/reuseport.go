package pgwire

import (
	"net"
	"runtime"
	"sync"
)

// ListenAndServeReusePort binds one listener per reactor shard (or GOMAXPROCS
// when reactors are unavailable) via ListenReusePort, accepts on each listener
// on its own goroutine, and hands admitted connections to the matching reactor
// shard with affinity.
//
// It integrates with BeginDrain and Close identically to Serve, closing all
// listeners and returning ErrServerDraining or ErrServerClosed accordingly.
func (s *Server) ListenAndServeReusePort(network, addr string) error {
	shards := 0
	if s.reactors != nil {
		shards = s.reactors.shardCount()
	}
	if shards <= 0 {
		shards = max(runtime.GOMAXPROCS(0), 1)
	}
	lns, err := ListenReusePort(network, addr, shards)
	if err != nil {
		return err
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
	wg.Add(len(lns))
	for i, ln := range lns {
		go func(shardIdx int, listener net.Listener) {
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
				if !s.admitConnection(conn) {
					_ = conn.Close()
					continue
				}
				go s.serveAdmittedConnectionShard(conn, shardIdx)
			}
		}(i, ln)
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
