//go:build race

package gateway

import (
	"bytes"
	"runtime"
	"strconv"
	"sync/atomic"
)

// exclusiveOwner checks that one goroutine makes every request that uses a
// statement's own workspace. Code that calls shards in parallel must mark the
// context shared (distributedtxn.SharedContext). Without the mark the requests
// share one reply buffer, but overlap too rarely for the race detector to see.
type exclusiveOwner struct{ goroutine atomic.Uint64 }

func (o *exclusiveOwner) claim() {
	id := goroutineID()
	if !o.goroutine.CompareAndSwap(0, id) && o.goroutine.Load() != id {
		panic("gateway: a second goroutine uses a statement context that is not marked shared")
	}
}

func (o *exclusiveOwner) release() { o.goroutine.Store(0) }

func goroutineID() uint64 {
	var buf [64]byte
	line := bytes.TrimPrefix(buf[:runtime.Stack(buf[:], false)], []byte("goroutine "))
	digits, _, _ := bytes.Cut(line, []byte(" "))
	id, err := strconv.ParseUint(string(digits), 10, 64)
	if err != nil {
		panic(err)
	}
	return id
}
