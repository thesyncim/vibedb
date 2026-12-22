//go:build !race

package gateway

// exclusiveOwner checks, in race builds, that one goroutine makes every
// request that uses a statement's own workspace.
type exclusiveOwner struct{}

func (*exclusiveOwner) claim()   {}
func (*exclusiveOwner) release() {}
