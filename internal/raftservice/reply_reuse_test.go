package raftservice

import (
	"context"
	"runtime"
	"testing"
)

func TestReplyReuseAcrossGC(t *testing.T) {
	var owner Owner
	a, b := owner.acquireReplySlot(), owner.acquireReadDelivery()
	a.send(ownerReply{err: context.Canceled})
	b.reply.send(ownerReply{err: context.Canceled})
	owner.releaseReplySlot(a)
	owner.releaseReadDelivery(b)
	runtime.GC()
	runtime.GC()
	x, y := owner.acquireReplySlot(), owner.acquireReadDelivery()
	if x != a || y != b || x.reply.err != nil || y.reply.reply.err != nil || len(x.done) != 0 || len(y.reply.done) != 0 || y.state.Load() != readDeliveryPending {
		t.Fatal("recycled reply lost or stale")
	}
	if x == owner.acquireReplySlot() || y == owner.acquireReadDelivery() {
		t.Fatal("handed out a live reply twice")
	}
}
