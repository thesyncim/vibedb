package memlife

import (
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/bufpoison"
)

type testPooledBuf struct {
	data []byte
	refs []*int
}

func TestPoolReuseNilAndDrop(t *testing.T) {
	var inits int
	p := NewPool(
		func() *testPooledBuf {
			inits++
			return &testPooledBuf{data: make([]byte, 0, 64)}
		},
		func(v *testPooledBuf) bool {
			v.refs = ResetSlice(v.refs, 8)
			v.data = ReuseBytes(v.data, 128)
			return v.data != nil
		},
	)

	// Nil Put must be a safe no-op.
	p.Put(nil)

	v := p.Get()
	if inits != 1 {
		t.Fatalf("inits = %d, want 1", inits)
	}
	n := 42
	v.refs = append(v.refs, &n)
	v.data = append(v.data, "hello"...)
	p.Put(v)

	v2 := p.Get()
	if len(v2.data) != 0 || cap(v2.data) != 64 {
		t.Fatalf("data = len %d cap %d, want len 0 cap 64", len(v2.data), cap(v2.data))
	}
	if len(v2.refs) != 0 {
		t.Fatalf("refs len = %d, want 0", len(v2.refs))
	}
	if bufpoison.Enabled {
		raw := v2.data[:cap(v2.data)]
		for i, b := range raw {
			if b != bufpoison.Pattern {
				t.Fatalf("byte %d = 0x%02x, want poison 0x%02x", i, b, bufpoison.Pattern)
			}
		}
	}

	// Oversized item rejected by reset must be dropped (nil backing slice).
	v2.data = make([]byte, 0, 256)
	p.Put(v2)
	if v2.data != nil {
		t.Fatalf("oversized data was not cleared on drop")
	}
}

func TestPoolDefaultInitAndConcurrent(t *testing.T) {
	p := NewPool[testPooledBuf](nil, func(v *testPooledBuf) bool {
		v.data = ReuseCap(v.data, 256)
		return true
	})

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				v := p.Get()
				v.data = append(v.data, 1, 2, 3)
				p.Put(v)
			}
		}()
	}
	wg.Wait()
}

func TestResetSliceAndReuseHelpers(t *testing.T) {
	a, b := 1, 2
	ptrs := []*int{&a, &b}
	backing := ptrs
	out := ResetSlice(ptrs, 4)
	if len(out) != 0 || cap(out) != cap(ptrs) {
		t.Fatalf("ResetSlice = len %d cap %d, want len 0 cap %d", len(out), cap(out), cap(ptrs))
	}
	if backing[0] != nil || backing[1] != nil {
		t.Fatalf("ResetSlice failed to clear pointers: %v", backing)
	}
	if got := ResetSlice(make([]*int, 0, 8), 4); got != nil {
		t.Fatalf("ResetSlice oversized = %v, want nil", got)
	}

	nums := make([]int, 5, 8)
	if got := ReuseCap(nums, 8); len(got) != 0 || cap(got) != 8 {
		t.Fatalf("ReuseCap = len %d cap %d, want len 0 cap 8", len(got), cap(got))
	}
	if got := ReuseCap(nums, 4); got != nil {
		t.Fatalf("ReuseCap oversized = %v, want nil", got)
	}

	raw := []byte{1, 2, 3, 4}
	rb := ReuseBytes(raw, 4)
	if len(rb) != 0 || cap(rb) != 4 {
		t.Fatalf("ReuseBytes = len %d cap %d, want len 0 cap 4", len(rb), cap(rb))
	}
	if bufpoison.Enabled && (raw[0] != bufpoison.Pattern || raw[3] != bufpoison.Pattern) {
		t.Fatalf("ReuseBytes did not poison buffer in race/bufpoison build: %v", raw)
	}
	if got := ReuseBytes(raw, 2); got != nil {
		t.Fatalf("ReuseBytes oversized = %v, want nil", got)
	}
}

func TestBytePoolMinMaxAndDrop(t *testing.T) {
	bp := NewBytePool(128, 256)
	bp.Put(nil)

	b := bp.Get(32)
	if len(*b) != 0 || cap(*b) != 128 {
		t.Fatalf("Get(32) = len %d cap %d, want len 0 cap 128", len(*b), cap(*b))
	}
	*b = append(*b, "abc"...)
	bp.Put(b)

	// Larger minCap grows in place.
	b2 := bp.Get(192)
	if len(*b2) != 0 || cap(*b2) < 192 {
		t.Fatalf("Get(192) = len %d cap %d, want len 0 cap >= 192", len(*b2), cap(*b2))
	}
	bp.Put(b2)

	// Oversized buffer is dropped.
	big := make([]byte, 0, 512)
	bp.Put(&big)
	if big != nil {
		t.Fatalf("oversized BytePool buffer was not dropped")
	}

	// Default cap clamped to maxCap.
	clamped := NewBytePool(512, 64)
	bc := clamped.Get(0)
	if cap(*bc) != 64 {
		t.Fatalf("clamped cap = %d, want 64", cap(*bc))
	}
}

func TestPoolAndBytePoolWarmZeroAllocs(t *testing.T) {
	p := NewPool(
		func() *testPooledBuf { return &testPooledBuf{data: make([]byte, 0, 128)} },
		func(v *testPooledBuf) bool {
			v.data = ReuseBytes(v.data, 256)
			return v.data != nil
		},
	)
	p.Put(p.Get())
	if allocs := testing.AllocsPerRun(1000, func() {
		v := p.Get()
		v.data = append(v.data, 7)
		p.Put(v)
	}); allocs != 0 {
		t.Fatalf("Pool warm allocs = %.2f, want 0", allocs)
	}

	bp := NewBytePool(128, 256)
	bp.Put(bp.Get(0))
	if allocs := testing.AllocsPerRun(1000, func() {
		b := bp.Get(64)
		*b = append(*b, 9)
		bp.Put(b)
	}); allocs != 0 {
		t.Fatalf("BytePool warm allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkPoolGetPut(b *testing.B) {
	p := NewPool(
		func() *testPooledBuf { return &testPooledBuf{data: make([]byte, 0, 128)} },
		func(v *testPooledBuf) bool {
			v.data = ReuseCap(v.data, 256)
			return true
		},
	)
	p.Put(p.Get())
	b.ReportAllocs()
	for b.Loop() {
		v := p.Get()
		v.data = append(v.data, 1)
		p.Put(v)
	}
}

func BenchmarkBytePoolGetPut(b *testing.B) {
	bp := NewBytePool(128, 256)
	bp.Put(bp.Get(0))
	b.ReportAllocs()
	for b.Loop() {
		buf := bp.Get(64)
		*buf = append(*buf, 1)
		bp.Put(buf)
	}
}
