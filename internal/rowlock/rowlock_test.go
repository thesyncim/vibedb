package rowlock

import (
	"testing"
	"time"
)

func TestWireValues(t *testing.T) {
	for wire, strength := range []Strength{None, KeyShare, Share, NoKeyUpdate, Update} {
		if int(strength) != wire {
			t.Errorf("strength %d encoded as %d", wire, strength)
		}
	}
	for wire, mode := range []WaitMode{Block, NoWait, SkipLocked} {
		if int(mode) != wire {
			t.Errorf("wait mode %d encoded as %d", wire, mode)
		}
	}
	for b := range 256 {
		if Strength(b).Valid() != (b >= 1 && b <= 4) || Strength(b).IsExclusive() != (b == 3 || b == 4) ||
			WaitMode(b).Valid() != (b <= 2) {
			t.Errorf("unexpected classification for byte %d", b)
		}
	}
}

func TestConflictsWith(t *testing.T) {
	want := [5][5]bool{
		{}, // None
		{false, false, false, false, true},
		{false, false, false, true, true},
		{false, false, true, true, true},
		{false, true, true, true, true},
	}
	for held, row := range want {
		for requested, conflict := range row {
			if got := Strength(held).ConflictsWith(Strength(requested)); got != conflict {
				t.Errorf("%d.ConflictsWith(%d) = %v, want %v", held, requested, got, conflict)
			}
		}
	}
}

func TestBitmap(t *testing.T) {
	if BitmapBytes(0) != 0 || BitmapBytes(8) != 1 || BitmapBytes(9) != 2 {
		t.Fatal("incorrect bitmap size at byte boundary")
	}
	var bitmap [2]byte
	for _, i := range []int{0, 7, 8, 15} {
		SetAcquired(bitmap[:], i)
	}
	if bitmap != [2]byte{0x81, 0x81} {
		t.Fatalf("bitmap = %x", bitmap)
	}
	for i := -1; i <= 16; i++ {
		if Acquired(bitmap[:], 9, i) != (i == 0 || i == 7 || i == 8) ||
			Acquired(bitmap[:1], 9, i) != (i == 0 || i == 7) || Acquired(nil, 9, i) {
			t.Errorf("incorrect acquisition bit at %d", i)
		}
	}
}

func TestLeaseTTL(t *testing.T) {
	if LeaseTTL(0) != 30*time.Second || LeaseTTL(-1) != DefaultLeaseTTL || LeaseTTL(time.Hour) != time.Hour {
		t.Fatal("incorrect lease duration")
	}
}

func TestLockRulesDoNotAllocate(t *testing.T) {
	held := [...]Strength{KeyShare, Share, Update, NoKeyUpdate, Share, Update, Share, Share, KeyShare}
	var mask [2]byte
	allocs := testing.AllocsPerRun(1000, func() {
		clear(mask[:])
		for i, strength := range held {
			if !strength.ConflictsWith(NoKeyUpdate) {
				SetAcquired(mask[:], i)
			}
		}
		if !Acquired(mask[:], len(held), 8) {
			t.Fatal("compatible key was skipped")
		}
	})
	if allocs != 0 || mask != [2]byte{1, 1} {
		t.Fatalf("acquired mask = %x, allocs/op = %v", mask, allocs)
	}
}
