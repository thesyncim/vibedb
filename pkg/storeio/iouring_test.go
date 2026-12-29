package storeio

import (
	"errors"
	"runtime"
	"testing"
)

func TestIOUringConfigDefaultsAndConstants(t *testing.T) {
	var cfg Config
	if cfg.SQPoll || cfg.DeferTaskRun || cfg.SingleIssuer || cfg.SQThreadIdleMS != 0 {
		t.Fatalf("unexpected zero Config defaults: %+v", cfg)
	}
	if CQEFlagMore != 1<<1 {
		t.Fatalf("CQEFlagMore = %#x, want 0x2", CQEFlagMore)
	}
	if PollIn != 0x0001 || PollOut != 0x0004 || PollErr != 0x0008 || PollHup != 0x0010 {
		t.Fatalf("poll constants mismatch: in=%#x out=%#x err=%#x hup=%#x",
			PollIn, PollOut, PollErr, PollHup)
	}
}

func TestIOUringNilRingAccessors(t *testing.T) {
	var r *Ring
	if got := r.FD(); got != -1 {
		t.Fatalf("nil FD() = %d, want -1", got)
	}
	if got := r.PendingCompletions(); got != 0 {
		t.Fatalf("nil PendingCompletions() = %d, want 0", got)
	}
}

func TestIOUringStubMethods(t *testing.T) {
	if runtime.GOOS == "linux" &&
		(runtime.GOARCH == "amd64" || runtime.GOARCH == "arm64" ||
			runtime.GOARCH == "riscv64" || runtime.GOARCH == "loong64") {
		t.Skip("stub behavior only applies on non-io_uring platforms")
	}
	if _, err := OpenReactorRing(Config{Entries: 8}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("OpenReactorRing err = %v, want %v", err, ErrUnavailable)
	}
	var r Ring
	if got := r.FD(); got != -1 {
		t.Fatalf("FD() = %d, want -1", got)
	}
	if got := r.PendingCompletions(); got != 0 {
		t.Fatalf("PendingCompletions() = %d, want 0", got)
	}
	if err := r.PreparePollAdd(3, PollIn, true, 1); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("PreparePollAdd err = %v, want %v", err, ErrUnavailable)
	}
	if err := r.PreparePollRemove(1, 2); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("PreparePollRemove err = %v, want %v", err, ErrUnavailable)
	}
	if err := r.PrepareMsgRing(3, 1, 2, 3); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("PrepareMsgRing err = %v, want %v", err, ErrUnavailable)
	}
	if err := r.PrepareTimeout(1000, 4); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("PrepareTimeout err = %v, want %v", err, ErrUnavailable)
	}
}
