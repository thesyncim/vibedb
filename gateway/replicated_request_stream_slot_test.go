package gateway

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A request holds its stream slot from before its Create: execution under
// the held context takes no second slot, and a caller that cannot get one
// before its deadline is refused before anything is proposed.
func TestDurableRequestStreamSlotIsHeldFromBeforeAdmission(t *testing.T) {
	held, release, err := holdDurableRequestStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	before := len(durableRequestStreamSlots)
	again, err := acquireDurableRequestStream(held)
	if err != nil || len(durableRequestStreamSlots) != before {
		t.Fatalf("acquire under a held slot took another: err=%v slots %d -> %d", err, before, len(durableRequestStreamSlots))
	}
	again()
	release()

	var releases []func()
	for range cap(durableRequestStreamSlots) {
		release, err := acquireDurableRequestStream(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
	}
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, _, err := holdDurableRequestStream(ctx); !errors.Is(err, ErrDurableRequestUnavailable) ||
		!errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("hold with every slot taken: err=%v", err)
	}
	var diagnostic interface{ SQLState() string }
	refused := interactiveNotAdmitted(errors.Join(context.DeadlineExceeded, ErrDurableRequestUnavailable))
	if !errors.As(refused, &diagnostic) || diagnostic.SQLState() != "40001" {
		t.Fatalf("a COMMIT that never got a slot: %v", refused)
	}
}
