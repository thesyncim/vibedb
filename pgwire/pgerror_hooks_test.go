package pgwire

import (
	"errors"
	"sync"
	"testing"
)

func TestPGErrorHooksRegistrationAndPrecedence(t *testing.T) {
	savedMappers := errorMappers.Load()
	savedChecks := unknownOutcomeChecks.Load()
	t.Cleanup(func() {
		pgErrorHookMu.Lock()
		errorMappers.Store(savedMappers)
		unknownOutcomeChecks.Store(savedChecks)
		pgErrorHookMu.Unlock()
	})

	errMapped := errors.New("test hook mapped error")
	errUnknown := errors.New("test hook unknown outcome")

	RegisterErrorMapper(nil)
	RegisterUnknownOutcomeCheck(nil)

	RegisterErrorMapper(func(err error) (string, string, bool) {
		if errors.Is(err, errMapped) {
			return "40001", "custom conflict", true
		}
		return "bad", "ignored invalid sqlstate", true
	})
	RegisterErrorMapper(func(err error) (string, string, bool) {
		if errors.Is(err, errMapped) {
			return "54000", "should not shadow first", true
		}
		return "", "", false
	})
	RegisterUnknownOutcomeCheck(func(err error) bool {
		return errors.Is(err, errUnknown)
	})

	got := asPGError(errMapped)
	if got.code != "40001" || got.message != "custom conflict" {
		t.Fatalf("mapped = (%q, %q), want (40001, custom conflict)", got.code, got.message)
	}

	// Unknown outcome dominates cancellation and already-classified errors.
	joined := errors.Join(queryCanceled(), errUnknown)
	got = asPGError(joined)
	if got.code != sqlstateStatementCompletionUnknown {
		t.Fatalf("joined unknown outcome code = %q, want %q", got.code, sqlstateStatementCompletionUnknown)
	}

	// Concurrent registration and classification remain race-free.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 64 {
				RegisterErrorMapper(func(error) (string, string, bool) { return "", "", false })
				RegisterUnknownOutcomeCheck(func(error) bool { return false })
				if p := asPGError(errMapped); p.code != "40001" {
					t.Errorf("concurrent mapped code = %q, want 40001", p.code)
				}
				if p := asPGError(errUnknown); p.code != sqlstateStatementCompletionUnknown {
					t.Errorf("concurrent unknown code = %q, want %q", p.code, sqlstateStatementCompletionUnknown)
				}
			}
		}()
	}
	wg.Wait()
}
