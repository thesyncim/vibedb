package sequence

import (
	"sync"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

type fixedSeqSource struct {
	seq *Sequence
}

func (f fixedSeqSource) Sequence(name string, write bool) (*Sequence, error) {
	if f.seq.Name() == name {
		return f.seq, nil
	}
	return nil, ErrNotFound
}

func TestSessionLastValConcurrentSafe(t *testing.T) {
	st, err := Create(sqlast.SequenceOptions{}, "BIGINT")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	q := New("s_lastval", st, nil)
	sess := &Session{Source: fixedSeqSource{seq: q}}
	if _, err := sess.NextVal("s_lastval"); err != nil {
		t.Fatalf("initial NextVal: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 500 {
			if _, err := sess.NextVal("s_lastval"); err != nil {
				t.Errorf("NextVal: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 500 {
			if v, err := sess.LastVal(); err != nil || v < 1 {
				t.Errorf("LastVal: v=%d err=%v", v, err)
				return
			}
		}
	}()
	wg.Wait()
}
