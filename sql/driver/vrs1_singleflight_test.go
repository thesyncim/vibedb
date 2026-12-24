package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func TestVRS1FactCacheAndWireFrameSingleflight(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "sf.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(context.Background(), `CREATE TABLE items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, label TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := sess.Begin(context.Background(), TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 256; i++ {
		if _, err := sess.Exec(context.Background(), fmt.Sprintf(`INSERT INTO items (id, val, label) VALUES (%d, %d, 'row')`, i, i*10)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = sess.Close()
	idx, err := db.RefreshTableVRS1("items")
	if err != nil || idx == nil {
		t.Fatalf("RefreshTableVRS1: idx=%v err=%v", idx, err)
	}

	const workers = 16
	start := make(chan struct{})
	fcs := make([]*vrs1FactColCache, workers)
	cols := make([]*vrs1ColBuf, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(w int) {
			defer wg.Done()
			<-start
			fc := getOrBuildVRS1FactCache(idx)
			fcs[w] = fc
			cb, cerr := fc.getCol(0, durable.TypedColInt64)
			if cerr != nil {
				t.Errorf("worker %d getCol: %v", w, cerr)
				return
			}
			cols[w] = cb
		}(w)
	}
	close(start)
	wg.Wait()

	for w := 1; w < workers; w++ {
		if fcs[w] != fcs[0] {
			t.Fatalf("worker %d got distinct *vrs1FactColCache", w)
		}
		if cols[w] != cols[0] {
			t.Fatalf("worker %d got distinct *vrs1ColBuf", w)
		}
	}
}
