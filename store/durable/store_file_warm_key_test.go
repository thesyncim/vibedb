package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// WarmKey runs beside writers and may outlive the table's last user.
func TestWarmKeyBesideWritersAndAfterClose(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "t"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, Options{Durability: DurabilityBufferedVisible})
	if err != nil {
		t.Fatal(err)
	}
	keys := make([][]byte, 5000)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "k%06d", i)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 3 { // these must not allocate: WarmKey is measured beside them
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					c.WarmKey(keys[i%len(keys)])
				}
			}
		})
	}
	for i, key := range keys {
		if _, err := c.Put(key, fmt.Appendf(nil, `{"v":%d}`, i)); err != nil {
			t.Fatal(err)
		}
	}
	key := []byte("k000042")
	c.WarmKey(nil)
	c.WarmKey(make([]byte, 1<<16))
	if n := testing.AllocsPerRun(100, func() { c.WarmKey(key) }); n > 0.5 {
		t.Errorf("WarmKey allocates %v times", n)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c.WarmKey(key)
	close(stop)
	wg.Wait()
}
