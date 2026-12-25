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
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					c.WarmKey(fmt.Appendf(nil, "k%06d", i%5000))
				}
			}
		})
	}
	for i := range 5000 {
		if _, err := c.Put(fmt.Appendf(nil, "k%06d", i), fmt.Appendf(nil, `{"v":%d}`, i)); err != nil {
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
