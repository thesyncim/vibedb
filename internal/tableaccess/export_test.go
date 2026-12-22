package tableaccess

import "testing"

// The tests that compare with package query live outside this package, which
// query imports.

type Backend struct {
	Name string
	Open func(testing.TB, map[string]string) (func() Reader, Publisher, func())
}

func Backends() (out []Backend) {
	for _, be := range backends() {
		out = append(out, Backend{be.name, be.open})
	}
	return out
}

var (
	OpenHeap = openHeap
	SeedRows = seedRows
	ScanKeys = scanKeys
)

// BatchBytes is the size of the batch buffers r keeps.
func BatchBytes(r Reader) int {
	switch r := r.(type) {
	case *HeapReader:
		return cap(r.batch.views)*24 + cap(r.eval.proj)
	case *DurableReader:
		return cap(r.batch.data) + cap(r.batch.off)*4
	}
	return 0
}
