//go:build !race

package driver

import (
	"context"
	"fmt"
	"testing"

	vibejson "github.com/thesyncim/vibejson"
)

func TestUniqueClaimsAllocateNothing(t *testing.T) {
	pointer, err := vibejson.CompilePointer("/a")
	if err != nil {
		t.Fatal(err)
	}
	indexes := []compiledUniqueIndex{{name: "a", paths: []vibejson.CompiledPointer{pointer}}}
	var writes txWriteSet
	changes := make([]stagedTxMutation, 100)
	for i := range changes {
		key := fmt.Sprint(i)
		writes.insert(key, &txMutation{bytes: fmt.Appendf(nil, `{"a":%d}`, i)})
		changes[i] = stagedTxMutation{key: key, document: fmt.Appendf(nil, `{"a":%d}`, i+1000)}
	}
	ctx := context.Background()
	if n := testing.AllocsPerRun(100, func() {
		if _, err := checkUniqueChanges(ctx, indexes, uniqueBase{writes: &writes}, changes); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("a warmed check of 100 rows allocates %v times", n)
	}
}
