package replication

import (
	"github.com/thesyncim/vibejson"
	"testing"
)

func FuzzValidKeyPointer(f *testing.F) {
	for _, key := range []string{"", "/", "/id", "/id~", "/a~0b~1", "/~01/1", "a/b", "/~~0", "/a~2", "/a/", "/0/-"} {
		f.Add(key)
	}
	f.Fuzz(func(t *testing.T, key string) {
		p, err := vibejson.CompilePointer(key)
		want := err == nil && len(p.Tokens) != 0 && p.String() == key
		if ValidKeyPointer(key) != want {
			t.Fatalf("key %q: want %v", key, want)
		}
	})
}
