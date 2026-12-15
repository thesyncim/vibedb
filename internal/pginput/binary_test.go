package pginput

import (
	"errors"
	"strings"
	"testing"
)

func TestLongInputCancellation(t *testing.T) {
	stopped := errors.New("stop")
	for _, tc := range []struct {
		name, value string
		validate    func(string, func() error) (bool, error)
	}{
		{"hex", `\x` + strings.Repeat("A0 ", 4096), Bytea},
		{"octal", "a" + strings.Repeat(`\377`, 4096), Bytea},
		{"binary", strings.Repeat("1", 8192), func(s string, check func() error) (bool, error) { return BitString(s, 0, true, check) }},
		{"jsonb escapes", `"` + strings.Repeat(`\u1234`, 4096) + `"`, JSONBScalars},
		{"jsonb number", "1" + strings.Repeat("0", 8192), JSONBScalars},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			ok, err := tc.validate(tc.value, func() error {
				calls++
				if calls > 1 {
					return stopped
				}
				return nil
			})
			if ok || err != stopped {
				t.Fatalf("validation returned %v %v", ok, err)
			}
		})
	}
}
