//go:build !race

package pgwire

import (
	"strings"
	"testing"
)

// Sending a finished result allocates nothing, whatever its columns and
// format, and running the query costs no allocation for each row.
func TestResultWireAllocations(t *testing.T) {
	for _, tc := range []struct {
		engine string
		limit  float64
	}{{"delivery", 0}, {"memory", 6}} {
		for _, shape := range resultShapes {
			for format, name := range []string{"text", "binary"} {
				t.Run(strings.Join([]string{tc.engine, shape.name, name}, "/"), func(t *testing.T) {
					conn := openResultConn(t, openResultServer(t, tc.engine))
					fillResultTable(t, conn, shape.columns, 2048, shape.row)
					request := resultRequest(t, conn, "SELECT * FROM r", int16(format))
					for range 3 {
						conn.roundTrip(request)
					}
					sent := conn.sent
					if got := testing.AllocsPerRun(20, func() { conn.roundTrip(request) }); got > tc.limit {
						t.Errorf("2048 rows allocate %g objects, want at most %g", got, tc.limit)
					}
					if conn.sent-sent < 21*2048*20 {
						t.Fatalf("21 replies of 2048 rows took %d bytes", conn.sent-sent)
					}
				})
			}
		}
	}
}
