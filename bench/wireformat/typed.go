// Package wireformat compares the cluster's columnar result wire format with
// JSON rows, Arrow IPC, and the ClickHouse Native format on the same data.
//
// Typed formats receive each shape with its natural SQL types (Kinds in
// colwiretest): an advantage they would not have on the cluster, where every
// result column is JSON-typed and colwire infers encodings per batch.
package wireformat

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
)

// Column is one typed column. Exactly one value slice is set; Valid[i] is
// false for NULL rows.
type Column struct {
	Kind  string
	Valid []bool
	Ints  []int64 // int, decimal2 (unscaled by 100), timestamp (unix seconds)
	Bools []bool
	Strs  []string // text, lowtext, json
}

// Typed converts spelled rows into typed columns.
func Typed(s cw.Shape, spelled [][]string) []Column {
	cols := make([]Column, s.Cols)
	for c := range cols {
		cols[c].Kind = s.Kinds[c]
	}
	for _, row := range spelled {
		for c, v := range row {
			col := &cols[c]
			col.Valid = append(col.Valid, v != "")
			switch col.Kind {
			case "int":
				n, _ := strconv.ParseInt(v, 10, 64)
				col.Ints = append(col.Ints, n)
			case "decimal2":
				n := int64(0)
				if v != "" {
					whole, frac, ok := strings.Cut(v, ".")
					if !ok || len(frac) != 2 {
						panic(fmt.Sprintf("decimal2 %q", v))
					}
					w, _ := strconv.ParseInt(whole, 10, 64)
					f, _ := strconv.ParseInt(frac, 10, 64)
					n = w*100 + f
				}
				col.Ints = append(col.Ints, n)
			case "timestamp":
				n := int64(0)
				if v != "" {
					t, err := time.Parse("2006-01-02T15:04:05Z", strings.Trim(v, `"`))
					if err != nil {
						panic(err)
					}
					n = t.Unix()
				}
				col.Ints = append(col.Ints, n)
			case "bool":
				col.Bools = append(col.Bools, v == "true")
			case "text", "lowtext":
				col.Strs = append(col.Strs, strings.Trim(v, `"`))
			case "json":
				col.Strs = append(col.Strs, v)
			default:
				panic(col.Kind)
			}
		}
	}
	return cols
}
