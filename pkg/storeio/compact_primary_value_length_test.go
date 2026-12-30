package storeio

import (
	"fmt"
	"strings"
	"testing"
)

// TestCompactPrimaryValueLengthMatchesAppendValue sweeps corpora that select
// every value stream shape a point read decodes (dictionary, front-coded,
// rank-affine and raw numbers, mixed shapes, wide strings) and requires the
// copy-free length to equal the decoded length for every row. Point-read
// admission charges this length before the copy.
func TestCompactPrimaryValueLengthMatchesAppendValue(t *testing.T) {
	corpora := map[string]func(row int) string{
		"dictionary": func(row int) string {
			return fmt.Sprintf(`{"color":%q,"size":%q}`, []string{"red", "green", "blue"}[row%3], []string{"s", "m"}[row%2])
		},
		"front-coded": func(row int) string {
			return fmt.Sprintf(`{"path":"/srv/data/tenant-%06d/object-%06d"}`, row/4, row)
		},
		"rank-affine": func(row int) string {
			return fmt.Sprintf(`{"id":%d}`, 1000+3*row)
		},
		"delta-integers": func(row int) string {
			return fmt.Sprintf(`{"id":%d,"ts":%d}`, 10000+row*row, 1700000000+row*13+(row%7)*1000)
		},
		"irregular-numbers": func(row int) string {
			return fmt.Sprintf(`{"n":%d,"f":%d.%d,"neg":%d}`, row*row*7919%100003, row, row%10, -row)
		},
		"mixed-shapes": func(row int) string {
			raw := fmt.Sprintf(`{"id":%d,"name":"item-%d"`, row, row)
			if row%3 == 0 {
				raw += `,"flag":true`
			}
			if row%5 == 0 {
				raw += `,"note":null`
			}
			if row%7 == 0 {
				raw += fmt.Sprintf(`,"nested":{"a":[%d,%d],"b":"x"}`, row, row+1)
			}
			return raw + "}"
		},
		"wide-unicode": func(row int) string {
			return fmt.Sprintf(`{"text":"%s-é-%d"}`, strings.Repeat("ab", 20+row%17), row)
		},
	}
	for name, value := range corpora {
		t.Run(name, func(t *testing.T) {
			records := make([]CommonPrimaryLeafRecord, 256)
			for row := range records {
				records[row] = CommonPrimaryLeafRecord{
					Key:   fmt.Appendf(nil, "row-%04d", row),
					Value: CommonPrimaryLeafValue{Inline: []byte(value(row))},
				}
			}
			view := compactProjectionTestView(t, records)
			for row := 0; row < view.rows; row++ {
				decoded, ok := view.AppendValue(nil, row)
				if !ok {
					t.Fatalf("row %d did not decode", row)
				}
				length, measured := view.ValueLength(row)
				if !measured || length != len(decoded) {
					t.Fatalf("row %d length=%d measured=%t decoded=%d", row, length, measured, len(decoded))
				}
			}
		})
	}
}
