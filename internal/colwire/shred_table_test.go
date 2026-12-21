package colwire

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"
	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/internal/jsonb"
	"github.com/thesyncim/vibedb/query"
)

func pgOrder(raw []byte) string {
	v, err := jsonb.Encode(nil, raw)
	if err != nil {
		panic(err)
	}
	return string(jsonb.Value(v).AppendText(nil))
}

// realCorpora adds heterogeneous documents: tweets and API schemas from the
// module cache when present, objects of 24 optional keys, and objects keyed
// by data.
func realCorpora() []cw.Corpus {
	home, _ := os.UserHomeDir()
	mod := filepath.Join(home, "go/pkg/mod")
	var out []cw.Corpus
	if b, err := os.ReadFile(filepath.Join(mod, "github.com/valyala/fastjson@v1.5.4/testdata/twitter.json")); err == nil {
		var d struct{ Statuses []json.RawMessage }
		json.Unmarshal(b, &d)
		var docs []string
		for _, s := range d.Statuses {
			docs = append(docs, pgOrder(s))
		}
		out = append(out, cw.Corpus{Name: "tweets", Docs: docs})
	}
	files, _ := filepath.Glob(filepath.Join(mod, "google.golang.org/api@v0.288.0/*/v1/*-api.json"))
	sort.Strings(files)
	r := rand.New(rand.NewPCG(1, 2))
	var docs []string
	for _, f := range files {
		b, _ := os.ReadFile(f)
		var d struct{ Schemas map[string]json.RawMessage }
		json.Unmarshal(b, &d)
		var ks []string
		for k := range d.Schemas {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		for _, k := range ks {
			docs = append(docs, pgOrder(d.Schemas[k]))
		}
	}
	r.Shuffle(len(docs), func(i, j int) { docs[i], docs[j] = docs[j], docs[i] })
	out = append(out, cw.Corpus{Name: "apischema", Docs: docs})
	var opt, dyn []string
	for i := 0; i < 65536; i++ {
		var f []string
		for k := 0; k < 24; k++ {
			if r.IntN(2) == 0 {
				f = append(f, fmt.Sprintf(`"optional_%02d":%d`, k, r.IntN(1000)))
			}
		}
		opt = append(opt, pgOrder([]byte("{"+strings.Join(f, ",")+"}")))
		dyn = append(dyn, fmt.Sprintf(`{"user%d": %d, "user%d": %d, "user%d": %d}`, r.IntN(1e9), r.IntN(1000), r.IntN(1e9), r.IntN(1000), r.IntN(1e9), r.IntN(1000)))
	}
	return append(out, cw.Corpus{Name: "optional24", Docs: opt}, cw.Corpus{Name: "datakeys", Docs: dyn})
}

// TestShredTable prints average B/doc of a stream that keeps its catalog and
// of self-contained batches, for JSON_TABLE=1. JSON_DUMP=dir also writes each
// corpus as one document per line, for measuring other formats.
func TestShredTable(t *testing.T) {
	if os.Getenv("JSON_TABLE") == "" {
		t.Skip("set JSON_TABLE=1")
	}
	cs := append(cw.Corpora(65536), realCorpora()...)
	if dir := os.Getenv("JSON_DUMP"); dir != "" {
		for _, c := range cs {
			if err := os.WriteFile(filepath.Join(dir, c.Name+".jsonl"), []byte(strings.Join(c.Docs[:min(len(c.Docs), 65536)], "\n")+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, lz := range []bool{false, true} {
		for _, rows := range []int{1, 16, 128, 1024} {
			for _, c := range cs {
				text, lzText := 0, 0
				var enc, fresh = NewEncoder(1, Options{Shred: true, Stream: true, LZ4: lz}), NewEncoder(1, Options{Shred: true, LZ4: lz})
				var dec, fdec Decoder
				cum, fcum, n := 0, 0, 0
				line := fmt.Sprintf("%-10s lz4 %-5v rows %4d |", c.Name, lz, rows)
				lim := 64
				if rows == 1 {
					lim = 1024
				}
				for k := 0; (k+1)*rows <= len(c.Docs) && k < lim; k++ {
					part := c.Docs[k*rows : (k+1)*rows]
					var block []byte
					for _, d := range part {
						cell := query.JSONValueCell([]byte(d))
						enc.AppendCell(0, cell)
						enc.EndRow()
						fresh.AppendCell(0, cell)
						fresh.EndRow()
						text += len(d)
						block = append(block, d...)
					}
					comp := make([]byte, lz4.CompressBlockBound(len(block)))
					if z, _ := lz4.CompressBlock(block, comp, nil); z > 0 {
						lzText += z
					} else {
						lzText += len(block)
					}
					bound := enc.Bound()
					w := enc.AppendBatch(nil)
					if len(w) > bound {
						t.Fatalf("%s: %d bytes over bound %d", c.Name, len(w), bound)
					}
					f := fresh.AppendBatch(nil)
					for i, x := range []struct {
						d *Decoder
						b []byte
					}{{&dec, w}, {&fdec, f}} {
						if _, err := x.d.Decode(x.b); err != nil {
							t.Fatalf("%s batch %d side %d: %v", c.Name, k, i, err)
						}
						cells, err := x.d.Column(0)
						if err != nil {
							t.Fatal(err)
						}
						for r := range cells {
							if got := string(cells[r].AppendJSON(nil)); got != part[r] {
								t.Fatalf("%s row %d side %d:\n%s\n%s", c.Name, r, i, got, part[r])
							}
						}
					}
					cum, fcum, n = cum+len(w), fcum+len(f), n+rows
					if k == 0 || k == 7 || k == 63 || k == 1023 {
						line += fmt.Sprintf(" b%d %.1f/%.1f", k+1, float64(len(w))/float64(rows), float64(len(f))/float64(rows))
					}
				}
				if n == 0 {
					continue
				}
				ks, ss, by := enc.cols[0].node.stats()
				t.Logf("%s | text %.1f lz4text %.1f avg %.1f/%.1f | catalog keys %d shapes %d bytes %d", line, float64(text)/float64(n), float64(lzText)/float64(n), float64(cum)/float64(n), float64(fcum)/float64(n), ks, ss, by)
			}
		}
	}
}
