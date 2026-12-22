package colwire

import (
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
)

func TestCalendarMatchesTime(t *testing.T) {
	c, _ := newCalendar(dateDigits)
	at := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)
	for day := int64(firstDay); day <= lastDay; day++ {
		y, m, d := at.Date()
		want := int64(y)*1e4 + int64(m)*100 + int64(d)
		if got, ok := c.digits(day); !ok || got != want {
			t.Fatalf("day %d is %d, want %d", day, got, want)
		}
		fresh, _ := newCalendar(dateDigits)
		if got, ok := fresh.linear(want); !ok || got != day {
			t.Fatalf("%d is day %d (%v), want %d", want, got, ok, day)
		}
		at = at.AddDate(0, 0, 1)
	}
	for _, day := range []int64{firstDay - 1, lastDay + 1, 1 << 62, -1 << 62} {
		if _, ok := c.digits(day); ok {
			t.Errorf("day %d accepted", day)
		}
	}
	for _, date := range []int64{0, 20230229, 21000229, 20240431, 20241301, 20240001, 20240100, 20240132} {
		if day, ok := c.linear(date); ok {
			t.Errorf("%d accepted as day %d", date, day)
		}
	}
}

func TestCalendarClock(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for digits := clockDigits; digits <= templateChunk; digits++ {
		c, ok := newCalendar(digits)
		if !ok {
			t.Fatal(digits)
		}
		unit := int64(powers10[digits-clockDigits])
		for range 20_000 {
			at := time.Unix(int64(firstDay)*86400+rng.Int64N((lastDay-firstDay+1)*86400), 0).UTC()
			v, _ := strconv.ParseInt(at.Format("20060102150405"), 10, 64)
			v = v*unit + rng.Int64N(unit)
			n, ok := c.linear(v)
			if !ok || n/unit != at.Unix() && n >= 0 {
				t.Fatalf("%d is %d (%v), want %d", v, n, ok, at.Unix())
			}
			if back, ok := c.digits(n); !ok || back != v {
				t.Fatalf("%d comes back as %d (%v)", v, back, ok)
			}
		}
		for _, bad := range []int64{20240101240000, 20240101006000, 20240101000060, 20240230000000} {
			if _, ok := c.linear(bad * unit); ok {
				t.Errorf("%d accepted", bad)
			}
		}
	}
}

// Every spelling comes back, and columns that hold times get small.
func TestCalendarColumns(t *testing.T) {
	base := time.Date(2023, 12, 31, 23, 40, 0, 0, time.UTC)
	rng := rand.New(rand.NewPCG(7, 7))
	column := func(layout string, step time.Duration) []string {
		var out []string
		for i := range 2000 {
			at := base.Add(time.Duration(i)*step + time.Duration(rng.Int64N(int64(step))))
			out = append(out, cw.Quote(at.Format(layout)))
		}
		return out
	}
	mixed := column("2006-01-02 15:04:05", time.Second)
	mixed[1000] = `"2024-02-30 00:00:00"`
	leap := column("2006-01-02 15:04:05", time.Second)
	leap[10] = `"2016-12-31 23:59:60"`
	for _, tc := range []struct {
		name   string
		values []string
		most   float64 // B/row
	}{
		{"seconds", column("2006-01-02T15:04:05Z", 3*time.Second), 0.4},
		{"milliseconds", column("2006-01-02T15:04:05.000Z", 3*time.Second), 1.7},
		{"microseconds", column("2006-01-02 15:04:05.000000+00", 3*time.Second), 3.2},
		{"with a zone", column("2006-01-02 15:04:05+00", 3*time.Second), 0.4},
		{"compact", column("20060102150405", 3*time.Second), 0.4},
		{"dates", column("2006-01-02", 6*time.Hour), 0.4},
		{"no such date", mixed, 21},
		{"leap second", leap, 21},
	} {
		rows := textColumn(tc.values...)
		batch := encodeRows(t, &rows, 4096)
		if size := float64(len(batch)) / float64(len(tc.values)); size > tc.most {
			t.Errorf("%s: %.2f B/row, want at most %.2f", tc.name, size, tc.most)
		}
		var dec Decoder
		var got Rows
		if err := dec.DecodeRows(&got, batch, rowLimits(1)); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		sameRows(t, tc.name, &got, &rows)
	}
}

func TestLinearVectors(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 9))
	enc := NewEncoder(1, Options{})
	line := func(n int, start, num, den, noise int64) []int64 {
		out := make([]int64, n)
		for i := range out {
			out[i] = start + int64(i)*num/den
			if noise > 0 {
				out[i] += rng.Int64N(noise)
			}
		}
		return out
	}
	skewed := func(n int, start int64, most float64) []int64 {
		out := make([]int64, n)
		for i := range out {
			out[i] = start + int64(math.Exp(rng.Float64()*math.Log(most)))
		}
		return out
	}
	for _, tc := range []struct {
		name string
		vals []int64
		most int
	}{
		{"skewed", skewed(4096, 7, 50_000), 4096*49/32 + 24},
		{"skewed far", skewed(4095, -1<<62, 1<<39), 4096 * 27 / 8},
		{"one large", append(make([]int64, 100), 1<<39), 60},
		{"zeros and ones", append(line(200, 0, 0, 1, 2), 15), 140},
		{"whole slope", line(4096, 1e12, 250, 1, 250), 4096 + 24},
		{"fractional slope", line(4096, -5, 1000, 7, 100), 4096 + 24},
		{"falling", line(4096, 1e9, -33, 2, 16), 4096*5/8 + 24},
		{"steep", line(4096, -1<<62, 1<<50, 1, 0), 40},
		{"wraps", []int64{1<<63 - 1, -1 << 63, 1<<63 - 1, -1 << 63, 0, 5}, 60},
		{"two", []int64{5, 900}, 20},
	} {
		wire := enc.appendVec(nil, tc.vals)
		if p := enc.planVec(tc.vals); p.size != len(wire) {
			t.Errorf("%s: planned %d bytes, wrote %d", tc.name, p.size, len(wire))
		}
		if len(wire) > tc.most {
			t.Errorf("%s: %d bytes, want at most %d", tc.name, len(wire), tc.most)
		}
		var dec Decoder
		r := reader{b: wire}
		got := dec.readVec(&r, len(tc.vals))
		if r.bad || r.off != len(wire) {
			t.Fatalf("%s: not read back", tc.name)
		}
		for i := range got {
			if got[i] != tc.vals[i] {
				t.Fatalf("%s: value %d is %d, want %d", tc.name, i, got[i], tc.vals[i])
			}
		}
	}
}
