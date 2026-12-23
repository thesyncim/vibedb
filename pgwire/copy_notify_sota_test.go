package pgwire

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

func TestCopySWARAndNotifyRCUZeroAllocs(t *testing.T) {
	// 1. Verify SWAR COPY TEXT/CSV escaping parity and control-byte safety (< 0x08).
	textCases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"plain_ascii_field_0123456789abcdef", "plain_ascii_field_0123456789abcdef"},
		{"with\x01ctrl\x07bytes_0123456789", "with\x01ctrl\x07bytes_0123456789"},
		{"line1\nline2\ttab\\slash\r\b\f\v", `line1\nline2\ttab\\slash\r\b\f\v`},
		{"01234567\t89abcdef", `01234567\t89abcdef`},
		{"0123456\x00\x0e01234567", "0123456\x00\x0e01234567"},
	}
	dst := make([]byte, 0, 128)
	for _, tc := range textCases {
		dst = appendCopyTextField(dst[:0], []byte(tc.in), '\t')
		if string(dst) != tc.want {
			t.Fatalf("appendCopyTextField(%q) = %q, want %q", tc.in, dst, tc.want)
		}
	}

	csvCases := []struct {
		in   string
		want string
	}{
		{"simple_unquoted_value_0123456789", "simple_unquoted_value_0123456789"},
		{"has,comma", `"has,comma"`},
		{`has"quote`, `"has""quote"`},
		{"has\nnewline", `"has` + "\n" + `newline"`},
		{"has\rcr", `"has` + "\r" + `cr"`},
		{"", `""`},
	}
	for _, tc := range csvCases {
		dst = appendCopyCSVField(dst[:0], []byte(tc.in), ',', '"', '"', "", true)
		if string(dst) != tc.want {
			t.Fatalf("appendCopyCSVField(%q) = %q, want %q", tc.in, dst, tc.want)
		}
	}

	// Verify scanCSVRecord parity with quoted newlines, escaped quotes, and chunk splits.
	rec := []byte(`alpha_0123456789,"quoted ""field""` + "\n" + `line2",omega_0123456789` + "\nnext")
	wantNL := bytes.LastIndexByte(rec, '\n')
	if got := scanCSVRecord(rec, ',', '"', '"'); got != wantNL {
		t.Fatalf("scanCSVRecord = %d, want %d", got, wantNL)
	}
	if got := scanCSVRecord([]byte(`"unterminated quote"`[:19]), ',', '"', '"'); got != -1 {
		t.Fatalf("expected -1 for unterminated quote, got %d", got)
	}
	if got := scanCSVRecord([]byte(`"trailing quote"`), ',', '"', '"'); got != -1 {
		t.Fatalf("expected -1 for trailing quote at chunk end, got %d", got)
	}

	// Warm zero-alloc gates on COPY helpers.
	longPlain := []byte("customer_0000123456789_acme_corporation_us_east_1_production_payload")
	if allocs := testing.AllocsPerRun(200, func() {
		dst = appendCopyTextField(dst[:0], longPlain, '\t')
		dst = appendCopyCSVField(dst[:0], longPlain, ',', '"', '"', `\N`, true)
		if scanCSVRecord(rec, ',', '"', '"') != wantNL {
			t.Fatal("bad scan")
		}
	}); allocs != 0 {
		t.Fatalf("COPY helpers warm allocs=%v, want 0", allocs)
	}

	// 2. Verify RCU notifyHub idle + subscribed + stress + 0 allocs warm.
	hub := newNotifyHub()
	if got := hub.publish(1, "empty", "payload"); got != 0 {
		t.Fatalf("empty publish = %d, want 0", got)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if hub.publish(1, "empty", "payload") != 0 {
			t.Fatal("unexpected delivery")
		}
	}); allocs != 0 {
		t.Fatalf("notifyHub idle publish allocs=%v, want 0", allocs)
	}

	var wg sync.WaitGroup
	sessions := make([]*session, 20)
	for i := range sessions {
		sessions[i] = &session{}
	}
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			s := sessions[id]
			for i := range 200 {
				ch := fmt.Sprintf("ch_%02d", (id+i)%20)
				hub.subscribe(s, ch)
				hub.publish(int32(id), ch, "p")
				if i%3 == 0 {
					hub.unsubscribe(s, ch)
				}
			}
			hub.unsubscribeAll(s)
		}(g)
	}
	wg.Wait()
	if hub.snap.Load() != nil {
		t.Fatal("expected nil snapshot after all unsubscribes")
	}
}

type legacyNotifyHub struct {
	mu       sync.RWMutex
	channels map[string]map[*session]struct{}
}

func (h *legacyNotifyHub) publishNoop(channel string) int {
	h.mu.RLock()
	subs := h.channels[channel]
	n := len(subs)
	h.mu.RUnlock()
	return n
}

func BenchmarkNotifyHubPublishParallel(b *testing.B) {
	hub := newNotifyHub()
	leg := &legacyNotifyHub{channels: make(map[string]map[*session]struct{})}
	b.Run("LegacyRWMutex_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if leg.publishNoop("orders") != 0 {
					b.Fatal("bad")
				}
			}
		})
	})
	b.Run("WaitFreeRCU_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if hub.publish(1, "orders", "") != 0 {
					b.Fatal("bad")
				}
			}
		})
	})
}

func BenchmarkCopySWAR(b *testing.B) {
	longPlain := bytes.Repeat([]byte("customer_00012345_acme_corp_"), 4)
	dst := make([]byte, 0, len(longPlain)+64)
	rec := append(bytes.Repeat([]byte("alpha_0123456789,beta_0123456789,"), 4), '\n')

	legacyText := func(dst, src []byte, delim byte) []byte {
		start := 0
		for i := range len(src) {
			c := src[i]
			var esc byte
			switch c {
			case '\\':
				esc = '\\'
			case '\b':
				esc = 'b'
			case '\f':
				esc = 'f'
			case '\n':
				esc = 'n'
			case '\r':
				esc = 'r'
			case '\t':
				esc = 't'
			case '\v':
				esc = 'v'
			default:
				if c == delim {
					esc = delim
				} else {
					continue
				}
			}
			dst = append(dst, src[start:i]...)
			dst = append(dst, '\\', esc)
			start = i + 1
		}
		return append(dst, src[start:]...)
	}

	b.Run("TextEscape/LegacyByte", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dst = legacyText(dst[:0], longPlain, '\t')
		}
	})
	b.Run("TextEscape/SWAR", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dst = appendCopyTextField(dst[:0], longPlain, '\t')
		}
	})
	b.Run("CSVRecord/SWAR", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if scanCSVRecord(rec, ',', '"', '"') < 0 {
				b.Fatal("bad")
			}
		}
	})
}
