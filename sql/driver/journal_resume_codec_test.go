package driver

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func resumeFixture(n int) (JournalCursor, JournalResume) {
	c := JournalCursor{members: make([]journalMember, n)}
	p := JournalResume{Revision: 42, Tables: make(map[string]*resumeMember, n)}
	p.Metadata[2][4] = 99
	p.MarkerDigest[0] = 15
	p.Marker = storeio.MarkerPosition{Header: storeio.TxnMarkerHeader{MarkerID: [16]byte{1}, Epoch: 2, Capacity: 4096, RecycleCount: 1}, Offset: 1024, Sequence: 1}
	for i := range n {
		name := fmt.Sprintf("%032x.vjc.rjournal", i+1)
		c.members[i].file = name
		src := storeio.RecoveryPosition{Header: storeio.RecoveryJournalHeader{StoreID: [16]byte{1}, JournalID: [16]byte{2, byte(i), byte(i >> 8)}, PageSize: 4096, SectorSize: 512, BaseGeneration: 1, Capacity: 4096, RecycleCount: 1}, Offset: 512, Generation: 2, Sequence: 2}
		m := &resumeMember{Source: src, Replica: src, Digest: [32]byte{4}, PrefixProof: [32]byte{6}}
		if i%2 != 0 {
			m.Source.Header.ImageProof[31] = 9
			m.Source.Header.BaseGeneration++
			m.Source.Generation++
		}
		p.Tables[name] = m
	}
	return c, p
}

func TestJournalResumeCodec(t *testing.T) {
	c, p := resumeFixture(2)
	raw, err := c.AppendResume(nil, &p)
	if err != nil {
		t.Fatal(err)
	}
	for i := range raw {
		if _, err := DecodeJournalResume(raw[:i]); err == nil {
			t.Fatalf("accepted truncation at %d", i)
		}
	}
	if _, err := DecodeJournalResume(append(bytes.Clone(raw), 0)); err == nil {
		t.Fatal("trailing data")
	}
	for _, i := range []int{152, 154, len(raw) - 25} {
		bad := bytes.Clone(raw)
		bad[i] ^= 1
		if _, err := DecodeJournalResume(bad); err == nil {
			t.Fatalf("accepted damaged header at %d", i)
		}
	}
	got, err := DecodeJournalResume(raw)
	clear(raw)
	if err != nil || !reflect.DeepEqual(got, p) {
		t.Fatal("round trip", err)
	}
	c.members[1].file = c.members[0].file
	raw, err = c.AppendResume(nil, &p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeJournalResume(raw); err == nil {
		t.Fatal("duplicate table")
	}
}

func BenchmarkJournalResumeCodec(b *testing.B) {
	for _, n := range []int{1, 128, 2048} {
		c, p := resumeFixture(n)
		data, err := c.AppendResume(nil, &p)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("%d/binary", n), func(b *testing.B) {
			b.ReportAllocs()
			defer b.ReportMetric(float64(len(data)), "bytes/cut")
			for b.Loop() {
				if _, err := c.AppendResume(data[:0], &p); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("%d/decode", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DecodeJournalResume(data); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("%d/json", n), func(b *testing.B) {
			b.ReportAllocs()
			var raw []byte
			for b.Loop() {
				raw, err = json.Marshal(&p)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(raw)), "bytes/cut")
		})
	}
}

func TestJournalResumeLargeCatalog(t *testing.T) {
	c, p := resumeFixture(2048)
	raw, err := c.AppendResume(nil, &p)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(10, func() {
		if _, err := c.AppendResume(raw[:0], &p); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("encoding allocated %g times", allocs)
	}
	got, err := DecodeJournalResume(raw)
	if err != nil || !reflect.DeepEqual(got, p) {
		t.Fatal("large catalog round trip", err)
	}
}

func TestJournalResumeAbsentMarker(t *testing.T) {
	c, p := resumeFixture(0)
	p.Marker = storeio.MarkerPosition{}
	p.MarkerDigest = [32]byte{}
	raw, err := c.AppendResume(nil, &p)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeJournalResume(raw)
	if err != nil || !reflect.DeepEqual(got, p) {
		t.Fatal("empty checkpoint", err)
	}
	binary.LittleEndian.PutUint32(raw[len(raw)-4:], ^uint32(0))
	if _, err := DecodeJournalResume(raw); err == nil {
		t.Fatal("accepted impossible table count")
	}
}
