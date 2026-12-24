package crc32c

import (
	"hash/crc32"
	"testing"
)

func TestChecksumAndUpdateParity(t *testing.T) {
	ref := crc32.MakeTable(crc32.Castagnoli)
	inputs := [][]byte{
		nil,
		{},
		[]byte("a"),
		[]byte("123456789"),
		[]byte("vibedb castagnoli shared table parity check"),
		make([]byte, 4096),
	}
	for i := range inputs[len(inputs)-1] {
		inputs[len(inputs)-1][i] = byte(i*37 + 13)
	}
	for _, in := range inputs {
		got := Checksum(in)
		want := crc32.Checksum(in, ref)
		if got != want {
			t.Fatalf("Checksum(len=%d)=%#x want %#x", len(in), got, want)
		}
		if len(in) > 2 {
			uGot := Update(Update(0, in[:len(in)/2]), in[len(in)/2:])
			if uGot != want {
				t.Fatalf("Update split(len=%d)=%#x want %#x", len(in), uGot, want)
			}
		}
	}
}

func TestChecksumZeroAllocs(t *testing.T) {
	buf := []byte("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	var sink uint32
	if a := testing.AllocsPerRun(100, func() {
		sink = Checksum(buf)
		sink = Update(sink, buf)
	}); a != 0 {
		t.Fatalf("allocs=%v want 0", a)
	}
	if sink == 0 {
		t.Fatal("unexpected zero checksum")
	}
}
