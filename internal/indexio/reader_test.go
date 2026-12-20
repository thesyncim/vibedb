package indexio

import (
	"bufio"
	"bytes"
	"hash/crc32"
	"io"
	"testing"
)

func TestMixedReads(t *testing.T) {
	data := make([]byte, 1024)
	for i := range data {
		data[i] = byte(i * 37)
	}
	for _, n := range []int{0, 1, 255, 256, 257, 511, 512, 513} {
		src := bufio.NewReader(bytes.NewReader(data))
		r := NewReader(src)
		for i := 0; i < n; i++ {
			if b, err := r.ReadByte(); err != nil || b != data[i] {
				t.Fatal(i, b, err)
			}
		}
		var block [37]byte
		if _, err := io.ReadFull(&r, block[:]); err != nil {
			t.Fatal(err)
		}
		_, err := r.ReadByte()
		end := n + len(block) + 1
		want := crc32.Checksum(data[:end], crc32.MakeTable(crc32.Castagnoli))
		if err != nil || r.Count() != int64(end) || r.Sum32() != want || r.Sum32() != want {
			t.Fatal(n, r.Count(), r.Sum32(), want, err)
		}
		if b, err := src.ReadByte(); err != nil || b != data[end] {
			t.Fatal("footer", b, err)
		}
	}
}

func TestTruncatedBody(t *testing.T) {
	r := NewReader(bufio.NewReader(bytes.NewReader([]byte("abc"))))
	var dst [4]byte
	if _, err := io.ReadFull(&r, dst[:]); err != io.ErrUnexpectedEOF {
		t.Fatal(err)
	}
	if _, err := r.ReadByte(); err != io.EOF || r.Count() != 3 || r.Sum32() != crc32.Checksum(dst[:3], castagnoli) {
		t.Fatal(err, r.Count())
	}
}
