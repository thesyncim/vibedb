package dbimage

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"

	"github.com/thesyncim/vibecodec/backupimage"
	"github.com/thesyncim/vibedb/pkg/imageblock"
	"github.com/thesyncim/vibemem/scratchlease"
)

var (
	bki1WriterPool scratchlease.Pool[backupimage.StreamWriter]
	bki1ReaderPool scratchlease.Pool[backupimage.StreamReader]
)

type hashWriter struct {
	w io.Writer
	h hash.Hash
}

func (hw hashWriter) Write(p []byte) (int, error) {
	n, err := hw.w.Write(p)
	if n > 0 {
		_, _ = hw.h.Write(p[:n])
	}
	return n, err
}

func borrowBKI1Writer(w io.Writer, opts backupimage.Options) (*backupimage.StreamWriter, bool, error) {
	if opts.ChunkBytes == 0 && !opts.DisableCompression {
		if sw := bki1WriterPool.Get(); sw != nil {
			sw.Reset(w)
			return sw, true, nil
		}
		sw, err := backupimage.NewStreamWriter(w, opts)
		return sw, err == nil, err
	}
	sw, err := backupimage.NewStreamWriter(w, opts)
	return sw, false, err
}

func releaseBKI1Writer(sw *backupimage.StreamWriter, pooled bool) {
	if pooled && sw != nil {
		sw.Reset(nil)
		bki1WriterPool.Put(sw)
	}
}

func borrowBKI1Reader(r io.Reader) (*backupimage.StreamReader, error) {
	if sr := bki1ReaderPool.Get(); sr != nil {
		sr.Reset(r)
		return sr, nil
	}
	return backupimage.NewStreamReader(r)
}

func releaseBKI1Reader(sr *backupimage.StreamReader) {
	if sr != nil {
		sr.Reset(nil)
		bki1ReaderPool.Put(sr)
	}
}

// PackBKI1Into encodes raw as a CRC32C-authenticated BKI1 stream appended to
// dst using the shared pooled 64 KiB codec. Zero allocations warm when dst has
// sufficient capacity.
func PackBKI1Into(dst, raw []byte) ([]byte, backupimage.StreamStats, error) {
	c := imageblock.BorrowBKI1Codec()
	defer c.Release()
	return c.EncodeAllInto(dst, raw)
}

// UnpackBKI1Into validates and decodes a BKI1 stream into dst using the shared
// pooled 64 KiB codec. Fails closed on truncation, trailing bytes, CRC32C
// mismatch, or corrupt LZ4 bytes. Zero allocations warm.
func UnpackBKI1Into(dst, stream []byte) ([]byte, backupimage.StreamStats, error) {
	c := imageblock.BorrowBKI1Codec()
	defer c.Release()
	return c.DecodeAllInto(dst, stream)
}

// StreamBKI1 streams a regular image file src (opened with symlink/FIFO
// protection on Unix) as a CRC32C-verified BKI1 stream into w in a single pass,
// returning stream stats and the SHA-256 digest of the raw source image.
func StreamBKI1(w io.Writer, src string, opts backupimage.Options) (backupimage.StreamStats, [32]byte, error) {
	in, _, err := openRegularImage(src)
	if err != nil {
		return backupimage.StreamStats{}, [32]byte{}, err
	}
	defer in.Close()

	sw, pooled, err := borrowBKI1Writer(w, opts)
	if err != nil {
		return backupimage.StreamStats{}, [32]byte{}, err
	}
	defer releaseBKI1Writer(sw, pooled)

	buf := imageblock.Borrow()
	defer buf.Release()
	h := sha256.New()
	if _, err := io.CopyBuffer(hashWriter{w: sw, h: h}, struct{ io.Reader }{in}, buf[:]); err != nil {
		return backupimage.StreamStats{}, [32]byte{}, err
	}
	if err := sw.Close(); err != nil {
		return backupimage.StreamStats{}, [32]byte{}, err
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sw.Stats(), sum, nil
}

// PackBKI1 atomically packs closed checkpoint image src into a BKI1 archive at
// dst (fsync + rename + SyncDir). Failed packs leave any previous dst intact.
func PackBKI1(src, dst string, opts backupimage.Options) (backupimage.StreamStats, [32]byte, error) {
	var stats backupimage.StreamStats
	var sum [32]byte
	err := ReplaceStream(dst, func(out *os.File) error {
		var err error
		stats, sum, err = StreamBKI1(out, src, opts)
		return err
	})
	return stats, sum, err
}

// InstallBKI1Stream verifies and decodes a BKI1 stream from r into dst
// atomically. When wantDigest is non-zero, any SHA-256 mismatch rejects the
// stream before dst is renamed.
func InstallBKI1Stream(dst string, r io.Reader, wantDigest [32]byte) (backupimage.StreamStats, [32]byte, error) {
	var stats backupimage.StreamStats
	var sum [32]byte
	err := ReplaceStream(dst, func(out *os.File) error {
		sr, err := borrowBKI1Reader(r)
		if err != nil {
			return err
		}
		defer releaseBKI1Reader(sr)

		buf := imageblock.Borrow()
		defer buf.Release()
		h := sha256.New()
		if _, err := io.CopyBuffer(hashWriter{w: out, h: h}, sr, buf[:]); err != nil {
			return err
		}
		h.Sum(sum[:0])
		stats = sr.Stats()
		if wantDigest != ([32]byte{}) && sum != wantDigest {
			return errors.New("image checksum mismatch")
		}
		return nil
	})
	return stats, sum, err
}

// RestoreBKI1 verifies and atomically restores a BKI1 archive file at src into
// dst. Fails closed on symlinks/FIFOs, CRC32C errors, truncation, trailing
// bytes, or SHA-256 digest mismatch (leaving dst untouched on error).
func RestoreBKI1(src, dst string, wantDigest [32]byte) (backupimage.StreamStats, [32]byte, error) {
	in, _, err := openRegularImage(src)
	if err != nil {
		return backupimage.StreamStats{}, [32]byte{}, err
	}
	defer in.Close()
	return InstallBKI1Stream(dst, in, wantDigest)
}

// PackBKI1 packs f.Path into a BKI1 archive at dst and verifies the streamed
// source bytes match f.Digest before atomic publication.
func (f File) PackBKI1(dst string, opts backupimage.Options) (backupimage.StreamStats, error) {
	var stats backupimage.StreamStats
	err := ReplaceStream(dst, func(out *os.File) error {
		var got [32]byte
		var err error
		stats, got, err = StreamBKI1(out, f.Path, opts)
		if err != nil {
			return err
		}
		if got != f.Digest {
			return errors.New("image checksum mismatch")
		}
		return nil
	})
	return stats, err
}

// InstallFromBKI1 restores bkiPath into dst, reusing a matching existing dst
// and refusing to overwrite a conflicting file (matching File.Install).
func (f File) InstallFromBKI1(bkiPath, dst string, buf []byte) (backupimage.StreamStats, error) {
	if got, err := Digest(dst, buf); err == nil {
		if got != f.Digest {
			return backupimage.StreamStats{}, fmt.Errorf("conflicting image file %s", dst)
		}
		return backupimage.StreamStats{}, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return backupimage.StreamStats{}, err
	}
	stats, _, err := RestoreBKI1(bkiPath, dst, f.Digest)
	return stats, err
}
