package driver

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

// rewriteRunBytes is what a rewriteRun holds on the heap. Tests lower it.
var rewriteRunBytes = 8 << 20

// rewriteRun holds the rows a statement rewrote until all of them have passed
// their checks. Past rewriteRunBytes they go to a scratch file, so a rewrite
// is bounded by disk, not by memory or a row count.
type rewriteRun struct {
	catalog string
	rows    []stagedTxMutation
	bytes   int
	file    *os.File
	writer  *bufio.Writer
}

// add takes ownership of document.
func (r *rewriteRun) add(key string, document []byte) error {
	r.rows = append(r.rows, stagedTxMutation{key: key, document: document})
	r.bytes += len(key) + len(document) + txSpillHeapBytesPerKey
	if r.bytes < rewriteRunBytes {
		return nil
	}
	if r.file == nil {
		// The spill suffix lets the next open remove the file after a crash.
		file, err := os.OpenFile(txSpillPath(r.catalog), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return fmt.Errorf("vibedb: create rewrite file: %w", err)
		}
		r.file, r.writer = file, bufio.NewWriterSize(file, 1<<18)
	}
	var header [2 * binary.MaxVarintLen64]byte
	for i := range r.rows {
		row := &r.rows[i]
		h := binary.AppendUvarint(header[:0], uint64(len(row.key)))
		h = binary.AppendUvarint(h, uint64(len(row.document)))
		if _, err := r.writer.Write(h); err != nil {
			return err
		}
		if _, err := r.writer.WriteString(row.key); err != nil {
			return err
		}
		if _, err := r.writer.Write(row.document); err != nil {
			return err
		}
	}
	r.reset()
	return nil
}

func (r *rewriteRun) reset() {
	clear(r.rows)
	r.rows, r.bytes = r.rows[:0], 0
}

// each calls use with every row, in the order added and a bounded group at a
// time. use may keep what the rows point at, but not the slice.
func (r *rewriteRun) each(use func([]stagedTxMutation) error) error {
	if r == nil {
		return nil
	}
	if r.file == nil {
		return use(r.rows)
	}
	tail := r.rows
	r.rows, r.bytes = nil, 0
	if err := r.writer.Flush(); err != nil {
		return err
	}
	if _, err := r.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	reader := bufio.NewReaderSize(r.file, 1<<18)
	for {
		keyBytes, err := binary.ReadUvarint(reader)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		documentBytes, err := binary.ReadUvarint(reader)
		if err != nil {
			return err
		}
		key, document := make([]byte, keyBytes), make([]byte, documentBytes)
		if _, err := io.ReadFull(reader, key); err != nil {
			return err
		}
		if _, err := io.ReadFull(reader, document); err != nil {
			return err
		}
		r.rows = append(r.rows, stagedTxMutation{key: string(key), document: document})
		r.bytes += len(key) + len(document) + txSpillHeapBytesPerKey
		if r.bytes >= rewriteRunBytes {
			if err := use(r.rows); err != nil {
				return err
			}
			r.reset()
		}
	}
	if err := use(r.rows); err != nil {
		return err
	}
	return use(tail)
}

func (r *rewriteRun) close() {
	if r.file != nil {
		_ = r.file.Close()
		_ = os.Remove(r.file.Name())
		r.file = nil
	}
}
