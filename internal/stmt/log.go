package stmt

import (
	"context"
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/internal/spill"
	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// logBlockBytes is how many bytes of changes a Log keeps in memory. Each full
// block moves to the scratch file.
const logBlockBytes = 1 << 20

// Log keeps a statement's changes for the steps that need them after the
// last row: foreign keys, AFTER ROW triggers, transition tables and
// RETURNING. One log serves all of them. It holds one block in memory and
// spills the rest, and a statement without such steps has no log.
type Log struct {
	// Dir is where the scratch file goes; empty means the system's place.
	Dir string
	// Readers see the whole log in order, one after another, once every row
	// is written.
	Readers []After

	block  []byte
	blocks []spill.Ref // full blocks in the scratch file
	file   *spill.File
	spill  *spill.Log
	batch  tableaccess.Changes
}

// Changed records a batch.
func (l *Log) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		kind := c.Kind(i)
		l.block = append(l.block, byte(kind))
		if kind != tableaccess.Insert {
			l.add(c.Old(i))
		}
		if kind != tableaccess.Delete {
			l.add(c.New(i))
		}
		if len(l.block) >= logBlockBytes {
			if err := l.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (l *Log) add(key, doc []byte) {
	need := 2*binary.MaxVarintLen64 + len(key) + len(doc)
	l.block = slices.Grow(l.block, need)
	b := l.block
	if len(key) < 0x80 {
		b = append(b, byte(len(key)))
	} else {
		b = binary.AppendUvarint(b, uint64(len(key)))
	}
	b = append(b, key...)
	if len(doc) < 0x80 {
		b = append(b, byte(len(doc)))
	} else {
		b = binary.AppendUvarint(b, uint64(len(doc)))
	}
	l.block = append(b, doc...)
}

func (l *Log) flush() error {
	if l.file == nil {
		file, err := spill.Create(l.Dir)
		if err != nil {
			return err
		}
		l.file, l.spill = file, spill.NewLog(file)
	}
	ref, err := l.spill.Append(l.block)
	if err != nil {
		return err
	}
	l.blocks, l.block = append(l.blocks, ref), l.block[:0]
	return nil
}

// Done hands the log to every reader, then ends that reader.
func (l *Log) Done(ctx context.Context) error {
	for _, reader := range l.Readers {
		if err := l.Replay(ctx, reader.Changed); err != nil {
			return err
		}
		if err := reader.Done(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Replay delivers the changes in order, a batch at a time.
func (l *Log) Replay(ctx context.Context, sink func(context.Context, *tableaccess.Changes) error) error {
	for _, ref := range l.blocks {
		if err := l.replay(ctx, l.spill.Get(ref), sink); err != nil {
			return err
		}
	}
	return l.replay(ctx, l.block, sink)
}

func (l *Log) replay(ctx context.Context, block []byte, sink func(context.Context, *tableaccess.Changes) error) error {
	defer l.batch.Reset()
	for len(block) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		l.batch.Reset()
		for len(block) != 0 && l.batch.Len() < tableaccess.DefaultBatchRows {
			kind := tableaccess.ChangeKind(block[0])
			block = block[1:]
			var oldKey, old, key, doc []byte
			if kind != tableaccess.Insert {
				oldKey, block = field(block)
				old, block = field(block)
			}
			if kind != tableaccess.Delete {
				key, block = field(block)
				doc, block = field(block)
			}
			switch kind {
			case tableaccess.Insert:
				l.batch.Insert(key, doc)
			case tableaccess.Update:
				l.batch.Update(oldKey, old, key, doc)
			default:
				l.batch.Delete(oldKey, old)
			}
		}
		if err := sink(ctx, &l.batch); err != nil {
			return err
		}
	}
	return nil
}

func field(b []byte) (value, rest []byte) {
	if b[0] < 0x80 {
		end := 1 + int(b[0])
		return b[1:end:end], b[end:]
	}
	n, size := binary.Uvarint(b)
	end := size + int(n)
	return b[size:end:end], b[end:]
}

// Close drops the log and its scratch file. The owner calls it when the
// statement ends, also after an error.
func (l *Log) Close() error {
	l.block, l.blocks, l.spill = l.block[:0], l.blocks[:0], nil
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
