package exchange

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedagg"
)

var (
	ErrProducerState = errors.New("exchange: partitioned producer failed")
	ErrPartitionKey  = errors.New("exchange: partition key is invalid")
)

// Partitioner maps rows to the partitions of a stage by their key columns. It
// uses the query engine's GROUP BY identity, so 1 and 1.0, or two spellings of
// one string, never go to different workers.
type Partitioner struct {
	columns    []uint16
	partitions uint32
	keys       distributedagg.KeyPage
}

// NewPartitioner returns the partitioner of the given key columns.
func NewPartitioner(columns []uint16, partitions uint32) (Partitioner, error) {
	if len(columns) == 0 || partitions == 0 || partitions > MaxPartitions {
		return Partitioner{}, ErrPartitionKey
	}
	for i, column := range columns {
		if slices.Contains(columns[:i], column) {
			return Partitioner{}, ErrPartitionKey
		}
	}
	return Partitioner{columns: slices.Clone(columns), partitions: partitions}, nil
}

// Partition returns the partition of one row.
func (p *Partitioner) Partition(rows *colwire.Rows, row int) (uint32, error) {
	hashes, ok := p.keys.Hashes(rows, p.columns, row, 1)
	if !ok {
		return 0, ErrPartitionKey
	}
	return PartitionFor(hashes[0], p.partitions)
}

// Places fills dst with the partitions of rows [from, from+n) and returns it.
func (p *Partitioner) Places(dst []uint32, rows *colwire.Rows, from, n int) ([]uint32, error) {
	hashes, ok := p.keys.Hashes(rows, p.columns, from, n)
	if !ok {
		return dst, ErrPartitionKey
	}
	dst = slices.Grow(dst[:0], n)[:n]
	for i, hash := range hashes {
		dst[i], _ = PartitionFor(hash, p.partitions)
	}
	return dst, nil
}

// BatchSink synchronously consumes one borrowed batch. Returning nil transfers
// the bytes across the transport boundary and permits their reuse.
type BatchSink interface {
	Push(context.Context, uint32, Batch) error
}

// Producer partitions rows into bounded blocks. A partition's sequence
// advances only after a synchronous push succeeds; Finish terminates every
// partition, including those that received no rows.
type Producer struct {
	partitioner Partitioner
	blocks      []block
	sequences   []uint32
	columns     int
	maxRows     int
	maxBytes    int
	places      []uint32 // the partition of each row being added
	sizes       []int    // what each adds to its block
	starts      []int32  // per partition: where its rows start in order
	order       []int32
	part        colwire.Rows
	encoded     []byte
	csb2        csb2EncState
	producer    uint16
	sink        BatchSink
	finished    bool
}

// NewProducer returns a producer of blocks of at most maxBytes, which it
// collects for every partition at once within maxMemory.
func NewProducer(
	partitioner Partitioner,
	columns, maxRows, maxBytes uint32,
	maxMemory uint64,
	producer uint16,
	sink BatchSink,
) (*Producer, error) {
	if len(partitioner.columns) == 0 || sink == nil || producer >= MaxProducers {
		return nil, ErrProducerState
	}
	if !ValidBlockLimits(columns, maxRows, maxBytes) || maxMemory == 0 ||
		uint64(partitioner.partitions)*uint64(maxBytes) > maxMemory {
		return nil, errors.Join(ErrProducerState, ErrBlockLimit)
	}
	p := &Producer{
		partitioner: partitioner, blocks: make([]block, partitioner.partitions),
		sequences: make([]uint32, partitioner.partitions), columns: int(columns),
		maxRows: int(maxRows), maxBytes: int(maxBytes), producer: producer, sink: sink,
	}
	for i := range p.blocks {
		p.blocks[i].held = colwire.NewRows(p.columns, 0)
		p.blocks[i].stage = make([]csb2ColStage, p.columns)
		p.blocks[i].reset(p.columns)
	}
	return p, nil
}

// Add sends every row of rows to its partition, copying what it borrows.
func (p *Producer) Add(ctx context.Context, rows *colwire.Rows) error {
	if p == nil || p.finished || rows.Columns() != p.columns {
		return ErrProducerState
	}
	defer func() {
		p.part.Reset(p.columns)
		p.partitioner.keys.Release()
	}()
	const page = 4096 // rows gathered at a time
	for from := 0; from < rows.Len(); from += page {
		if err := p.addPage(ctx, rows, from, min(page, rows.Len()-from)); err != nil {
			return err
		}
	}
	return nil
}

func (p *Producer) addPage(ctx context.Context, rows *colwire.Rows, from, n int) error {
	p.sizes = slices.Grow(p.sizes[:0], n)[:n]
	p.order = slices.Grow(p.order[:0], n)[:n]
	p.starts = slices.Grow(p.starts[:0], len(p.blocks)+2)[:len(p.blocks)+2]
	clear(p.sizes)
	clear(p.starts)
	var err error
	if p.places, err = p.partitioner.Places(p.places, rows, from, n); err != nil {
		return errors.Join(ErrProducerState, err)
	}
	for _, partition := range p.places {
		p.starts[partition+2]++
	}
	for c := range p.columns {
		cells := rows.Column(c)[from:]
		for i := range p.sizes {
			p.sizes[i] += cellBytes(&cells[i])
		}
	}
	for i := 1; i < len(p.starts); i++ {
		p.starts[i] += p.starts[i-1]
	}
	for i, partition := range p.places {
		p.order[p.starts[partition+1]] = int32(from + i)
		p.starts[partition+1]++
	}
	for partition := range p.blocks {
		order := p.order[p.starts[partition]:p.starts[partition+1]]
		b := &p.blocks[partition]
		for len(order) != 0 {
			fit := 0
			for fit < len(order) {
				size := p.sizes[int(order[fit])-from]
				if held := b.rows + fit; held != 0 && (held >= p.maxRows || size > p.maxBytes-b.size) {
					break
				}
				b.size += size
				fit++
			}
			if fit != 0 {
				if err := b.addIndexed(p.encoded[:0], rows, order[:fit], &p.part); err != nil {
					return errors.Join(ErrProducerState, err)
				}
			}
			if order = order[fit:]; len(order) != 0 {
				if err := p.push(ctx, uint32(partition), false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (p *Producer) Finish(ctx context.Context) error {
	if p == nil || p.finished {
		return ErrProducerState
	}
	for partition := range p.blocks {
		if err := p.push(ctx, uint32(partition), true); err != nil {
			return err
		}
	}
	p.finished = true
	return nil
}

func (p *Producer) push(ctx context.Context, partition uint32, final bool) error {
	b := &p.blocks[partition]
	sequence := p.sequences[partition]
	if !final && sequence == ^uint32(0) {
		return fmt.Errorf("%w: partition %d exhausted its sequence space", ErrProducerState, partition)
	}
	batch := Batch{Producer: p.producer, Sequence: sequence, Rows: uint32(b.rows), Final: final}
	if batch.Rows != 0 {
		var err error
		if batch.Data, err = b.finish(p.encoded[:0], &p.csb2); err == nil && len(batch.Data) > p.maxBytes {
			err = ErrBlockLimit
		}
		if err != nil {
			return errors.Join(ErrProducerState, err)
		}
		p.encoded = batch.Data
	}
	if err := p.sink.Push(ctx, partition, batch); err != nil {
		return errors.Join(ErrProducerState, err)
	}
	if !final {
		p.sequences[partition]++
	}
	b.reset(p.columns)
	return nil
}
