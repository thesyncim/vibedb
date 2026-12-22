package driver

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// clusterIDEpochMs is 2025-01-01T00:00:00Z in Unix milliseconds.
const clusterIDEpochMs int64 = 1735689600000

// ClusterIDGenerator produces globally unique, strictly monotonic positive
// 64-bit integers (1..MaxInt64) for cluster SERIAL and GENERATED AS IDENTITY
// columns without cross-node coordination RTTs.
//
// Bit layout (63 usable positive bits):
//   - bits [62..22] (41 bits): milliseconds since 2025-01-01T00:00:00Z (~69 yrs)
//   - bits [21..12] (10 bits): worker/gateway ID (0..1023)
//   - bits [11..0]  (12 bits): per-millisecond monotonic counter (0..4095)
//
// It implements query.SequenceProvider so it plugs directly into sql/driver's
// applyColumnDefaultsAndIdentity engine.
type ClusterIDGenerator struct {
	mu       sync.Mutex
	workerID int64 // 0..1023
	lastMs   int64
	seq      int64
	lastVal  int64
	hasLast  bool
	nowFn    func() int64 // optional test hook returning Unix milliseconds
	bound    query.SequenceProvider
}

// NewClusterIDGenerator creates a monotonic distributed ID generator seeded
// with workerID (masked to 10 bits). If workerID < 0, random entropy is used.
func NewClusterIDGenerator(workerID int64) *ClusterIDGenerator {
	if workerID < 0 {
		var b [2]byte
		_, _ = rand.Read(b[:])
		workerID = int64(binary.BigEndian.Uint16(b[:]))
	}
	return &ClusterIDGenerator{
		workerID: workerID & 0x3ff,
	}
}

// BindSequences names the provider of the cluster's other sequences, for
// DEFAULT nextval(...) in statements that run without a session.
func (g *ClusterIDGenerator) BindSequences(sequences query.SequenceProvider) {
	g.mu.Lock()
	g.bound = sequences
	g.mu.Unlock()
}

func (g *ClusterIDGenerator) boundSequences() query.SequenceProvider {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.bound
}

// Next returns the next strictly monotonic positive 64-bit integer ID.
func (g *ClusterIDGenerator) Next() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	var nowMs int64
	if g.nowFn != nil {
		nowMs = g.nowFn()
	} else {
		nowMs = time.Now().UnixMilli()
	}
	rel := nowMs - clusterIDEpochMs
	if rel < 1 {
		rel = 1
	}
	if rel < g.lastMs {
		// Clock moved backwards: stay at lastMs and advance sequence so IDs
		// remain strictly monotonic and never collide.
		rel = g.lastMs
	}
	if rel == g.lastMs {
		g.seq = (g.seq + 1) & 0xfff
		if g.seq == 0 {
			rel = g.lastMs + 1
		}
	} else {
		g.seq = 0
	}
	g.lastMs = rel
	id := ((rel & ((1 << 41) - 1)) << 22) | (g.workerID << 12) | g.seq
	if id <= 0 {
		id = 1
	}
	g.lastVal = id
	g.hasLast = true
	return id
}

// NextVal implements query.SequenceProvider.
func (g *ClusterIDGenerator) NextVal(_ string) (int64, error) {
	return g.Next(), nil
}

// CurrVal implements query.SequenceProvider.
func (g *ClusterIDGenerator) CurrVal(_ string) (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.hasLast {
		return 0, errors.New("vibedb: currval is not yet defined in this session")
	}
	return g.lastVal, nil
}

// SetVal implements query.SequenceProvider.
func (g *ClusterIDGenerator) SetVal(_ string, value int64, _ bool) (int64, error) {
	return 0, errors.New("vibedb: setval is not supported on cluster identity generators")
}

// LastVal implements query.SequenceProvider.
func (g *ClusterIDGenerator) LastVal() (int64, error) {
	return g.CurrVal("")
}
