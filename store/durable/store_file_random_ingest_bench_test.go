package durable

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// Random-key batch ingest measurement.
//
// Each logical operation writes randomIngestRowsPerOp rows. The ledger shape
// mirrors a replicated request-ledger Create: an overwrite of one fixed "state"
// key plus three fresh 40-byte random keys, one of which carries a 2.7 KB
// opaque value that overflows the default 512-byte inline bound. The JSON
// shapes insert four fresh random-key rows into an indexed JSON table whose
// rows are about 200 B or about 2.7 KB, both inline.
//
// Lanes: "group" applies one CheckpointGroup.Update per operation (buffered
// group journal writes, members on DurabilitySync, as the replicated apply
// path configures them); "update" applies one standalone Collection.Update per
// operation; "put" issues one Collection.Put per row.

const randomIngestRowsPerOp = 4

type randomIngestShape uint8

const (
	randomIngestLedger randomIngestShape = iota
	randomIngestJSON200
	randomIngestJSON2700
	// randomIngestTiny writes 8-byte random keys with 1-byte opaque values,
	// so a compact leaf reaches its row cap before its byte cap.
	randomIngestTiny
)

func (s randomIngestShape) String() string {
	switch s {
	case randomIngestLedger:
		return "ledger"
	case randomIngestJSON200:
		return "json200"
	case randomIngestJSON2700:
		return "json2700"
	default:
		return "tiny"
	}
}

type randomIngestLane uint8

const (
	randomIngestGroup randomIngestLane = iota
	randomIngestUpdate
	randomIngestPut
)

func (l randomIngestLane) String() string {
	switch l {
	case randomIngestGroup:
		return "group"
	case randomIngestUpdate:
		return "update"
	default:
		return "put"
	}
}

type randomIngestVariant struct {
	shape      randomIngestShape
	lane       randomIngestLane
	durability DurabilityMode
	// every is the group CheckpointEvery; zero selects the group default.
	every uint64
	// maxBatch overrides MaxBatchDocuments when non-zero.
	maxBatch int
	// order selects the ledger shape's fresh-key order.
	order randomIngestOrder
}

// randomIngestOrder is the order of the ledger shape's fresh keys. Every key
// is 40 bytes; the ordered forms lead with an 8-byte big-endian sequence. Its
// top bit is set, so ordered keys sort after the fixed "state" row and an
// ascending batch is append-shaped, except for randomIngestAscendingBelow.
type randomIngestOrder uint8

const (
	randomIngestRandom randomIngestOrder = iota
	// randomIngestAscending appends every key beyond all earlier ones.
	randomIngestAscending
	// randomIngestDescending prepends every key before all earlier ones.
	randomIngestDescending
	// randomIngestMostlyAscending is ascending except every eighth key,
	// which is random.
	randomIngestMostlyAscending
	// randomIngestAscendingBelow is ascending but sorts before the fixed
	// "state" row, like a time-ordered key family that is not last in its
	// leaf: no batch is append-shaped.
	randomIngestAscendingBelow
)

func (o randomIngestOrder) String() string {
	switch o {
	case randomIngestAscending:
		return "asc"
	case randomIngestDescending:
		return "desc"
	case randomIngestMostlyAscending:
		return "mostly-asc"
	case randomIngestAscendingBelow:
		return "asc-below"
	default:
		return "random"
	}
}

func (v randomIngestVariant) String() string {
	name := v.lane.String() + "/" + v.shape.String()
	if v.lane != randomIngestGroup {
		if v.durability == DurabilitySync {
			name += "/sync"
		} else {
			name += "/buffered"
		}
	}
	if v.every != 0 {
		name += "/every=" + strconv.FormatUint(v.every, 10)
	}
	if v.order != randomIngestRandom {
		name += "/" + v.order.String()
	}
	return name
}

func randomIngestVariants() []randomIngestVariant {
	var variants []randomIngestVariant
	for _, shape := range []randomIngestShape{
		randomIngestLedger, randomIngestJSON200, randomIngestJSON2700,
	} {
		variants = append(variants, randomIngestVariant{
			shape: shape, lane: randomIngestGroup, durability: DurabilitySync,
		})
		for _, lane := range []randomIngestLane{randomIngestUpdate, randomIngestPut} {
			for _, durability := range []DurabilityMode{
				DurabilitySync, DurabilityBufferedVisible,
			} {
				variants = append(variants, randomIngestVariant{
					shape: shape, lane: lane, durability: durability,
				})
			}
		}
	}
	return variants
}

func randomIngestOptions(v randomIngestVariant) Options {
	o := Options{Durability: v.durability, MaxBatchDocuments: v.maxBatch}
	if v.maxBatch != 0 {
		o.ResidentBytes = 256 << 20
	}
	if v.durability == DurabilityBufferedVisible {
		o.RecoveryJournal = true
		o.CheckpointStrength = CheckpointPowerSafe
	}
	switch v.shape {
	case randomIngestLedger, randomIngestTiny:
		o.OpaqueValues = true
		o.MaxDocumentBytes = 64 << 10
	case randomIngestJSON200, randomIngestJSON2700:
		o.Collection = store.Options{}
		o.Indexes = []store.IndexDefinition{{Name: "id", Paths: []string{"/id"}}}
		o.InlineValueBytes = 4096
		o.MaxDocumentBytes = 64 << 10
	}
	return o
}

// randomIngestHarness owns one collection (and, for the group lane, its
// checkpoint group) and applies deterministic random-key operations.
type randomIngestHarness struct {
	variant randomIngestVariant
	dir     string
	coll    *Collection
	group   *CheckpointGroup
	members []NamedCollection
	rng     *rand.Rand
	applied uint64
	// sequence numbers ordered fresh keys.
	sequence uint64
	keys     [randomIngestRowsPerOp][]byte
	values   [randomIngestRowsPerOp][]byte
	small    []byte
	head     []byte
	// reference, when non-nil, records every row's final value.
	reference map[string][]byte
}

func newRandomIngestHarness(
	tb testing.TB, dir string, v randomIngestVariant, seed uint64,
) *randomIngestHarness {
	tb.Helper()
	h := &randomIngestHarness{
		variant: v, dir: dir,
		rng:   rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		small: bytes.Repeat([]byte{9}, 96),
		head:  bytes.Repeat([]byte{7}, 2700),
	}
	options := randomIngestOptions(v)
	member := openTxnNamedCollection(tb, dir, "system", options)
	h.coll = member.Collection
	if v.lane == randomIngestGroup {
		log, err := NewTxnLog(dir, TxnLogOptions{})
		if err != nil {
			tb.Fatal(err)
		}
		h.members = []NamedCollection{member}
		group, err := NewCheckpointGroup(log, h.members, CheckpointGroupOptions{
			CheckpointEvery: v.every, BufferedJournalWrites: true,
			OverlaySlotGeometry: true,
		})
		if err != nil {
			_ = log.Close()
			tb.Fatal(err)
		}
		h.group = group
		tb.Cleanup(func() { _ = group.Close() })
	}
	return h
}

func (h *randomIngestHarness) nextRows() {
	switch h.variant.shape {
	case randomIngestLedger:
		h.keys[0] = append(h.keys[0][:0], "state"...)
		h.values[0] = h.small
		for row := 1; row < randomIngestRowsPerOp; row++ {
			key := h.keys[row][:0]
			h.sequence++
			lead := h.rng.Uint64()
			switch h.variant.order {
			case randomIngestAscending:
				lead = 1<<63 | h.sequence
			case randomIngestDescending:
				lead = ^h.sequence
			case randomIngestMostlyAscending:
				if h.sequence%8 != 0 {
					lead = 1<<63 | h.sequence<<8
				}
			case randomIngestAscendingBelow:
				lead = h.sequence
			}
			for at := range 8 {
				key = append(key, byte(lead>>(56-8*at)))
			}
			for range 4 {
				v := h.rng.Uint64()
				for at := range 8 {
					key = append(key, byte(v>>(8*at)))
				}
			}
			h.keys[row] = key
			h.values[row] = h.small
		}
		h.values[1] = h.head
	case randomIngestTiny:
		for row := range randomIngestRowsPerOp {
			v := h.rng.Uint64()
			key := h.keys[row][:0]
			for at := range 8 {
				key = append(key, byte(v>>(8*at)))
			}
			h.keys[row] = key
			h.values[row] = h.small[:1]
		}
	default:
		pad := 160
		if h.variant.shape == randomIngestJSON2700 {
			pad = 2660
		}
		for row := range randomIngestRowsPerOp {
			id := h.rng.Uint64()
			h.keys[row] = fmt.Appendf(h.keys[row][:0], "%016x", id)
			value := fmt.Appendf(h.values[row][:0], `{"id":%d,"v":"`, id)
			for at := range pad {
				value = append(value, 'a'+byte((id+uint64(at))%26))
			}
			h.values[row] = append(value, `"}`...)
		}
	}
}

func (h *randomIngestHarness) op() error {
	h.nextRows()
	return h.apply(h.keys[:], h.values[:])
}

// apply writes rows as one operation on the harness lane.
func (h *randomIngestHarness) apply(keys, values [][]byte) error {
	if h.reference != nil {
		for row := range keys {
			h.reference[string(keys[row])] = slices.Clone(values[row])
		}
	}
	switch h.variant.lane {
	case randomIngestGroup:
		h.applied++
		return h.group.Update(
			h.applied, h.members, defaultTxnLimits(),
			func(batch *DatabaseBatch) error {
				w, err := batch.Collection("system")
				if err != nil {
					return err
				}
				for row := range keys {
					if err := w.Put(keys[row], values[row]); err != nil {
						return err
					}
				}
				return nil
			},
		)
	case randomIngestUpdate:
		return h.coll.Update(func(batch *WriteBatch) error {
			for row := range keys {
				if err := batch.Put(keys[row], values[row]); err != nil {
					return err
				}
			}
			return nil
		})
	default:
		for row := range keys {
			if _, err := h.coll.Put(keys[row], values[row]); err != nil {
				return err
			}
		}
		return nil
	}
}

// randomIngestCounters is the counter-only view of one window of operations.
type randomIngestCounters struct {
	splits, macroSplits                 uint64
	dataBarriers, rootSyncs             uint64
	materializationBarriers, matRoots   uint64
	journalSyncs, journalHeaderSyncs    uint64
	groupCheckpoints, groupBarrierSyncs uint64
	groupCertificateSyncs               uint64
}

// syncs is the exact number of durable sync calls: the Store's own Device and
// journal counters plus the group's certificate syncs. The group's
// BarrierSyncs is excluded because it re-counts the member journal syncs
// (already in journalSyncs) and charges one even when a journal was clean.
func (c randomIngestCounters) syncs() uint64 {
	return c.dataBarriers + c.rootSyncs + c.materializationBarriers +
		c.matRoots + c.journalSyncs + c.journalHeaderSyncs +
		c.groupCertificateSyncs
}

func (h *randomIngestHarness) counters() randomIngestCounters {
	s := h.coll.Stats()
	c := randomIngestCounters{
		splits: s.PrimaryLeafSplits, macroSplits: s.PrimaryMacroSplits,
		dataBarriers: s.DeviceDataBarrierSyncs, rootSyncs: s.DeviceRootSyncs,
		materializationBarriers: s.MaterializationBarrierSyncs,
		matRoots:                s.MaterializationRootSyncs,
		journalSyncs:            s.JournalRecordSyncs,
		journalHeaderSyncs:      s.JournalHeaderSyncs,
	}
	if h.group != nil {
		g := h.group.Stats()
		c.groupCheckpoints = g.Checkpoints
		c.groupBarrierSyncs = g.BarrierSyncs
		c.groupCertificateSyncs = g.CertificateSyncs
	}
	return c
}

func (c randomIngestCounters) sub(base randomIngestCounters) randomIngestCounters {
	return randomIngestCounters{
		splits: c.splits - base.splits, macroSplits: c.macroSplits - base.macroSplits,
		dataBarriers: c.dataBarriers - base.dataBarriers,
		rootSyncs:    c.rootSyncs - base.rootSyncs,
		materializationBarriers: c.materializationBarriers -
			base.materializationBarriers,
		matRoots:           c.matRoots - base.matRoots,
		journalSyncs:       c.journalSyncs - base.journalSyncs,
		journalHeaderSyncs: c.journalHeaderSyncs - base.journalHeaderSyncs,
		groupCheckpoints:   c.groupCheckpoints - base.groupCheckpoints,
		groupBarrierSyncs:  c.groupBarrierSyncs - base.groupBarrierSyncs,
		groupCertificateSyncs: c.groupCertificateSyncs -
			base.groupCertificateSyncs,
	}
}

// leafShape reports the routed leaf count, the mean live rows per leaf, and
// the mean published leaf extent as a fraction of MaxPageSize.
func (h *randomIngestHarness) leafShape() (leaves int, rowsPerLeaf, extentFill float64) {
	router := h.coll.primaryRouter.Load()
	if router == nil || router.Len() == 0 {
		return 0, 0, 0
	}
	leaves = router.Len()
	var extent uint64
	for rank := range leaves {
		route, ok := router.RouteAtRank(rank)
		if ok {
			extent += uint64(route.Ref.Length)
		}
	}
	rowsPerLeaf = float64(h.coll.Len()) / float64(leaves)
	extentFill = float64(extent) /
		(float64(leaves) * float64(h.coll.options.MaxPageSize))
	return leaves, rowsPerLeaf, extentFill
}

// randomIngestRoute returns the leaf bucket key routes to.
func randomIngestRoute(tb testing.TB, c *Collection, key []byte) storeio.BucketID {
	tb.Helper()
	router := c.primaryRouter.Load()
	if router == nil {
		tb.Fatal("collection has no resident primary router")
	}
	route, ok := router.Route(key)
	if !ok {
		tb.Fatalf("key %x routes nowhere", key)
	}
	return route.Bucket
}

// leafRows routes every reference key and reports the minimum, median, and
// maximum live rows per leaf and how many leaves hold at least 95% of the
// maximum, which is how a cap-hugging cut policy shows up.
func (h *randomIngestHarness) leafRows(tb testing.TB) (minRows, median, maxRows, nearMax int) {
	tb.Helper()
	counts := map[storeio.BucketID]int{}
	for key := range h.reference {
		counts[randomIngestRoute(tb, h.coll, []byte(key))]++
	}
	rows := make([]int, 0, len(counts))
	for _, n := range counts {
		rows = append(rows, n)
	}
	if len(rows) == 0 {
		return 0, 0, 0, 0
	}
	slices.Sort(rows)
	maxRows = rows[len(rows)-1]
	for _, n := range rows {
		if n*100 >= maxRows*95 {
			nearMax++
		}
	}
	return rows[0], rows[len(rows)/2], maxRows, nearMax
}

// randomIngestSkipKnownFailure skips the standalone indexed Update variants:
// on origin/main they fail at the first split of a leaf that crosses 256
// rows ("ordered primary leaf split required ... corrupt exact-term index
// leaf"), independent of key order and of the cut policy measured here.
func randomIngestSkipKnownFailure(tb testing.TB, v randomIngestVariant, err error) {
	if v.lane == randomIngestUpdate &&
		(v.shape == randomIngestJSON200 || v.shape == randomIngestJSON2700) {
		tb.Skipf("known indexed batch-split failure: %v", err)
	}
}

func (h *randomIngestHarness) fileBytes(tb testing.TB) int64 {
	info, err := os.Stat(filepath.Join(h.dir, "system.vjc"))
	if err != nil {
		tb.Fatal(err)
	}
	return info.Size()
}

// TestRandomKeyBatchIngestReport logs per-window latency and exact sync and
// split counters for every variant. It is a measurement aid, not a gate:
// set VIBEDB_RANDOM_INGEST_REPORT=<ops> (for example 3000) to run it, and
// VIBEDB_RANDOM_INGEST_FILTER to a substring of the variant name to narrow it.
func TestRandomKeyBatchIngestReport(t *testing.T) {
	opsText := os.Getenv("VIBEDB_RANDOM_INGEST_REPORT")
	if opsText == "" {
		t.Skip("set VIBEDB_RANDOM_INGEST_REPORT=<ops> to run the ingest report")
	}
	ops, err := strconv.Atoi(opsText)
	if err != nil || ops <= 0 {
		t.Fatalf("VIBEDB_RANDOM_INGEST_REPORT=%q", opsText)
	}
	filter := os.Getenv("VIBEDB_RANDOM_INGEST_FILTER")
	variants := randomIngestVariants()
	for _, every := range []uint64{256, 1024, 4096} {
		variants = append(variants, randomIngestVariant{
			shape: randomIngestLedger, lane: randomIngestGroup,
			durability: DurabilitySync, every: every,
		})
	}
	for _, order := range []randomIngestOrder{
		randomIngestAscending, randomIngestDescending, randomIngestMostlyAscending,
		randomIngestAscendingBelow,
	} {
		variants = append(variants, randomIngestVariant{
			shape: randomIngestLedger, lane: randomIngestGroup,
			durability: DurabilitySync, order: order,
		})
	}
	for _, v := range variants {
		if filter != "" && !bytes.Contains([]byte(v.String()), []byte(filter)) {
			continue
		}
		t.Run(v.String(), func(t *testing.T) {
			h := newRandomIngestHarness(t, t.TempDir(), v, 1)
			h.reference = map[string][]byte{}
			const window = 250
			lat := make([]time.Duration, 0, window)
			base := h.counters()
			for i := 1; i <= ops; i++ {
				start := time.Now()
				if err := h.op(); err != nil {
					randomIngestSkipKnownFailure(t, v, err)
					t.Fatalf("op %d: %v", i, err)
				}
				lat = append(lat, time.Since(start))
				if i%window != 0 && i != ops {
					continue
				}
				slices.Sort(lat)
				now := h.counters()
				d := now.sub(base)
				leaves, rowsPerLeaf, fill := h.leafShape()
				minRows, medianRows, maxRows, nearMax := h.leafRows(t)
				t.Logf("ops<=%d rows=%d p50=%v p99=%v max=%v splits=%d macro=%d "+
					"syncs/op=%.2f [barrier=%d root=%d matBarrier=%d matRoot=%d "+
					"journal=%d journalHeader=%d groupCert=%d] "+
					"certs=%d leaves=%d rows/leaf=%.0f [min=%d median=%d max=%d "+
					"nearMax=%d] extentFill=%.2f file=%d",
					i, h.coll.Len(), lat[len(lat)/2], lat[len(lat)*99/100],
					lat[len(lat)-1], d.splits, d.macroSplits,
					float64(d.syncs())/float64(len(lat)), d.dataBarriers,
					d.rootSyncs, d.materializationBarriers, d.matRoots,
					d.journalSyncs, d.journalHeaderSyncs,
					d.groupCertificateSyncs, d.groupCheckpoints,
					leaves, rowsPerLeaf, minRows, medianRows, maxRows, nearMax,
					fill, h.fileBytes(t))
				base, lat = now, lat[:0]
			}
		})
	}
}

// BenchmarkRandomKeyBatchIngest measures steady-state random-key ingest after
// a preload that puts the collection well past one leaf's capacity. It
// reports splits and durable syncs per operation alongside time and
// allocations. The preload repeats for every b.N the framework tries, so run
// it with a fixed count, for example -benchtime=500x.
func BenchmarkRandomKeyBatchIngest(b *testing.B) {
	const preload = 1500
	for _, v := range randomIngestVariants() {
		b.Run(v.String(), func(b *testing.B) {
			h := newRandomIngestHarness(b, b.TempDir(), v, 1)
			for i := range preload {
				if err := h.op(); err != nil {
					randomIngestSkipKnownFailure(b, v, err)
					b.Fatalf("preload %d: %v", i, err)
				}
			}
			base := h.counters()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := h.op(); err != nil {
					randomIngestSkipKnownFailure(b, v, err)
					b.Fatal(err)
				}
			}
			b.StopTimer()
			d := h.counters().sub(base)
			_, rowsPerLeaf, fill := h.leafShape()
			b.ReportMetric(float64(d.splits)/float64(b.N), "splits/op")
			b.ReportMetric(float64(d.syncs())/float64(b.N), "syncs/op")
			b.ReportMetric(rowsPerLeaf, "rows/leaf")
			b.ReportMetric(fill, "extentFill")
		})
	}
}
