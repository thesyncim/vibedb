package gateway

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

const (
	defaultReplicatedParticipantMaxScanRows  = 100000
	defaultReplicatedParticipantMaxScanBytes = int64(shardservice.MaxReplicatedSQLResultBytes)
	replicatedParticipantTxnIDDomain         = "vibedb/interactive-rf3-txn-id\x00"
	replicatedParticipantReadValTxnIDDomain  = "vibedb/interactive-rf3-readval-id\x00"
	replicatedParticipantPinDomain           = "vibedb/interactive-rf3-pin\x00"
	replicatedParticipantRetryDomain         = "vibedb/interactive-rf3-retry\x00"
	maxRetainedResolvedTxns                  = 4096
	// Leave headroom below replication.MaxCommandBytes for command headers,
	// transaction control metadata, relation batch headers, and checksum.
	maxTargetBatchEstimatedBytes      = replication.MaxCommandBytes - (64 << 10)
	defaultParticipantMVCCRetention   = 5 * time.Minute
	defaultParticipantTxnReadMaxAge   = 5 * time.Minute
	participantKeyCompactMinSlots     = 4096
	participantTxnReadsCompactMinSize = 4096
	maxParticipantScanSQLCacheEntries = 1024
	txnReadLogLinearThreshold         = 16
	txnReadLogMaxPoolEntries          = 128
	txnReadLogMaxPoolKeyBytes         = 8 << 10
	txnReadLogMaxPoolIndex            = 64
)

// ReplicatedShardParticipantStoreOptions configures a live RF3 shardservice RPC
// ParticipantStore + SingleGroupCommitter + ParticipantKeyScanner backed by
// gateway.ReplicatedExecutor.
type ReplicatedShardParticipantStoreOptions struct {
	Catalog   *CatalogHolder
	Executor  *ReplicatedExecutor
	Refresh   RefreshFunc
	Authority serviceauthz.Authority
	// RecoveryAuthority reads transaction recovery records, which a resolve
	// of a paged target it did not stage needs. It must carry
	// CapabilityTransactionRecovery; when zero, Authority is used.
	RecoveryAuthority serviceauthz.Authority
	// ScratchDir holds the scratch files of streamed commits (os.TempDir
	// when empty). They are unlinked on creation.
	ScratchDir   string
	Tenant       []byte
	MaxScanRows  int
	MaxScanBytes int64
	// InstanceSalt deterministically binds coordinator TxnIDs to RF3 shard
	// transaction IDs across process restarts so crash recovery resolves the
	// exact staged intents left by a previous gateway incarnation. When zero,
	// a fresh cryptographically random salt is generated (ephemeral mode).
	InstanceSalt [16]byte
	// RecoveryInterval is the least time between two inline recovery
	// passes that intent conflicts trigger
	// (DefaultInteractiveRecoveryInterval when zero).
	RecoveryInterval time.Duration
	// Clock is the gateway's HLC. A reclaim floor that refuses one of the
	// store's creations is absorbed into it, so later transactions begin
	// above that floor. Nil skips the ratchet.
	Clock *hlc.Clock
}

type scanSQLSnapTable struct {
	index   bytemap.Table[uint32]
	queries []string
}

func appendScanSQLCacheKey(dst []byte, table, pkKey string) []byte {
	dst = append(dst[:0], table...)
	dst = append(dst, 0)
	return append(dst, pkKey...)
}

type replicatedParticipantTableInfo struct {
	profile  ReplicatedTableProfile
	spec     distribution.DistributionSpec
	manifest *distribution.Manifest
}

type participantGroupSlot struct {
	id    uint64
	group *replicatedParticipantGroup
}

type participantGroupTable struct {
	slots []participantGroupSlot
	all   []*replicatedParticipantGroup
}

func participantHashU64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (t *participantGroupTable) lookup(groupID uint64) *replicatedParticipantGroup {
	if t == nil || len(t.slots) == 0 {
		return nil
	}
	mask := uint64(len(t.slots) - 1)
	for at := participantHashU64(groupID) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.group == nil {
			return nil
		}
		if s.id == groupID {
			return s.group
		}
	}
}

func buildParticipantGroupTable(groups map[uint64]*replicatedParticipantGroup) *participantGroupTable {
	if len(groups) == 0 {
		return &participantGroupTable{}
	}
	size := 16
	for size < len(groups)*2 {
		size <<= 1
	}
	slots := make([]participantGroupSlot, size)
	all := make([]*replicatedParticipantGroup, 0, len(groups))
	mask := uint64(size - 1)
	for id, g := range groups {
		all = append(all, g)
		at := participantHashU64(id) & mask
		for slots[at].group != nil {
			at = (at + 1) & mask
		}
		slots[at] = participantGroupSlot{id: id, group: g}
	}
	return &participantGroupTable{slots: slots, all: all}
}

type participantRouteSlot struct {
	id   uint64
	slot uint32 // 1-based index into routes (0 = empty)
}

type participantRouteTable struct {
	slots  []participantRouteSlot
	routes []ReplicatedRoute
}

func (t *participantRouteTable) lookup(groupID uint64) (ReplicatedRoute, bool) {
	if len(t.slots) == 0 {
		return ReplicatedRoute{}, false
	}
	mask := uint64(len(t.slots) - 1)
	for at := participantHashU64(groupID) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.slot == 0 {
			return ReplicatedRoute{}, false
		}
		if s.id == groupID {
			return t.routes[s.slot-1], true
		}
	}
}

func (t *participantRouteTable) put(groupID uint64, route ReplicatedRoute) {
	mask := uint64(len(t.slots) - 1)
	for at := participantHashU64(groupID) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.slot == 0 {
			idx := uint32(len(t.routes))
			t.routes = append(t.routes, route)
			t.slots[at] = participantRouteSlot{id: groupID, slot: idx + 1}
			return
		}
		if s.id == groupID {
			t.routes[s.slot-1] = route
			return
		}
	}
}

func newParticipantRouteTable(hint int) participantRouteTable {
	if hint <= 0 {
		return participantRouteTable{}
	}
	size := 16
	for size < hint*2 {
		size <<= 1
	}
	return participantRouteTable{
		slots:  make([]participantRouteSlot, size),
		routes: make([]ReplicatedRoute, 0, hint),
	}
}

type resolvedTxnSlot struct {
	id    uint64
	state uint8 // 0=empty, 1=aborted, 2=committed
}

type resolvedTxnTable struct {
	slots []resolvedTxnSlot
	count int
}

func (t *resolvedTxnTable) get(id uint64) (commit bool, ok bool) {
	if len(t.slots) == 0 {
		return false, false
	}
	mask := uint64(len(t.slots) - 1)
	for at := participantHashU64(id) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.state == 0 {
			return false, false
		}
		if s.id == id {
			return s.state == 2, true
		}
	}
}

func (t *resolvedTxnTable) grow() {
	size := 16
	if len(t.slots) > 0 {
		size = len(t.slots) * 2
	}
	old := t.slots
	t.slots = make([]resolvedTxnSlot, size)
	mask := uint64(size - 1)
	for _, s := range old {
		if s.state == 0 {
			continue
		}
		at := participantHashU64(s.id) & mask
		for t.slots[at].state != 0 {
			at = (at + 1) & mask
		}
		t.slots[at] = s
	}
}

// set inserts or updates id, returning true if id was newly inserted.
func (t *resolvedTxnTable) set(id uint64, commit bool) bool {
	if len(t.slots) == 0 || (t.count+1)*4 > len(t.slots)*3 {
		t.grow()
	}
	state := uint8(1)
	if commit {
		state = 2
	}
	mask := uint64(len(t.slots) - 1)
	for at := participantHashU64(id) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.state == 0 {
			t.slots[at] = resolvedTxnSlot{id: id, state: state}
			t.count++
			return true
		}
		if s.id == id {
			t.slots[at].state = state
			return false
		}
	}
}

// delete removes id using backward-shift deletion so no tombstones accumulate.
func (t *resolvedTxnTable) delete(id uint64) {
	if t.count == 0 || len(t.slots) == 0 {
		return
	}
	mask := uint64(len(t.slots) - 1)
	at := participantHashU64(id) & mask
	for {
		s := t.slots[at]
		if s.state == 0 {
			return
		}
		if s.id == id {
			break
		}
		at = (at + 1) & mask
	}
	t.count--
	hole := at
	for {
		at = (at + 1) & mask
		s := t.slots[at]
		if s.state == 0 {
			t.slots[hole] = resolvedTxnSlot{}
			return
		}
		ideal := participantHashU64(s.id) & mask
		if (hole <= at && (ideal <= hole || ideal > at)) ||
			(hole > at && (ideal <= hole && ideal > at)) {
			t.slots[hole] = s
			hole = at
		}
	}
}

type replicatedParticipantCatalogIndex struct {
	generation uint64
	routes     participantRouteTable
	// groups maps a route's replica group identity back to its group key,
	// so a target's coordinator group names its anchor.
	groups       bytemap.Table[uint64]
	profileIndex bytemap.Table[uint32]
	profiles     []replicatedParticipantTableInfo
}

type replicatedPointBatchQuery struct {
	key        []byte
	table      string
	orderedKey []byte
}

type participantProposeHook func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte)

// ReplicatedShardParticipantStore implements distributedtxn.ParticipantStore,
// distributedtxn.SingleGroupCommitter, and distributedtxn.ParticipantKeyScanner
// over real RF3 shardservice RPCs via ReplicatedExecutor.
type ReplicatedShardParticipantStore struct {
	catalog       *CatalogHolder
	executor      *ReplicatedExecutor
	refresh       RefreshFunc
	authority     serviceauthz.Authority
	recovery      serviceauthz.Authority
	tenant        []byte
	maxScanRows   int
	maxScanBytes  int64
	instanceSalt  [16]byte
	scratchDir    string
	txnReadMaxAge time.Duration
	nowFn         func() time.Time
	clock         *hlc.Clock
	catalogIndex  atomic.Pointer[replicatedParticipantCatalogIndex]
	beforePropose atomic.Pointer[participantProposeHook]
	// scanHook, set by tests before the store is used, runs before a table
	// scan's shard request and again, with answered set, before its reply is
	// read.
	scanHook func(answered bool)
	// txnRecords publishes the anchor group of each interactive
	// transaction whose decision lives in a replicated record.
	txnRecords atomic.Pointer[ReplicatedDecisionStore]
	gcHorizon  atomic.Pointer[func(time.Duration) hlc.Timestamp]
	// recoveryInterval bounds how often intent conflicts run an inline
	// recovery pass (recoveryGate).
	recoveryInterval time.Duration
	recoveryGate     interactiveRecoveryGate
	// ownerBackoff spaces the targeted recoveries that intent conflicts
	// run for one owner while its record is live.
	ownerBackoff intentOwnerBackoff
	// anchorTouches paces the settling that rides on this gateway's own
	// record commands (settleOnAnchorTouch).
	anchorTouches anchorTouches

	mu             sync.Mutex
	groups         map[uint64]*replicatedParticipantGroup
	groupsSnap     atomic.Pointer[participantGroupTable]
	scanSQLIndex   bytemap.Table[uint32]
	scanSQLQueries []string
	scanSQLSnap    atomic.Pointer[scanSQLSnapTable]
}

type replicatedMVCCKeyState struct {
	history         historyNode
	chain           hlc.VersionChain[[]byte]
	latestCommitted hlc.Timestamp
	lastReadTS      hlc.Timestamp
	activeIntentTxn uint64
	activeIntentTS  hlc.Timestamp
	seeded          bool
	historyHeight   uint8 // zero when absent (including negative point lookups)
}

type replicatedPreImage struct {
	found bool
	value []byte
}

type replicatedPreImages struct {
	index  bytemap.Table[uint32]
	values []replicatedPreImage
}

func (p *replicatedPreImages) reserve(n int) {
	if n <= 0 {
		return
	}
	p.index.Reserve(n)
	p.values = slices.Grow(p.values, n)
}

func (p *replicatedPreImages) put(key []byte, img replicatedPreImage) {
	if idx, replaced := p.index.Put(key, uint32(len(p.values))); replaced {
		p.values[idx] = img
		p.index.Put(key, idx)
		return
	}
	p.values = append(p.values, img)
}

func (p *replicatedPreImages) get(key []byte) (replicatedPreImage, bool) {
	if p == nil || p.index.Len() == 0 {
		return replicatedPreImage{}, false
	}
	idx, ok := p.index.Get(key)
	if !ok {
		return replicatedPreImage{}, false
	}
	return p.values[idx], true
}

func (p *replicatedPreImages) getString(key string) (replicatedPreImage, bool) {
	if p == nil || p.index.Len() == 0 {
		return replicatedPreImage{}, false
	}
	idx, ok := p.index.GetString(key)
	if !ok {
		return replicatedPreImage{}, false
	}
	return p.values[idx], true
}

type replicatedStagedTxn struct {
	prepareTS hlc.Timestamp
	txnID     uint64
	commitTS  hlc.Timestamp
	stagedRPC bool
	// paged marks a target staged over several commands; its release and
	// abort run page by page from the durable counters.
	paged    bool
	progress pagedTargetProgress
	// streamed marks a paged target staged from a write set the store never
	// held: it has no intents or pre-images, and its commit raises
	// the group's commit floor instead of publishing keys.
	streamed  bool
	intents   []distributedtxn.WriteIntent
	preImages *replicatedPreImages
}

type replicatedParticipantGroup struct {
	historyRoot       uint32
	scratchDir        string
	mu                sync.RWMutex
	keyIdx            bytemap.Table[uint32]
	keyStates         []replicatedMVCCKeyState
	freeKeySlots      []uint32
	keyIdxHighWater   int
	stagedTxns        map[uint64]*replicatedStagedTxn
	txnReads          txnReadTable
	txnReadsHighWater int
	resolvedTxns      resolvedTxnTable
	// commitFloor bounds what this gateway no longer tracks per key: a
	// commit at or below it may have changed any key of the group. A
	// streamed target's commit raises it; snapshots older than it restart
	// instead of reading history the group did not keep.
	commitFloor   hlc.Timestamp
	resolvedRing  [maxRetainedResolvedTxns]uint64
	resolvedHead  int
	resolvedCount int
	gcCounter     uint64
	// gcCutoff is the coordinator's GC horizon as of this group's last
	// amortized pass: every commit prunes the written key's chain below
	// it, so a hot key's history stays short with no ticker. It only
	// trails the true horizon, which is safe.
	gcCutoff hlc.Timestamp
}

// pruneChainLocked drops the versions of ks no active transaction can
// read: those older than the newest one at or below gcCutoff.
// NewReplicatedShardParticipantStore constructs a live RF3 shardservice RPC
// participant store for distributedtxn.InteractiveCoordinator.
func NewReplicatedShardParticipantStore(opts ReplicatedShardParticipantStoreOptions) (*ReplicatedShardParticipantStore, error) {
	if opts.Catalog == nil || opts.Executor == nil {
		return nil, distributedtxn.ErrInvalidConfig
	}
	tenant := bytes.Clone(opts.Tenant)
	if len(tenant) == 0 {
		tenant = []byte("default")
	}
	maxScanRows := opts.MaxScanRows
	if maxScanRows <= 0 {
		maxScanRows = defaultReplicatedParticipantMaxScanRows
	}
	maxScanBytes := opts.MaxScanBytes
	if maxScanBytes <= 0 {
		maxScanBytes = defaultReplicatedParticipantMaxScanBytes
	}
	salt := opts.InstanceSalt
	if salt == ([16]byte{}) {
		if _, err := rand.Read(salt[:]); err != nil {
			return nil, fmt.Errorf("gateway: generate participant salt: %w", err)
		}
	}
	return &ReplicatedShardParticipantStore{
		catalog:          opts.Catalog,
		executor:         opts.Executor,
		refresh:          opts.Refresh,
		authority:        opts.Authority,
		recovery:         cmp.Or(opts.RecoveryAuthority, opts.Authority),
		tenant:           tenant,
		maxScanRows:      maxScanRows,
		maxScanBytes:     maxScanBytes,
		instanceSalt:     salt,
		scratchDir:       opts.ScratchDir,
		clock:            opts.Clock,
		recoveryInterval: cmp.Or(max(opts.RecoveryInterval, 0), DefaultInteractiveRecoveryInterval),
		groups:           make(map[uint64]*replicatedParticipantGroup),
	}, nil
}

func (s *ReplicatedShardParticipantStore) getGroup(groupID uint64) *replicatedParticipantGroup {
	return s.groupsSnap.Load().lookup(groupID)
}

func (s *ReplicatedShardParticipantStore) getOrCreateGroup(groupID uint64) *replicatedParticipantGroup {
	if g := s.getGroup(groupID); g != nil {
		return g
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.groups == nil {
		s.groups = make(map[uint64]*replicatedParticipantGroup)
	}
	if g := s.groups[groupID]; g != nil {
		return g
	}
	g := &replicatedParticipantGroup{
		scratchDir: s.scratchDir,
		stagedTxns: make(map[uint64]*replicatedStagedTxn),
	}
	s.groups[groupID] = g
	s.groupsSnap.Store(buildParticipantGroupTable(s.groups))
	return g
}

// txnCreationBegin is the creation begin an interactive transaction's
// creating commands carry. A transaction with a replicated record uses the
// record's begin, which every creation follows and every cold fence reads
// after the decision; it starts at the provisional commit timestamp and
// rises only by raiseTxnCreationBegin. Any other transaction (a single-group
// commit, which writes no record) uses its commit timestamp's wall, which
// its local fence also uses. Both are taken at commit, not at the read
// timestamp, so a transaction that ran for a long time before committing is
// not refused for its age by a group's reclaim floor.
func (s *ReplicatedShardParticipantStore) txnCreationBegin(id distributedtxn.ID, commitTS hlc.Timestamp) int64 {
	if records := s.txnRecords.Load(); records != nil {
		if begin, ok := records.beginWallFor(id); ok {
			return begin
		}
	}
	return max(commitTS.WallTime, 0)
}

// observeReclaimFloor absorbs a reclaim floor that refused one of this
// store's creations into the gateway clock, so transactions this gateway
// begins later start above it, and returns a begin wall at or above it.
func (s *ReplicatedShardParticipantStore) observeReclaimFloor(floor int64) int64 {
	now := s.nowNano()
	if s.clock != nil {
		now = max(now, s.clock.Absorb(hlc.Timestamp{WallTime: floor}).WallTime)
	}
	return max(now, floor)
}

// raiseTxnCreationBegin handles a creation of transaction id that a reclaim
// floor refused. It ratchets the clock and, when the transaction holds a
// staging record here, raises the record's begin past the floor and reports
// true: the creation is reissued with txnCreationBegin. It reports false
// when the transaction has no record (the caller retries at a later commit
// timestamp) and an error when the record has left staging.
func (s *ReplicatedShardParticipantStore) raiseTxnCreationBegin(
	ctx context.Context,
	id distributedtxn.ID,
	floor int64,
) (bool, error) {
	now := s.observeReclaimFloor(floor)
	records := s.txnRecords.Load()
	if records == nil {
		return false, nil
	}
	if _, ok := records.beginWallFor(id); !ok {
		return false, nil
	}
	if _, err := records.raiseBegin(ctx, id, floor, now); err != nil {
		return false, err
	}
	return true, nil
}

func (s *ReplicatedShardParticipantStore) nowNano() int64 {
	if s != nil && s.nowFn != nil {
		return s.nowFn().UnixNano()
	}
	return time.Now().UnixNano()
}

func (s *ReplicatedShardParticipantStore) effectiveTxnReadMaxAge() time.Duration {
	if s != nil && s.txnReadMaxAge > 0 {
		return s.txnReadMaxAge
	}
	return defaultParticipantTxnReadMaxAge
}

func (s *ReplicatedShardParticipantStore) cachedScanSQL(table string, pkCols []string) string {
	pkKey := ""
	if len(pkCols) == 1 {
		pkKey = pkCols[0]
	} else {
		pkKey = strings.Join(pkCols, "\x00")
	}
	var keyBuf [128]byte
	ck := appendScanSQLCacheKey(keyBuf[:0], table, pkKey)
	if snap := s.scanSQLSnap.Load(); snap != nil {
		if idx, ok := snap.index.Get(ck); ok {
			return snap.queries[idx]
		}
	}
	var q string
	if len(pkCols) == 1 {
		q = "SELECT " + pkCols[0] + " FROM " + table
	} else {
		var sb strings.Builder
		sb.WriteString("SELECT ")
		for i, col := range pkCols {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(quoteSQLIdentifier(col))
		}
		sb.WriteString(" FROM ")
		sb.WriteString(quoteSQLIdentifier(table))
		q = sb.String()
	}
	s.mu.Lock()
	if idx, ok := s.scanSQLIndex.Get(ck); ok {
		existing := s.scanSQLQueries[idx]
		s.mu.Unlock()
		return existing
	}
	if len(s.scanSQLQueries) >= maxParticipantScanSQLCacheEntries {
		// Reallocate on overflow so dropped/split tables never retain unbounded
		// SQL strings or oversized table arrays.
		s.scanSQLIndex.Reset()
		s.scanSQLQueries = nil
	}
	idx := uint32(len(s.scanSQLQueries))
	s.scanSQLQueries = append(s.scanSQLQueries, q)
	s.scanSQLIndex.Put(ck, idx)
	snap := &scanSQLSnapTable{
		queries: slices.Clone(s.scanSQLQueries),
	}
	snap.index.Reserve(s.scanSQLIndex.Len())
	s.scanSQLIndex.Iterate(func(k []byte, v uint32) bool {
		snap.index.Put(k, v)
		return true
	})
	s.scanSQLSnap.Store(snap)
	s.mu.Unlock()
	return q
}

// PendingIntentCount returns the number of locally tracked unresolved write
// intents on groupID.
func (s *ReplicatedShardParticipantStore) PendingIntentCount(groupID uint64) int {
	g := s.getGroup(groupID)
	if g == nil {
		return 0
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	total := 0
	for _, st := range g.stagedTxns {
		total += len(st.intents)
	}
	return total
}

func (s *ReplicatedShardParticipantStore) withAuthority(ctx context.Context) (context.Context, error) {
	if ctx == nil {
		return nil, ErrReplicatedUnauthorized
	}
	if _, ok := serviceauthz.FromContext(ctx); ok {
		return ctx, nil
	}
	if s.authority != (serviceauthz.Authority{}) {
		return serviceauthz.WithAuthority(ctx, s.authority)
	}
	return ctx, nil
}

func (s *ReplicatedShardParticipantStore) deriveTxnID(txnID uint64) distributedtxn.ID {
	return s.deriveDomainTxnID(replicatedParticipantTxnIDDomain, txnID)
}

func (s *ReplicatedShardParticipantStore) deriveReadValidateTxnID(txnID uint64) distributedtxn.ID {
	return s.deriveDomainTxnID(replicatedParticipantReadValTxnIDDomain, txnID)
}

func (s *ReplicatedShardParticipantStore) deriveDomainTxnID(domain string, txnID uint64) distributedtxn.ID {
	var stackBuf [64]byte
	var buf []byte
	if need := len(domain) + 16 + 8; need <= len(stackBuf) {
		buf = stackBuf[:need]
	} else {
		buf = make([]byte, need)
	}
	off := copy(buf, domain)
	off += copy(buf[off:], s.instanceSalt[:])
	binary.LittleEndian.PutUint64(buf[off:], txnID)
	sum := sha256.Sum256(buf)
	var id distributedtxn.ID
	copy(id[:], sum[:])
	if id.IsZero() {
		id[0] = 1
	}
	return id
}

// SetGCHorizon gives the store the coordinator's MVCC GC horizon, which
// must not settle or call back into the store: the store calls it with a
// group lock held, from the write path, every 1024 operations of a group.
// That amortized pass is the store's only version GC; there is no ticker.
func (s *ReplicatedShardParticipantStore) SetGCHorizon(horizon func(retention time.Duration) hlc.Timestamp) {
	if horizon == nil {
		s.gcHorizon.Store(nil)
		return
	}
	s.gcHorizon.Store(&horizon)
}

func (s *ReplicatedShardParticipantStore) setTxnRecords(records *ReplicatedDecisionStore) {
	s.txnRecords.Store(records)
}

// RenewTxnRecordIfDue renews the lease of transaction id's interactive
// record inline when a third of the lease has passed since its last
// renewal. Staging paths call it on every command they send, so a long
// phase 1 keeps its lease from its own traffic, with no timer. It is a map
// probe and a clock read when nothing is due.
func (s *ReplicatedShardParticipantStore) RenewTxnRecordIfDue(ctx context.Context, id distributedtxn.ID) {
	if records := s.txnRecords.Load(); records != nil {
		records.renewIfDue(ctx, id)
	}
}

// targetCoordinator returns the route a target of transaction id names as
// its coordinator: the anchor group holding its interactive record, or the
// target's own group when the decision is not replicated (single-group and
// fast paths).
func (s *ReplicatedShardParticipantStore) targetCoordinator(
	snap *Snapshot,
	id distributedtxn.ID,
	route ReplicatedRoute,
	groupID uint64,
) (ReplicatedRoute, error) {
	records := s.txnRecords.Load()
	if records == nil {
		return route, nil
	}
	anchor, ok := records.anchorFor(id)
	if !ok || anchor == groupID {
		return route, nil
	}
	return s.resolveRoute(snap, anchor)
}

func (s *ReplicatedShardParticipantStore) setBeforeProposeHook(hook participantProposeHook) {
	if hook == nil {
		s.beforePropose.Store(nil)
		return
	}
	s.beforePropose.Store(&hook)
}

func (s *ReplicatedShardParticipantStore) invokeBeforePropose(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
	if hook := s.beforePropose.Load(); hook != nil && *hook != nil {
		(*hook)(op, groupID, cmd)
	}
}

func (s *ReplicatedShardParticipantStore) deriveExecutionPinDigest(id distributedtxn.ID) distributedtxn.Digest {
	var buf [len(replicatedParticipantPinDomain) + len(distributedtxn.ID{})]byte
	off := copy(buf[:], replicatedParticipantPinDomain)
	copy(buf[off:], id[:])
	sum := sha256.Sum256(buf[:])
	if sum == ([sha256.Size]byte{}) {
		sum[0] = 1
	}
	return distributedtxn.Digest(sum)
}

func (s *ReplicatedShardParticipantStore) deriveRetryHome(id distributedtxn.ID, op distributedtxn.ReplicatedOperation) replication.RetryHome {
	var buf [len(replicatedParticipantRetryDomain) + len(distributedtxn.ID{}) + 1]byte
	off := copy(buf[:], replicatedParticipantRetryDomain)
	off += copy(buf[off:], id[:])
	buf[off] = byte(op)
	sum := sha256.Sum256(buf[:])
	var home replication.RetryHome
	copy(home[:], sum[:len(home)])
	return home
}

func (s *ReplicatedShardParticipantStore) catalogIndexFor(snap *Snapshot) *replicatedParticipantCatalogIndex {
	if snap == nil {
		return nil
	}
	gen := snap.Generation()
	if cur := s.catalogIndex.Load(); cur != nil && cur.generation == gen {
		return cur
	}
	count := snap.ReplicatedRouteCount()
	routes := newParticipantRouteTable(count)
	var groups bytemap.Table[uint64]
	groups.Reserve(count)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	for i := 0; i < count; i++ {
		route, ok := snap.ReplicatedRouteAt(i, replicas[:0])
		if !ok {
			continue
		}
		route.Replicas = slices.Clone(route.Replicas)
		key := DistributedShardGroupID(route.Distribution, route.Shard)
		routes.put(key, route)
		groups.Put(route.Group.GroupID[:], key)
	}
	rawProfiles := snap.replicatedTableProfiles()
	var profileIndex bytemap.Table[uint32]
	profileIndex.Reserve(len(rawProfiles))
	profiles := make([]replicatedParticipantTableInfo, 0, len(rawProfiles))
	for _, profile := range rawProfiles {
		if _, spec, manifest, ok := snap.plannerTableFor(profile.Table); ok && manifest != nil {
			profileIndex.PutString(profile.Table, uint32(len(profiles)))
			profiles = append(profiles, replicatedParticipantTableInfo{
				profile:  profile,
				spec:     spec,
				manifest: manifest,
			})
		}
	}
	next := &replicatedParticipantCatalogIndex{
		generation:   gen,
		routes:       routes,
		groups:       groups,
		profileIndex: profileIndex,
		profiles:     profiles,
	}
	s.catalogIndex.Store(next)
	return next
}

func (s *ReplicatedShardParticipantStore) resolveRoute(snap *Snapshot, groupID uint64) (ReplicatedRoute, error) {
	if snap == nil {
		return ReplicatedRoute{}, ErrNoCatalog
	}
	if idx := s.catalogIndexFor(snap); idx != nil {
		if route, ok := idx.routes.lookup(groupID); ok {
			return route, nil
		}
	}
	return ReplicatedRoute{}, fmt.Errorf("%w: group %d not found in catalog", ErrReplicatedRoute, groupID)
}

func (s *ReplicatedShardParticipantStore) resolveTableProfile(snap *Snapshot, table string) (ReplicatedTableProfile, distribution.DistributionSpec, *distribution.Manifest, error) {
	if snap == nil {
		return ReplicatedTableProfile{}, distribution.DistributionSpec{}, nil, ErrNoCatalog
	}
	if idx := s.catalogIndexFor(snap); idx != nil {
		if slot, ok := idx.profileIndex.GetString(table); ok {
			info := idx.profiles[slot]
			return info.profile, info.spec, info.manifest, nil
		}
	}
	return ReplicatedTableProfile{}, distribution.DistributionSpec{}, nil, fmt.Errorf("%w: table %q has no replicated profile", ErrReplicatedTableRoute, table)
}

func (s *ReplicatedShardParticipantStore) maybeRefresh(ctx context.Context, staleSnap *Snapshot, err error) (*Snapshot, bool) {
	if s.refresh == nil || staleSnap == nil || !isStaleReplicatedFenceError(err) {
		return nil, false
	}
	next, refreshErr := s.refresh(ctx, staleSnap.Generation())
	if refreshErr != nil || next == nil || next.Generation() <= staleSnap.Generation() {
		return nil, false
	}
	return next, true
}

func isStaleReplicatedFenceError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrStaleGeneration) || errors.Is(err, raftservice.ErrServingFence) {
		return true
	}
	var refusal *ReplicatedRefusalError
	if errors.As(err, &refusal) {
		return refusal.Code == shardservice.ReplicatedRefusalStaleFence
	}
	return false
}

// isReplicatedResourceRefusal reports a state-free memory, disk or frame
// budget refusal. The shard refused the command before admission, so a
// one-phase commit it carried definitely did not commit.
func isReplicatedResourceRefusal(err error) bool {
	var refusal *ReplicatedRefusalError
	return errors.As(err, &refusal) && refusal.Code.ResourcePressure()
}

func isReplicatedWriteConflictRefusal(err error) bool {
	var refusal *ReplicatedRefusalError
	if !errors.As(err, &refusal) {
		return false
	}
	return refusal.Code == shardservice.ReplicatedRefusalDeterministic &&
		(refusal.Outcome.Code == raftserve.OutcomeCompletionNotFound ||
			refusal.Outcome.Code == raftserve.OutcomeRequestConflict)
}

// GC prunes MVCC version history older than safeTS across all tracked shard
// groups and evicts idle key entries that have no active intent and no
// remaining version history.
func (s *ReplicatedShardParticipantStore) GC(safeTS hlc.Timestamp) int {
	if safeTS.IsEmpty() {
		return 0
	}
	snap := s.groupsSnap.Load()
	if snap == nil || len(snap.all) == 0 {
		return 0
	}

	pruned := 0
	txnReadCutoff := s.nowNano() - s.effectiveTxnReadMaxAge().Nanoseconds()
	for _, g := range snap.all {
		g.mu.Lock()
		g.keyIdx.Iterate(func(k []byte, idx uint32) bool {
			ks := &g.keyStates[idx]
			pruned += ks.chain.GC(safeTS)
			// The authoritative committed value resides on the RF3 shard; once
			// safeTS has passed latestCommitted and no active intent remains,
			// the chain holds at most a single redundant anchor and the entry
			// can be evicted completely so bursts never leak memory.
			if ks.activeIntentTxn == 0 && ks.chain.Len() <= 1 &&
				(ks.latestCommitted.IsEmpty() || !safeTS.Less(ks.latestCommitted)) {
				g.deleteKeyLocked(k, idx)
				if g.keyIdx.Len() == 0 {
					return false
				}
			}
			return true
		})
		g.sweepStaleTxnReadsLocked(txnReadCutoff)
		g.maybeCompactKeyStatesLocked()
		g.mu.Unlock()
	}
	return pruned
}

// InvalidateTable drops idle cached MVCC entries for table across all tracked
// shard groups so subsequent distributed reads observe external auto-commit
// writes (such as ON CONFLICT DO UPDATE) directly from the RF3 shards.
func (s *ReplicatedShardParticipantStore) InvalidateTable(table string) {
	if table == "" {
		return
	}
	prefix := EncodeDistributedTablePrefix(table)
	gidxPrefix := EncodeDistributedGlobalIndexTablePrefix(table)
	snap := s.groupsSnap.Load()
	if snap == nil || len(snap.all) == 0 {
		return
	}

	for _, g := range snap.all {
		g.mu.Lock()
		g.keyIdx.Iterate(func(k []byte, idx uint32) bool {
			ks := &g.keyStates[idx]
			if ks.activeIntentTxn == 0 && (bytes.HasPrefix(k, prefix) || bytes.HasPrefix(k, gidxPrefix)) {
				g.deleteKeyLocked(k, idx)
				if g.keyIdx.Len() == 0 {
					return false
				}
			}
			return true
		})
		g.maybeCompactKeyStatesLocked()
		g.mu.Unlock()
	}
}

func (s *ReplicatedShardParticipantStore) recordResolvedLocked(g *replicatedParticipantGroup, txnID uint64, commit bool) {
	if _, exists := g.resolvedTxns.get(txnID); !exists {
		if g.resolvedCount >= maxRetainedResolvedTxns {
			evict := g.resolvedRing[g.resolvedHead]
			g.resolvedTxns.delete(evict)
			g.resolvedRing[g.resolvedHead] = txnID
			g.resolvedHead = (g.resolvedHead + 1) % maxRetainedResolvedTxns
		} else {
			tail := (g.resolvedHead + g.resolvedCount) % maxRetainedResolvedTxns
			g.resolvedRing[tail] = txnID
			g.resolvedCount++
		}
	}
	g.resolvedTxns.set(txnID, commit)
	s.maybeAmortizedGCLocked(g)
}

// maybeAmortizedGCLocked performs bounded amortized MVCC pruning, key-slab
// compaction, and stale orphaned txnReads sweeping across read/1PC/2PC paths
// without requiring a dedicated background goroutine.
func (s *ReplicatedShardParticipantStore) maybeAmortizedGCLocked(g *replicatedParticipantGroup) {
	g.gcCounter++
	if g.gcCounter&1023 != 0 {
		return
	}
	if horizon := s.gcHorizon.Load(); horizon != nil {
		g.gcCutoff = (*horizon)(0)
	}
	needKeyGC := g.keyIdx.Len() > participantKeyCompactMinSlots || cap(g.keyStates) > participantKeyCompactMinSlots
	needTxnReadGC := g.txnReads.len() > 0
	if !needKeyGC && !needTxnReadGC {
		return
	}
	nowNano := s.nowNano()
	cutoff := hlc.Timestamp{WallTime: nowNano - defaultParticipantMVCCRetention.Nanoseconds()}
	if horizon := s.gcHorizon.Load(); horizon != nil && needKeyGC {
		// History an active transaction may still read stays: the
		// coordinator's horizon is at or below every active ReadTS, and
		// empty while one has none yet.
		cutoff = (*horizon)(defaultParticipantMVCCRetention)
		needKeyGC = !cutoff.IsEmpty()
	}
	if needKeyGC {
		g.keyIdx.Iterate(func(k []byte, idx uint32) bool {
			ks := &g.keyStates[idx]
			ks.chain.GC(cutoff)
			if ks.activeIntentTxn == 0 && ks.chain.Len() <= 1 &&
				ks.latestCommitted.Less(cutoff) && ks.lastReadTS.Less(cutoff) {
				g.deleteKeyLocked(k, idx)
				if g.keyIdx.Len() == 0 {
					return false
				}
			}
			return true
		})
		g.maybeCompactKeyStatesLocked()
	}
	if needTxnReadGC {
		g.sweepStaleTxnReadsLocked(nowNano - s.effectiveTxnReadMaxAge().Nanoseconds())
	}
}

// CleanupTxn releases any retained per-transaction SSI read-tracking state for
// txnID across all tracked shard groups. It is invoked when a transaction
// finishes without calling ResolveIntent or CommitSingleGroup (for example on
// read-only commit, rollback, or coordinator expiration reaping).
func (s *ReplicatedShardParticipantStore) CleanupTxn(txnID uint64) {
	if s == nil || txnID == 0 {
		return
	}
	snap := s.groupsSnap.Load()
	if snap == nil || len(snap.all) == 0 {
		return
	}

	for _, g := range snap.all {
		g.mu.Lock()
		g.clearTxnReadsLocked(txnID)
		s.maybeAmortizedGCLocked(g)
		g.mu.Unlock()
	}
}

// Ensure interface conformance at compile time.
var (
	_ distributedtxn.ParticipantStore       = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.SingleGroupCommitter   = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.ParticipantKeyPager    = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.ParticipantBatchReader = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.ParticipantTxnCleaner  = (*ReplicatedShardParticipantStore)(nil)
)
