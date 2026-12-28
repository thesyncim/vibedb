package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

const (
	maxClusterSequences    = 4096
	sequenceStorePrefix    = "\x00sequence/"
	sequenceDirectoryName  = "\x00sequence-directory"
	maxSequenceDirectoryOp = 64
)

var errSequenceCatalogRequired error = sqlStateError{"0A000", "sequences need a replicated catalog, which this gateway does not have"}

type clusterSequenceSnap struct {
	index bytemap.Table[uint32]
	seqs  []*sequence.Sequence
}

// clusterSequences finds the cluster's sequences. Each is one record of the
// replicated catalog, and a reservation replaces the exact record it was
// computed from, so gateways never hand out the same value and no gateway
// has to survive. A gateway without a replicated catalog has none.
type clusterSequences struct {
	catalog   DistributedProcedureStore
	liveSnap  atomic.Pointer[clusterSequenceSnap]
	mu        sync.Mutex
	liveIndex bytemap.Table[uint32]
	liveNames []string
	liveSeqs  []*sequence.Sequence
}

func newClusterSequences(catalog DistributedProcedureStore) *clusterSequences {
	return &clusterSequences{catalog: catalog}
}

func (c *clusterSequences) publishLiveLocked() {
	if len(c.liveSeqs) == 0 {
		c.liveSnap.Store(nil)
		return
	}
	snap := &clusterSequenceSnap{
		seqs: make([]*sequence.Sequence, 0, len(c.liveSeqs)),
	}
	snap.index.Reserve(len(c.liveSeqs))
	for i, seq := range c.liveSeqs {
		if seq == nil {
			continue
		}
		snap.index.PutString(c.liveNames[i], uint32(len(snap.seqs)))
		snap.seqs = append(snap.seqs, seq)
	}
	if len(snap.seqs) == 0 {
		c.liveSnap.Store(nil)
		return
	}
	c.liveSnap.Store(snap)
}

func (b *PostgreSQLBackend) clusterSequences() *clusterSequences {
	b.sequencesOnce.Do(func() {
		b.sequences = newClusterSequences(b.ProcedureStore)
		if b.Executor != nil {
			b.Executor.clusterIDGen().BindSequences(b.sequences)
		}
	})
	return b.sequences
}

// Ahead is 1: values other gateways draw later must be higher unless the
// sequence declares a CACHE.
func (c *clusterSequences) Ahead() int64 { return 1 }

// Swap implements [sequence.Store] in one round trip when no other gateway
// has changed the sequence since.
func (c *clusterSequences) Swap(ctx context.Context, name string, prior, next sequence.State) (sequence.State, bool, bool, error) {
	// Two writers that compute the same position still write different
	// records, so only one of them can be told that its write applied.
	next.Version = sequence.NewID()
	key := sequenceStorePrefix + name
	applied, err := c.catalog.SwapProcedure(ctx, key, encodeSequence(prior), encodeSequence(next))
	if err != nil || applied {
		return next, applied, true, err
	}
	stored, _, err := c.load(ctx, name)
	if err != nil {
		return stored, false, true, err
	}
	if stored.ID == 0 {
		c.forget(name)
		return stored, false, false, nil
	}
	return stored, false, true, nil
}

// load returns the stored state, which has no ID when there is none, and
// the bytes the next write must replace.
func (c *clusterSequences) load(ctx context.Context, name string) (sequence.State, []byte, error) {
	if c.catalog == nil {
		return sequence.State{}, nil, errSequenceCatalogRequired
	}
	raw, err := c.catalog.LoadProcedure(ctx, sequenceStorePrefix+name)
	if err != nil || raw == nil {
		return sequence.State{}, nil, err
	}
	state, err := decodeSequence(name, raw)
	return state, raw, err
}

// find returns the sequence name, or nil if there is none. Only a name this
// gateway has not used costs a read.
func (c *clusterSequences) find(ctx context.Context, name string) (*sequence.Sequence, error) {
	var seq *sequence.Sequence
	if snap := c.liveSnap.Load(); snap != nil {
		if idx, ok := snap.index.GetString(name); ok {
			seq = snap.seqs[idx]
		}
	}
	if seq != nil || c.catalog == nil {
		return seq, nil
	}
	state, _, err := c.load(ctx, name)
	if err != nil || state.ID == 0 {
		return nil, err
	}
	return c.adopt(name, state), nil
}

func (c *clusterSequences) adopt(name string, state sequence.State) *sequence.Sequence {
	c.mu.Lock()
	defer c.mu.Unlock()
	if idx, ok := c.liveIndex.GetString(name); ok {
		if seq := c.liveSeqs[idx]; seq != nil && seq.Is(state.ID) {
			return seq
		}
		seq := sequence.New(name, state, c)
		c.liveSeqs[idx] = seq
		c.publishLiveLocked()
		return seq
	}
	seq := sequence.New(name, state, c)
	idx := uint32(len(c.liveSeqs))
	c.liveNames = append(c.liveNames, name)
	c.liveSeqs = append(c.liveSeqs, seq)
	c.liveIndex.PutString(name, idx)
	c.publishLiveLocked()
	return seq
}

func (c *clusterSequences) removeLiveLocked(name string) *sequence.Sequence {
	idx, ok := c.liveIndex.DeleteString(name)
	if !ok {
		return nil
	}
	removed := c.liveSeqs[idx]
	last := len(c.liveSeqs) - 1
	if int(idx) < last {
		lastName := c.liveNames[last]
		c.liveNames[idx] = lastName
		c.liveSeqs[idx] = c.liveSeqs[last]
		c.liveIndex.PutString(lastName, idx)
	}
	c.liveNames[last] = ""
	c.liveSeqs[last] = nil
	c.liveNames = c.liveNames[:last]
	c.liveSeqs = c.liveSeqs[:last]
	c.publishLiveLocked()
	return removed
}

func (c *clusterSequences) forget(name string) {
	c.mu.Lock()
	c.removeLiveLocked(name)
	c.mu.Unlock()
}

// exists is find for callers that only avoid name clashes.
func (c *clusterSequences) exists(ctx context.Context, name string) bool {
	seq, _ := c.find(ctx, name)
	return seq != nil
}

// create stores a new sequence. over is the ID of a sequence that it may
// replace, or 0. taken reports another sequence of that name.
func (c *clusterSequences) create(ctx context.Context, name string, state sequence.State, over uint64) (taken bool, err error) {
	for range maxSequenceDirectoryOp {
		stored, old, err := c.load(ctx, name)
		if err != nil {
			return false, err
		}
		if stored.ID != 0 && stored.ID != over {
			c.adopt(name, stored)
			// Its creator may have stopped before listing it.
			return true, c.list(ctx, name, true)
		}
		applied, err := c.catalog.SwapProcedure(ctx, sequenceStorePrefix+name, old, encodeSequence(state))
		if err != nil {
			return false, err
		}
		if applied {
			c.adopt(name, state)
			if err = c.list(ctx, name, true); errors.Is(err, driver.ErrTooManySequences) {
				_, dropErr := c.drop(ctx, name, state.ID)
				err = errors.Join(err, dropErr)
			}
			return false, err
		}
	}
	return false, fmt.Errorf("%w: %q", sequence.ErrBusy, name)
}

// drop removes a sequence, if id is not 0 only that one. A tombstone keeps
// its name's record so that no write computed before the drop can apply.
func (c *clusterSequences) drop(ctx context.Context, name string, id uint64) (dropped bool, err error) {
	if c.catalog == nil {
		return false, nil
	}
	for range maxSequenceDirectoryOp {
		stored, old, err := c.load(ctx, name)
		if err != nil {
			return false, err
		}
		if stored.ID == 0 || id != 0 && stored.ID != id {
			return false, nil
		}
		applied, err := c.catalog.SwapProcedure(ctx, sequenceStorePrefix+name, old, encodeSequence(sequence.State{Version: sequence.NewID()}))
		if err != nil {
			return false, err
		}
		if !applied {
			continue
		}
		c.mu.Lock()
		seq := c.removeLiveLocked(name)
		c.mu.Unlock()
		if seq != nil {
			seq.Lock()
			seq.Drop()
			seq.Unlock()
		}
		if err := c.list(ctx, name, false); err != nil {
			return true, err
		}
		// A sequence created meanwhile may have found the name still listed.
		if stored, _, err = c.load(ctx, name); err == nil && stored.ID != 0 {
			err = c.list(ctx, name, true)
		}
		return true, err
	}
	return false, fmt.Errorf("%w: %q", sequence.ErrBusy, name)
}

// list keeps the directory, which only serves listings.
func (c *clusterSequences) list(ctx context.Context, name string, present bool) error {
	for range maxSequenceDirectoryOp {
		old, names, err := c.directory(ctx)
		if err != nil {
			return err
		}
		i, found := slices.BinarySearch(names, name)
		if found == present {
			return nil
		}
		if present {
			if len(names) >= maxClusterSequences {
				return fmt.Errorf("%w: sequence limit %d reached", driver.ErrTooManySequences, maxClusterSequences)
			}
			names = slices.Insert(names, i, name)
		} else {
			names = slices.Delete(names, i, i+1)
		}
		raw, err := vibejson.Marshal(&names)
		if err != nil {
			return err
		}
		if applied, err := c.catalog.SwapProcedure(ctx, sequenceDirectoryName, old, raw); err != nil || applied {
			return err
		}
	}
	return fmt.Errorf("%w: sequence directory", sequence.ErrBusy)
}

func (c *clusterSequences) directory(ctx context.Context) ([]byte, []string, error) {
	if c.catalog == nil {
		return nil, nil, nil
	}
	raw, err := c.catalog.LoadProcedure(ctx, sequenceDirectoryName)
	if err != nil || raw == nil {
		return nil, nil, err
	}
	var names []string
	if vibejson.Unmarshal(raw, &names) != nil || !slices.IsSorted(names) || len(names) > maxClusterSequences {
		return nil, nil, ErrReplicatedCatalog
	}
	return raw, names, nil
}

// all calls yield for every stored sequence, in name order.
func (c *clusterSequences) all(ctx context.Context, yield func(name string, state sequence.State)) error {
	_, names, err := c.directory(ctx)
	if err != nil {
		return err
	}
	for _, name := range names {
		state, _, err := c.load(ctx, name)
		if err != nil {
			return err
		}
		if state.ID != 0 {
			yield(name, state)
		}
	}
	return nil
}

// NextVal draws a value outside any session. With the methods below it
// serves column defaults of statements that run without one.
func (c *clusterSequences) NextVal(name string) (int64, error) {
	seq, err := c.find(context.Background(), normalizeClusterSequenceName(name))
	if err != nil {
		return 0, err
	}
	if seq == nil {
		return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	return seq.Next()
}

func (c *clusterSequences) CurrVal(string) (int64, error) {
	return 0, driver.ErrSequenceStateNotInitialized
}

func (c *clusterSequences) LastVal() (int64, error) {
	return 0, driver.ErrSequenceStateNotInitialized
}

func (c *clusterSequences) SetVal(string, int64, bool) (int64, error) {
	return 0, driver.ErrSequenceStateNotInitialized
}

const (
	sequenceCalled = 1 << iota
	sequenceCycles
	sequenceLive
)

var sequenceTypes = [...]string{"SMALLINT", "INTEGER", "BIGINT"}

// encodeSequence returns a state's record: a JSON string of the base64 of
// its fields. The catalog keeps a JSON string as it is, so equal states have
// equal records and a writer needs no read to name the record it replaces.
func encodeSequence(s sequence.State) []byte {
	raw := make([]byte, 0, 160)
	var flags byte
	if s.Called {
		flags |= sequenceCalled
	}
	if s.Cycle {
		flags |= sequenceCycles
	}
	if s.ID != 0 {
		flags |= sequenceLive
	}
	raw = append(raw, flags)
	raw = binary.LittleEndian.AppendUint64(raw, s.Version)
	if s.ID != 0 {
		raw = append(raw, byte(slices.Index(sequenceTypes[:], s.DataType)))
		raw = binary.LittleEndian.AppendUint64(raw, s.ID)
		for _, v := range [...]int64{s.Increment, s.MinValue, s.MaxValue, s.Start, s.Cache, s.Last} {
			raw = binary.AppendVarint(raw, v)
		}
		raw = binary.AppendUvarint(raw, uint64(len(s.OwnerTable)))
		raw = append(raw, s.OwnerTable...)
		raw = append(raw, s.OwnerColumn...)
	}
	doc := make([]byte, 0, base64.StdEncoding.EncodedLen(len(raw))+2)
	doc = append(doc, '"')
	doc = base64.StdEncoding.AppendEncode(doc, raw)
	return append(doc, '"')
}

// decodeSequence returns a state without an ID for a dropped sequence.
func decodeSequence(name string, doc []byte) (s sequence.State, err error) {
	corrupt := fmt.Errorf("%w: sequence %q", ErrReplicatedCatalog, name)
	if len(doc) < 2 || doc[0] != '"' || doc[len(doc)-1] != '"' {
		return s, corrupt
	}
	raw, err := base64.StdEncoding.AppendDecode(nil, doc[1:len(doc)-1])
	if err != nil || len(raw) < 9 {
		return s, corrupt
	}
	flags := raw[0]
	s.Version = binary.LittleEndian.Uint64(raw[1:])
	if flags&sequenceLive == 0 {
		return s, nil
	}
	if raw = raw[9:]; len(raw) < 9 || int(raw[0]) >= len(sequenceTypes) {
		return sequence.State{}, corrupt
	}
	s.Called, s.Cycle = flags&sequenceCalled != 0, flags&sequenceCycles != 0
	s.DataType, s.ID = sequenceTypes[raw[0]], binary.LittleEndian.Uint64(raw[1:])
	raw = raw[9:]
	for _, dst := range [...]*int64{&s.Increment, &s.MinValue, &s.MaxValue, &s.Start, &s.Cache, &s.Last} {
		v, n := binary.Varint(raw)
		if n <= 0 {
			return sequence.State{}, corrupt
		}
		*dst, raw = v, raw[n:]
	}
	owner, n := binary.Uvarint(raw)
	if n <= 0 || owner > uint64(len(raw)-n) {
		return sequence.State{}, corrupt
	}
	raw = raw[n:]
	s.OwnerTable, s.OwnerColumn = string(raw[:owner]), string(raw[owner:])
	if err := s.Validate(name); err != nil || s.ID == 0 || !bytes.Equal(encodeSequence(s), doc) {
		return sequence.State{}, errors.Join(corrupt, err)
	}
	return s, nil
}

func sequenceInfo(name string, s sequence.State) driver.SequenceInfo {
	return driver.SequenceInfo{
		Name: name, DataType: s.DataType, Start: s.Start, MinValue: s.MinValue, MaxValue: s.MaxValue,
		Increment: s.Increment, Cycle: s.Cycle, Cache: s.Cache, HasLast: s.Called, LastValue: s.Last,
	}
}

// sessionSequences is a session's sequences: what currval and lastval
// remember, and those its transaction created or altered.
type sessionSequences struct {
	sequence.Session
	pg *postgresSession
}

var _ driver.ClusterIdentitySource = (*sessionSequences)(nil)

func (s *postgresSession) sequenceSession() *sessionSequences {
	if s.sequences.pg == nil {
		s.sequences.pg, s.sequences.Source = s, &s.sequences
	}
	return &s.sequences
}

// ClusterIdentityGenerator returns the ID generator that SERIAL and
// IDENTITY columns draw from.
func (q *sessionSequences) ClusterIdentityGenerator() *driver.ClusterIDGenerator {
	if q.pg.backend == nil || q.pg.backend.Executor == nil {
		return nil
	}
	return q.pg.backend.Executor.clusterIDGen()
}

// Sequence implements [sequence.Source].
func (q *sessionSequences) Sequence(name string, write bool) (*sequence.Sequence, error) {
	s := q.pg
	if write {
		if err := s.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
			return nil, err
		}
		if s.txReadOnly {
			return nil, driver.ErrReadOnlyTransaction
		}
	}
	name = normalizeClusterSequenceName(name)
	staged, seq, err := s.ddl(s.txDDL).findSequence(context.Background(), name)
	if err != nil {
		return nil, err
	}
	if staged != nil {
		return staged.Sequence, nil
	}
	if seq == nil {
		return nil, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	return seq, nil
}

// stagedSequence is a sequence a transaction created or altered. Later DDL
// replaces it, so ROLLBACK TO undoes the DDL and not nextval.
type stagedSequence struct {
	*sequence.Sequence
	live *sequence.Sequence // what ALTER started from, nil after CREATE
	base sequence.State     // live's position then
	over uint64             // the dropped sequence whose name CREATE took
	// restarted says that the transaction set the position.
	restarted bool
}

// findSequence respects a staged replacement even if the old sequence
// of the same name was dropped in this transaction.
func (d sessionDDL) findSequence(ctx context.Context, name string) (*stagedSequence, *sequence.Sequence, error) {
	if e, ok := d.state.seqEntry(name); ok {
		if e.staged != nil || e.droppedID != 0 {
			return e.staged, nil, nil
		}
	}
	if d.session.backend == nil {
		return nil, nil, nil
	}
	seq, err := d.session.backend.clusterSequences().find(ctx, name)
	return nil, seq, err
}

func (d sessionDDL) sequenceExists(name string) bool {
	staged, seq, _ := d.findSequence(context.Background(), name)
	return staged != nil || seq != nil
}

type sequenceStateEntry struct {
	name    string
	state   sequence.State
	deleted bool
}

// sequenceStates overlays staged changes on the sorted catalog directory.
// Keep committed entries in directory order and new names in staging order
// so table DDL visits owned sequences in a stable order.
func (d sessionDDL) sequenceStates(ctx context.Context) ([]sequenceStateEntry, error) {
	var entries []sequenceStateEntry
	if b := d.session.backend; b != nil {
		if err := b.clusterSequences().all(ctx, func(name string, state sequence.State) {
			entries = append(entries, sequenceStateEntry{name: name, state: state})
		}); err != nil {
			return nil, err
		}
	}
	if d.state == nil {
		return entries, nil
	}
	committed := len(entries)
	for i := range d.state.seqEntries {
		e := &d.state.seqEntries[i]
		// Each staged name occurs once. Only the committed prefix is sorted.
		idx := sort.Search(committed, func(j int) bool { return entries[j].name > e.name }) - 1
		if idx >= 0 && entries[idx].name == e.name {
			if e.staged != nil {
				entries[idx].state = e.staged.Position()
			} else if e.droppedID != 0 {
				entries[idx].deleted = true
			}
		} else if e.staged != nil {
			entries = append(entries, sequenceStateEntry{name: e.name, state: e.staged.Position()})
		}
	}
	return entries, nil
}

// Sequences lists the sequences for the PostgreSQL catalogs.
func (s *postgresSession) Sequences(ctx context.Context) ([]driver.SequenceInfo, error) {
	states, err := s.ddl(s.txDDL).sequenceStates(ctx)
	if err != nil || len(states) == 0 {
		return nil, err
	}
	out := make([]driver.SequenceInfo, 0, len(states))
	for i := range states {
		if states[i].deleted {
			continue
		}
		info := sequenceInfo(states[i].name, states[i].state)
		info.Catalog = s.database
		out = append(out, info)
	}
	if len(out) == 0 {
		return nil, nil
	}
	slices.SortFunc(out, func(a, b driver.SequenceInfo) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// changeSequence stages a replacement in a transaction. A restart also sets the position.
func (d sessionDDL) changeSequence(ctx context.Context, name string, restart bool, change func(sequence.State) (sequence.State, error)) error {
	staged, seq, err := d.findSequence(ctx, name)
	if err != nil {
		return err
	}
	if staged == nil && seq == nil {
		return fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	if d.state == nil {
		return seq.Change(ctx, change)
	}
	next := stagedSequence{live: seq}
	if staged != nil {
		next = *staged
		seq = staged.Sequence
	} else if stored, _, err := d.session.backend.clusterSequences().load(ctx, name); err != nil {
		return err
	} else if stored.ID != 0 {
		// Start from where other gateways left it.
		seq.Observe(stored)
	}
	state := seq.Position()
	if staged == nil {
		next.base = state
	}
	if state, err = change(state); err != nil {
		return err
	}
	next.Sequence = sequence.New(name, state, nil)
	next.restarted = next.restarted || restart
	d.state.ensureSeqEntry(name).staged = &next
	return nil
}

func (d sessionDDL) dropSequence(ctx context.Context, name string) (found bool, err error) {
	if d.state == nil {
		return d.session.backend.clusterSequences().drop(ctx, name, 0)
	}
	staged, seq, err := d.findSequence(ctx, name)
	if err != nil || staged == nil && seq == nil {
		return false, err
	}
	e := d.state.ensureSeqEntry(name)
	e.staged = nil
	switch {
	case seq != nil:
		e.droppedID, _ = seq.ID()
	case staged.live != nil:
		e.droppedID = staged.base.ID
	case staged.over != 0:
		e.droppedID = staged.over
	}
	return true, nil
}

// executeSequenceDDL runs one CREATE, ALTER or DROP SEQUENCE.
func (d sessionDDL) executeSequenceDDL(ctx context.Context, parsed *sqlast.Statement) error {
	switch {
	case parsed.CreateSequence != nil:
		return d.createSequence(ctx, parsed.CreateSequence)
	case parsed.AlterSequence != nil:
		alter := parsed.AlterSequence
		name := normalizeClusterSequenceName(alter.Name)
		if err := d.checkSequenceOwner(alter.Options); err != nil {
			return err
		}
		err := d.changeSequence(ctx, name, alter.Options.HasRestart, func(state sequence.State) (sequence.State, error) {
			if alter.HasOwnerTo {
				return state, nil
			}
			return state.Alter(alter.Options)
		})
		if alter.IfExists && errors.Is(err, driver.ErrSequenceNotFound) {
			return nil
		}
		return err
	case parsed.DropSequence != nil:
		drop := parsed.DropSequence
		name := normalizeClusterSequenceName(drop.Name)
		if d.state != nil {
			for i := range d.state.tableEntries {
				e := &d.state.tableEntries[i]
				if e.flags&ddlTblShadow == 0 {
					continue
				}
				if err := e.constraints.CheckSequenceUnused(name, e.name); err != nil {
					return err
				}
			}
		} else if snap := d.session.currentClusterSnapshot(); snap != nil {
			for _, profile := range snap.ReplicatedTableProfiles() {
				if err := snap.declaredTableConstraints(profile.Table).CheckSequenceUnused(name, profile.Table); err != nil {
					return err
				}
			}
		}
		found, err := d.dropSequence(ctx, name)
		if err == nil && !found && !drop.IfExists {
			return fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
		}
		return err
	}
	return ErrMalformedRequest
}

func (d sessionDDL) createSequence(ctx context.Context, create *sqlast.CreateSequenceStmt) error {
	name := normalizeClusterSequenceName(create.Name)
	if name == "" || strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: invalid sequence name", driver.ErrInvalidSequenceDefinition)
	}
	if (d.state != nil && d.state.hasRelation(name)) || (d.state == nil && d.session.hasClusterRelation(name)) {
		if create.IfNotExists {
			return nil
		}
		return fmt.Errorf("%w: relation %q already exists", driver.ErrSequenceExists, name)
	}
	if err := d.checkSequenceOwner(create.Options); err != nil {
		return err
	}
	state, err := sequence.Create(create.Options, "BIGINT")
	if err != nil {
		return err
	}
	var taken bool
	if d.state == nil {
		taken, err = d.session.backend.clusterSequences().create(ctx, name, state, 0)
	} else {
		staged, seq, findErr := d.findSequence(ctx, name)
		if taken, err = staged != nil || seq != nil, findErr; err == nil && !taken {
			if d.session.backend == nil || d.session.backend.clusterSequences().catalog == nil {
				return errSequenceCatalogRequired
			}
			e := d.state.ensureSeqEntry(name)
			e.staged = &stagedSequence{Sequence: sequence.New(name, state, nil), over: e.droppedID}
		}
	}
	if err == nil && taken && !create.IfNotExists {
		return fmt.Errorf("%w: %q", driver.ErrSequenceExists, name)
	}
	return err
}

func (s *postgresSession) currentClusterSnapshot() *Snapshot {
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	return s.backend.Executor.catalog.Current()
}

// checkSequenceOwner reports whether the column OWNED BY names exists.
func (d sessionDDL) checkSequenceOwner(opts sqlast.SequenceOptions) error {
	if !opts.HasOwnedBy || opts.OwnedByNone {
		return nil
	}
	if d.state != nil {
		e, ok := d.state.tableEntry(opts.OwnedByTable)
		if !ok || e.flags&ddlTblShadow == 0 {
			return fmt.Errorf("%w: %q", driver.ErrTableNotFound, opts.OwnedByTable)
		}
		return e.constraints.CheckSequenceOwner(opts)
	}
	snap := d.session.currentClusterSnapshot()
	if _, ok := snap.replicatedTableProfile(opts.OwnedByTable); !ok {
		return fmt.Errorf("%w: %q", driver.ErrTableNotFound, opts.OwnedByTable)
	}
	return snap.declaredTableConstraints(opts.OwnedByTable).CheckSequenceOwner(opts)
}

// followTableDDL applies a table statement to the sequences its columns
// own: they are dropped, renamed and restarted with their table.
func (d sessionDDL) followTableDDL(ctx context.Context, parsed *sqlast.Statement) error {
	switch {
	case parsed.DropTable != nil:
		return d.changeOwnedSequences(ctx, []string{parsed.DropTable.Table}, "", false, nil)
	case parsed.Truncate != nil && parsed.Truncate.RestartIdentity:
		return d.changeOwnedSequences(ctx, parsed.Truncate.Tables, "", true, func(state sequence.State) (sequence.State, error) {
			return state.Alter(sqlast.SequenceOptions{HasRestart: true})
		})
	case parsed.AlterTable != nil:
		table := parsed.AlterTable.Table
		for i := range parsed.AlterTable.Actions {
			var err error
			switch op := &parsed.AlterTable.Actions[i]; op.Action {
			case sqlast.AlterDropColumn:
				err = d.changeOwnedSequences(ctx, []string{table}, topLevelColumn(op.Column.Path), false, nil)
			case sqlast.AlterRenameColumn:
				err = d.changeOwnedSequences(ctx, []string{table}, topLevelColumn(op.Column.Path), false, func(state sequence.State) (sequence.State, error) {
					state.OwnerColumn = op.NewName
					return state, nil
				})
			case sqlast.AlterRenameTable:
				err = d.changeOwnedSequences(ctx, []string{table}, "", false, func(state sequence.State) (sequence.State, error) {
					state.OwnerTable = op.NewName
					return state, nil
				})
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// changeOwnedSequences alters the sequences that column of one of tables
// owns, any column if it is empty. It drops them if change is nil.
func (d sessionDDL) changeOwnedSequences(ctx context.Context, tables []string, column string, restart bool, change func(sequence.State) (sequence.State, error)) error {
	states, err := d.sequenceStates(ctx)
	if err != nil {
		return err
	}
	for i := range states {
		if states[i].deleted {
			continue
		}
		name, state := states[i].name, states[i].state
		if state.OwnerTable == "" || !slices.Contains(tables, state.OwnerTable) || column != "" && state.OwnerColumn != column {
			continue
		}
		if change == nil {
			_, err = d.dropSequence(ctx, name)
		} else {
			err = d.changeSequence(ctx, name, restart, change)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func topLevelColumn(path *sqlast.PathExpr) string {
	if path == nil {
		return ""
	}
	return strings.TrimPrefix(string(path.AppendPointer(nil)), "/")
}

// commitSequences makes the created and altered sequences of a transaction
// the cluster's, before its rows and tables are stored: values it drew must
// not come up again once a row may hold them. undo takes the changes back
// when the rest of the commit fails.
func (d sessionDDL) commitSequences(ctx context.Context) (undo func(), err error) {
	c := d.session.backend.clusterSequences()
	var undos []func(context.Context)
	undo = func() {
		ctx := context.WithoutCancel(ctx)
		for i := len(undos) - 1; i >= 0; i-- {
			undos[i](ctx)
		}
	}
	for i := range d.state.seqEntries {
		e := &d.state.seqEntries[i]
		if e.staged == nil {
			continue
		}
		name, staged := e.name, e.staged
		state := staged.Position()
		if staged.live == nil {
			taken, err := c.create(ctx, name, state, staged.over)
			if err == nil && taken {
				err = fmt.Errorf("%w: sequence %q was created concurrently", driver.ErrTransactionConflict, name)
			}
			if err != nil {
				return undo, err
			}
			undos = append(undos, func(ctx context.Context) { _, _ = c.drop(ctx, name, state.ID) })
			continue
		}
		var before, after sequence.State
		err := staged.live.Change(ctx, func(now sequence.State) (sequence.State, error) {
			merged, ok := state.Merge(staged.base, now, staged.restarted)
			if !ok {
				return now, fmt.Errorf("%w: sequence %q was used or altered concurrently", driver.ErrTransactionConflict, name)
			}
			before, after = now, merged
			return merged, nil
		})
		if err != nil {
			return undo, err
		}
		undos = append(undos, func(ctx context.Context) {
			_ = staged.live.Change(ctx, func(now sequence.State) (sequence.State, error) {
				restored, ok := before.Merge(after, now, false)
				if !ok {
					return now, driver.ErrTransactionConflict
				}
				return restored, nil
			})
		})
	}
	return undo, nil
}

// dropCommittedSequences removes the sequences a committed transaction
// dropped.
func (d sessionDDL) dropCommittedSequences(ctx context.Context) error {
	for i := range d.state.seqEntries {
		e := &d.state.seqEntries[i]
		if e.droppedID != 0 && e.staged == nil {
			if _, err := d.session.backend.clusterSequences().drop(ctx, e.name, e.droppedID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *postgresSession) hasClusterRelation(name string) bool {
	if _, ok := s.currentClusterSnapshot().replicatedTableProfile(name); ok {
		return true
	}
	return s.backend != nil && s.backend.viewRegistry().hasRelation(name)
}

func normalizeClusterSequenceName(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if idx := strings.IndexByte(s, '.'); idx > 0 {
		schema := unquoteSequenceIdent(strings.TrimSpace(s[:idx]))
		if eqFoldASCII(schema, "public") {
			s = strings.TrimSpace(s[idx+1:])
		}
	}
	return unquoteSequenceIdent(s)
}

func unquoteSequenceIdent(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return s
}

// rewriteInfoSchemaSequencesSQL rewrites unqualified or double-quoted
// information_schema.sequences references outside string literals and comments
// to pg_catalog.information_schema_sequences so the SQL parser routes them
// through the live cluster virtual catalog instead of falling back to the
// ephemeral pgwire shim.
func rewriteInfoSchemaSequencesSQL(sql string) (string, bool) {
	if len(sql) < len("information_schema.sequences") {
		return sql, false
	}
	if !containsFoldASCII(sql, "INFORMATION_SCHEMA") {
		return sql, false
	}
	const replacement = "pg_catalog.information_schema_sequences"
	n := len(sql)
	var b strings.Builder
	lastCopied := 0
	changed := false

	readIdentToken := func(pos int) (ident string, end int, ok bool) {
		if pos >= n {
			return "", pos, false
		}
		if sql[pos] == '"' {
			i := pos + 1
			var unescaped []byte
			start := i
			for i < n {
				if sql[i] == '"' {
					if i+1 < n && sql[i+1] == '"' {
						if unescaped == nil {
							unescaped = append(unescaped, sql[start:i]...)
						}
						unescaped = append(unescaped, '"')
						i += 2
						continue
					}
					if unescaped != nil {
						return string(unescaped), i + 1, true
					}
					return sql[start:i], i + 1, true
				}
				if unescaped != nil {
					unescaped = append(unescaped, sql[i])
				}
				i++
			}
			return "", pos, false
		}
		if isIdentByte(sql[pos]) {
			i := pos + 1
			for i < n && isIdentByte(sql[i]) {
				i++
			}
			return sql[pos:i], i, true
		}
		return "", pos, false
	}

	for i := 0; i < n; {
		c := sql[i]
		// Skip single-quoted string literals.
		if c == '\'' {
			i++
			for i < n {
				if sql[i] == '\'' {
					i++
					if i < n && sql[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			continue
		}
		// Skip -- line comments.
		if c == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}
		// Skip /* block comments */.
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			i += 2
			for i+1 < n && !(sql[i] == '*' && sql[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				break
			}
			continue
		}
		if c == '"' || isIdentByte(c) {
			if i > 0 && (isIdentByte(sql[i-1]) || sql[i-1] == '.') {
				_, end, ok := readIdentToken(i)
				if ok {
					i = end
					continue
				}
				i++
				continue
			}
			schema, afterSchema, ok := readIdentToken(i)
			if !ok {
				i++
				continue
			}
			if eqFoldASCII(schema, "information_schema") {
				j := afterSchema
				for j < n && (sql[j] == ' ' || sql[j] == '\t' || sql[j] == '\n' || sql[j] == '\r') {
					j++
				}
				if j < n && sql[j] == '.' {
					j++
					for j < n && (sql[j] == ' ' || sql[j] == '\t' || sql[j] == '\n' || sql[j] == '\r') {
						j++
					}
					rel, afterRel, relOK := readIdentToken(j)
					if relOK && eqFoldASCII(rel, "sequences") && (afterRel >= n || !isIdentByte(sql[afterRel])) {
						if !changed {
							b.Grow(len(sql) + 16)
							changed = true
						}
						b.WriteString(sql[lastCopied:i])
						b.WriteString(replacement)
						lastCopied = afterRel
						i = afterRel
						continue
					}
				}
			}
			i = afterSchema
			continue
		}
		i++
	}
	if !changed {
		return sql, false
	}
	b.WriteString(sql[lastCopied:])
	return b.String(), true
}
