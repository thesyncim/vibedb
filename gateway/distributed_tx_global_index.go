package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	driver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

// distributedGlobalIndexKeyPrefix namespaces global index entries inside
// distributedtxn.InteractiveTxn and ParticipantStore. Leading NUL guarantees
// global index keys never collide with base table keys (table + "\x00" + pk)
// or base table ScanPrefix prefixes (table + "\x00").
const distributedGlobalIndexKeyPrefix = "\x00gidx\x00"

// EncodeDistributedGlobalIndexKey encodes (baseTable, indexName, entryKey) into
// a canonical distributed transaction key scoped to the index's shard group.
func EncodeDistributedGlobalIndexKey(baseTable, indexName string, entryKey []byte) []byte {
	n := len(distributedGlobalIndexKeyPrefix) + len(baseTable) + 1 + len(indexName) + 1 + len(entryKey)
	key := make([]byte, n)
	off := copy(key, distributedGlobalIndexKeyPrefix)
	off += copy(key[off:], baseTable)
	key[off] = 0
	off++
	off += copy(key[off:], indexName)
	key[off] = 0
	off++
	copy(key[off:], entryKey)
	return key
}

// EncodeDistributedGlobalIndexTablePrefix returns the prefix matching every
// distributed global index key belonging to baseTable.
func EncodeDistributedGlobalIndexTablePrefix(baseTable string) []byte {
	key := make([]byte, len(distributedGlobalIndexKeyPrefix)+len(baseTable)+1)
	off := copy(key, distributedGlobalIndexKeyPrefix)
	off += copy(key[off:], baseTable)
	key[off] = 0
	return key
}

// DecodeDistributedGlobalIndexKey splits an encoded global index key back into
// (baseTable, indexName, entryKey).
func DecodeDistributedGlobalIndexKey(encoded []byte) (baseTable, indexName string, entryKey []byte, ok bool) {
	if !isDistributedGlobalIndexKey(encoded) {
		return "", "", nil, false
	}
	rest := encoded[len(distributedGlobalIndexKeyPrefix):]
	sep1 := bytes.IndexByte(rest, 0)
	if sep1 <= 0 {
		return "", "", nil, false
	}
	baseTable = string(rest[:sep1])
	rest = rest[sep1+1:]
	sep2 := bytes.IndexByte(rest, 0)
	if sep2 <= 0 || sep2+1 >= len(rest) {
		return "", "", nil, false
	}
	indexName = string(rest[:sep2])
	entryKey = rest[sep2+1:]
	return baseTable, indexName, entryKey, true
}

func isDistributedGlobalIndexKey(key []byte) bool {
	return len(key) > len(distributedGlobalIndexKeyPrefix) &&
		string(key[:len(distributedGlobalIndexKeyPrefix)]) == distributedGlobalIndexKeyPrefix
}

func uniqueGlobalIndexViolationError(table, indexName string) error {
	if indexName != "" && table != "" {
		return fmt.Errorf("%w: duplicate key value violates unique constraint %q on table %q",
			driver.ErrUniqueConstraint, indexName, table)
	}
	if table != "" {
		return fmt.Errorf("%w: duplicate key value violates unique constraint on table %q",
			driver.ErrUniqueConstraint, table)
	}
	return driver.ErrUniqueConstraint
}

func compileTableGlobalIndexes(snap *Snapshot, table string) ([]GlobalIndexProgram, error) {
	if snap == nil || table == "" {
		return nil, nil
	}
	indexes := snap.Indexes(table)
	if indexes.Len() == 0 {
		return nil, nil
	}
	var programs []GlobalIndexProgram
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		idxMeta, ok := indexes.At(ordinal)
		if !ok || !idxMeta.Global() {
			continue
		}
		program, err := snap.compileGlobalIndex(table, idxMeta.Name, false)
		if err != nil {
			return nil, err
		}
		programs = append(programs, program)
	}
	return programs, nil
}

// routeGlobalIndexDocumentNullable extracts and routes a document's global
// index entry. Per SQL semantics, if any indexed key column is missing or NULL,
// hasKey is false and no global index entry is written or uniqueness-checked.
func routeGlobalIndexDocumentNullable(
	program GlobalIndexProgram,
	doc []byte,
	ws *GlobalIndexWorkspace,
) (entryKey []byte, locatorValue []byte, indexGroupID uint64, hasKey bool, err error) {
	if program.snapshot == nil || ws == nil {
		return nil, nil, 0, false, ErrGlobalIndexDocument
	}
	index, err := ws.indexDocument(doc)
	if err != nil {
		return nil, nil, 0, false, err
	}
	root := index.Root()
	for i := range program.keyPointers {
		node, found, pErr := root.PointerCompiled(program.keyPointers[i])
		if pErr != nil {
			return nil, nil, 0, false, fmt.Errorf("%w: key path %d: %v", ErrGlobalIndexDocument, i, pErr)
		}
		if !found || node.Raw().IsNull() {
			return nil, nil, 0, false, nil
		}
	}
	route, err := program.routeIndexedDocument(index, len(doc), ws)
	if err != nil {
		return nil, nil, 0, false, err
	}
	groupID := DistributedShardGroupID(program.indexSpec.Name, route.IndexTarget.Shard)
	return bytes.Clone(route.EntryKey), bytes.Clone(route.LocatorValue), groupID, true, nil
}

// decodeGlobalIndexLocatorPrimaryKeys extracts the base table primary-key
// scalars, canonical orderedkey (for composite keys), and distributed map key
// from a stored global index locator array (e.g. `[1]`, `["k1"]`, or `["a", 2]`).
func decodeGlobalIndexLocatorPrimaryKeys(
	program GlobalIndexProgram,
	locatorValue []byte,
) ([]distribution.Scalar, []byte, string, error) {
	if len(locatorValue) == 0 {
		return nil, nil, "", fmt.Errorf("%w: empty global index locator", ErrGlobalIndexDocument)
	}
	needed, err := vibejson.RequiredIndexEntries(locatorValue)
	if err != nil {
		return nil, nil, "", fmt.Errorf("%w: invalid locator JSON: %v", ErrGlobalIndexDocument, err)
	}
	entries := make([]vibejson.IndexEntry, needed)
	idx, err := vibejson.BuildIndex(locatorValue, entries)
	if err != nil {
		return nil, nil, "", fmt.Errorf("%w: invalid locator JSON: %v", ErrGlobalIndexDocument, err)
	}
	root := idx.Root()
	length, ok := root.ArrayLen()
	if !ok || program.primaryCount == 0 {
		return nil, nil, "", fmt.Errorf("%w: locator missing primary key slots", ErrGlobalIndexDocument)
	}
	count := int(program.primaryCount)
	scalars := make([]distribution.Scalar, count)
	var singlePKStr string
	for i := 0; i < count; i++ {
		ord := int(program.primaryOrdinals[i])
		if ord >= length {
			return nil, nil, "", fmt.Errorf("%w: locator missing primary key slot %d", ErrGlobalIndexDocument, ord)
		}
		node, _ := root.Index(ord)
		val := node.Raw()
		switch val.Kind() {
		case jsondoc.String:
			var s string
			if text, ok := val.StringBytes(); ok {
				s = string(text)
			} else {
				decoded, ok, decErr := val.AppendText(nil)
				if decErr != nil || !ok {
					return nil, nil, "", fmt.Errorf("%w: invalid string locator primary key", ErrGlobalIndexDocument)
				}
				s = string(decoded)
			}
			scalars[i] = distribution.NewString(s)
			if count == 1 {
				singlePKStr = s
			}
		case jsondoc.Number:
			raw, ok := val.NumberText()
			if !ok {
				return nil, nil, "", fmt.Errorf("%w: invalid numeric locator primary key", ErrGlobalIndexDocument)
			}
			scalar, numErr := distribution.NewNumber(raw)
			if numErr != nil {
				return nil, nil, "", numErr
			}
			scalars[i] = scalar
			if count == 1 {
				singlePKStr = raw
			}
		default:
			return nil, nil, "", fmt.Errorf("%w: unsupported locator primary key type %v", ErrGlobalIndexDocument, val.Kind())
		}
	}
	if count == 1 {
		return scalars, nil, singlePKStr, nil
	}
	orderedKey, keyErr := encodeOrderedTupleKey(scalars)
	if keyErr != nil {
		return nil, nil, "", keyErr
	}
	return scalars, orderedKey, "\x00" + string(orderedKey), nil
}

func globalIndexLocatorsEqualJSON(a, b []byte) bool {
	if bytes.Equal(a, b) {
		return true
	}
	ca, errA := vibejson.AppendCanonicalize(nil, a)
	cb, errB := vibejson.AppendCanonicalize(nil, b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(ca, cb)
}

func (s *DistributedTxSession) findUniqueGlobalIndexConflict(
	ctx context.Context,
	table string,
	program GlobalIndexProgram,
	candidateDoc []byte,
	ws *GlobalIndexWorkspace,
) (existingPKs []distribution.Scalar, existingOrderedKey []byte, existingPKStr string, conflict bool, err error) {
	if program.metadata.Flags&IndexUnique == 0 {
		return nil, nil, "", false, nil
	}
	entryKey, _, idxGroupID, hasKey, err := routeGlobalIndexDocumentNullable(program, candidateDoc, ws)
	if err != nil || !hasKey {
		return nil, nil, "", false, err
	}
	gidxKey := EncodeDistributedGlobalIndexKey(table, program.metadata.Name, entryKey)
	existingLoc, found, rErr := s.txn.Read(ctx, idxGroupID, gidxKey)
	if rErr != nil {
		return nil, nil, "", false, wrapDistributedTxError(rErr)
	}
	if !found {
		return nil, nil, "", false, nil
	}
	pkScalars, orderedKey, pkStr, decErr := decodeGlobalIndexLocatorPrimaryKeys(program, existingLoc)
	if decErr != nil {
		return nil, nil, "", false, decErr
	}
	return pkScalars, orderedKey, pkStr, true, nil
}

func (s *DistributedTxSession) anyUniqueGlobalIndexConflict(
	ctx context.Context,
	table string,
	programs []GlobalIndexProgram,
	candidateDoc []byte,
	ws *GlobalIndexWorkspace,
) (bool, error) {
	for i := range programs {
		if programs[i].metadata.Flags&IndexUnique == 0 {
			continue
		}
		_, _, _, conflict, err := s.findUniqueGlobalIndexConflict(ctx, table, programs[i], candidateDoc, ws)
		if err != nil {
			return false, err
		}
		if conflict {
			return true, nil
		}
	}
	return false, nil
}

func (s *DistributedTxSession) stageGlobalIndexInsert(
	ctx context.Context,
	table string,
	programs []GlobalIndexProgram,
	doc []byte,
	ws *GlobalIndexWorkspace,
) error {
	for i := range programs {
		prog := programs[i]
		entryKey, locatorVal, idxGroupID, hasKey, err := routeGlobalIndexDocumentNullable(prog, doc, ws)
		if err != nil {
			return err
		}
		if !hasKey {
			continue
		}
		gidxKey := EncodeDistributedGlobalIndexKey(table, prog.metadata.Name, entryKey)
		if prog.metadata.Flags&IndexUnique != 0 {
			existing, found, rErr := s.txn.Read(ctx, idxGroupID, gidxKey)
			if rErr != nil {
				return wrapDistributedTxError(rErr)
			}
			if found && !globalIndexLocatorsEqualJSON(existing, locatorVal) {
				return uniqueGlobalIndexViolationError(table, prog.metadata.Name)
			}
		}
		if pErr := s.txn.Put(ctx, idxGroupID, gidxKey, locatorVal); pErr != nil {
			return wrapDistributedTxError(pErr)
		}
	}
	return nil
}

func (s *DistributedTxSession) stageGlobalIndexDelete(
	ctx context.Context,
	table string,
	programs []GlobalIndexProgram,
	oldDoc []byte,
	ws *GlobalIndexWorkspace,
) error {
	for i := range programs {
		prog := programs[i]
		entryKey, _, idxGroupID, hasKey, err := routeGlobalIndexDocumentNullable(prog, oldDoc, ws)
		if err != nil {
			return err
		}
		if !hasKey {
			continue
		}
		gidxKey := EncodeDistributedGlobalIndexKey(table, prog.metadata.Name, entryKey)
		// Read before Delete so participant preimage tracking records the
		// observed locator (allowing valid same-tx unique key reassignment).
		if _, _, rErr := s.txn.Read(ctx, idxGroupID, gidxKey); rErr != nil {
			return wrapDistributedTxError(rErr)
		}
		if dErr := s.txn.Delete(ctx, idxGroupID, gidxKey); dErr != nil {
			return wrapDistributedTxError(dErr)
		}
	}
	return nil
}

type stagedRowUpdate struct {
	row    distributedCandidateRow
	newDoc []byte
}

// stageGlobalIndexUpdates maintains all global indexes for a batch of row
// updates; see globalIndexUpdates.
func (s *DistributedTxSession) stageGlobalIndexUpdates(
	ctx context.Context,
	table string,
	programs []GlobalIndexProgram,
	updates []stagedRowUpdate,
) error {
	if len(programs) == 0 || len(updates) == 0 {
		return nil
	}
	g := globalIndexUpdates{table: table, programs: programs}
	for _, u := range updates {
		if err := g.release(ctx, s, u.row.doc, u.newDoc); err != nil {
			return err
		}
	}
	return g.claim(ctx, s)
}

// globalIndexUpdates maintains a statement's global index entries in two
// phases: release deletes each changed or nulled old entry as its row is
// updated, and claim checks uniqueness and writes every new entry once all
// rows are updated. Releasing every old entry first lets one statement swap
// unique values between rows, as in PostgreSQL. Between the phases it holds
// only the pending new entries, never row images.
type globalIndexUpdates struct {
	table    string
	programs []GlobalIndexProgram
	ws       GlobalIndexWorkspace
	puts     []pendingIndexPut
}

type pendingIndexPut struct {
	prog       GlobalIndexProgram
	groupID    uint64
	gidxKey    []byte
	locatorVal []byte
}

func (g *globalIndexUpdates) release(ctx context.Context, s *DistributedTxSession, oldDoc, newDoc []byte) error {
	for i := range g.programs {
		prog := g.programs[i]
		oldEntry, oldLoc, oldGroup, oldHas, err := routeGlobalIndexDocumentNullable(prog, oldDoc, &g.ws)
		if err != nil {
			return err
		}
		newEntry, newLoc, newGroup, newHas, err := routeGlobalIndexDocumentNullable(prog, newDoc, &g.ws)
		if err != nil {
			return err
		}
		if !oldHas && !newHas {
			continue
		}
		if oldHas && newHas && bytes.Equal(oldEntry, newEntry) && globalIndexLocatorsEqualJSON(oldLoc, newLoc) {
			continue
		}
		if oldHas {
			key := EncodeDistributedGlobalIndexKey(g.table, prog.metadata.Name, oldEntry)
			if _, _, rErr := s.txn.Read(ctx, oldGroup, key); rErr != nil {
				return wrapDistributedTxError(rErr)
			}
			if dErr := s.txn.Delete(ctx, oldGroup, key); dErr != nil {
				return wrapDistributedTxError(dErr)
			}
		}
		if newHas {
			g.puts = append(g.puts, pendingIndexPut{
				prog:       prog,
				groupID:    newGroup,
				gidxKey:    EncodeDistributedGlobalIndexKey(g.table, prog.metadata.Name, newEntry),
				locatorVal: newLoc,
			})
		}
	}
	return nil
}

func (g *globalIndexUpdates) claim(ctx context.Context, s *DistributedTxSession) error {
	for _, p := range g.puts {
		if p.prog.metadata.Flags&IndexUnique != 0 {
			existing, found, rErr := s.txn.Read(ctx, p.groupID, p.gidxKey)
			if rErr != nil {
				return wrapDistributedTxError(rErr)
			}
			if found && !globalIndexLocatorsEqualJSON(existing, p.locatorVal) {
				return uniqueGlobalIndexViolationError(g.table, p.prog.metadata.Name)
			}
		}
		if pErr := s.txn.Put(ctx, p.groupID, p.gidxKey, p.locatorVal); pErr != nil {
			return wrapDistributedTxError(pErr)
		}
	}
	return nil
}

// --- ReplicatedShardParticipantStore global index helpers ---

func (s *ReplicatedShardParticipantStore) resolveGlobalIndexRelation(
	snap *Snapshot,
	key []byte,
) (IndexMetadata, ReplicatedTableProfile, distribution.DistributionSpec, []byte, error) {
	baseTable, indexName, entryKey, ok := DecodeDistributedGlobalIndexKey(key)
	if !ok {
		return IndexMetadata{}, ReplicatedTableProfile{}, distribution.DistributionSpec{}, nil,
			fmt.Errorf("gateway: invalid distributed global index key %q", key)
	}
	idxMeta, found := snap.Index(baseTable, indexName)
	if !found || !idxMeta.Global() {
		return IndexMetadata{}, ReplicatedTableProfile{}, distribution.DistributionSpec{}, nil,
			fmt.Errorf("%w: global index %s.%s not found", ErrReplicatedTableRoute, baseTable, indexName)
	}
	profile, spec, _, err := s.resolveTableProfile(snap, idxMeta.Relation)
	if err != nil {
		return IndexMetadata{}, ReplicatedTableProfile{}, distribution.DistributionSpec{}, nil, err
	}
	return idxMeta, profile, spec, entryKey, nil
}

func (s *ReplicatedShardParticipantStore) readPointGlobalIndexFromShard(
	ctx context.Context,
	groupID uint64,
	key []byte,
) (ReplicatedPointResult, error) {
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return ReplicatedPointResult{}, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return ReplicatedPointResult{}, ErrNoCatalog
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return ReplicatedPointResult{}, routeErr
		}
		_, profile, _, entryKey, relErr := s.resolveGlobalIndexRelation(snap, key)
		if relErr != nil {
			return ReplicatedPointResult{}, relErr
		}
		res, readErr := s.executor.ReadPoint(authCtx, route, ReplicatedPointRead{
			Relation:       profile.Relation,
			Key:            entryKey,
			MinimumApplied: 1,
			MaxValueBytes:  profile.MaxDocumentBytes,
			Linearizable:   true,
		})
		if readErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, readErr); ok {
				snap = next
				continue
			}
			return ReplicatedPointResult{}, readErr
		}
		return res, nil
	}
	return ReplicatedPointResult{}, ErrStaleGeneration
}

func (s *ReplicatedShardParticipantStore) buildGlobalIndexTargetMutation(
	snap *Snapshot,
	intent distributedtxn.WriteIntent,
	txnReads map[string]observedKeySnapshot,
	preImages map[string]replicatedPreImage,
) (replication.RelationID, replication.Mutation, uint32, uint8, bool, error) {
	idxMeta, profile, spec, entryKey, err := s.resolveGlobalIndexRelation(snap, intent.Key)
	if err != nil {
		return 0, replication.Mutation{}, 0, 0, false, err
	}
	bits := spec.EffectiveBucketBits()
	point, _, ok := distribution.NativePointForEncodedTuplePrefix(entryKey, int(idxMeta.PathCount), bits)
	if !ok {
		return 0, replication.Mutation{}, 0, 0, false, ErrReplicatedTransaction
	}
	bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits)
	if !bucketOK {
		return 0, replication.Mutation{}, 0, 0, false, ErrReplicatedTransaction
	}

	keyStr := string(intent.Key)
	pre, hasPre := preImages[keyStr]
	obs, hasObs := txnReads[keyStr]

	var (
		mut           replication.Mutation
		observedCheck bool
	)
	switch intent.Op {
	case distributedtxn.WriteOpPut:
		if hasPre && pre.found && !bytes.Equal(pre.value, intent.Value) && hasObs && obs.matches(true, pre.value) {
			// This transaction explicitly read and released pre.value before
			// reassigning the same index key to another row in the same tx.
			mut = replication.Mutation{
				Kind:                replication.MutationPutDigestEqual,
				Key:                 bytes.Clone(entryKey),
				Value:               bytes.Clone(intent.Value),
				ExpectedValueLength: uint64(len(pre.value)),
				ExpectedValueDigest: replication.Digest(sha256.Sum256(pre.value)),
			}
			observedCheck = true
		} else {
			// PutAbsentOrEqual enforces atomic unique index exclusion on the RF3
			// shard: if a concurrent transaction already committed a different
			// locator under this unique key, apply returns ResultUniqueIndexViolation (23505).
			mut = replication.Mutation{
				Kind:  replication.MutationPutAbsentOrEqual,
				Key:   bytes.Clone(entryKey),
				Value: bytes.Clone(intent.Value),
			}
		}
	case distributedtxn.WriteOpDelete:
		if hasPre && pre.found && len(pre.value) > 0 {
			mut = replication.Mutation{
				Kind:                replication.MutationDeleteDigestEqual,
				Key:                 bytes.Clone(entryKey),
				ExpectedValueLength: uint64(len(pre.value)),
				ExpectedValueDigest: replication.Digest(sha256.Sum256(pre.value)),
			}
			observedCheck = hasObs
		} else {
			// Key was inserted and deleted within the same transaction and does
			// not exist in committed storage: assert it remains absent on shard.
			mut = replication.Mutation{
				Kind: replication.MutationCheckAbsent,
				Key:  bytes.Clone(entryKey),
			}
			observedCheck = hasObs
		}
	default:
		return 0, replication.Mutation{}, 0, 0, false, ErrReplicatedTransaction
	}
	return profile.Relation, mut, uint32(bucket), bits, observedCheck, nil
}

// buildGlobalIndexReadCheckMutation constructs an atomic shard-side SSI read
// assertion (MutationCheckDigestEqual / MutationCheckAbsent) for a read-only
// global index key observed during a serializable transaction.
func (s *ReplicatedShardParticipantStore) buildGlobalIndexReadCheckMutation(
	snap *Snapshot,
	key []byte,
	obs observedKeySnapshot,
) (replication.RelationID, replication.Mutation, uint32, uint8, bool) {
	idxMeta, profile, spec, entryKey, err := s.resolveGlobalIndexRelation(snap, key)
	if err != nil {
		return 0, replication.Mutation{}, 0, 0, false
	}
	if len(entryKey) > replication.MaxMutationKeyBytes ||
		(profile.MaxKeyBytes > 0 && len(entryKey) > int(profile.MaxKeyBytes)) {
		return 0, replication.Mutation{}, 0, 0, false
	}
	bits := spec.EffectiveBucketBits()
	point, _, ok := distribution.NativePointForEncodedTuplePrefix(entryKey, int(idxMeta.PathCount), bits)
	if !ok {
		return 0, replication.Mutation{}, 0, 0, false
	}
	bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits)
	if !bucketOK {
		return 0, replication.Mutation{}, 0, 0, false
	}
	var mut replication.Mutation
	if obs.found {
		mut = replication.Mutation{
			Kind:                replication.MutationCheckDigestEqual,
			Key:                 bytes.Clone(entryKey),
			ExpectedValueLength: obs.length,
			ExpectedValueDigest: replication.Digest(obs.hash),
		}
	} else {
		mut = replication.Mutation{
			Kind: replication.MutationCheckAbsent,
			Key:  bytes.Clone(entryKey),
		}
	}
	return profile.Relation, mut, uint32(bucket), bits, true
}

// checkLocalUniqueGlobalIndexConflictForIntents distinguishes a concurrent
// UNIQUE global index write collision (SQLSTATE 23505) from a read-only SSI
// conflict (SQLSTATE 40001) when a transaction both read and staged a Put on
// the same unique global index key.
func checkLocalUniqueGlobalIndexConflictForIntents(
	snap *Snapshot,
	g *replicatedParticipantGroup,
	ks *replicatedMVCCKeyState,
	txnID uint64,
	readKey []byte,
	intents []distributedtxn.WriteIntent,
) error {
	if !isDistributedGlobalIndexKey(readKey) {
		return nil
	}
	for _, intent := range intents {
		if intent.Op == distributedtxn.WriteOpPut && bytes.Equal(intent.Key, readKey) {
			return checkLocalUniqueGlobalIndexConflict(snap, g, ks, txnID, intent)
		}
	}
	return nil
}

// checkLocalUniqueGlobalIndexConflict classifies a local MVCC write-write race
// on a UNIQUE global index key as SQLSTATE 23505 when another committed
// transaction already owns the same unique index entry under a different
// locator and this transaction did not observe that prior owner.
func checkLocalUniqueGlobalIndexConflict(
	snap *Snapshot,
	g *replicatedParticipantGroup,
	ks *replicatedMVCCKeyState,
	txnID uint64,
	intent distributedtxn.WriteIntent,
) error {
	if snap == nil || ks == nil || intent.Op != distributedtxn.WriteOpPut {
		return nil
	}
	baseTable, indexName, _, ok := DecodeDistributedGlobalIndexKey(intent.Key)
	if !ok {
		return nil
	}
	idxMeta, found := snap.Index(baseTable, indexName)
	if !found || !idxMeta.Global() || idxMeta.Flags&IndexUnique == 0 {
		return nil
	}
	res := ks.chain.Read(hlc.NewClosedReadCut(ks.latestCommitted), 0)
	if !res.Found || globalIndexLocatorsEqualJSON(res.Entry.Value, intent.Value) {
		return nil
	}
	if obs, hasObs := g.txnReadLocked(txnID, intent.Key); hasObs && obs.matches(true, res.Entry.Value) {
		return nil
	}
	return &ReplicatedDataRefusalError{
		Code:  replicatedstate.ResultUniqueIndexViolation,
		Table: baseTable,
		Index: indexName,
		cause: errReplicatedParticipantRefused,
	}
}

// checkPreImageUniqueGlobalIndexConflict classifies an externally committed
// collision on a UNIQUE global index key (e.g. from another gateway or an
// autocommit write) as SQLSTATE 23505 instead of a generic 40001 conflict.
func checkPreImageUniqueGlobalIndexConflict(
	snap *Snapshot,
	intent distributedtxn.WriteIntent,
	obs observedKeySnapshot,
	pre replicatedPreImage,
) error {
	if snap == nil || intent.Op != distributedtxn.WriteOpPut || !pre.found {
		return nil
	}
	baseTable, indexName, _, ok := DecodeDistributedGlobalIndexKey(intent.Key)
	if !ok {
		return nil
	}
	idxMeta, found := snap.Index(baseTable, indexName)
	if !found || !idxMeta.Global() || idxMeta.Flags&IndexUnique == 0 {
		return nil
	}
	if globalIndexLocatorsEqualJSON(pre.value, intent.Value) || obs.matches(true, pre.value) {
		return nil
	}
	return &ReplicatedDataRefusalError{
		Code:  replicatedstate.ResultUniqueIndexViolation,
		Table: baseTable,
		Index: indexName,
		cause: errReplicatedParticipantRefused,
	}
}

func replicatedParticipantDataRefusalForIntents(
	code uint32,
	snap *Snapshot,
	intents []distributedtxn.WriteIntent,
) error {
	refusal := &ReplicatedDataRefusalError{
		Code:  code,
		cause: errReplicatedParticipantRefused,
	}
	for _, intent := range intents {
		if code == replicatedstate.ResultUniqueIndexViolation {
			if baseTable, indexName, _, ok := DecodeDistributedGlobalIndexKey(intent.Key); ok {
				if snap == nil {
					refusal.Table = baseTable
					refusal.Index = indexName
					return refusal
				}
				if idxMeta, found := snap.Index(baseTable, indexName); found && idxMeta.Flags&IndexUnique != 0 {
					refusal.Table = baseTable
					refusal.Index = indexName
					return refusal
				}
			}
		}
		if refusal.Table == "" {
			if table, _, ok := DecodeDistributedKey(intent.Key); ok {
				refusal.Table = table
			}
		}
	}
	if code == replicatedstate.ResultUniqueIndexViolation && refusal.Index == "" && refusal.Table != "" && snap != nil {
		return newReplicatedDataRefusal(code, snap, refusal.Table, errReplicatedParticipantRefused)
	}
	return refusal
}

// isUniqueViolationErr reports whether err is a 23505 unique or PK violation.
func isUniqueViolationErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, driver.ErrUniqueConstraint) || errors.Is(err, driver.ErrDuplicatePrimaryKey) {
		return true
	}
	var refusal *ReplicatedDataRefusalError
	return errors.As(err, &refusal) && refusal.SQLState() == "23505"
}
