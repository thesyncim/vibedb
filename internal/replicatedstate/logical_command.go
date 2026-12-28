package replicatedstate

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replication"
)

type logicalCommandCompactScratch struct {
	key   [replication.MaxMutationKeyBytes]byte
	val   []byte
	times hlc.StatementTimes
}

var logicalCommandCompactScratchPool = memlife.NewPool(func() *logicalCommandCompactScratch {
	return &logicalCommandCompactScratch{val: make([]byte, 0, 1024)}
}, func(s *logicalCommandCompactScratch) bool {
	s.val = memlife.ReuseBytes(s.val, maxNormalBatchRetainedBufferBytes)
	return true
})

var logicalCommandDigestDomain = []byte(
	"vibedb/replicated-state/logical-command\x00",
)

// LogicalCommandDigest binds the stable client operation while deliberately
// excluding AckThrough and physical routing fences. A duplicate can therefore
// advance its cumulative acknowledgement and survive a mutable topology fence
// refresh without changing request identity. The exact ordered mutation bytes
// remain bound independently of the caller-minted fingerprint.
func LogicalCommandDigest(command replication.CommandView) [32]byte {
	h := sha256.New()
	_, _ = h.Write(logicalCommandDigestDomain)
	var marker [1]byte
	marker[0] = byte(command.Kind())
	_, _ = h.Write(marker[:])
	marker[0] = byte(command.AuthorityClass)
	_, _ = h.Write(marker[:])
	_, _ = h.Write(command.ClusterID[:])
	_, _ = h.Write(command.ClusterIncarnation[:])
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(command.Tenant)))
	_, _ = h.Write(length[:])
	_, _ = h.Write(command.Tenant)
	_, _ = h.Write(command.ClientID[:])
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], command.ClientEpoch)
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ClientSequence)
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.ExpectedDeadlineUnixNano))
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.NextDeadlineUnixNano))
	_, _ = h.Write(scalar[:])
	_, _ = h.Write(command.Fingerprint[:])
	_, _ = h.Write(command.RetryHome[:])
	if command.Kind() == replication.CommandTransaction {
		transaction := command.TransactionBytes()
		binary.LittleEndian.PutUint64(length[:], uint64(len(transaction)))
		_, _ = h.Write(length[:])
		_, _ = h.Write(transaction)
	}
	if command.Kind() == replication.CommandRequestLedger {
		ledger := command.RequestLedgerBytes()
		binary.LittleEndian.PutUint64(length[:], uint64(len(ledger)))
		_, _ = h.Write(length[:])
		_, _ = h.Write(ledger)
	}
	if command.Kind() == replication.CommandRouteGate {
		routeGate := command.RouteGateBytes()
		binary.LittleEndian.PutUint64(length[:], uint64(len(routeGate)))
		_, _ = h.Write(length[:])
		_, _ = h.Write(routeGate)
	}
	if command.Kind() == replication.CommandExecutionPin {
		executionPin := command.ExecutionPinBytes()
		binary.LittleEndian.PutUint64(length[:], uint64(len(executionPin)))
		_, _ = h.Write(length[:])
		_, _ = h.Write(executionPin)
	}
	if command.Kind() == replication.CommandRetainedPrune {
		proof, ok := command.RetainedPruneProof()
		if !ok {
			panic("replicatedstate: validated retained prune lost proof")
		}
		for _, digest := range [...]replication.Digest{
			proof.OperationDigest, proof.CertificateDigest, proof.BatchDigest,
			proof.DataChainDigest, proof.EntryDigest, proof.BaseDigest,
		} {
			_, _ = h.Write(digest[:])
		}
		for _, value := range [...]uint64{
			proof.CutApplied, proof.CutTerm, proof.OwnershipEpoch,
			proof.RoutingVersion, proof.RouteGeneration,
		} {
			binary.LittleEndian.PutUint64(scalar[:], value)
			_, _ = h.Write(scalar[:])
		}
		_, _ = h.Write(proof.RetainedRange.Start[:])
		_, _ = h.Write(proof.RetainedRange.End.Point[:])
		if proof.RetainedRange.End.Max {
			marker[0] = 1
		} else {
			marker[0] = 0
		}
		_, _ = h.Write(marker[:])
	}
	if command.Kind() == replication.CommandSplitCaptureRetire {
		retire := command.SplitCaptureRetireBytes()
		binary.LittleEndian.PutUint64(length[:], uint64(len(retire)))
		_, _ = h.Write(length[:])
		_, _ = h.Write(retire)
	}
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.RelationCount()))
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.MutationCount()))
	_, _ = h.Write(scalar[:])
	relations := command.RelationBatches()
	for relations.Next() {
		relation := relations.Batch()
		binary.LittleEndian.PutUint64(scalar[:], uint64(relation.Relation))
		_, _ = h.Write(scalar[:])
		binary.LittleEndian.PutUint64(scalar[:], uint64(relation.MutationCount()))
		_, _ = h.Write(scalar[:])
		writeMutation := func(mutation replication.MutationView) {
			marker[0] = byte(mutation.Kind)
			if mutation.Times != nil {
				marker[0] |= 0x80
			}
			_, _ = h.Write(marker[:])
			binary.LittleEndian.PutUint64(length[:], uint64(len(mutation.Key)))
			_, _ = h.Write(length[:])
			_, _ = h.Write(mutation.Key)
			binary.LittleEndian.PutUint64(length[:], uint64(len(mutation.Value)))
			_, _ = h.Write(length[:])
			_, _ = h.Write(mutation.Value)
			if mutation.Kind == replication.MutationDeleteDigestEqual ||
				mutation.Kind == replication.MutationPutDigestEqual ||
				mutation.Kind == replication.MutationCheckDigestEqual {
				binary.LittleEndian.PutUint64(length[:], mutation.ExpectedValueLength)
				_, _ = h.Write(length[:])
				_, _ = h.Write(mutation.ExpectedValueDigest[:])
			}
			if mutation.Times != nil {
				_, _ = h.Write(mutation.Times[:])
			}
		}
		if relation.IsCompact() {
			cur := replication.AcquireCompactBatchCursor()
			sc := logicalCommandCompactScratchPool.Get()
			tail, err := cur.Open(relation.MutationBytes())
			if err == nil && len(tail) == 0 {
				for {
					mv, ok, decErr := cur.NextMutationInto(sc.key[:0], sc.val[:0], &sc.times)
					if decErr != nil || !ok {
						break
					}
					sc.val = mv.Value
					writeMutation(mv)
				}
			}
			logicalCommandCompactScratchPool.Put(sc)
			cur.Release()
			continue
		}
		mutations := relation.Mutations()
		for mutations.Next() {
			writeMutation(mutations.Mutation())
		}
	}
	var result [32]byte
	_ = h.Sum(result[:0])
	return result
}

func writeHashFrame(h interface{ Write([]byte) (int, error) }, value []byte) {
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(value)))
	_, _ = h.Write(length[:])
	_, _ = h.Write(value)
}
