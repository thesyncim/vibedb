package gateway

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/replication"
)

var (
	nativeFingerprintDomain       = []byte("vibedb/gateway/native-command\x00")
	nativeTopologyAuthorityMarker = []byte{byte(replication.CommandAuthorityTopology)}
)

func nativeCommandFingerprint(command replication.Command) replication.Digest {
	hasher := sha256.New()
	_, _ = hasher.Write(nativeFingerprintDomain)
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.Kind))
	_, _ = hasher.Write(scalar[:])
	if command.AuthorityClass == replication.CommandAuthorityTopology {
		_, _ = hasher.Write(nativeTopologyAuthorityMarker)
	}
	if replication.IsScopedSessionAuthority(command.AuthorityClass) {
		scalar[0] = byte(command.AuthorityClass)
		_, _ = hasher.Write(scalar[:1])
	}
	_, _ = hasher.Write(command.ClusterID[:])
	_, _ = hasher.Write(command.ClusterIncarnation[:])
	binary.LittleEndian.PutUint64(scalar[:], command.TopologyRecoveryEpoch)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.Distribution)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write([]byte(command.Distribution))
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.Shard)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write([]byte(command.Shard))
	binary.LittleEndian.PutUint64(scalar[:], command.AllocationGeneration)
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.ShardIncarnation[:])
	_, _ = hasher.Write(command.GroupID[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ReplicaSetVersion)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ActivePolicyGeneration)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ProtectionEpoch)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.OwnershipEpoch)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.SchemaGeneration)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.RoutingVersion)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.RouteGeneration)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.Tenant)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.Tenant)
	_, _ = hasher.Write(command.ClientID[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ClientEpoch)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ClientSequence)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.AckThrough)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.ExpectedDeadlineUnixNano))
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.NextDeadlineUnixNano))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.RetryHome[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.Transaction)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.Transaction)
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.ExecutionPin)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.ExecutionPin)
	if command.Kind == replication.CommandRouteGate {
		binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.RouteGate)))
		_, _ = hasher.Write(scalar[:])
		_, _ = hasher.Write(command.RouteGate)
	}
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.SplitCaptureActivation)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.SplitCaptureActivation)
	if command.Kind == replication.CommandSplitCaptureRetire {
		binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.SplitCaptureRetire)))
		_, _ = hasher.Write(scalar[:])
		_, _ = hasher.Write(command.SplitCaptureRetire)
	}
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.Batches)))
	_, _ = hasher.Write(scalar[:])
	for _, batch := range command.Batches {
		binary.LittleEndian.PutUint64(scalar[:], uint64(batch.Relation))
		_, _ = hasher.Write(scalar[:])
		binary.LittleEndian.PutUint64(scalar[:], uint64(len(batch.Mutations)))
		_, _ = hasher.Write(scalar[:])
		for _, mutation := range batch.Mutations {
			kind := uint64(mutation.Kind)
			if mutation.Times != nil {
				kind |= 1 << 8
			}
			binary.LittleEndian.PutUint64(scalar[:], kind)
			_, _ = hasher.Write(scalar[:])
			binary.LittleEndian.PutUint64(scalar[:], uint64(len(mutation.Key)))
			_, _ = hasher.Write(scalar[:])
			_, _ = hasher.Write(mutation.Key)
			binary.LittleEndian.PutUint64(scalar[:], uint64(len(mutation.Value)))
			_, _ = hasher.Write(scalar[:])
			_, _ = hasher.Write(mutation.Value)
			binary.LittleEndian.PutUint64(scalar[:], mutation.ExpectedValueLength)
			_, _ = hasher.Write(scalar[:])
			_, _ = hasher.Write(mutation.ExpectedValueDigest[:])
			if mutation.Times != nil {
				_, _ = hasher.Write(mutation.Times[:])
			}
		}
	}
	var result replication.Digest
	_ = hasher.Sum(result[:0])
	return result
}
