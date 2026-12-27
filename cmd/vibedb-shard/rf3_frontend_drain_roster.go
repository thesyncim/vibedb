package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/servicetls"
	vibejson "github.com/thesyncim/vibejson"
)

func newRF3CanonicalSourceTransport(
	profile *rafttransport.PeerTLS, endpoints []servicetls.Endpoint, deadline rafttransport.DeadlineFunc,
) (*servicetls.Client, error) {
	if profile == nil || len(endpoints) == 0 || deadline == nil {
		return nil, errRF3FrontendDrainPreparedAckReaderUnavailable
	}
	return servicetls.NewClient(servicetls.ClientOptions{
		TLS: profile.WithLocalServiceConnections(), Class: rafttransport.TrafficShardControl,
		Endpoints: endpoints, Dial: func(ctx context.Context, address string) (net.Conn, error) {
			return (&net.Dialer{Timeout: rf3NetworkTimeout}).DialContext(ctx, "tcp", address)
		}, HandshakeDeadline: deadline, MaxConnections: len(endpoints), MaxHandshakes: len(endpoints),
	})
}

func rf3CanonicalSourceSeedEndpoints(
	seeds map[rafttransport.NodeID]nodecontrol.BootstrapGatewaySeed,
) []servicetls.Endpoint {
	keys := make([]rafttransport.NodeID, 0, len(seeds))
	for node := range seeds {
		keys = append(keys, node)
	}
	slices.SortFunc(keys, func(left, right rafttransport.NodeID) int { return bytes.Compare(left[:], right[:]) })
	endpoints := make([]servicetls.Endpoint, 0, len(keys))
	for _, node := range keys {
		seed := seeds[node]
		if seed.Valid() {
			endpoints = append(endpoints, servicetls.Endpoint{Address: seed.ControlAddress, Node: seed.NodeID})
		}
	}
	return endpoints
}

func cloneRF3CanonicalSourceSeeds(
	seeds map[rafttransport.NodeID]nodecontrol.BootstrapGatewaySeed,
) map[rafttransport.NodeID]nodecontrol.BootstrapGatewaySeed {
	copySeeds := make(map[rafttransport.NodeID]nodecontrol.BootstrapGatewaySeed, len(seeds))
	for node, seed := range seeds {
		copySeeds[node] = seed
	}
	return copySeeds
}

const (
	rf3CanonicalSourceRosterFormat   = 1
	rf3CanonicalSourceRosterMaxBytes = 128 << 10
)

var errRF3CanonicalSourceRoster = errors.New("vibedb-shard: invalid canonical source roster")

// rf3CanonicalSourceRoster is a durable learned source set. Manifest seeds
// establish the first trust edge; subsequent exact source cuts replace this
// bounded set and floor as one atomic file so removal of an original catalog
// voter cannot strand a recovering physical receiver.
type rf3CanonicalSourceRoster struct {
	Format uint16                                `json:"format"`
	Floor  frontenddrain.PreparedAckCutReadFloor `json:"floor"`
	Seeds  []nodecontrol.BootstrapGatewaySeed    `json:"seeds"`
}

func loadRF3CanonicalSourceRoster(path string) (*rf3CanonicalSourceRoster, error) {
	if path == "" {
		return nil, errRF3CanonicalSourceRoster
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= sha256.Size || info.Size() > rf3CanonicalSourceRosterMaxBytes {
		return nil, errors.Join(errRF3CanonicalSourceRoster, err)
	}
	raw, err := io.ReadAll(io.LimitReader(file, rf3CanonicalSourceRosterMaxBytes+1))
	if err != nil || len(raw) <= sha256.Size || len(raw) > rf3CanonicalSourceRosterMaxBytes {
		return nil, errors.Join(errRF3CanonicalSourceRoster, err)
	}
	body, trailer := raw[:len(raw)-sha256.Size], raw[len(raw)-sha256.Size:]
	digest := sha256.Sum256(body)
	if !bytes.Equal(trailer, digest[:]) {
		return nil, errRF3CanonicalSourceRoster
	}
	var roster rf3CanonicalSourceRoster
	if err = vibejson.Unmarshal(body, &roster); err != nil {
		return nil, errors.Join(errRF3CanonicalSourceRoster, err)
	}
	canonical, err := vibejson.Marshal(&roster)
	if err != nil || !bytes.Equal(canonical, body) || roster.Format != rf3CanonicalSourceRosterFormat || !roster.Floor.Valid() ||
		len(roster.Seeds) == 0 || len(roster.Seeds) > frontenddrain.MaxPreparedAckSourceRoster {
		return nil, errors.Join(errRF3CanonicalSourceRoster, err)
	}
	seenNodes := make(map[rafttransport.NodeID]struct{}, len(roster.Seeds))
	var seenAddresses bytemap.Set
	seenAddresses.Reserve(len(roster.Seeds))
	for index, seed := range roster.Seeds {
		if !seed.Valid() || index > 0 && bytes.Compare(roster.Seeds[index-1].NodeID[:], seed.NodeID[:]) >= 0 {
			return nil, errRF3CanonicalSourceRoster
		}
		if _, found := seenNodes[seed.NodeID]; found {
			return nil, errRF3CanonicalSourceRoster
		}
		if !seenAddresses.AddString(seed.ControlAddress) {
			return nil, errRF3CanonicalSourceRoster
		}
		seenNodes[seed.NodeID] = struct{}{}
	}
	return &roster, nil
}

func persistRF3CanonicalSourceRoster(path string, roster rf3CanonicalSourceRoster) error {
	if path == "" || roster.Format != rf3CanonicalSourceRosterFormat || !roster.Floor.Valid() ||
		len(roster.Seeds) == 0 || len(roster.Seeds) > frontenddrain.MaxPreparedAckSourceRoster {
		return errRF3CanonicalSourceRoster
	}
	canonical, err := vibejson.Marshal(&roster)
	if err != nil || len(canonical) == 0 || len(canonical)+sha256.Size > rf3CanonicalSourceRosterMaxBytes {
		return errors.Join(errRF3CanonicalSourceRoster, err)
	}
	digest := sha256.Sum256(canonical)
	raw := append(append([]byte(nil), canonical...), digest[:]...)
	if info, statErr := os.Lstat(path); statErr == nil && !info.Mode().IsRegular() {
		return errRF3CanonicalSourceRoster
	} else if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return errors.Join(errRF3CanonicalSourceRoster, statErr)
	}
	directory := filepath.Dir(path)
	temporary, err := os.CreateTemp(directory, ".frontend-drain-source-roster-*")
	if err != nil {
		return errors.Join(errRF3CanonicalSourceRoster, err)
	}
	temporaryPath := temporary.Name()
	keep := false
	defer func() {
		_ = temporary.Close()
		if !keep {
			_ = os.Remove(temporaryPath)
		}
	}()
	if err = temporary.Chmod(0o600); err == nil {
		var written int
		written, err = temporary.Write(raw)
		if err == nil && written != len(raw) {
			err = io.ErrShortWrite
		}
	}
	if err == nil {
		err = temporary.Sync()
	}
	if closeErr := temporary.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return errors.Join(errRF3CanonicalSourceRoster, err)
	}
	if err = os.Rename(temporaryPath, path); err != nil {
		return errors.Join(errRF3CanonicalSourceRoster, err)
	}
	keep = true
	directoryFile, err := os.Open(directory)
	if err != nil {
		return errors.Join(errRF3CanonicalSourceRoster, err)
	}
	if err = directoryFile.Sync(); err == nil {
		err = directoryFile.Close()
	} else {
		_ = directoryFile.Close()
	}
	if err != nil {
		return errors.Join(errRF3CanonicalSourceRoster, err)
	}
	return nil
}

func rf3CanonicalSourceSeedsFromCut(cut frontenddrain.PreparedAckCut) ([]nodecontrol.BootstrapGatewaySeed, error) {
	if !cut.Valid() || len(cut.SourceRoster) == 0 || len(cut.SourceRoster) > frontenddrain.MaxPreparedAckSourceRoster {
		return nil, errRF3CanonicalSourceRoster
	}
	seeds := make([]nodecontrol.BootstrapGatewaySeed, 0, len(cut.SourceRoster))
	for _, source := range cut.SourceRoster {
		seed := nodecontrol.BootstrapGatewaySeed{NodeID: source.NodeID, Incarnation: source.Incarnation,
			ControlAddress: source.ControlAddress, SPKIPinDigest: replication.Digest(source.SPKIPinDigest)}
		if !seed.Valid() {
			return nil, errRF3CanonicalSourceRoster
		}
		seeds = append(seeds, seed)
	}
	slices.SortFunc(seeds, func(left, right nodecontrol.BootstrapGatewaySeed) int {
		return bytes.Compare(left.NodeID[:], right.NodeID[:])
	})
	for index := 1; index < len(seeds); index++ {
		if seeds[index-1].NodeID == seeds[index].NodeID || seeds[index-1].ControlAddress == seeds[index].ControlAddress {
			return nil, errRF3CanonicalSourceRoster
		}
	}
	return seeds, nil
}

func rf3FrontendDrainPreparedAckSeedEndpoints(
	seeds []nodecontrol.BootstrapGatewaySeed,
	destination map[rafttransport.NodeID]nodecontrol.BootstrapGatewaySeed,
) ([]servicetls.Endpoint, error) {
	if len(seeds) == 0 {
		return nil, nil
	}
	endpoints := make([]servicetls.Endpoint, 0, len(seeds))
	var seenAddresses bytemap.Set
	seenAddresses.Reserve(len(seeds))
	for _, seed := range seeds {
		if !seed.Valid() {
			return nil, errRF3FrontendDrainPreparedAckReaderUnavailable
		}
		if _, found := destination[seed.NodeID]; found {
			return nil, errRF3FrontendDrainPreparedAckReaderUnavailable
		}
		if !seenAddresses.AddString(seed.ControlAddress) {
			return nil, errRF3FrontendDrainPreparedAckReaderUnavailable
		}
		destination[seed.NodeID] = seed
		endpoints = append(endpoints, servicetls.Endpoint{Address: seed.ControlAddress, Node: seed.NodeID})
	}
	return endpoints, nil
}
