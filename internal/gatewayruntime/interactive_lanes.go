package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/storeio"
	vibejson "github.com/thesyncim/vibejson"
)

// interactiveLaneEntry is one persisted interactive-commit issuer lane: the
// installation its catalog grant is opened under and the secret its request
// IDs are derived from.
type interactiveLaneEntry struct {
	Installation replication.ID128
	Secret       [32]byte
}

type interactiveLaneRecord struct {
	Version   uint32
	Authority serviceauthz.Authority
	Lanes     []interactiveLaneEntry
}

// interactiveLaneStore is the gateway's durable record of its interactive
// commit lanes. It is written once, before any lane's grant is opened, so a
// restarted gateway reopens the same lanes (OpenIssuer is idempotent per
// installation) and opens no new grant, and a failed open reuses the same
// installation on its next attempt. The sequence of each lane is never
// stored here: it is read from the lane's ledger high-water row.
type interactiveLaneStore struct {
	lock   *os.File
	record interactiveLaneRecord
}

func openInteractiveLaneStore(path string, authority serviceauthz.Authority, lanes int) (_ *interactiveLaneStore, err error) {
	if path == "" || !authority.Valid() || lanes <= 0 {
		return nil, errInvalidDurableRequestAdapter
	}
	for _, name := range []string{path, path + ".lock"} {
		info, statErr := os.Lstat(name)
		if statErr == nil && !info.Mode().IsRegular() {
			return nil, errInvalidDurableRequestAdapter
		}
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return nil, statErr
		}
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = storeio.LockWriter(lock); err != nil {
		_ = lock.Close()
		return nil, err
	}
	store := &interactiveLaneStore{lock: lock}
	defer func() {
		if err != nil {
			_ = store.Close()
		}
	}()
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		store.record = interactiveLaneRecord{Version: 1, Authority: authority, Lanes: make([]interactiveLaneEntry, lanes)}
		for index := range store.record.Lanes {
			lane := &store.record.Lanes[index]
			if _, err = io.ReadFull(rand.Reader, lane.Installation[:]); err != nil {
				return nil, err
			}
			if _, err = io.ReadFull(rand.Reader, lane.Secret[:]); err != nil {
				return nil, err
			}
		}
		if err = writeInteractiveLaneRecord(path, &store.record); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	default:
		if len(raw) <= sha256.Size || len(raw) > 64<<10 {
			return nil, interactiveLaneFileDamaged(path)
		}
		digest := sha256.Sum256(raw[sha256.Size:])
		if !bytes.Equal(raw[:sha256.Size], digest[:]) {
			return nil, interactiveLaneFileDamaged(path)
		}
		if err = vibejson.Unmarshal(raw[sha256.Size:], &store.record); err != nil {
			return nil, err
		}
	}
	record := &store.record
	if record.Version != 1 || record.Authority != authority || len(record.Lanes) != lanes {
		return nil, interactiveLaneFileDamaged(path)
	}
	seen := make(map[replication.ID128]bool, lanes)
	for _, lane := range record.Lanes {
		if lane.Installation == (replication.ID128{}) || lane.Secret == ([32]byte{}) || seen[lane.Installation] {
			return nil, interactiveLaneFileDamaged(path)
		}
		seen[lane.Installation] = true
	}
	return store, nil
}

// interactiveLaneFileDamaged refuses to start on a lane file that is torn,
// corrupt, or written for another authority or pool size. Nothing is
// repaired automatically: the file holds the only copy of each lane's
// request secret. Removing it lets the gateway start with eight new lanes;
// the old lanes' catalog grants and ledger high-water rows, and every request
// those lanes admitted that was not yet reclaimed, then stay in the ledger
// for good, since no process can name those requests again.
func interactiveLaneFileDamaged(path string) error {
	return fmt.Errorf("gatewayruntime: interactive commit lane file %s is torn, corrupt, or belongs to another "+
		"gateway authority; remove it to start with new lanes (the old lanes' unreclaimed ledger rows then stay "+
		"in the ledger permanently): %w", path, errInvalidDurableRequestAdapter)
}

// writeInteractiveLaneRecord publishes record with a digest prefix through
// a synced temporary file, a rename, and a directory sync.
func writeInteractiveLaneRecord(path string, record *interactiveLaneRecord) (err error) {
	raw, err := vibejson.Marshal(record)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(raw)
	name := path + ".pending"
	if err = os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(name)
	if _, err = file.Write(digest[:]); err == nil {
		_, err = file.Write(raw)
	}
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// opener opens the persisted lane of a pool slot through issuers.
func (store *interactiveLaneStore) opener(
	issuers interface {
		OpenIssuerLane(context.Context, serviceauthz.Authority, gateway.ReplicatedIssuerOpen) (gateway.ReplicatedIssuerLaneGrant, error)
	},
) gateway.InteractiveCommitLaneOpener {
	authority := store.record.Authority
	return func(ctx context.Context, slot int) (gateway.InteractiveCommitLaneIdentity, error) {
		if slot < 0 || slot >= len(store.record.Lanes) {
			return gateway.InteractiveCommitLaneIdentity{}, errInvalidDurableRequestAdapter
		}
		lane := store.record.Lanes[slot]
		grant, err := issuers.OpenIssuerLane(ctx, authority,
			gateway.ReplicatedIssuerOpen{Installation: lane.Installation, Epoch: 1})
		if err != nil {
			return gateway.InteractiveCommitLaneIdentity{}, err
		}
		if grant.Installation != lane.Installation || grant.Epoch != 1 {
			return gateway.InteractiveCommitLaneIdentity{}, errInvalidDurableRequestAdapter
		}
		return gateway.InteractiveCommitLaneIdentity{
			Scope: grant.Scope, TenantDigest: grant.TenantDigest, Principal: grant.Principal,
			IssuerEpoch: grant.Epoch, IssuerLane: grant.Lane, RequestSecret: lane.Secret,
		}, nil
	}
}

func (store *interactiveLaneStore) Close() error {
	if store == nil || store.lock == nil {
		return nil
	}
	err := errors.Join(storeio.UnlockWriter(store.lock), store.lock.Close())
	store.lock = nil
	return err
}
