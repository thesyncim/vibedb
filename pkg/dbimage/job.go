package dbimage

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

const Directory = ".promotion"
const MaxJob = 4 << 20

// JournalCheckpoint travels with CaughtUp in the checksummed promotion
// record. A zero value means the owner must verify the prefix from the base.
type JournalCheckpoint [65]byte

// JournalCheckpointVersion also identifies an extended private tail ACK.
const JournalCheckpointVersion = 3

// Job is held outside both SQL catalogs. The source is intentionally
// inaccessible after cutover and the target cannot serve until publication.
type Job struct {
	JournalCheckpoint               JournalCheckpoint `json:",omitzero"`
	RaftTail                        bool              `json:",omitempty"`
	CaughtUp                        string            `json:",omitempty"`
	Pending                         string            `json:",omitempty"`
	Online                          string            `json:",omitempty"`
	ID, Root, Source, Listen, Phase string
	Schemas                         []string
	Completed                       int
	Images                          map[string]File
	Procedures                      json.RawMessage `json:",omitempty"`
}

const jobHeader = sha256.Size*2 + 1

func jobDigest(dst, data []byte) {
	sum := sha256.Sum256(data)
	hex.Encode(dst, sum[:])
	dst[jobHeader-1] = '\n'
}

func (j Job) Encode() ([]byte, error) {
	// Reserve the digest prefix in the destination so even a large
	// procedure catalog needs only one copy out of the JSON encoder.
	var buf bytes.Buffer
	var header [jobHeader]byte
	buf.Write(header[:])
	if err := json.NewEncoder(&buf).Encode(&j); err != nil {
		return nil, err
	}
	b := buf.Bytes()[:buf.Len()-1] // drop Encode's trailing newline
	if len(b) > MaxJob {
		return nil, errors.New("promotion manifest too large")
	}
	jobDigest(b, b[jobHeader:])
	return b, nil
}

func ReadJob(root string) (Job, error) {
	var j Job
	b, err := ReadFile(filepath.Join(root, Directory, "job"), MaxJob)
	if err != nil {
		return j, err
	}
	return DecodeJob(root, b)
}

// DecodeJob verifies a bounded record transferred to a promotion voter.
func DecodeJob(root string, b []byte) (Job, error) {
	var j Job
	if len(b) > MaxJob || len(b) <= jobHeader {
		return j, errors.New("invalid promotion job")
	}
	var header [jobHeader]byte
	jobDigest(header[:], b[jobHeader:])
	if !bytes.Equal(b[:jobHeader], header[:]) || json.Unmarshal(b[jobHeader:], &j) != nil || j.Root != root || len(j.ID) != 64 || len(j.Schemas) == 0 {
		return j, errors.New("invalid promotion job")
	}
	return j, nil
}

// RequireActive also gates direct shard startup without the supervisor.
func RequireActive(root string) error {
	_, err := activeJob(root)
	return err
}

// Active reports whether a decoded job is complete and has no pending cut.
func (j *Job) Active() bool {
	return j.Phase == "active" && j.Pending == "" && (!j.RaftTail || j.Online != "") && j.Completed == 3*len(j.Schemas)
}

func activeJob(root string) (Job, error) {
	if _, err := os.Lstat(filepath.Join(root, Directory)); errors.Is(err, os.ErrNotExist) {
		return Job{}, nil
	} else if err != nil {
		return Job{}, err
	}
	j, err := ReadJob(root)
	if err != nil || !j.Active() {
		return Job{}, errors.Join(errors.New("cluster promotion incomplete"), err)
	}
	return j, nil
}

// CheckManifest covers both node and nested group manifests.
func CheckManifest(path string) error {
	_, err := CheckNodeManifest(path)
	return err
}

// CheckNodeManifest also returns the promotion attached to a physical node,
// so all restarts use the exact job which admitted this serving manifest.
func CheckNodeManifest(path string) (Job, error) {
	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return Job{}, err
	}
	root := filepath.Dir(dir)
	job, err := activeJob(root)
	if err != nil {
		return Job{}, err
	}
	return job, RequireActive(filepath.Dir(root))
}
