package dbimage

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const Directory = ".promotion"
const MaxJob = 4 << 20

// Job is held outside both SQL catalogs. The source is intentionally
// inaccessible after cutover and the target cannot serve until publication.
type Job struct {
	RaftTail                        bool   `json:",omitempty"`
	CaughtUp                        string `json:",omitempty"`
	Pending                         string `json:",omitempty"`
	Online                          string `json:",omitempty"`
	ID, Root, Source, Listen, Phase string
	Schemas                         []string
	Completed                       int
	Images                          map[string]File
}

func (j Job) Encode() ([]byte, error) {
	b, err := json.Marshal(j)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxJob-65 {
		return nil, errors.New("promotion manifest too large")
	}
	return append(fmt.Appendf(nil, "%x\n", sha256.Sum256(b)), b...), nil
}
func ReadJob(root string) (Job, error) {
	var j Job
	f, err := os.Open(filepath.Join(root, Directory, "job"))
	if err != nil {
		return j, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, MaxJob+1))
	if err != nil {
		return j, err
	}
	if len(b) <= 65 || len(b) > MaxJob || !bytes.Equal(b[:65], fmt.Appendf(nil, "%x\n", sha256.Sum256(b[65:]))) || json.Unmarshal(b[65:], &j) != nil || j.Root != root || len(j.ID) != 64 || len(j.Schemas) == 0 {
		return j, errors.New("invalid promotion job")
	}
	return j, nil
}

// RequireActive also gates direct shard startup without the supervisor.
func RequireActive(root string) error {
	if _, err := os.Lstat(filepath.Join(root, Directory)); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	j, err := ReadJob(root)
	if err != nil || j.Phase != "active" || j.Pending != "" || (j.RaftTail && j.Online == "") || j.Completed != 3*len(j.Schemas) {
		return errors.Join(errors.New("cluster promotion incomplete"), err)
	}
	return nil
}

// CheckManifest covers both node and nested group manifests.
func CheckManifest(path string) error {
	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return err
	}
	root := filepath.Dir(dir)
	if err = RequireActive(root); err != nil {
		return err
	}
	return RequireActive(filepath.Dir(root))
}
