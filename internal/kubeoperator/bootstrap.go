package kubeoperator

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibejson"
)

var ErrBootstrap = errors.New("kubeoperator: invalid bootstrap")

const (
	bootstrapFormat        = 1
	bootstrapOID           = "1.3.6.1.4.1.32473.1.1"
	bootstrapBundleName    = "bootstrap.yaml"
	bootstrapStateName     = "bootstrap-state.vibejson"
	bootstrapBundlePending = ".bootstrap.yaml.pending"
	bootstrapStatePending  = ".bootstrap-state.vibejson.pending"
	bootstrapBundleWrite   = ".bootstrap.yaml.write"
	bootstrapStateWrite    = ".bootstrap-state.vibejson.write"
)

type BootstrapConfig struct {
	Namespace         string
	StateDirectory    string
	ManifestConfigMap string
	TLSSecret         string
	GatewayConfigMap  string
	GatewayTLSSecret  string
	Now               func() time.Time
}

type BootstrapResult struct {
	ShardNodeIDs  [9]string
	GatewayNodeID string
	ClientNodeID  string
	Bytes         int
}

type bootstrapState struct {
	Format            uint16    `json:"format"`
	Namespace         string    `json:"namespace"`
	ManifestConfigMap string    `json:"manifest_config_map"`
	TLSSecret         string    `json:"tls_secret"`
	GatewayConfigMap  string    `json:"gateway_config_map"`
	GatewayTLSSecret  string    `json:"gateway_tls_secret"`
	ShardNodeIDs      [9]string `json:"shard_node_ids"`
	GatewayNodeID     string    `json:"gateway_node"`
	ClientNodeID      string    `json:"client_node"`
	BundleBytes       uint64    `json:"bundle_bytes"`
	BundleDigest      string    `json:"bundle_digest"`
}

// LoadBootstrapState opens the authenticated committed bootstrap cut and
// returns the renderer identities without exposing private key material.
func LoadBootstrapState(stateDirectory string) (BootstrapResult, error) {
	if !validBootstrapStateDirectory(stateDirectory) {
		return BootstrapResult{}, ErrBootstrap
	}
	raw, err := os.ReadFile(filepath.Join(stateDirectory, bootstrapStateName))
	if err != nil {
		return BootstrapResult{}, err
	}
	var state bootstrapState
	if vibejson.Unmarshal(raw, &state) != nil {
		return BootstrapResult{}, ErrBootstrap
	}
	config := BootstrapConfig{Namespace: state.Namespace, StateDirectory: stateDirectory,
		ManifestConfigMap: state.ManifestConfigMap, TLSSecret: state.TLSSecret,
		GatewayConfigMap: state.GatewayConfigMap, GatewayTLSSecret: state.GatewayTLSSecret}
	bundle, recovered, found, err := recoverBootstrap(config)
	if err != nil || !found || recovered != state {
		return BootstrapResult{}, errors.Join(ErrBootstrap, err)
	}
	return bootstrapResult(state, len(bundle)), nil
}

func Bootstrap(writer io.Writer, config BootstrapConfig) (BootstrapResult, error) {
	if writer == nil || !validBootstrapConfig(config) {
		return BootstrapResult{}, ErrBootstrap
	}
	if err := os.MkdirAll(config.StateDirectory, 0o700); err != nil {
		return BootstrapResult{}, err
	}
	if !validBootstrapStateDirectory(config.StateDirectory) {
		return BootstrapResult{}, ErrBootstrap
	}
	if bundle, state, found, err := recoverBootstrap(config); err != nil {
		return BootstrapResult{}, err
	} else if found {
		_, err = writer.Write(bundle)
		return bootstrapResult(state, len(bundle)), err
	}
	bundle, state, err := buildBootstrap(config, rand.Reader)
	if err != nil {
		return BootstrapResult{}, err
	}
	state.BundleBytes = uint64(len(bundle))
	digest := sha256.Sum256(bundle)
	state.BundleDigest = hex.EncodeToString(digest[:])
	stateRaw, err := vibejson.Marshal(&state)
	if err != nil {
		return BootstrapResult{}, err
	}
	if err = stageBootstrap(config.StateDirectory, bundle, stateRaw); err != nil {
		return BootstrapResult{}, err
	}
	if err = commitBootstrap(config.StateDirectory); err != nil {
		return BootstrapResult{}, err
	}
	_, err = writer.Write(bundle)
	return bootstrapResult(state, len(bundle)), err
}

func bootstrapResult(state bootstrapState, size int) BootstrapResult {
	return BootstrapResult{ShardNodeIDs: state.ShardNodeIDs, GatewayNodeID: state.GatewayNodeID,
		ClientNodeID: state.ClientNodeID, Bytes: size}
}

func validBootstrapConfig(c BootstrapConfig) bool {
	return isDNSLabel(c.Namespace) && isDNSLabel(c.ManifestConfigMap) && isDNSLabel(c.TLSSecret) && isDNSLabel(c.GatewayConfigMap) && isDNSLabel(c.GatewayTLSSecret) && isCanonicalAbsPath(c.StateDirectory) && c.StateDirectory != "/"
}
func validBootstrapStateDirectory(path string) bool {
	if !isCanonicalAbsPath(path) || path == string(filepath.Separator) {
		return false
	}
	info, err := os.Lstat(path)
	return err == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 && info.Mode().Perm()&0o077 == 0
}
func validBootstrapState(s bootstrapState, c BootstrapConfig, bundle []byte) bool {
	if s.Format != bootstrapFormat || s.Namespace != c.Namespace || s.ManifestConfigMap != c.ManifestConfigMap || s.TLSSecret != c.TLSSecret || s.GatewayConfigMap != c.GatewayConfigMap || s.GatewayTLSSecret != c.GatewayTLSSecret || s.BundleBytes != uint64(len(bundle)) || len(s.BundleDigest) != 64 {
		return false
	}
	sum := sha256.Sum256(bundle)
	return s.BundleDigest == hex.EncodeToString(sum[:])
}

func removeIfExists(path string) (bool, error) {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func isOtherErr(err error) bool { return err != nil && !errors.Is(err, os.ErrNotExist) }

func recoverBootstrap(config BootstrapConfig) ([]byte, bootstrapState, bool, error) {
	root := config.StateDirectory
	path := func(name string) string { return filepath.Join(root, name) }
	cleaned := false
	for _, name := range []string{bootstrapBundleWrite, bootstrapStateWrite} {
		removed, err := removeIfExists(path(name))
		if err != nil {
			return nil, bootstrapState{}, false, err
		}
		cleaned = cleaned || removed
	}
	if cleaned {
		if err := syncDirectory(root); err != nil {
			return nil, bootstrapState{}, false, err
		}
	}
	stateRaw, stateErr := os.ReadFile(path(bootstrapStateName))
	bundle, bundleErr := os.ReadFile(path(bootstrapBundleName))
	if stateErr == nil && bundleErr == nil {
		var state bootstrapState
		if vibejson.Unmarshal(stateRaw, &state) != nil || !validBootstrapState(state, config, bundle) {
			return nil, bootstrapState{}, false, ErrBootstrap
		}
		return bundle, state, true, nil
	}
	if isOtherErr(stateErr) || isOtherErr(bundleErr) {
		return nil, bootstrapState{}, false, errors.Join(stateErr, bundleErr)
	}
	pendingStateRaw, pendingStateErr := os.ReadFile(path(bootstrapStatePending))
	pendingBundle, pendingBundleErr := os.ReadFile(path(bootstrapBundlePending))
	if pendingStateErr == nil {
		candidate := pendingBundle
		if pendingBundleErr != nil && bundleErr == nil {
			candidate = bundle
		}
		if len(candidate) == 0 && errors.Is(pendingBundleErr, os.ErrNotExist) && errors.Is(bundleErr, os.ErrNotExist) {
			if err := os.Remove(path(bootstrapStatePending)); err != nil {
				return nil, bootstrapState{}, false, err
			}
			return nil, bootstrapState{}, false, syncDirectory(root)
		}
		var state bootstrapState
		if len(candidate) == 0 || vibejson.Unmarshal(pendingStateRaw, &state) != nil || !validBootstrapState(state, config, candidate) {
			return nil, bootstrapState{}, false, ErrBootstrap
		}
		if bundleErr != nil {
			if err := os.Rename(path(bootstrapBundlePending), path(bootstrapBundleName)); err != nil {
				return nil, bootstrapState{}, false, err
			}
		}
		if err := os.Rename(path(bootstrapStatePending), path(bootstrapStateName)); err != nil {
			return nil, bootstrapState{}, false, err
		}
		return candidate, state, true, syncDirectory(root)
	}
	if isOtherErr(pendingStateErr) || isOtherErr(pendingBundleErr) {
		return nil, bootstrapState{}, false, errors.Join(pendingStateErr, pendingBundleErr)
	}
	if bundleErr == nil || pendingBundleErr == nil {
		return nil, bootstrapState{}, false, ErrBootstrap
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		if err != nil {
			return nil, bootstrapState{}, false, err
		}
		return nil, bootstrapState{}, false, ErrBootstrap
	}
	return nil, bootstrapState{}, false, nil
}

func stageBootstrap(root string, bundle, state []byte) error {
	for _, item := range [2]struct {
		tmp, dst string
		raw      []byte
	}{
		{bootstrapStateWrite, bootstrapStatePending, state},
		{bootstrapBundleWrite, bootstrapBundlePending, bundle},
	} {
		tmpPath := filepath.Join(root, item.tmp)
		if err := writeSyncedFile(tmpPath, item.raw, 0o600, os.O_WRONLY|os.O_CREATE|os.O_EXCL); err != nil {
			return err
		}
		if err := os.Rename(tmpPath, filepath.Join(root, item.dst)); err != nil {
			return err
		}
	}
	return syncDirectory(root)
}

func commitBootstrap(root string) error {
	for _, pair := range [2][2]string{
		{bootstrapBundlePending, bootstrapBundleName},
		{bootstrapStatePending, bootstrapStateName},
	} {
		if err := os.Rename(filepath.Join(root, pair[0]), filepath.Join(root, pair[1])); err != nil {
			return err
		}
		if err := syncDirectory(root); err != nil {
			return err
		}
	}
	return nil
}

func writeSyncedFile(path string, raw []byte, mode os.FileMode, flags int) error {
	f, e := os.OpenFile(path, flags, mode)
	if e != nil {
		return e
	}
	_, we := f.Write(raw)
	return errors.Join(we, f.Sync(), f.Close())
}
func syncDirectory(path string) error {
	d, e := os.Open(path)
	if e != nil {
		return e
	}
	return errors.Join(d.Sync(), d.Close())
}
