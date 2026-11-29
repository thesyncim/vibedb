package servicetls

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// ErrReloadKeyChanged reports a reload whose leaf carries a different key
// than the running profile. Peers pin the published ServiceKeyDigest, so
// adopting it in place would silently isolate the node.
var ErrReloadKeyChanged = errors.New("servicetls: reloaded leaf changes the service key")

// ProfileFiles are the operator-owned inputs LoadProfile read at startup.
type ProfileFiles struct {
	Certificate, Key, Roots, IdentityOID string
}

// ReloadableProfile binds one running profile to the files it was loaded
// from. Name is a stable, low-cardinality label ("node", "gateway").
type ReloadableProfile struct {
	Name    string
	Files   ProfileFiles
	Profile *rafttransport.PeerTLS
}

// CredentialReloader renews every running profile of one process from its
// original files. Renewal is in place (PeerTLS.Renew), so every listener,
// dialer, and retained profile authorization derived from a running profile
// follows it; established streams keep their handshake credentials. A reload
// is all-or-nothing: every file is loaded and every candidate validated before
// any profile is renewed, so a refused reload leaves all old credentials in
// force.
type CredentialReloader struct {
	mu       sync.Mutex
	profiles []ReloadableProfile
	validate func(candidates []*rafttransport.PeerTLS) error
	now      func() time.Time
}

// NewCredentialReloader retains the profiles and an optional cross-profile
// validator. validate receives candidates in profile order and must reject a
// set the process could not serve with (for example an embedded gateway the
// node no longer trusts). now is the certificate clock for candidate loading.
func NewCredentialReloader(
	profiles []ReloadableProfile, validate func([]*rafttransport.PeerTLS) error, now func() time.Time,
) (*CredentialReloader, error) {
	if len(profiles) == 0 || now == nil {
		return nil, ErrInvalidProfile
	}
	owned := make([]ReloadableProfile, len(profiles))
	for index, profile := range profiles {
		if profile.Name == "" || profile.Profile == nil {
			return nil, ErrInvalidProfile
		}
		owned[index] = profile
	}
	return &CredentialReloader{profiles: owned, validate: validate, now: now}, nil
}

// Reload re-reads every profile's files and renews all of them, or none.
func (reloader *CredentialReloader) Reload() error {
	if reloader == nil {
		return ErrInvalidProfile
	}
	reloader.mu.Lock()
	defer reloader.mu.Unlock()
	candidates := make([]*rafttransport.PeerTLS, len(reloader.profiles))
	for index, running := range reloader.profiles {
		files := running.Files
		candidate, err := LoadProfile(files.Certificate, files.Key, files.Roots, files.IdentityOID, reloader.now)
		if err != nil {
			return fmt.Errorf("servicetls: reload %s credentials (cert=%s key=%s roots=%s): %w",
				running.Name, files.Certificate, files.Key, files.Roots, err)
		}
		if err = running.Profile.ValidateRenewal(candidate); err != nil {
			if errors.Is(err, rafttransport.ErrPeerCredentialKeyChanged) {
				return fmt.Errorf("%w: %s certificate %s is not for the running key; peers pin the published service-key digest, "+
					"so renew with `vibedb cluster rotate-cert --reuse-key`, or publish a fresh physical peer record for a new key and restart",
					ErrReloadKeyChanged, running.Name, files.Certificate)
			}
			return fmt.Errorf("servicetls: reload %s credentials (cert=%s): %w", running.Name, files.Certificate, err)
		}
		candidates[index] = candidate
	}
	if reloader.validate != nil {
		if err := reloader.validate(candidates); err != nil {
			return fmt.Errorf("servicetls: reloaded credentials rejected: %w", err)
		}
	}
	// Every fixed binding was validated under mu, which is the only renewer of
	// these profiles, so no Renew below can fail and leave a partial set.
	for index, running := range reloader.profiles {
		if err := running.Profile.Renew(candidates[index]); err != nil {
			return fmt.Errorf("servicetls: renew %s credentials: %w", running.Name, err)
		}
	}
	return nil
}

// Summary describes the published credentials for an operator log line.
func (reloader *CredentialReloader) Summary() string {
	if reloader == nil {
		return ""
	}
	var summary strings.Builder
	for index, running := range reloader.profiles {
		leaf, chain := running.Profile.CertificateNotAfter()
		if index != 0 {
			summary.WriteByte(' ')
		}
		fmt.Fprintf(&summary, "%s_not_after=%s %s_chain_not_after=%s",
			running.Name, leaf.UTC().Format(time.RFC3339), running.Name, chain.UTC().Format(time.RFC3339))
	}
	return summary.String()
}

// ServeSignals reloads once per received signal until ctx ends or the
// returned stop function is called; stop unregisters the signal and waits for
// the goroutine. A refused reload is logged and leaves the old credentials in
// force. No timer or file watcher is involved.
func (reloader *CredentialReloader) ServeSignals(
	ctx context.Context, logf func(string, ...any), signals ...os.Signal,
) (stop func()) {
	if reloader == nil || ctx == nil || logf == nil || len(signals) == 0 {
		return func() {}
	}
	received := make(chan os.Signal, 1)
	signal.Notify(received, signals...)
	return reloader.serve(ctx, received, logf, func() { signal.Stop(received) })
}

func (reloader *CredentialReloader) serve(
	ctx context.Context, received <-chan os.Signal, logf func(string, ...any), unregister func(),
) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-received:
				if err := reloader.Reload(); err != nil {
					logf("TLS credential reload refused; previous credentials remain in force: %v", err)
					continue
				}
				logf("TLS credentials reloaded %s", reloader.Summary())
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			unregister()
			cancel()
			<-done
		})
	}
}
