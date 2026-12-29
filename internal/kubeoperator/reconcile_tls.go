package kubeoperator

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"
)

type tlsInspection struct {
	secretName      string
	hash            string
	resourceVersion string
	valid           bool
	condStatus      ConditionStatus
	reason          string
	message         string
}

func newTLSInspection(secretName, hash, rv string, valid bool, reason, msg string) tlsInspection {
	condStatus := ConditionFalse
	if valid {
		condStatus = ConditionTrue
	}
	return tlsInspection{
		secretName:      secretName,
		hash:            hash,
		resourceVersion: rv,
		valid:           valid,
		condStatus:      condStatus,
		reason:          reason,
		message:         msg,
	}
}

func (r *Reconciler) inspectTLS(ctx context.Context, cluster *VibeDBCluster) (tlsInspection, error) {
	if cluster.Spec.TLS.SecretName == "" {
		return newTLSInspection("", "", "", true, "TLSNotConfigured", "no custom TLS secret configured"), nil
	}
	secret, err := r.Client.GetSecret(ctx, cluster.Metadata.Namespace, cluster.Spec.TLS.SecretName)
	if err != nil {
		if IsNotFound(err) {
			return newTLSInspection(cluster.Spec.TLS.SecretName, "", "", false, "SecretNotFound",
				fmt.Sprintf("TLS secret %q not found", cluster.Spec.TLS.SecretName)), nil
		}
		return tlsInspection{}, err
	}
	// Hashing and certificate checks use the same deterministic key order.
	var keyBuf [16]string
	keys := slices.AppendSeq(keyBuf[:0], maps.Keys(secret.Data))
	split := len(keys)
	keys = slices.AppendSeq(keys, maps.Keys(secret.StringData))
	dataKeys, stringKeys := keys[:split:split], keys[split:]
	slices.Sort(dataKeys)
	slices.Sort(stringKeys)
	hash := secret.dataHash(dataKeys, stringKeys)
	rv := secret.Metadata.ResourceVersion
	now := r.now()
	rotationWindow := parseDurationOr(cluster.Spec.TLS.RotationInterval, 0)

	var earliestExpiry time.Time
	certsChecked := 0
	checkPEM := func(key string, raw []byte) (tlsInspection, bool) {
		for rest := raw; len(rest) > 0; {
			var block *pem.Block
			block, rest = pem.Decode(rest)
			if block == nil {
				break
			}
			if block.Type != "CERTIFICATE" {
				continue
			}
			cert, parseErr := x509.ParseCertificate(block.Bytes)
			if parseErr != nil {
				return newTLSInspection(secret.Metadata.Name, hash, rv, false, "CertificateParseError",
					fmt.Sprintf("invalid certificate in %s/%s: %v", secret.Metadata.Name, key, parseErr)), false
			}
			certsChecked++
			if now.After(cert.NotAfter) {
				return newTLSInspection(secret.Metadata.Name, hash, rv, false, "CertificateExpired",
					fmt.Sprintf("certificate %s in %s expired at %s", key, secret.Metadata.Name, cert.NotAfter.UTC().Format(time.RFC3339))), false
			}
			if now.Before(cert.NotBefore) {
				return newTLSInspection(secret.Metadata.Name, hash, rv, false, "CertificateNotYetValid",
					fmt.Sprintf("certificate %s in %s not valid until %s", key, secret.Metadata.Name, cert.NotBefore.UTC().Format(time.RFC3339))), false
			}
			if earliestExpiry.IsZero() || cert.NotAfter.Before(earliestExpiry) {
				earliestExpiry = cert.NotAfter
			}
		}
		return tlsInspection{}, true
	}

	for _, k := range dataKeys {
		if failure, ok := checkPEM(k, secret.Data[k]); !ok {
			return failure, nil
		}
	}
	for _, k := range stringKeys {
		if failure, ok := checkPEM(k, []byte(secret.StringData[k])); !ok {
			return failure, nil
		}
	}

	if certsChecked > 0 && !earliestExpiry.IsZero() {
		warnWindow := defaultCertWarningAhead
		if rotationWindow > 0 && rotationWindow < warnWindow {
			warnWindow = rotationWindow
		}
		if earliestExpiry.Sub(now) <= warnWindow {
			return newTLSInspection(secret.Metadata.Name, hash, rv, true, "RotationDue",
				fmt.Sprintf("TLS certificate expires at %s; rotation recommended", earliestExpiry.UTC().Format(time.RFC3339))), nil
		}
		return newTLSInspection(secret.Metadata.Name, hash, rv, true, "Valid",
			fmt.Sprintf("verified %d TLS certificate(s); earliest expiry %s", certsChecked, earliestExpiry.UTC().Format(time.RFC3339))), nil
	}
	return newTLSInspection(secret.Metadata.Name, hash, rv, true, "SecretPresent",
		fmt.Sprintf("TLS secret %q present (rv=%s)", secret.Metadata.Name, rv)), nil
}

func (secret *Secret) dataHash(dataKeys, stringKeys []string) string {
	h := sha256.New()
	var sep [1]byte
	writeEntry := func(prefix, k string, v []byte) {
		_, _ = io.WriteString(h, prefix)
		_, _ = io.WriteString(h, k)
		_, _ = h.Write(sep[:])
		_, _ = h.Write(v)
		_, _ = h.Write(sep[:])
	}
	for _, k := range dataKeys {
		writeEntry("d:", k, secret.Data[k])
	}
	for _, k := range stringKeys {
		writeEntry("s:", k, []byte(secret.StringData[k]))
	}
	return hex.EncodeToString(h.Sum(nil))
}
