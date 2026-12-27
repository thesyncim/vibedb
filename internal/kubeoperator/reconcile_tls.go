package kubeoperator

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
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

func (r *Reconciler) inspectTLS(ctx context.Context, cluster *VibeDBCluster) (tlsInspection, error) {
	if cluster.Spec.TLS.SecretName == "" {
		return tlsInspection{
			valid:      true,
			condStatus: ConditionTrue,
			reason:     "TLSNotConfigured",
			message:    "no custom TLS secret configured",
		}, nil
	}
	secret, err := r.Client.GetSecret(ctx, cluster.Metadata.Namespace, cluster.Spec.TLS.SecretName)
	if err != nil {
		if IsNotFound(err) {
			return tlsInspection{
				secretName: cluster.Spec.TLS.SecretName,
				valid:      false,
				condStatus: ConditionFalse,
				reason:     "SecretNotFound",
				message:    fmt.Sprintf("TLS secret %q not found", cluster.Spec.TLS.SecretName),
			}, nil
		}
		return tlsInspection{}, err
	}
	hash := hashSecretData(secret)
	now := r.now()
	var rotationWindow time.Duration
	if cluster.Spec.TLS.RotationInterval != "" {
		if d, parseErr := time.ParseDuration(cluster.Spec.TLS.RotationInterval); parseErr == nil && d > 0 {
			rotationWindow = d
		}
	}

	var earliestExpiry time.Time
	certsChecked := 0
	failCert := func(reason, msg string) *tlsInspection {
		return &tlsInspection{
			secretName:      secret.Metadata.Name,
			hash:            hash,
			resourceVersion: secret.Metadata.ResourceVersion,
			valid:           false,
			condStatus:      ConditionFalse,
			reason:          reason,
			message:         msg,
		}
	}
	checkPEM := func(key string, raw []byte) *tlsInspection {
		rest := raw
		for len(rest) > 0 {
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
				return failCert("CertificateParseError", fmt.Sprintf("invalid certificate in %s/%s: %v", secret.Metadata.Name, key, parseErr))
			}
			certsChecked++
			if now.After(cert.NotAfter) {
				return failCert("CertificateExpired", fmt.Sprintf("certificate %s in %s expired at %s", key, secret.Metadata.Name, cert.NotAfter.UTC().Format(time.RFC3339)))
			}
			if now.Before(cert.NotBefore) {
				return failCert("CertificateNotYetValid", fmt.Sprintf("certificate %s in %s not valid until %s", key, secret.Metadata.Name, cert.NotBefore.UTC().Format(time.RFC3339)))
			}
			if earliestExpiry.IsZero() || cert.NotAfter.Before(earliestExpiry) {
				earliestExpiry = cert.NotAfter
			}
		}
		return nil
	}

	var keyBuf [16]string
	keys := appendSortedMapKeys(keyBuf[:0], secret.Data)
	for _, k := range keys {
		if failure := checkPEM(k, secret.Data[k]); failure != nil {
			return *failure, nil
		}
	}
	sKeys := appendSortedMapKeys(keyBuf[:0], secret.StringData)
	for _, k := range sKeys {
		if failure := checkPEM(k, []byte(secret.StringData[k])); failure != nil {
			return *failure, nil
		}
	}

	if certsChecked > 0 && !earliestExpiry.IsZero() {
		warnWindow := defaultCertWarningAhead
		if rotationWindow > 0 && rotationWindow < warnWindow {
			warnWindow = rotationWindow
		}
		if earliestExpiry.Sub(now) <= warnWindow {
			return tlsInspection{
				secretName:      secret.Metadata.Name,
				hash:            hash,
				resourceVersion: secret.Metadata.ResourceVersion,
				valid:           true,
				condStatus:      ConditionTrue,
				reason:          "RotationDue",
				message:         fmt.Sprintf("TLS certificate expires at %s; rotation recommended", earliestExpiry.UTC().Format(time.RFC3339)),
			}, nil
		}
		return tlsInspection{
			secretName:      secret.Metadata.Name,
			hash:            hash,
			resourceVersion: secret.Metadata.ResourceVersion,
			valid:           true,
			condStatus:      ConditionTrue,
			reason:          "Valid",
			message:         fmt.Sprintf("verified %d TLS certificate(s); earliest expiry %s", certsChecked, earliestExpiry.UTC().Format(time.RFC3339)),
		}, nil
	}

	return tlsInspection{
		secretName:      secret.Metadata.Name,
		hash:            hash,
		resourceVersion: secret.Metadata.ResourceVersion,
		valid:           true,
		condStatus:      ConditionTrue,
		reason:          "SecretPresent",
		message:         fmt.Sprintf("TLS secret %q present (rv=%s)", secret.Metadata.Name, secret.Metadata.ResourceVersion),
	}, nil
}

func appendSortedMapKeys[V any](dst []string, m map[string]V) []string {
	start := len(dst)
	for k := range m {
		dst = append(dst, k)
	}
	slices.Sort(dst[start:])
	return dst
}

func hashSecretData(secret *Secret) string {
	h := sha256.New()
	var keyBuf [16]string
	keys := appendSortedMapKeys(keyBuf[:0], secret.Data)
	var sep [1]byte
	for _, k := range keys {
		_, _ = io.WriteString(h, "d:")
		_, _ = io.WriteString(h, k)
		_, _ = h.Write(sep[:])
		_, _ = h.Write(secret.Data[k])
		_, _ = h.Write(sep[:])
	}
	sKeys := appendSortedMapKeys(keyBuf[:0], secret.StringData)
	for _, k := range sKeys {
		_, _ = io.WriteString(h, "s:")
		_, _ = io.WriteString(h, k)
		_, _ = h.Write(sep[:])
		_, _ = io.WriteString(h, secret.StringData[k])
		_, _ = h.Write(sep[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}
