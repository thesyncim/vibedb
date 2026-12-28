package pitr

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

func (s *S3Store) getSigningKey(dateStamp string) []byte {
	if cached := s.signingKey.Load(); cached != nil && cached.dateStamp == dateStamp {
		return cached.key[:]
	}
	derived := deriveSigV4SigningKey(s.secretAccessKey, dateStamp, s.region, s3ServiceName)
	entry := &sigV4KeyCacheEntry{dateStamp: dateStamp}
	copy(entry.key[:], derived)
	s.signingKey.Store(entry)
	return entry.key[:]
}

func (s *S3Store) newSignedRequest(ctx context.Context, method, objectKey string, query url.Values, body []byte, precomputedSHA256 string) (*http.Request, error) {
	u, rawPath := s.buildURL(objectKey, query)

	var bodyReader io.Reader
	payloadHash := emptyPayloadSHA256
	if precomputedSHA256 != "" {
		if !isValidSHA256Hex(precomputedSHA256) {
			return nil, fmt.Errorf("%w: invalid precomputed sha256 digest", ErrCorrupted)
		}
		if len(body) > 0 {
			bodyReader = bytes.NewReader(body)
			payloadHash = precomputedSHA256
		} else if precomputedSHA256 != emptyPayloadSHA256 {
			return nil, fmt.Errorf("%w: precomputed sha256 does not match empty payload", ErrCorrupted)
		}
	} else if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
		sum := sha256.Sum256(body)
		payloadHash = hex.EncodeToString(sum[:])
	}

	req, err := http.NewRequestWithContext(ctx, method, u.String(), bodyReader)
	if err != nil {
		return nil, err
	}
	req.URL.Path = rawPath
	req.URL.RawPath = awsURIEncode(rawPath, false)
	req.Host = u.Host
	if len(body) > 0 {
		req.ContentLength = int64(len(body))
	}
	if s.sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", s.sessionToken)
	}

	now := s.now().UTC()
	dateStamp := now.Format("20060102")
	signingKey := s.getSigningKey(dateStamp)
	signV4WithKey(req, payloadHash, s.accessKeyID, signingKey, s.region, now, dateStamp)
	return req, nil
}

type s3Header struct {
	keyOff int
	keyLen int
	vals   []string
}

func appendCollapsedHeaderVal(dst []byte, s string) []byte {
	s = strings.TrimSpace(s)
	inSpace := false
	for i := range len(s) {
		c := s[i]
		if c == ' ' || c == '\t' {
			if !inSpace {
				dst = append(dst, ' ')
				inSpace = true
			}
			continue
		}
		inSpace = false
		dst = append(dst, c)
	}
	return dst
}

func appendLowerASCII(dst []byte, s string) []byte {
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst
}

func signV4WithKey(req *http.Request, payloadHash, accessKey string, signingKey []byte, region string, now time.Time, dateStamp string) {
	var dateBuf [16]byte
	amzDate := string(now.AppendFormat(dateBuf[:0], "20060102T150405Z"))

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}

	canonicalURI := awsURIEncode(req.URL.Path, false)
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	canonicalQuery := canonicalQueryString(req.URL.Query())

	var hdrBuf [8]s3Header
	var lowerBuf [256]byte
	lower := append(lowerBuf[:0], "host"...)
	var hostVal [1]string
	hostVal[0] = host
	headers := hdrBuf[:0]
	headers = append(headers, s3Header{keyOff: 0, keyLen: len("host"), vals: hostVal[:]})
	for k, vals := range req.Header {
		start := len(lower)
		lower = appendLowerASCII(lower, k)
		lk := lower[start:]
		if string(lk) == "authorization" || string(lk) == "host" {
			lower = lower[:start]
			continue
		}
		headers = append(headers, s3Header{keyOff: start, keyLen: len(lk), vals: vals})
	}
	slices.SortFunc(headers, func(a, b s3Header) int {
		return bytes.Compare(lower[a.keyOff:a.keyOff+a.keyLen], lower[b.keyOff:b.keyOff+b.keyLen])
	})

	var reqBuf [512]byte
	creq := reqBuf[:0]
	creq = append(creq, req.Method...)
	creq = append(creq, '\n')
	creq = append(creq, canonicalURI...)
	creq = append(creq, '\n')
	creq = append(creq, canonicalQuery...)
	creq = append(creq, '\n')

	for i := 0; i < len(headers); {
		key := lower[headers[i].keyOff : headers[i].keyOff+headers[i].keyLen]
		creq = append(creq, key...)
		creq = append(creq, ':')
		first := true
		for i < len(headers) && bytes.Equal(lower[headers[i].keyOff:headers[i].keyOff+headers[i].keyLen], key) {
			for _, v := range headers[i].vals {
				if !first {
					creq = append(creq, ',')
				}
				first = false
				creq = appendCollapsedHeaderVal(creq, v)
			}
			i++
		}
		creq = append(creq, '\n')
	}
	creq = append(creq, '\n')

	signedStart := len(creq)
	firstKey := true
	for i := 0; i < len(headers); {
		key := lower[headers[i].keyOff : headers[i].keyOff+headers[i].keyLen]
		if !firstKey {
			creq = append(creq, ';')
		}
		firstKey = false
		creq = append(creq, key...)
		for i < len(headers) && bytes.Equal(lower[headers[i].keyOff:headers[i].keyOff+headers[i].keyLen], key) {
			i++
		}
	}
	signedEnd := len(creq)
	creq = append(creq, '\n')
	creq = append(creq, payloadHash...)

	canonicalReqSum := sha256.Sum256(creq)
	signedHeaders := creq[signedStart:signedEnd]

	var stsBuf [256]byte
	sts := stsBuf[:0]
	sts = append(sts, sigV4Algorithm...)
	sts = append(sts, '\n')
	sts = append(sts, amzDate...)
	sts = append(sts, '\n')
	scopeStart := len(sts)
	sts = append(sts, dateStamp...)
	sts = append(sts, '/')
	sts = append(sts, region...)
	sts = append(sts, '/')
	sts = append(sts, s3ServiceName...)
	sts = append(sts, '/')
	sts = append(sts, sigV4Terminator...)
	scopeEnd := len(sts)
	sts = append(sts, '\n')
	sts = hex.AppendEncode(sts, canonicalReqSum[:])

	mac := hmac.New(sha256.New, signingKey)
	_, _ = mac.Write(sts)
	var sigBuf [32]byte
	sig := mac.Sum(sigBuf[:0])

	var authBuf [256]byte
	auth := authBuf[:0]
	auth = append(auth, sigV4Algorithm...)
	auth = append(auth, " Credential="...)
	auth = append(auth, accessKey...)
	auth = append(auth, '/')
	auth = append(auth, sts[scopeStart:scopeEnd]...)
	auth = append(auth, ", SignedHeaders="...)
	auth = append(auth, signedHeaders...)
	auth = append(auth, ", Signature="...)
	auth = hex.AppendEncode(auth, sig)
	req.Header.Set("Authorization", string(auth))
}

func deriveSigV4SigningKey(secretKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte(sigV4Terminator))
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(data)
	return mac.Sum(nil)
}

func canonicalQueryString(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	type pair struct {
		k string
		v string
	}
	pairs := make([]pair, 0, len(q))
	for k, vals := range q {
		ek := awsURIEncode(k, true)
		if len(vals) == 0 {
			pairs = append(pairs, pair{k: ek, v: ""})
			continue
		}
		for _, v := range vals {
			pairs = append(pairs, pair{k: ek, v: awsURIEncode(v, true)})
		}
	}
	slices.SortFunc(pairs, func(a, b pair) int {
		if a.k != b.k {
			return strings.Compare(a.k, b.k)
		}
		return strings.Compare(a.v, b.v)
	})
	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func awsURIEncode(s string, encodeSlash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' ||
			(!encodeSlash && c == '/') {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0F])
	}
	return b.String()
}
