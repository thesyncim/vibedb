package storeio

import (
	"errors"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibeexpr/pginput"
)

type TypedIngestColKind = compactprimary.TypedIngestColKind

const (
	TypedIngestInt64   = compactprimary.TypedIngestInt64
	TypedIngestFloat64 = compactprimary.TypedIngestFloat64
	TypedIngestBool    = compactprimary.TypedIngestBool
	TypedIngestBytes   = compactprimary.TypedIngestBytes
)

type TypedIngestColumn = compactprimary.TypedIngestColumn

func mapCompactPrimaryErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, compactprimary.ErrInvalidWrite) && !errors.Is(err, ErrInvalidWrite) {
		return errors.Join(ErrInvalidWrite, err)
	}
	if errors.Is(err, compactprimary.ErrFull) && !errors.Is(err, ErrCommonPrimaryLeafFull) {
		return errors.Join(ErrCommonPrimaryLeafFull, err)
	}
	return err
}

func BuildCompactPrimaryTypedTemplate(quotedKeys []string) ([]byte, int, error) {
	out, n, err := compactprimary.BuildTypedTemplate(quotedKeys)
	return out, n, mapCompactPrimaryErr(err)
}

func AppendOrderedInt64Key(dst []byte, v int64) []byte {
	return compactprimary.AppendOrderedInt64Key(dst, v)
}

// CompactPrimaryTypedIngestEncoder wraps compactprimary.TypedIngestEncoder
// with storeio's page envelope and canonical float formatter.
type CompactPrimaryTypedIngestEncoder struct {
	inner       compactprimary.TypedIngestEncoder
	initialized bool
}

func (e *CompactPrimaryTypedIngestEncoder) ensureInit() {
	if e.initialized {
		return
	}
	e.inner.SetEnvelope(PageHeaderSize, PageTrailerSize, CommonPrimaryLeafMaxExtentBytes)
	e.inner.SetFloatFormatter(pginput.AppendFloat8)
	e.initialized = true
}

func (e *CompactPrimaryTypedIngestEncoder) Reset(quotedKeys []string) error {
	e.ensureInit()
	return mapCompactPrimaryErr(e.inner.Reset(quotedKeys))
}

func (e *CompactPrimaryTypedIngestEncoder) EncodeLeaf(
	keys [][]byte,
	cols []TypedIngestColumn,
	rowStart, rowCount int,
) ([]byte, int, error) {
	e.ensureInit()
	out, class, err := e.inner.EncodeLeaf(keys, cols, rowStart, rowCount)
	return out, class, mapCompactPrimaryErr(err)
}

func (e *CompactPrimaryTypedIngestEncoder) FitLeaf(
	keyAt func(dst []byte, i int) []byte,
	cols []TypedIngestColumn,
	rowStart, remaining, maxRows int,
) (int, []byte, int, error) {
	e.ensureInit()
	n, out, class, err := e.inner.FitLeaf(keyAt, cols, rowStart, remaining, maxRows)
	return n, out, class, mapCompactPrimaryErr(err)
}
