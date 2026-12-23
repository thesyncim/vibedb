package distribution

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/cespare/xxhash/v2"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"

	"github.com/thesyncim/vibedb/internal/orderedkey"
)

// ErrDocumentPoint reports a document that cannot produce the complete,
// scalar placement tuple required by a native distribution.
var ErrDocumentPoint = errors.New("distribution: document placement point")

// DocumentPointProgram is an immutable, compiled vibejson placement program.
// It keeps JSON-pointer parsing and mapper construction out of row scans.
type DocumentPointProgram struct {
	mapper   *NativeMapper
	pointers []vibejson.CompiledPointer
	digest   [sha256.Size]byte
}

var documentPointProgramDomain = []byte("vibedb/document-point-program\x00")

// DocumentPointWorkspace owns reusable structural-index and decoded-string
// storage. One workspace may be reused serially; it must not be shared by
// concurrent calls.
type DocumentPointWorkspace struct {
	entries    []vibejson.IndexEntry
	text       []byte
	encoded    []byte
	encodedBuf [256]byte
}

// CompileDocumentPointProgram compiles one complete ordered placement tuple.
// columns are canonical JSON pointers and are retained only through their
// compiled representation.
func CompileDocumentPointProgram(
	columns []string,
	bucketBits uint8,
) (*DocumentPointProgram, error) {
	if len(columns) == 0 || len(columns) > KeyspaceWidth ||
		!ValidVirtualBucketBits(bucketBits) {
		return nil, fmt.Errorf("%w: invalid placement geometry", ErrDocumentPoint)
	}
	pointers := make([]vibejson.CompiledPointer, len(columns))
	for ordinal, column := range columns {
		pointer, err := vibejson.CompilePointer(column)
		if err != nil {
			return nil, fmt.Errorf("%w: column %d: %v", ErrDocumentPoint, ordinal, err)
		}
		pointers[ordinal] = pointer
	}
	total := len(documentPointProgramDomain) + 8
	for _, column := range columns {
		total += 8 + len(column)
	}
	var fixed [8]byte
	binary.LittleEndian.PutUint32(fixed[0:4], uint32(NativeMapperVersion))
	fixed[4], fixed[5] = bucketBits, byte(len(columns))
	program := &DocumentPointProgram{
		mapper: NewNativeMapperWithBucketBits(len(columns), bucketBits), pointers: pointers,
	}
	if total <= 256 {
		var buf [256]byte
		n := copy(buf[:], documentPointProgramDomain)
		n += copy(buf[n:], fixed[:])
		for _, column := range columns {
			binary.LittleEndian.PutUint64(buf[n:n+8], uint64(len(column)))
			n += 8
			n += copy(buf[n:], column)
		}
		program.digest = sha256.Sum256(buf[:n])
		return program, nil
	}
	h := sha256.New()
	_, _ = h.Write(documentPointProgramDomain)
	_, _ = h.Write(fixed[:])
	for _, column := range columns {
		binary.LittleEndian.PutUint64(fixed[:], uint64(len(column)))
		_, _ = h.Write(fixed[:])
		_, _ = io.WriteString(h, column)
	}
	_ = h.Sum(program.digest[:0])
	return program, nil
}

// Digest returns the immutable mapper, bucket geometry, and ordered compiled
// pointer identity. Artifact builders bind it so the same topology cannot be
// populated with rows produced by a different placement program.
func (p *DocumentPointProgram) Digest() [sha256.Size]byte {
	if p == nil {
		return [sha256.Size]byte{}
	}
	return p.digest
}

// Arity returns the number of scalar components read from every document.
func (p *DocumentPointProgram) Arity() int {
	if p == nil {
		return 0
	}
	return len(p.pointers)
}

// Point parses document once with vibejson, extracts every compiled scalar,
// and returns the native virtual-bucket point. A warmed workspace performs no
// allocation for documents that fit its retained structural/text capacity.
func (p *DocumentPointProgram) Point(
	document []byte,
	workspace *DocumentPointWorkspace,
) (KeyspacePoint, error) {
	if p == nil || p.mapper == nil || workspace == nil || len(p.pointers) == 0 {
		return KeyspacePoint{}, fmt.Errorf("%w: nil program or workspace", ErrDocumentPoint)
	}
	index, err := vibejson.BuildIndex(document, workspace.entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		// Count only when retained storage cannot hold the document. Building
		// the index already validates it, so warm calls need just one scan.
		needed, countErr := vibejson.RequiredIndexEntries(document)
		if countErr != nil {
			return KeyspacePoint{}, fmt.Errorf("%w: invalid JSON: %v", ErrDocumentPoint, countErr)
		}
		workspace.entries = make([]vibejson.IndexEntry, needed)
		index, err = vibejson.BuildIndex(document, workspace.entries)
	}
	if err != nil {
		return KeyspacePoint{}, fmt.Errorf("%w: invalid JSON: %v", ErrDocumentPoint, err)
	}
	root := index.Root()
	var enc []byte
	if cap(workspace.encoded) >= len(workspace.encodedBuf) {
		enc = workspace.encoded[:0]
	} else {
		enc = workspace.encodedBuf[:0]
	}
	for ordinal, pointer := range p.pointers {
		node, found, pointerErr := root.PointerCompiled(pointer)
		if pointerErr != nil {
			return KeyspacePoint{}, fmt.Errorf(
				"%w: column %d: %v", ErrDocumentPoint, ordinal, pointerErr,
			)
		}
		if !found {
			return KeyspacePoint{}, fmt.Errorf(
				"%w: column %d is missing", ErrDocumentPoint, ordinal,
			)
		}
		switch node.Kind() {
		case jsondoc.String:
			if text, ok := node.StringBytes(); ok {
				enc = appendStringScalarBytes(enc, text)
				continue
			}
			if cap(workspace.text) < len(document) {
				workspace.text = make([]byte, 0, len(document))
			}
			var ok bool
			workspace.text, ok = node.AppendText(workspace.text[:0])
			if !ok {
				return KeyspacePoint{}, fmt.Errorf(
					"%w: column %d has an invalid string", ErrDocumentPoint, ordinal,
				)
			}
			enc = appendStringScalarBytes(enc, workspace.text)
		case jsondoc.Number:
			number, ok := node.NumberBytes()
			if !ok {
				return KeyspacePoint{}, fmt.Errorf(
					"%w: column %d has an invalid number", ErrDocumentPoint, ordinal,
				)
			}
			var numOK bool
			enc, numOK = orderedkey.AppendNumber(enc, number, orderedkey.Ascending)
			if !numOK {
				return KeyspacePoint{}, fmt.Errorf(
					"%w: column %d: %v", ErrDocumentPoint, ordinal, &InvalidNumberError{Spelling: string(number)},
				)
			}
		default:
			return KeyspacePoint{}, fmt.Errorf(
				"%w: column %d is not a string or number", ErrDocumentPoint, ordinal,
			)
		}
	}
	if cap(enc) <= 64<<10 {
		workspace.encoded = enc[:0]
	} else {
		workspace.encoded = workspace.encodedBuf[:0]
	}
	_, point, _ := VirtualBucketForHash(xxhash.Sum64(enc), p.mapper.bucketBits)
	return point, nil
}
