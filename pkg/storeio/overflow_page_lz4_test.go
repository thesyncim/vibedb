package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/pierrec/lz4/v4"
)

// makeCompressibleLegalDoc synthesizes realistic UTF-8 legal-decision / article
// JSON matching the LexSimplex workload (varied Portuguese legal clauses,
// citations, dates, and case identifiers that compress ~3x-5x under LZ4,
// matching PostgreSQL TOAST LZ4 ratios on real court decisions).
func makeCompressibleLegalDoc(targetBytes int) []byte {
	courts := [...]string{
		"Supremo Tribunal de Justica",
		"Tribunal da Relacao de Lisboa",
		"Tribunal da Relacao do Porto",
		"Tribunal da Relacao de Coimbra",
		"Tribunal Central Administrativo Sul",
		"Tribunal Constitucional",
	}
	topics := [...]string{
		"contrato-promessa de compra e venda",
		"despedimento por justa causa disciplinar",
		"responsabilidade civil extracontratual",
		"arrendamento urbano para habitacao",
		"execucao especifica e sinal em dobro",
		"prescricao ordinaria de obrigacoes pecuniarias",
		"nulidade processual por omissao de pronuncia",
	}
	phrases := [...]string{
		"Nos termos do artigo %d.%d do Codigo Civil, a resolucao contratual exige incumprimento definitivo imputavel ao devedor apos interpelacao admonitoria.",
		"Analisada a prova documental junta aos autos do processo %d/%04d.%dT8LSB, conclui-se pela procedencia parcial do recurso de revista.",
		"A jurisprudencia consolidada desta seccao afirma que o prazo de caducidade de %d dias se conta desde a notificacao valida da decisao recorrida.",
		"Em materia laboral, a proporcionalidade da sancao disciplinar afere-se pelo grau de culpa do trabalhador e pelo prejuizo efetivo na empresa %s.",
		"Quanto as custas processuais fixadas em %d.%02d EUR, responde a parte vencida na proporcao do decaimento apurado na liquidacao de sentenca.",
		"O relator consignou ainda que os juros de mora civis vencidos desde %04d-%02d-%02d incidem sobre o capital em divida ate integral pagamento.",
	}
	entities := [...]string{
		"Sociedade Imobiliaria Atlantico Lda",
		"Construtora Mondego SA",
		"Transportes Tejo Unipessoal",
		"Servicos Juridicos Douro",
		"Cooperativa Agricola Alentejo",
	}
	rng := rand.New(rand.NewPCG(0x1e51a00000000001, uint64(targetBytes)*0x9e3779b97f4a7c15+7))
	var buf bytes.Buffer
	buf.Grow(targetBytes + 512)
	buf.WriteString(`{"id":495601,"kind":"court_decision","jurisdiction":"PT","clauses":[`)
	for i := 0; buf.Len() < targetBytes; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		court := courts[rng.IntN(len(courts))]
		topic := topics[rng.IntN(len(topics))]
		pIdx := rng.IntN(len(phrases))
		var body string
		switch pIdx {
		case 0:
			body = fmt.Sprintf(phrases[0], 100+rng.IntN(900), 1+rng.IntN(9))
		case 1:
			body = fmt.Sprintf(phrases[1], 1000+rng.IntN(8999), 2015+rng.IntN(12), 1+rng.IntN(9))
		case 2:
			body = fmt.Sprintf(phrases[2], 10+rng.IntN(180))
		case 3:
			body = fmt.Sprintf(phrases[3], entities[rng.IntN(len(entities))])
		case 4:
			body = fmt.Sprintf(phrases[4], 150+rng.IntN(9800), rng.IntN(100))
		default:
			body = fmt.Sprintf(phrases[5], 2018+rng.IntN(9), 1+rng.IntN(12), 1+rng.IntN(28))
		}
		fmt.Fprintf(&buf, `{"seq":%d,"ref":"AC-%05d-%04x","court":%q,"topic":%q,"text":%q}`,
			i, 10000+rng.IntN(89999), rng.Uint32()&0xffff, court, topic, body)
	}
	buf.WriteString(`]}`)
	out := buf.Bytes()
	return out[:targetBytes]
}

// makeIncompressibleBlob generates deterministic high-entropy pseudorandom
// bytes that LZ4 cannot compress by >= 12.5%.
func makeIncompressibleBlob(n int) []byte {
	rng := rand.New(rand.NewPCG(0x5eed123456789abc, 0xfedcba9876543210))
	buf := make([]byte, n)
	for i := 0; i < len(buf); i += 8 {
		v := rng.Uint64()
		for j := 0; j < 8 && i+j < len(buf); j++ {
			buf[i+j] = byte(v >> (8 * j))
		}
	}
	return buf
}

func TestOverflowPageLZ4RoundTripAndDiskSavings(t *testing.T) {
	const (
		quantum       = uint32(physicalPageQuantum) // 4 KiB
		maxExtent     = uint32(64 << 10)            // 64 KiB
		nextLogicalID = uint64(10_000)
	)
	fileEnd := uint64(64 << 20) // 64 MiB

	sizes := []struct {
		name      string
		size      int
		minRatio  float64
		pieceSize int // max uncompressed piece size per extent
	}{
		{name: "2KB_article", size: 2 << 10, minRatio: 1.5, pieceSize: 2 << 10},
		{name: "20KB_legal_decision", size: 20 << 10, minRatio: 3.0, pieceSize: 20 << 10},
		{name: "256KB_document", size: 256 << 10, minRatio: 3.0, pieceSize: 64 << 10},
		{name: "1MiB_document", size: 1 << 20, minRatio: 3.0, pieceSize: 64 << 10},
	}

	for _, tc := range sizes {
		t.Run(tc.name, func(t *testing.T) {
			doc := makeCompressibleLegalDoc(tc.size)

			// Compute raw uncompressed chain disk footprint (4 KiB quantum extents).
			rawMaxPiece := int(maxExtent) - PageHeaderSize - PageTrailerSize - OverflowPagePayloadHeaderSize
			var rawDiskBytes uint64
			for off := 0; off < len(doc); {
				n := min(rawMaxPiece, len(doc)-off)
				ext, ok := overflowExtentForStored(n, quantum)
				if !ok {
					t.Fatalf("overflowExtentForStored raw(%d) failed", n)
				}
				rawDiskBytes += uint64(ext)
				off += n
			}

			// Build compressed overflow chain using PrepareOverflowPiece + EncodePreparedOverflowPage.
			var pieces []OverflowPreparedPiece
			var offsets []int
			for off := 0; off < len(doc); {
				n := min(tc.pieceSize, len(doc)-off)
				scratch := make([]byte, lz4.CompressBlockBound(n))
				prep, err := PrepareOverflowPiece(scratch, doc[off:off+n], quantum)
				if err != nil {
					t.Fatalf("PrepareOverflowPiece(off=%d len=%d): %v", off, n, err)
				}
				if !prep.Compressed() {
					t.Fatalf("piece at off=%d (%d B) was not compressed", off, n)
				}
				// Verify OverflowPageCompressedExtentSize agrees exactly.
				gotExt, gotStored, gotComp, err := OverflowPageCompressedExtentSize(doc[off:off+n], quantum)
				if err != nil || gotExt != prep.ExtentSize() || gotStored != prep.StoredLen() || !gotComp {
					t.Fatalf("OverflowPageCompressedExtentSize = (%d,%d,%t,%v), want (%d,%d,true,nil)",
						gotExt, gotStored, gotComp, err, prep.ExtentSize(), prep.StoredLen())
				}
				pieces = append(pieces, prep)
				offsets = append(offsets, off)
				off += n
			}

			// Lay out contiguous refs starting at layout.DataStart.
			layout, err := MutableStoreLayout(quantum)
			if err != nil {
				t.Fatal(err)
			}
			refs := make([]PageRef, len(pieces))
			curOff := layout.DataStart
			var compressedDiskBytes uint64
			var compressedStoredBytes uint64
			for i, p := range pieces {
				refs[i] = PageRef{
					Offset:     curOff,
					LogicalID:  uint64(100 + i),
					Generation: 7,
					Length:     p.ExtentSize(),
					Kind:       PageOverflow,
				}
				curOff += uint64(p.ExtentSize())
				compressedDiskBytes += uint64(p.ExtentSize())
				compressedStoredBytes += uint64(p.StoredLen())
			}

			// Encode every page both via EncodePreparedOverflowPage and via EncodeOverflowPage,
			// verifying byte-for-byte identical sealed pages.
			encodedPages := make([][]byte, len(pieces))
			for i, p := range pieces {
				var next PageRef
				if i+1 < len(refs) {
					next = refs[i+1]
				}
				hdr := OverflowPageHeader{
					StoreID:    testStoreID,
					Generation: 7,
					LogicalID:  refs[i].LogicalID,
					PageSize:   refs[i].Length,
					Total:      uint64(len(doc)),
					Offset:     uint64(offsets[i]),
					Next:       next,
				}
				pagePrepared, err := EncodePreparedOverflowPage(
					make([]byte, hdr.PageSize), hdr, p, fileEnd, nextLogicalID, quantum,
				)
				if err != nil {
					t.Fatalf("EncodePreparedOverflowPage[%d]: %v", i, err)
				}
				rawSlice := doc[offsets[i] : offsets[i]+p.UncompressedLen()]
				pageDirect, err := EncodeOverflowPage(
					make([]byte, hdr.PageSize), hdr, rawSlice, fileEnd, nextLogicalID, quantum,
				)
				if err != nil {
					t.Fatalf("EncodeOverflowPage[%d]: %v", i, err)
				}
				if !bytes.Equal(pagePrepared, pageDirect) {
					t.Fatalf("page %d: EncodePreparedOverflowPage != EncodeOverflowPage", i)
				}
				encodedPages[i] = pageDirect
			}

			// Verify stored payload compression ratio AND on-disk extent savings.
			payloadRatio := float64(len(doc)) / float64(compressedStoredBytes)
			diskRatio := float64(rawDiskBytes) / float64(compressedDiskBytes)
			t.Logf("%s: logical=%d B, stored=%d B (%.2fx payload), rawDisk=%d B -> lz4Disk=%d B (%.2fx disk)",
				tc.name, len(doc), compressedStoredBytes, payloadRatio, rawDiskBytes, compressedDiskBytes, diskRatio)
			if payloadRatio < tc.minRatio {
				t.Fatalf("%s payload compression ratio = %.2fx, want >= %.2fx", tc.name, payloadRatio, tc.minRatio)
			}
			// For >= 20 KB, 4 KiB quantum rounding also yields massive multi-x on-disk extent reduction.
			if tc.size >= 20<<10 && diskRatio < 2.5 {
				t.Fatalf("%s disk extent reduction = %.2fx (raw=%d, lz4=%d), want >= 2.5x",
					tc.name, diskRatio, rawDiskBytes, compressedDiskBytes)
			}

			// Verify decode via all 4 decode APIs: OpenOverflowPage+Data, OpenOverflowPage+AppendData,
			// ReadOverflowPage, and ReadAdmittedCachedOverflowPage.
			var rebuiltData, rebuiltAppend, rebuiltRead, rebuiltAdmitted []byte
			for i, page := range encodedPages {
				view, err := OpenOverflowPage(page, fileEnd, nextLogicalID, quantum)
				if err != nil {
					t.Fatalf("OpenOverflowPage[%d]: %v", i, err)
				}
				if !view.Compressed() || view.Flags() != OverflowFlagLZ4 {
					t.Fatalf("piece %d not marked compressed: flags=%#x", i, view.Flags())
				}
				if view.UncompressedLen() != pieces[i].UncompressedLen() || view.StoredLen() != pieces[i].StoredLen() {
					t.Fatalf("piece %d lengths=(uncomp %d, stored %d), want (%d, %d)",
						i, view.UncompressedLen(), view.StoredLen(), pieces[i].UncompressedLen(), pieces[i].StoredLen())
				}
				if _, err := ValidateOverflowPage(page, fileEnd, nextLogicalID, quantum); err != nil {
					t.Fatalf("ValidateOverflowPage[%d]: %v", i, err)
				}
				rebuiltData = append(rebuiltData, view.Data()...)
				rebuiltAppend, err = view.AppendData(rebuiltAppend)
				if err != nil {
					t.Fatalf("AppendData[%d]: %v", i, err)
				}
				_, rebuiltRead, err = ReadOverflowPage(rebuiltRead, page, fileEnd, nextLogicalID, quantum)
				if err != nil {
					t.Fatalf("ReadOverflowPage[%d]: %v", i, err)
				}
				ph, payload, err := OpenPage(page)
				if err != nil {
					t.Fatalf("OpenPage[%d]: %v", i, err)
				}
				if _, err := ValidateAdmittedCachedOverflowPage(ph, payload, fileEnd, nextLogicalID, quantum); err != nil {
					t.Fatalf("ValidateAdmittedCachedOverflowPage[%d]: %v", i, err)
				}
				_, rebuiltAdmitted, err = ReadAdmittedCachedOverflowPage(rebuiltAdmitted, ph, payload, fileEnd, nextLogicalID, quantum)
				if err != nil {
					t.Fatalf("ReadAdmittedCachedOverflowPage[%d]: %v", i, err)
				}
			}
			for name, got := range map[string][]byte{
				"Data":                           rebuiltData,
				"AppendData":                     rebuiltAppend,
				"ReadOverflowPage":               rebuiltRead,
				"ReadAdmittedCachedOverflowPage": rebuiltAdmitted,
			} {
				if !bytes.Equal(got, doc) {
					t.Fatalf("%s decode mismatch: got %d bytes, want %d", name, len(got), len(doc))
				}
			}
		})
	}
}

func TestOverflowPageLZ4IncompressibleBypassAndSavingsGate(t *testing.T) {
	const (
		quantum       = uint32(physicalPageQuantum)
		nextLogicalID = uint64(100)
	)
	fileEnd := uint64(16 << 20)

	for _, size := range []int{2 << 10, 20 << 10, 256 << 10} {
		t.Run(fmt.Sprintf("random_%dB", size), func(t *testing.T) {
			blob := makeIncompressibleBlob(size)
			ext, storedLen, compressed, err := OverflowPageCompressedExtentSize(blob, quantum)
			if err != nil {
				t.Fatalf("OverflowPageCompressedExtentSize: %v", err)
			}
			if compressed {
				t.Fatalf("random %dB blob unexpectedly compressed to %dB", size, storedLen)
			}
			if storedLen != len(blob) {
				t.Fatalf("random bypass inflated size: stored=%d want=%d", storedLen, len(blob))
			}

			hdr := OverflowPageHeader{
				StoreID:    testStoreID,
				Generation: 5,
				LogicalID:  10,
				PageSize:   ext,
				Total:      uint64(len(blob)),
				Offset:     0,
			}
			page := make([]byte, ext)
			encoded, err := EncodeOverflowPage(page, hdr, blob, fileEnd, nextLogicalID, quantum)
			if err != nil {
				t.Fatalf("EncodeOverflowPage random: %v", err)
			}
			view, err := OpenOverflowPage(encoded, fileEnd, nextLogicalID, quantum)
			if err != nil {
				t.Fatalf("OpenOverflowPage random: %v", err)
			}
			if view.Compressed() || view.Flags() != 0 || view.StoredLen() != len(blob) {
				t.Fatalf("random blob page flags=%#x compressed=%t stored=%d want raw %d",
					view.Flags(), view.Compressed(), view.StoredLen(), len(blob))
			}
			if !bytes.Equal(view.Data(), blob) {
				t.Fatalf("random blob round-trip mismatch")
			}
		})
	}

	// Explicitly verify the exact 12.5% (7/8) gate boundary helper.
	if overflowLZ4SavesSpace(876, 1000) {
		t.Fatal("876/1000 (12.4% saved) must NOT pass the 12.5% savings gate")
	}
	if !overflowLZ4SavesSpace(875, 1000) {
		t.Fatal("875/1000 (12.5% saved) MUST pass the 12.5% savings gate")
	}
	if overflowLZ4SavesSpace(0, 1000) || overflowLZ4SavesSpace(10, 16) {
		t.Fatal("zero compressed length or below-minimum uncompressed length must bypass LZ4")
	}

	// Build a hybrid blob whose ~90% random + ~10% zero tail compresses by ~10%
	// (< 12.5% threshold) and assert raw bypass keeps zero decompression overhead.
	hybrid := makeIncompressibleBlob(10_000)
	clear(hybrid[9_000:])
	ext, storedLen, compressed, err := OverflowPageCompressedExtentSize(hybrid, quantum)
	if err != nil {
		t.Fatal(err)
	}
	if compressed || storedLen != len(hybrid) {
		t.Fatalf("10%%-compressible hybrid crossed 12.5%% gate: ext=%d stored=%d compressed=%t", ext, storedLen, compressed)
	}
}

func TestOverflowPageLZ4CorruptFailsClosed(t *testing.T) {
	const (
		quantum       = uint32(physicalPageQuantum)
		nextLogicalID = uint64(100)
	)
	fileEnd := uint64(16 << 20)
	doc := makeCompressibleLegalDoc(20 << 10)
	ext, _, compressed, err := OverflowPageCompressedExtentSize(doc, quantum)
	if err != nil || !compressed {
		t.Fatalf("setup compressed doc: ext=%d comp=%t err=%v", ext, compressed, err)
	}
	hdr := OverflowPageHeader{
		StoreID:    testStoreID,
		Generation: 11,
		LogicalID:  10,
		PageSize:   ext,
		Total:      uint64(len(doc)),
		Offset:     0,
	}
	basePage, err := EncodeOverflowPage(make([]byte, ext), hdr, doc, fileEnd, nextLogicalID, quantum)
	if err != nil {
		t.Fatalf("EncodeOverflowPage: %v", err)
	}
	baseView, err := OpenOverflowPage(basePage, fileEnd, nextLogicalID, quantum)
	if err != nil || !baseView.Compressed() {
		t.Fatalf("OpenOverflowPage base: comp=%t err=%v", baseView.Compressed(), err)
	}
	storedLen := baseView.StoredLen()
	ph, payload, err := OpenPage(basePage)
	if err != nil {
		t.Fatal(err)
	}
	peek, err := PeekAdmittedCachedOverflowPage(ph, payload, fileEnd, nextLogicalID, quantum)
	if err != nil || peek.Header() != hdr || peek.UncompressedLen() != len(doc) || !peek.Compressed() {
		t.Fatalf("peek: header=%+v err=%v", peek.Header(), err)
	}
	if _, err := PeekAdmittedCachedOverflowPage(ph, payload[:len(payload)-1], fileEnd, nextLogicalID, quantum); !errors.Is(err, ErrOverflowPageCorrupt) {
		t.Fatalf("peek accepted a short payload: %v", err)
	}
	dst := make([]byte, 1, len(doc)+1)
	dst[0] = 42
	if out, err := peek.AppendData(dst); err != nil || len(out) != cap(dst) || &out[0] != &dst[0] || out[0] != 42 || !bytes.Equal(out[1:], doc) {
		t.Fatalf("peek decode: len=%d err=%v", len(out), err)
	}

	assertAllDecodersReject := func(t *testing.T, corrupt []byte) {
		t.Helper()
		if _, err := OpenOverflowPage(corrupt, fileEnd, nextLogicalID, quantum); !errors.Is(err, ErrOverflowPageCorrupt) {
			t.Fatalf("OpenOverflowPage = %v, want ErrOverflowPageCorrupt", err)
		}
		if _, err := ValidateOverflowPage(corrupt, fileEnd, nextLogicalID, quantum); !errors.Is(err, ErrOverflowPageCorrupt) {
			t.Fatalf("ValidateOverflowPage = %v, want ErrOverflowPageCorrupt", err)
		}
		dst := make([]byte, 0, len(doc))
		if _, out, err := ReadOverflowPage(dst, corrupt, fileEnd, nextLogicalID, quantum); !errors.Is(err, ErrOverflowPageCorrupt) || len(out) != 0 {
			t.Fatalf("ReadOverflowPage = (%d, %v), want (0, ErrOverflowPageCorrupt)", len(out), err)
		}
		ph, payload, err := OpenPage(corrupt)
		if err == nil {
			// A resealed bad stream may have a structurally valid header.
			// Deferred decoding must still reject it and preserve the prefix.
			if v, err := PeekAdmittedCachedOverflowPage(ph, payload, fileEnd, nextLogicalID, quantum); err == nil {
				prefix := append(dst, 42)
				if out, err := v.AppendData(prefix); !errors.Is(err, ErrOverflowPageCorrupt) || len(out) != 1 || out[0] != 42 {
					t.Fatalf("deferred decode = (%d, %v)", len(out), err)
				}
			}
			if _, err := AdmittedCachedOverflowPage(ph, payload, fileEnd, nextLogicalID, quantum); !errors.Is(err, ErrOverflowPageCorrupt) {
				t.Fatalf("AdmittedCachedOverflowPage = %v, want ErrOverflowPageCorrupt", err)
			}
			if _, out, err := ReadAdmittedCachedOverflowPage(dst, ph, payload, fileEnd, nextLogicalID, quantum); !errors.Is(err, ErrOverflowPageCorrupt) || len(out) != 0 {
				t.Fatalf("ReadAdmittedCachedOverflowPage = (%d, %v), want (0, ErrOverflowPageCorrupt)", len(out), err)
			}
		}
	}

	cases := []struct {
		name   string
		mutate func(p []byte)
	}{
		{
			name: "bitflip_lz4_stream_resealed",
			mutate: func(p []byte) {
				// Flip multiple token/offset bytes inside the LZ4 stream so it decodes
				// invalidly or to a different size, then reseal the page CRC32C.
				dataStart := PageHeaderSize + OverflowPagePayloadHeaderSize
				p[dataStart] ^= 0xff
				p[dataStart+1] ^= 0xff
				p[dataStart+storedLen/2] ^= 0xff
				resealTestPage(p)
			},
		},
		{
			name: "truncated_lz4_stream_resealed",
			mutate: func(p []byte) {
				// Shrink PageHeader.PayloadLength by half of the LZ4 stream, zero the
				// now-outside padding bytes, and reseal.
				newStored := max(1, storedLen/2)
				newPayloadLen := uint32(OverflowPagePayloadHeaderSize + newStored)
				binary.LittleEndian.PutUint32(p[20:24], newPayloadLen)
				clear(p[PageHeaderSize+int(newPayloadLen) : len(p)-PageTrailerSize])
				resealTestPage(p)
			},
		},
		{
			name: "uncompressed_len_mismatch_plus1",
			mutate: func(p []byte) {
				newTotal := uint64(len(doc) + 1)
				binary.LittleEndian.PutUint64(p[PageHeaderSize+40:PageHeaderSize+48], newTotal)
				binary.LittleEndian.PutUint32(p[PageHeaderSize+56:PageHeaderSize+60], uint32(len(doc)+1))
				resealTestPage(p)
			},
		},
		{
			name: "uncompressed_len_mismatch_minus1",
			mutate: func(p []byte) {
				newTotal := uint64(len(doc) - 1)
				binary.LittleEndian.PutUint64(p[PageHeaderSize+40:PageHeaderSize+48], newTotal)
				binary.LittleEndian.PutUint32(p[PageHeaderSize+56:PageHeaderSize+60], uint32(len(doc)-1))
				resealTestPage(p)
			},
		},
		{
			name: "oversized_uncompressed_len_above_max",
			mutate: func(p []byte) {
				malicious := MaxOverflowValueBytes + 1
				binary.LittleEndian.PutUint64(p[PageHeaderSize+40:PageHeaderSize+48], malicious)
				binary.LittleEndian.PutUint32(p[PageHeaderSize+56:PageHeaderSize+60], uint32(malicious))
				resealTestPage(p)
			},
		},
		{
			name: "oversized_uncompressed_len_max_uint32",
			mutate: func(p []byte) {
				malicious := uint64(^uint32(0))
				binary.LittleEndian.PutUint64(p[PageHeaderSize+40:PageHeaderSize+48], malicious)
				binary.LittleEndian.PutUint32(p[PageHeaderSize+56:PageHeaderSize+60], ^uint32(0))
				resealTestPage(p)
			},
		},
		{
			name: "lz4_decompression_bomb_exceeds_255x_bound",
			mutate: func(p []byte) {
				// Leave only 16 stored bytes, claim 32 MiB uncompressed (<= MaxOverflowValueBytes,
				// but mathematically impossible for a 16-byte LZ4 block -> rejected before alloc).
				newPayloadLen := uint32(OverflowPagePayloadHeaderSize + 16)
				binary.LittleEndian.PutUint32(p[20:24], newPayloadLen)
				clear(p[PageHeaderSize+int(newPayloadLen) : len(p)-PageTrailerSize])
				bombLen := uint64(32 << 20)
				binary.LittleEndian.PutUint64(p[PageHeaderSize+40:PageHeaderSize+48], bombLen)
				binary.LittleEndian.PutUint32(p[PageHeaderSize+56:PageHeaderSize+60], uint32(bombLen))
				resealTestPage(p)
			},
		},
		{
			name: "unknown_flag_bit",
			mutate: func(p []byte) {
				binary.LittleEndian.PutUint32(p[PageHeaderSize+4:PageHeaderSize+8], OverflowFlagLZ4|(1<<1))
				resealTestPage(p)
			},
		},
		{
			name: "zero_stored_bytes_with_lz4_flag",
			mutate: func(p []byte) {
				binary.LittleEndian.PutUint32(p[20:24], OverflowPagePayloadHeaderSize)
				clear(p[PageHeaderSize+OverflowPagePayloadHeaderSize : len(p)-PageTrailerSize])
				resealTestPage(p)
			},
		},
		{
			name: "raw_flag_cleared_on_compressed_payload",
			mutate: func(p []byte) {
				binary.LittleEndian.PutUint32(p[PageHeaderSize+4:PageHeaderSize+8], 0)
				resealTestPage(p)
			},
		},
		{
			name: "zero_uncompressed_len",
			mutate: func(p []byte) {
				binary.LittleEndian.PutUint32(p[PageHeaderSize+56:PageHeaderSize+60], 0)
				resealTestPage(p)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := append([]byte(nil), basePage...)
			tc.mutate(corrupt)
			assertAllDecodersReject(t, corrupt)
		})
	}
}

func TestOverflowPageLZ4ZeroAllocWarmEncodeDecode(t *testing.T) {
	const (
		quantum       = uint32(physicalPageQuantum)
		nextLogicalID = uint64(100)
	)
	fileEnd := uint64(16 << 20)

	for _, tc := range []struct {
		name string
		data []byte
		comp bool
	}{
		{name: "compressible_2KB", data: makeCompressibleLegalDoc(2 << 10), comp: true},
		{name: "compressible_20KB", data: makeCompressibleLegalDoc(20 << 10), comp: true},
		{name: "compressible_256KB", data: makeCompressibleLegalDoc(256 << 10), comp: true},
		{name: "compressible_1MiB", data: makeCompressibleLegalDoc(1 << 20), comp: true},
		{name: "incompressible_20KB", data: makeIncompressibleBlob(20 << 10), comp: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ext, _, gotComp, err := OverflowPageCompressedExtentSize(tc.data, quantum)
			if err != nil {
				t.Fatal(err)
			}
			if gotComp != tc.comp {
				t.Fatalf("compressed = %t, want %t", gotComp, tc.comp)
			}
			hdr := OverflowPageHeader{
				StoreID:    testStoreID,
				Generation: 7,
				LogicalID:  10,
				PageSize:   ext,
				Total:      uint64(len(tc.data)),
				Offset:     0,
			}
			page := make([]byte, ext)
			compScratch := make([]byte, lz4.CompressBlockBound(len(tc.data)))
			dst := make([]byte, 0, len(tc.data))

			// Warm pool & verify correctness before measuring allocations.
			encoded, err := EncodeOverflowPage(page, hdr, tc.data, fileEnd, nextLogicalID, quantum)
			if err != nil {
				t.Fatal(err)
			}
			ph, payload, err := OpenPage(encoded)
			if err != nil {
				t.Fatal(err)
			}
			_, out, err := ReadOverflowPage(dst[:0], encoded, fileEnd, nextLogicalID, quantum)
			if err != nil || !bytes.Equal(out, tc.data) {
				t.Fatalf("warm ReadOverflowPage failed: err=%v len=%d", err, len(out))
			}

			runs := 200
			if len(tc.data) >= 256<<10 {
				runs = 20
			}
			// Use one measurement for the entire sequence so even a
			// single lost workspace fails the allocation contract.
			allocations := func(op func()) float64 {
				return testing.AllocsPerRun(1, func() {
					for range runs {
						op()
					}
				})
			}
			if allocs := allocations(func() {
				if _, runErr := EncodeOverflowPage(page, hdr, tc.data, fileEnd, nextLogicalID, quantum); runErr != nil {
					panic(runErr)
				}
			}); allocs != 0 {
				t.Fatalf("EncodeOverflowPage allocations = %g, want 0", allocs)
			}

			if allocs := allocations(func() {
				piece, runErr := PrepareOverflowPiece(compScratch, tc.data, quantum)
				if runErr != nil {
					panic(runErr)
				}
				if _, runErr := EncodePreparedOverflowPage(page, hdr, piece, fileEnd, nextLogicalID, quantum); runErr != nil {
					panic(runErr)
				}
			}); allocs != 0 {
				t.Fatalf("PrepareOverflowPiece+EncodePreparedOverflowPage allocations = %g, want 0", allocs)
			}

			if allocs := allocations(func() {
				var runErr error
				_, dst, runErr = ReadOverflowPage(dst[:0], page, fileEnd, nextLogicalID, quantum)
				if runErr != nil {
					panic(runErr)
				}
			}); allocs != 0 {
				t.Fatalf("ReadOverflowPage allocations = %g, want 0", allocs)
			}

			if allocs := allocations(func() {
				var runErr error
				_, dst, runErr = ReadAdmittedCachedOverflowPage(dst[:0], ph, payload, fileEnd, nextLogicalID, quantum)
				if runErr != nil {
					panic(runErr)
				}
			}); allocs != 0 {
				t.Fatalf("ReadAdmittedCachedOverflowPage allocations = %g, want 0", allocs)
			}

			if allocs := allocations(func() {
				view, runErr := OpenOverflowPage(page, fileEnd, nextLogicalID, quantum)
				if runErr != nil {
					panic(runErr)
				}
				dst, runErr = view.AppendData(dst[:0])
				if runErr != nil {
					panic(runErr)
				}
			}); allocs != 0 {
				t.Fatalf("OpenOverflowPage+AppendData allocations = %g, want 0", allocs)
			}
		})
	}
}

func TestOverflowPageLZ4ConcurrentRaceAndPoolCap(t *testing.T) {
	const (
		quantum       = uint32(physicalPageQuantum)
		nextLogicalID = uint64(100)
	)
	fileEnd := uint64(32 << 20)
	inputs := [][]byte{
		makeCompressibleLegalDoc(2 << 10),
		makeCompressibleLegalDoc(20 << 10),
		makeCompressibleLegalDoc(256 << 10),
		makeCompressibleLegalDoc(2 << 20), // exceeds overflowLZ4MaxPooledScratchBytes -> must not pin pool
		makeIncompressibleBlob(16 << 10),
	}

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var dst []byte
			for iter := range 16 {
				data := inputs[(id+iter)%len(inputs)]
				ext, _, _, err := OverflowPageCompressedExtentSize(data, quantum)
				if err != nil {
					t.Errorf("OverflowPageCompressedExtentSize: %v", err)
					return
				}
				hdr := OverflowPageHeader{
					StoreID:    testStoreID,
					Generation: 7,
					LogicalID:  10,
					PageSize:   ext,
					Total:      uint64(len(data)),
				}
				page, err := EncodeOverflowPage(make([]byte, ext), hdr, data, fileEnd, nextLogicalID, quantum)
				if err != nil {
					t.Errorf("EncodeOverflowPage: %v", err)
					return
				}
				_, dst, err = ReadOverflowPage(dst[:0], page, fileEnd, nextLogicalID, quantum)
				if err != nil || !bytes.Equal(dst, data) {
					t.Errorf("ReadOverflowPage mismatch: err=%v got=%d want=%d", err, len(dst), len(data))
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkOverflowPageLZ4(b *testing.B) {
	const (
		quantum       = uint32(physicalPageQuantum)
		nextLogicalID = uint64(100)
	)
	fileEnd := uint64(32 << 20)

	workloads := []struct {
		name string
		data []byte
	}{
		{name: "2KB_article", data: makeCompressibleLegalDoc(2 << 10)},
		{name: "20KB_legal_decision", data: makeCompressibleLegalDoc(20 << 10)},
		{name: "256KB_document", data: makeCompressibleLegalDoc(256 << 10)},
		{name: "1MiB_document", data: makeCompressibleLegalDoc(1 << 20)},
		{name: "20KB_random_incompressible", data: makeIncompressibleBlob(20 << 10)},
	}

	for _, w := range workloads {
		rawExt, ok := overflowExtentForStored(len(w.data), quantum)
		if !ok {
			b.Fatalf("raw extent failed for %s", w.name)
		}
		lz4Ext, storedLen, _, err := OverflowPageCompressedExtentSize(w.data, quantum)
		if err != nil {
			b.Fatal(err)
		}
		hdr := OverflowPageHeader{
			StoreID:    testStoreID,
			Generation: 7,
			LogicalID:  10,
			PageSize:   lz4Ext,
			Total:      uint64(len(w.data)),
		}
		page := make([]byte, lz4Ext)
		if _, err := EncodeOverflowPage(page, hdr, w.data, fileEnd, nextLogicalID, quantum); err != nil {
			b.Fatal(err)
		}
		ph, payload, err := OpenPage(page)
		if err != nil {
			b.Fatal(err)
		}
		ratio := float64(rawExt) / float64(lz4Ext)

		b.Run("Encode/"+w.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(w.data)))
			b.ResetTimer()
			for range b.N {
				if _, err := EncodeOverflowPage(page, hdr, w.data, fileEnd, nextLogicalID, quantum); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(rawExt), "raw-disk-B")
			b.ReportMetric(float64(lz4Ext), "lz4-disk-B")
			b.ReportMetric(float64(storedLen), "stored-B")
			b.ReportMetric(ratio, "disk-ratio-x")
		})

		b.Run("DecodeRead/"+w.name, func(b *testing.B) {
			dst := make([]byte, 0, len(w.data))
			b.ReportAllocs()
			b.SetBytes(int64(len(w.data)))
			b.ResetTimer()
			for range b.N {
				var err error
				_, dst, err = ReadOverflowPage(dst[:0], page, fileEnd, nextLogicalID, quantum)
				if err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run("DecodeAdmitted/"+w.name, func(b *testing.B) {
			dst := make([]byte, 0, len(w.data))
			b.ReportAllocs()
			b.SetBytes(int64(len(w.data)))
			b.ResetTimer()
			for range b.N {
				var err error
				_, dst, err = ReadAdmittedCachedOverflowPage(dst[:0], ph, payload, fileEnd, nextLogicalID, quantum)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
