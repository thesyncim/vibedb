package lexsimplex

import (
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io/fs"
	"math"
	"math/rand"
	"path/filepath"
	"strings"
)

// ScaleConfig controls the size and payload width of the synthetic LexSimplex dataset.
// Every table ratio and byte-width mirrors the real PostgreSQL 16 LexSimplex corpus
// while containing 100% synthetic Portuguese legal prose (zero private data).
type ScaleConfig struct {
	Diplomas        int
	Articles        int
	Decisions       int
	Citations       int
	Correlations    int
	LegalEdges      int
	Revocations     int
	DoctrineRows    int
	OfficialRows    int
	FullWidthBodies bool // true = exact PG16 avg lengths (~20.1KB decision full_text, ~1.36KB article body)
}

// BenchScaleConfig provides a fast, realistic benchmark corpus (~12k total rows)
// that completes setup in seconds while exercising real multi-leaf B-trees,
// multi-segment TIN inverted indexes, and multi-way graph joins.
func BenchScaleConfig() ScaleConfig {
	return ScaleConfig{
		Diplomas:        600,
		Articles:        4000,
		Decisions:       1500,
		Citations:       3000,
		Correlations:    1200,
		LegalEdges:      1000,
		Revocations:     200,
		DoctrineRows:    600,
		OfficialRows:    200,
		FullWidthBodies: false,
	}
}

// SpaceScaleConfig matches the exact live PG16 byte-width distributions
// (including ~20.1KB full_text decisions and ~1.36KB article bodies) so
// bytes/row and full-scale disk/RAM projections are strictly apples-to-apples.
func SpaceScaleConfig() ScaleConfig {
	return ScaleConfig{
		Diplomas:        1000,
		Articles:        4000,
		Decisions:       1000,
		Citations:       2000,
		Correlations:    1000,
		LegalEdges:      1000,
		Revocations:     200,
		DoctrineRows:    500,
		OfficialRows:    200,
		FullWidthBodies: true,
	}
}

// CorpusStats records exact logical raw payload bytes and row counts generated
// during dataset population, used by the disk/RAM space efficiency audit.
type CorpusStats struct {
	RowsByTable         map[string]int
	LogicalBytesByTable map[string]int64
	StorageIDByTable    map[string]string // <64-hex> storage identity stem for <id>.vjc / <id>.vjc.tin
	TotalRows           int
	TotalLogicalBytes   int64
	HotProcessNumber    string // high-citation synthetic process number for Shepardize/CitedBy benchmarks
	HotCanonicalRef     string // revoked synthetic diploma ref for temporal lookup benchmarks
	HotArticleDiploma   string // canonical code e.g. "CC"
	HotArticleKey       string // e.g. "art_442"
	HotSessionToken     string // synthetic auth session token
}

var (
	ptCourts = []struct {
		code string
		rank int
		wt   int
	}{
		{"STA", 95, 18}, {"STJ", 95, 15}, {"TRP", 75, 13}, {"TRL", 75, 13},
		{"TC", 100, 8}, {"TCAS", 75, 6}, {"TRE", 75, 4}, {"TRC", 75, 4},
		{"TRG", 75, 4}, {"TCAN", 75, 3}, {"TJUE", 98, 3}, {"CAAD", 70, 3},
		{"CADA", 60, 2}, {"CITE", 60, 2}, {"JP", 55, 2},
	}

	ptNormKinds = []struct {
		kind string
		rank int
	}{
		{"codigo_consolidado", 90},
		{"lei_organica", 88},
		{"lei", 85},
		{"decreto_lei", 80},
		{"diretiva_ue", 78},
		{"decreto_legislativo_regional", 75},
		{"portaria", 70},
		{"decreto_normativo", 66},
		{"resolucao", 62},
		{"outro", 55},
	}

	ptCoreCodes = []struct {
		code  string
		ref   string
		canon string
		title string
		vert  string
	}{
		{"CC", "Decreto-Lei n.º 47344/1966", "decreto-lei:47344/1966", "Código Civil Português — Regime das Obrigações, Contratos, Direitos Reais e Sucessões", "notariado_imobiliario"},
		{"CPC", "Lei n.º 41/2013", "lei:41/2013", "Código de Processo Civil — Competência, Prazos, Recursos e Execuções", "contencioso"},
		{"CT", "Lei n.º 7/2009", "lei:7/2009", "Código do Trabalho — Contrato de Trabalho, Despedimento, Indemnização e Caducidade", "trabalho"},
		{"CPT", "Decreto-Lei n.º 480/99", "decreto-lei:480/1999", "Código de Processo do Trabalho — Impugnação Judicial da Regularidade do Despedimento", "trabalho"},
		{"CSC", "Decreto-Lei n.º 262/86", "decreto-lei:262/1986", "Código das Sociedades Comerciais — Quotas, Deliberações Sociais e Responsabilidade dos Gerentes", "comercial"},
		{"CIRS", "Decreto-Lei n.º 442-A/88", "decreto-lei:442-A/1988", "Código do Imposto sobre o Rendimento das Pessoas Singulares — Mais-Valias e Retenções", "fiscal"},
		{"CIMT", "Decreto-Lei n.º 287/2003", "decreto-lei:287/2003", "Código do Imposto Municipal sobre as Transmissões Onerosas de Imóveis", "fiscal"},
		{"CRP", "Decreto-Lei n.º 224/84", "decreto-lei:224/1984", "Código do Registo Predial — Inscrição, Prioridade Registal e Hipoteca", "notariado_imobiliario"},
		{"RJUE", "Decreto-Lei n.º 555/99", "decreto-lei:555/1999", "Regime Jurídico da Urbanização e Edificação — Licenciamento e Comunicação Prévia", "urbanismo"},
		{"NRAU", "Lei n.º 6/2006", "lei:6/2006", "Novo Regime do Arrendamento Urbano — Oposição à Renovação, Denúncia e Despejo", "notariado_imobiliario"},
	}

	// Synthetic Portuguese legal clauses with realistic diacritics & domain vocabulary.
	ptLegalParagraphs = []string{
		"1 — Se quem constitui o sinal deixar de cumprir a obrigação por causa que lhe seja imputável, tem o outro contraente a faculdade de fazer sua a coisa entregue; se o não cumprimento do contrato for devido a este último, tem aquele a faculdade de exigir o dobro do que prestou, ou, se houve tradição da coisa a que se refere o contrato prometido, o seu valor, determinado objetivamente, à data do não cumprimento da promessa.",
		"2 — Na ausência de estipulação em contrário, não há lugar, pelo não cumprimento do contrato-promessa, a qualquer outra indemnização, nos casos de perda do sinal ou de pagamento do dobro deste, ou do aumento do valor da coisa ou do direito à data do não cumprimento, podendo o contraente não faltoso requerer em alternativa a execução específica do contrato nos termos legais aplicáveis.",
		"3 — Constitui justa causa de despedimento o comportamento culposo do trabalhador que, pela sua gravidade e consequências, torne imediata e praticamente impossível a subsistência da relação de trabalho, devendo a decisão final ser fundamentada e comunicada por escrito dentro do prazo legal de caducidade sob pena de ilicitude do despedimento e obrigação de reintegração ou indemnização.",
		"4 — A transmissão onerosa do direito de propriedade ou de figuras parcelares desse direito sobre bens imóveis situados no território nacional fica sujeita a liquidação prévia do imposto municipal aplicável, observando-se as taxas progressivas da tabela de habitação própria e permanente, com verificação documental na escritura pública ou documento particular autenticado.",
		"5 — As deliberações dos sócios que violem preceitos legais imperativos ou o contrato de sociedade são anuláveis ou nulas consoante o vício verificado, respondendo os gerentes e administradores solidariamente perante a sociedade e os credores sociais pelos danos causados por atos ou omissões praticados com preterição dos deveres legais ou contratuais de diligência.",
		"6 — No contrato de arrendamento habitacional com prazo certo, a oposição à renovação por iniciativa do senhorio deve ser comunicada ao arrendatário com a antecedência mínima legalmente fixada, mediante carta registada com aviso de receção, produzindo efeitos no termo do prazo inicial ou da sua renovação sem prejuízo das normas transitórias aplicáveis.",
		"7 — O direito de indemnização prescreve no prazo legal a contar da data em que o lesado teve conhecimento do direito que lhe compete, embora com desconhecimento da pessoa do responsável e da extensão integral dos danos, sem prejuízo da prescrição ordinária se tiver decorrido o respetivo prazo a contar do facto danoso.",
		"8 — Nos procedimentos de controlo prévio urbanístico, a dispensa de licença de utilização ou de ficha técnica de habitação obedece ao regime simplificado vigente à data da celebração do ato notarial, devendo verificar-se a existência de alterações legislativas expressas e eventuais revogações parciais de normas anteriores.",
		"9 — O recurso de revista interposto para o Supremo Tribunal de Justiça conhece exclusivamente de matéria de direito, salvo ofensa de disposição expressa da lei que exija certa espécie de prova para a existência do facto ou que fixe a força de determinado meio de prova, prevalecendo a orientação fixada em acórdão de uniformização de jurisprudência.",
		"10 — Os atos sujeitos a registo predial só produzem efeitos contra terceiros depois da data do respetivo registo, determinando a prioridade da inscrição a prevalência dos direitos reais incompatíveis e das hipotecas voluntárias ou judiciais constituídas sobre a fração autónoma ou prédio urbano descrito na conservatória competente.",
	}

	ptDescriptors = []string{
		"CONTRATO-PROMESSA", "SINAL", "EXECUÇÃO ESPECÍFICA", "INCUMPRIMENTO DEFINITIVO",
		"DESPEDIMENTO ILÍCITO", "JUSTA CAUSA", "INDEMNIZAÇÃO", "CADUCIDADE",
		"ARRENDAMENTO HABITACIONAL", "OPOSIÇÃO À RENOVAÇÃO", "REGISTO PREDIAL",
		"HIPOTECA", "IMT", "MAIS-VALIAS", "RESPONSABILIDADE CIVIL", "PRESCRIÇÃO",
		"DELIBERAÇÃO SOCIAL", "LICENCIAMENTO URBANÍSTICO", "REVOGAÇÃO PARCIAL", "RECURSO DE REVISTA",
	}

	ptAuthors = []struct {
		norm    string
		display string
		work    string
		pub     string
	}{
		{"antunes varela", "João de Matos Antunes Varela", "Das Obrigações em Geral, Vol. I", "Almedina"},
		{"menezes cordeiro", "António Menezes Cordeiro", "Tratado de Direito Civil — Obrigações", "Almedina"},
		{"almeida costa", "Mário Júlio de Almeida Costa", "Direito das Obrigações", "Almedina"},
		{"monteiro fernandes", "António Monteiro Fernandes", "Direito do Trabalho", "Almedina"},
		{"coutinho de abreu", "Jorge Manuel Coutinho de Abreu", "Curso de Direito Comercial — Das Sociedades", "Almedina"},
		{"lebre de freitas", "José Lebre de Freitas", "A Ação Declarativa Comum à Luz do CPC", "Gestlegal"},
		{"pires de lima", "Fernando Andrade Pires de Lima", "Código Civil Anotado", "Coimbra Editora"},
		{"romano martinez", "Pedro Romano Martinez", "Direito do Trabalho e Cessação do Contrato", "Almedina"},
	}

	ptOutcomes = []string{"procedente", "parcial", "improcedente", "outros"}
)

func synthText(rng *rand.Rand, targetBytes int, extraKeywords string) string {
	var sb strings.Builder
	sb.Grow(targetBytes + 256)
	if extraKeywords != "" {
		sb.WriteString(extraKeywords)
		sb.WriteString(" — ")
	}
	for sb.Len() < targetBytes {
		sb.WriteString(ptLegalParagraphs[rng.Intn(len(ptLegalParagraphs))])
		sb.WriteByte('\n')
	}
	s := sb.String()
	if len(s) > targetBytes {
		// Trim cleanly on UTF-8 rune boundary.
		cut := targetBytes
		for cut > 0 && (s[cut]&0xC0) == 0x80 {
			cut--
		}
		s = s[:cut]
	}
	return s
}

func sqlQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func sqlTextArrayLiteral(items []string) string {
	if len(items) == 0 {
		return "ARRAY[]"
	}
	var sb strings.Builder
	sb.WriteString("ARRAY[")
	for i, it := range items {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(sqlQuote(it))
	}
	sb.WriteByte(']')
	return sb.String()
}

// SyntheticVectorJSON returns a deterministic 1024-dim normalized float32 vector
// formatted as a JSON array string (matching pgvector text/JSON representation).
func SyntheticVectorJSON(seed int64, dims int) string {
	rng := rand.New(rand.NewSource(seed))
	vals := make([]float32, dims)
	var sumSq float64
	for i := 0; i < dims; i++ {
		v := rng.NormFloat64()
		vals[i] = float32(v)
		sumSq += v * v
	}
	inv := float32(1.0 / math.Sqrt(sumSq))
	var sb strings.Builder
	sb.Grow(dims * 9)
	sb.WriteByte('[')
	for i, v := range vals {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "%.5f", v*inv)
	}
	sb.WriteByte(']')
	return sb.String()
}

// SyntheticVectorBase64 returns the same deterministic 1024-dim float32 vector
// packed as little-endian IEEE-754 float32 bytes encoded in base64 (5,464 bytes vs ~9.2KB JSON).
func SyntheticVectorBase64(seed int64, dims int) string {
	rng := rand.New(rand.NewSource(seed))
	raw := make([]byte, dims*4)
	vals := make([]float64, dims)
	var sumSq float64
	for i := 0; i < dims; i++ {
		v := rng.NormFloat64()
		vals[i] = v
		sumSq += v * v
	}
	inv := 1.0 / math.Sqrt(sumSq)
	for i, v := range vals {
		binary.LittleEndian.PutUint32(raw[i*4:], math.Float32bits(float32(v*inv)))
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func execBatchedInserts(db *sql.DB, prefix string, rows []string, batchSize int) error {
	for i := 0; i < len(rows); i += batchSize {
		end := i + batchSize
		if end > len(rows) {
			end = len(rows)
		}
		stmt := prefix + strings.Join(rows[i:end], ",")
		if _, err := db.Exec(stmt); err != nil {
			return fmt.Errorf("batch insert [%d:%d]: %w", i, end, err)
		}
	}
	return nil
}

func snapshotVJCStems(dir string) map[string]struct{} {
	out := make(map[string]struct{})
	if dir == "" {
		return out
	}
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasSuffix(d.Name(), ".vjc") {
			out[strings.TrimSuffix(d.Name(), ".vjc")] = struct{}{}
		}
		return nil
	})
	return out
}

func extractTableNameFromCreate(ddl string) string {
	fields := strings.Fields(ddl)
	for i := 0; i+2 < len(fields); i++ {
		if strings.EqualFold(fields[i], "CREATE") && strings.EqualFold(fields[i+1], "TABLE") {
			name := fields[i+2]
			if idx := strings.IndexByte(name, '('); idx >= 0 {
				name = name[:idx]
			}
			return strings.TrimSpace(name)
		}
	}
	return ""
}

// PopulateLexSimplexRowDB creates and populates the VibeDB-adapted LexSimplex
// relational database with deterministic synthetic Portuguese legal data matching
// the real schema, cardinalities, and text length distributions.
// When dataDir is non-empty, newly created `.vjc` storage stems are mapped back
// to each table name in CorpusStats.StorageIDByTable.
func PopulateLexSimplexRowDB(db *sql.DB, dataDir string, cfg ScaleConfig, includeTin bool) (*CorpusStats, error) {
	storageByTable := make(map[string]string)
	seenStems := snapshotVJCStems(dataDir)
	for _, ddl := range VibeDBAdaptedSchemaDDL(includeTin) {
		if _, err := db.Exec(ddl); err != nil {
			return nil, fmt.Errorf("apply DDL %q: %w", ddl[:min(80, len(ddl))], err)
		}
		if dataDir != "" {
			if tbl := extractTableNameFromCreate(ddl); tbl != "" {
				nowStems := snapshotVJCStems(dataDir)
				for stem := range nowStems {
					if _, existed := seenStems[stem]; !existed {
						storageByTable[tbl] = stem
						seenStems[stem] = struct{}{}
					}
				}
			}
		}
	}

	rng := rand.New(rand.NewSource(20261212))
	stats := &CorpusStats{
		RowsByTable:         make(map[string]int),
		LogicalBytesByTable: make(map[string]int64),
		StorageIDByTable:    storageByTable,
		HotArticleDiploma:   "CC",
		HotArticleKey:       "art_442",
		HotCanonicalRef:     "decreto-lei:68/2004",
		HotSessionToken:     "tok_sha256_lexsimplex_bench_session_0001",
	}
	captureStemAfterInsert := func(tbl string) {
		if dataDir == "" || storageByTable[tbl] != "" {
			return
		}
		nowStems := snapshotVJCStems(dataDir)
		for stem := range nowStems {
			if _, existed := seenStems[stem]; !existed {
				storageByTable[tbl] = stem
				seenStems[stem] = struct{}{}
			}
		}
	}
	record := func(tbl string, bytes int) {
		stats.RowsByTable[tbl]++
		stats.LogicalBytesByTable[tbl] += int64(bytes)
		stats.TotalRows++
		stats.TotalLogicalBytes += int64(bytes)
	}

	// 1. Diplomas (10 canonical codes + revoking/revoked anchor diplomas + synthetic DRE diplomas)
	const rowBatch = 32
	dipRows := make([]string, 0, cfg.Diplomas)
	dipCodes := make([]string, cfg.Diplomas+1)
	dipCanon := make([]string, cfg.Diplomas+1)
	dipKind := make([]string, cfg.Diplomas+1)
	dipRank := make([]int, cfg.Diplomas+1)
	dipPub := make([]string, cfg.Diplomas+1)

	for i := 1; i <= cfg.Diplomas; i++ {
		var eli, code, ref, title, vert, kind, canon, pub string
		var rank int
		switch {
		case i <= len(ptCoreCodes):
			c := ptCoreCodes[i-1]
			code = c.code
			ref = c.ref
			canon = c.canon
			title = c.title
			vert = c.vert
			kind = "codigo_consolidado"
			rank = 90
			eli = fmt.Sprintf("/eli/codigo/%s/%d", strings.ToLower(code), i)
			pub = fmt.Sprintf("%04d-01-15", 1980+(i*3)%40)
		case i == len(ptCoreCodes)+1:
			// Synthetic anchor mirroring revoked diploma DL 68/2004
			code = "DRE_DL_68_2004"
			ref = "Decreto-Lei n.º 68/2004"
			canon = "decreto-lei:68/2004"
			title = "Regime jurídico da ficha técnica da habitação e requisitos documentais de transmissão predial"
			vert = "urbanismo"
			kind = "decreto_lei"
			rank = 80
			eli = "/eli/decreto-lei/68/2004"
			pub = "2004-03-25"
		case i == len(ptCoreCodes)+2:
			// Synthetic anchor mirroring revoking diploma DL 10/2024
			code = "DRE_DL_10_2024"
			ref = "Decreto-Lei n.º 10/2024"
			canon = "decreto-lei:10/2024"
			title = "Simplificação de procedimentos no domínio do urbanismo, ordenamento do território e indústria"
			vert = "urbanismo"
			kind = "decreto_lei"
			rank = 80
			eli = "/eli/decreto-lei/10/2024"
			pub = "2024-01-08"
		default:
			nk := ptNormKinds[rng.Intn(len(ptNormKinds))]
			yr := 1976 + rng.Intn(51)
			num := 1 + (i % 450)
			kind = nk.kind
			rank = nk.rank
			code = fmt.Sprintf("DRE_%s_%d_%d", strings.ToUpper(kind[:3]), num, yr)
			ref = fmt.Sprintf("Decreto-Lei n.º %d/%d", num, yr)
			canon = fmt.Sprintf("decreto-lei:%d/%d", num, yr)
			title = fmt.Sprintf("Diploma legislativo sintético n.º %d/%d relativo ao regime jurídico de contratos, obrigações, licenciamento urbanístico e registo predial na jurisdição nacional", num, yr)
			vert = "geral"
			eli = fmt.Sprintf("/eli/decreto-lei/%d/%d/%d", num, yr, i)
			pub = fmt.Sprintf("%04d-%02d-%02d", yr, 1+rng.Intn(12), 1+rng.Intn(28))
		}
		pdfURL := fmt.Sprintf("https://diariodarepublica.example/dr/detalhe/%s-%d.pdf", strings.ToLower(code), i)
		sha := fmt.Sprintf("%064x", uint64(i)*2654435761)
		dipCodes[i] = code
		dipCanon[i] = canon
		dipKind[i] = kind
		dipRank[i] = rank
		dipPub[i] = pub
		row := fmt.Sprintf("(%d,%s,%s,%s,%s,%s,1,%s,%s,%s,%s,%s,%d,%s,%s,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
			i, sqlQuote(eli), sqlQuote(code), sqlQuote(strings.ToUpper(code)), sqlQuote(ref), sqlQuote(title),
			sqlQuote(pub), sqlQuote(pdfURL), sqlQuote(pdfURL), sqlQuote(sha), sqlQuote(vert), rank, sqlQuote(kind), sqlQuote(canon))
		dipRows = append(dipRows, row)
		record("diplomas", len(eli)+len(code)*2+len(ref)+len(title)+len(pub)+len(pdfURL)*2+len(sha)+len(vert)+len(kind)+len(canon)+32)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO diplomas (id,eli,short_code,short_code_upper,official_ref,title,series,published_at,consolidated_url,official_pdf_url,official_pdf_sha256,vertical,norm_rank,norm_kind,canonical_ref,created_at,updated_at) VALUES `,
		dipRows, rowBatch); err != nil {
		return nil, fmt.Errorf("diplomas: %w", err)
	}
	captureStemAfterInsert("diplomas")

	// 2. Diploma Temporal State (1:1 with diplomas)
	dtsRows := make([]string, 0, cfg.Diplomas)
	revokingDipID := len(ptCoreCodes) + 2
	for i := 1; i <= cfg.Diplomas; i++ {
		vig := "em_vigor"
		supID := "NULL"
		supRef := "NULL"
		supDate := "NULL"
		finID := "NULL"
		finRef := "NULL"
		chain := "ARRAY[]"
		depth := 0
		partRev := 0
		if i == len(ptCoreCodes)+1 {
			vig = "revogado_parcial"
			partRev = 1
		} else if i > len(ptCoreCodes)+2 && i%25 == 0 {
			vig = "revogado_total"
			supID = fmt.Sprintf("%d", revokingDipID)
			supRef = "'Decreto-Lei n.º 10/2024'"
			supDate = "'2024-01-08'"
			finID = fmt.Sprintf("%d", revokingDipID)
			finRef = "'Decreto-Lei n.º 10/2024'"
			chain = "ARRAY['Decreto-Lei n.º 10/2024']"
			depth = 1
		}
		effPrec := float64(dipRank[i]) + float64(i%10)*0.3
		row := fmt.Sprintf("(%d,%s,%s,%s,%d,%s,%s,%s,%s,%s,%s,%s,%s,%d,%d,NULL,NULL,NULL,%.2f,'2026-01-01T00:00:00Z')",
			i, sqlQuote(dipCodes[i]), sqlQuote(dipCanon[i]), sqlQuote(dipKind[i]), dipRank[i],
			sqlQuote(dipPub[i]), sqlQuote(vig), supID, supRef, supDate, finID, finRef, chain, depth, partRev, effPrec)
		dtsRows = append(dtsRows, row)
		record("diploma_temporal_state", len(dipCodes[i])+len(dipCanon[i])+len(dipKind[i])+len(vig)+64)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO diploma_temporal_state (diploma_id,short_code,canonical_ref,norm_kind,norm_rank,published_at,vigencia_status,superseded_by_diploma_id,superseded_by_ref,superseded_effective_date,final_successor_diploma_id,final_successor_ref,supersession_chain,chain_depth,partial_revocation_count,latest_amendment_diploma_id,latest_amendment_ref,latest_amendment_date,effective_precedence,updated_at) VALUES `,
		dtsRows, rowBatch); err != nil {
		return nil, fmt.Errorf("diploma_temporal_state: %w", err)
	}
	captureStemAfterInsert("diploma_temporal_state")

	// 3. Article Versions (bi-temporal: includes historical + current versions of CC:art_442, CT:art_387, DL 10/2024 art_24/art_26)
	artRows := make([]string, 0, cfg.Articles)
	artTargetBytes := 650
	if cfg.FullWidthBodies {
		artTargetBytes = 1361 // exact PG16 measured avg_body = 1,361 bytes
	}
	artID := 1
	addArt := func(dipID int, key, label, hier, body, status, validFrom, validTo, pub, srcELI string) {
		vtSQL := "NULL"
		if validTo != "" {
			vtSQL = sqlQuote(validTo)
		}
		row := fmt.Sprintf("(%d,%d,%s,%s,%s,%s,%s,%s,%s,%s,%s,'auto_high_conf','2026-01-01T00:00:00Z')",
			artID, dipID, sqlQuote(key), sqlQuote(label), sqlQuote(hier), sqlQuote(body),
			sqlQuote(status), sqlQuote(validFrom), vtSQL, sqlQuote(pub), sqlQuote(srcELI))
		artRows = append(artRows, row)
		record("article_versions", len(key)+len(label)+len(hier)+len(body)+len(status)+len(validFrom)+len(validTo)+len(pub)+len(srcELI)+48)
		artID++
	}

	// Anchor historical + current versions for CC:art_442 (bi-temporal AsOf test)
	addArt(1, "art_442", "Artigo 442.º", "Código Civil > Livro II > Direito das Obrigações > Contrato-Promessa e Sinal",
		synthText(rng, artTargetBytes, "Contrato-promessa sinal execução específica redação anterior 1980"),
		"em_vigor", "1980-07-01", "2020-01-01", "1980-07-01", "/eli/decreto-lei/236/1980")
	addArt(1, "art_442", "Artigo 442.º", "Código Civil > Livro II > Direito das Obrigações > Contrato-Promessa e Sinal",
		synthText(rng, artTargetBytes, "Contrato-promessa sinal execução específica indemnização dobro do sinal"),
		"em_vigor", "2020-01-01", "", "2020-01-01", "/eli/decreto-lei/47344/1966")
	// Anchor correlated companion articles (CC:art_1097, CC:art_1096, CC:art_1095, CT:art_387, CT:art_351, CPT:art_98_C)
	addArt(1, "art_1097", "Artigo 1097.º", "Código Civil > Arrendamento Urbano > Oposição à Renovação",
		synthText(rng, artTargetBytes, "Oposição à renovação deduzida pelo senhorio prazo antecedência"), "em_vigor", "2019-02-13", "", "2019-02-13", "/eli/lei/13/2019")
	addArt(1, "art_1096", "Artigo 1096.º", "Código Civil > Arrendamento Urbano > Renovação Automática",
		synthText(rng, artTargetBytes, "Renovação automática arrendamento habitacional prazo mínimo três anos"), "em_vigor", "2019-02-13", "", "2019-02-13", "/eli/lei/13/2019")
	addArt(1, "art_1095", "Artigo 1095.º", "Código Civil > Arrendamento Urbano > Estipulação de Prazo Certo",
		synthText(rng, artTargetBytes, "Estipulação de prazo certo arrendamento urbano limite mínimo"), "em_vigor", "2019-02-13", "", "2019-02-13", "/eli/lei/13/2019")
	addArt(3, "art_387", "Artigo 387.º", "Código do Trabalho > Cessação do Contrato > Apreciação Judicial do Despedimento",
		synthText(rng, artTargetBytes, "Impugnação judicial despedimento prazo sessenta dias formulário"), "em_vigor", "2009-02-17", "", "2009-02-17", "/eli/lei/7/2009")
	addArt(3, "art_351", "Artigo 351.º", "Código do Trabalho > Cessação do Contrato > Noção de Justa Causa",
		synthText(rng, artTargetBytes, "Despedimento justa causa comportamento culposo trabalhador indemnização"), "em_vigor", "2009-02-17", "", "2009-02-17", "/eli/lei/7/2009")
	addArt(4, "art_98_C", "Artigo 98.º-C", "Código de Processo do Trabalho > Ação Especial de Impugnação da Regularidade",
		synthText(rng, artTargetBytes, "Ação de impugnação judicial da regularidade e licitude do despedimento"), "em_vigor", "2010-01-01", "", "2010-01-01", "/eli/dl/295/2009")
	// Anchor revoking & entry-into-force articles on DL 10/2024
	addArt(revokingDipID, "art_24", "Artigo 24.º", "Decreto-Lei n.º 10/2024 > Disposições Finais > Norma Revogatória",
		synthText(rng, artTargetBytes, "São revogados o artigo 9.º do Decreto-Lei n.º 68/2004 ficha técnica habitação"), "em_vigor", "2024-01-08", "", "2024-01-08", "/eli/decreto-lei/10/2024")
	addArt(revokingDipID, "art_26", "Artigo 26.º", "Decreto-Lei n.º 10/2024 > Disposições Finais > Entrada em Vigor",
		synthText(rng, artTargetBytes, "O presente decreto-lei entra em vigor em 4 de março de 2024 dispensa ficha técnica"), "em_vigor", "2024-01-08", "", "2024-01-08", "/eli/decreto-lei/10/2024")

	for artID <= cfg.Articles {
		dipID := 1 + (artID % cfg.Diplomas)
		artNum := 1 + (artID % 600)
		key := fmt.Sprintf("art_%d", artNum)
		if dipID == 1 && artNum == 442 {
			key = fmt.Sprintf("art_%d_A", artNum)
		}
		lbl := fmt.Sprintf("Artigo %d.º", artNum)
		hier := fmt.Sprintf("%s > Livro %d > Título %d > Capítulo %d | Epígrafe normativa do preceito legal %d sobre obrigações e prazos",
			dipCodes[dipID], 1+(artNum%4), 1+(artNum%8), 1+(artNum%12), artNum)
		status := "em_vigor"
		if artID%50 == 0 {
			status = "revogado"
		}
		// Match PG16 p50=787, p95=2991 around avg=1361 when FullWidthBodies is enabled.
		bodyLen := artTargetBytes
		if cfg.FullWidthBodies {
			switch artID % 10 {
			case 0:
				bodyLen = 2991
			case 1, 2:
				bodyLen = 1850
			case 3, 4, 5, 6, 7:
				bodyLen = 820
			default:
				bodyLen = 1400
			}
		}
		var kw string
		switch artID % 7 {
		case 0:
			kw = "contrato promessa sinal execução específica"
		case 1:
			kw = "despedimento justa causa indemnização caducidade"
		case 2:
			kw = "arrendamento habitacional oposição renovação"
		case 3:
			kw = "registo predial hipoteca prioridade inscrição"
		}
		addArt(dipID, key, lbl, hier, synthText(rng, bodyLen, kw), status, dipPub[dipID], "", dipPub[dipID], fmt.Sprintf("/eli/synthetic/%d", dipID))
	}
	if err := execBatchedInserts(db,
		`INSERT INTO article_versions (id,diploma_id,article_key,article_label,hierarchy_path,body,status,valid_from,valid_to,published_at,source_eli,verified_by,created_at) VALUES `,
		artRows, rowBatch); err != nil {
		return nil, fmt.Errorf("article_versions: %w", err)
	}
	captureStemAfterInsert("article_versions")

	// 4. Article Revocation Graph
	revRows := make([]string, 0, cfg.Revocations)
	revRows = append(revRows, fmt.Sprintf("(%d,'decreto-lei:68/2004','art_9',%d,'Decreto-Lei n.º 10/2024','2024-01-08','art_24','art_26','Revogação expressa sintética')",
		len(ptCoreCodes)+1, revokingDipID))
	record("article_revocation_graph", 140)
	for i := 1; i < cfg.Revocations; i++ {
		tgtDip := 1 + ((len(ptCoreCodes) + 2 + i) % cfg.Diplomas)
		revDip := 1 + ((i * 7) % cfg.Diplomas)
		if revDip == tgtDip {
			revDip = (revDip % cfg.Diplomas) + 1
		}
		tgtArt := fmt.Sprintf("art_%d", 1+(i%90))
		row := fmt.Sprintf("(%d,%s,%s,%d,'Decreto-Lei n.º %d/2024','2024-03-01','art_24','art_26','Revogação parcial')",
			tgtDip, sqlQuote(dipCanon[tgtDip]), sqlQuote(tgtArt), revDip, 10+i)
		revRows = append(revRows, row)
		record("article_revocation_graph", len(dipCanon[tgtDip])+len(tgtArt)+96)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO article_revocation_graph (target_diploma_id,target_canonical_ref,target_article_key,revoking_diploma_id,revoking_official_ref,effective_date,revoking_article_key,entry_force_article_key,notes) VALUES `,
		revRows, rowBatch); err != nil {
		return nil, fmt.Errorf("article_revocation_graph: %w", err)
	}
	captureStemAfterInsert("article_revocation_graph")

	// 5. Article Authority Stats + Article Correlation Edges (PMI co-citation graph)
	authRows := make([]string, 0, 200)
	for i := 0; i < 200; i++ {
		c := ptCoreCodes[i%len(ptCoreCodes)]
		ref := fmt.Sprintf("%s:ART_%d", c.code, 1+(i*13)%500)
		if i == 0 {
			ref = "CC:ART_442"
		} else if i == 1 {
			ref = "CC:ART_1097"
		} else if i == 2 {
			ref = "CT:ART_387"
		}
		cites := 5 + rng.Intn(800)
		authRows = append(authRows, fmt.Sprintf("(%s,%d,%d,%d,%d,%.3f,'2026-01-01T00:00:00Z')",
			sqlQuote(ref), cites, cites/3, cites/50, cites/4, math.Log1p(float64(cites))*2.4))
		record("article_authority_stats", len(ref)+48)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO article_authority_stats (article_ref,total_cites,stj_sta_tc_cites,auj_cites,recent_5y_cites,authority_score,updated_at) VALUES `,
		authRows, rowBatch); err != nil {
		return nil, fmt.Errorf("article_authority_stats: %w", err)
	}
	captureStemAfterInsert("article_authority_stats")

	corrSeen := make(map[string]struct{}, cfg.Correlations)
	corrRows := make([]string, 0, cfg.Correlations)
	addCorr := func(src, dst string, co, stj int, cp, pmi float64, rk int) {
		k := src + "|" + dst
		if _, dup := corrSeen[k]; dup || src == dst {
			return
		}
		corrSeen[k] = struct{}{}
		corrRows = append(corrRows, fmt.Sprintf("(%s,%s,%d,%d,%.3f,%.3f,%d)",
			sqlQuote(src), sqlQuote(dst), co, stj, cp, pmi, rk))
		record("article_correlation_edges", len(src)+len(dst)+24)
	}
	// Deterministic anchors matching LexSimplex's real ExpandCorrelatedArticles test seeds
	addCorr("CC:ART_1097", "CC:ART_1096", 163, 45, 0.43, 8.18, 1)
	addCorr("CC:ART_1097", "CC:ART_1095", 72, 22, 0.19, 7.84, 2)
	addCorr("CT:ART_387", "CT:ART_351", 60, 19, 0.25, 5.30, 1)
	addCorr("CT:ART_387", "CPT:ART_98_C", 48, 15, 0.22, 6.45, 2)
	for len(corrRows) < cfg.Correlations {
		c1 := ptCoreCodes[rng.Intn(len(ptCoreCodes))].code
		c2 := ptCoreCodes[rng.Intn(len(ptCoreCodes))].code
		src := fmt.Sprintf("%s:ART_%d", c1, 1+rng.Intn(400))
		dst := fmt.Sprintf("%s:ART_%d", c2, 1+rng.Intn(400))
		addCorr(src, dst, 5+rng.Intn(120), rng.Intn(30), 0.12+rng.Float64()*0.35, 2.0+rng.Float64()*7.0, 1+rng.Intn(6))
	}
	if err := execBatchedInserts(db,
		`INSERT INTO article_correlation_edges (src_ref,dst_ref,co_cite_count,stj_co_cite_count,cond_prob,pmi_score,correlation_rank) VALUES `,
		corrRows, rowBatch); err != nil {
		return nil, fmt.Errorf("article_correlation_edges: %w", err)
	}
	captureStemAfterInsert("article_correlation_edges")

	// 6. Legal Edges
	edgeRels := []string{"ALTERA", "REVOGA", "REMETE_PARA", "REGULAMENTA", "INTERPRETA", "TRANSPOE"}
	edgeRows := make([]string, 0, cfg.LegalEdges)
	for i := 1; i <= cfg.LegalEdges; i++ {
		srcID := 1 + (i % cfg.Diplomas)
		tgtID := 1 + ((i * 5) % cfg.Diplomas)
		rel := edgeRels[i%len(edgeRels)]
		dt := fmt.Sprintf("%04d-%02d-10", 2005+(i%22), 1+(i%12))
		edgeRows = append(edgeRows, fmt.Sprintf("(%d,'diploma',%d,'diploma',%d,%s,%s,'Relação normativa sintética','2026-01-01T00:00:00Z')",
			i, srcID, tgtID, sqlQuote(rel), sqlQuote(dt)))
		record("legal_edges", 96)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO legal_edges (id,source_type,source_id,target_type,target_id,relation,effective_date,notes,created_at) VALUES `,
		edgeRows, rowBatch); err != nil {
		return nil, fmt.Errorf("legal_edges: %w", err)
	}
	captureStemAfterInsert("legal_edges")

	// 7. Court Decisions (realistic Portuguese rulings + descriptors + cited_articles + cited_processes)
	decRows := make([]string, 0, cfg.Decisions)
	decProcs := make([]string, cfg.Decisions+1)
	decCourts := make([]string, cfg.Decisions+1)
	decDates := make([]string, cfg.Decisions+1)
	decRanks := make([]int, cfg.Decisions+1)

	sumLen := 600
	ftLen := 2200
	if cfg.FullWidthBodies {
		sumLen = 1112 // exact PG16 avg_summary
		ftLen = 20100 // exact PG16 avg_full_text
	}

	for i := 1; i <= cfg.Decisions; i++ {
		ct := ptCourts[i%len(ptCourts)]
		yr := 2008 + (i % 19)
		proc := fmt.Sprintf("%d/%02d.%dT8LSB.L1.S1", 100+i, yr%100, 1+(i%9))
		procUp := strings.ToUpper(proc)
		decProcs[i] = procUp
		decCourts[i] = ct.code
		dt := fmt.Sprintf("%04d-%02d-%02d", yr, 1+(i%12), 1+(i%28))
		decDates[i] = dt
		decRanks[i] = ct.rank
		isAUJ := (i%90 == 0) && (ct.code == "STJ" || ct.code == "STA")
		outcome := ptOutcomes[i%len(ptOutcomes)]
		rap := fmt.Sprintf("Relator Sintético %d", 1+(i%120))
		descs := []string{
			ptDescriptors[i%len(ptDescriptors)],
			ptDescriptors[(i+3)%len(ptDescriptors)],
			ptDescriptors[(i+7)%len(ptDescriptors)],
			ptDescriptors[(i+11)%len(ptDescriptors)],
		}
		citedArts := []string{
			fmt.Sprintf("%s:art_%d", ptCoreCodes[i%len(ptCoreCodes)].code, 10+(i%450)),
			fmt.Sprintf("%s:art_%d", ptCoreCodes[(i+1)%len(ptCoreCodes)].code, 20+(i%300)),
			"CC:art_442",
		}
		citedProcs := []string{}
		if i > 10 {
			citedProcs = append(citedProcs, decProcs[1+(i%10)])
		}
		var kw string
		if i%5 == 0 {
			kw = "despedimento justa causa indemnização trabalhador"
		} else if i%5 == 1 {
			kw = "contrato promessa sinal execução específica"
		}
		summary := synthText(rng, sumLen, kw)
		fullLen := ftLen
		if cfg.FullWidthBodies {
			// Match p50=12204, p95=65536, avg≈20100
			switch i % 20 {
			case 0:
				fullLen = 65536
			case 1, 2:
				fullLen = 36000
			case 3, 4, 5, 6:
				fullLen = 22000
			default:
				fullLen = 12200
			}
		}
		fullText := synthText(rng, fullLen, kw)
		srcURL := fmt.Sprintf("https://dgsi.example/%s/%d", strings.ToLower(ct.code), i)

		row := fmt.Sprintf("(%d,%s,%s,%s,%s,%d,%s,%t,%s,%s,%s,%s,%s,'notariado_imobiliario',%s,ARRAY[],%s,'2026-01-01T00:00:00Z')",
			i, sqlQuote(ct.code), sqlQuote(proc), sqlQuote(procUp), sqlQuote(dt), yr,
			sqlQuote(rap), isAUJ, sqlQuote(outcome),
			sqlTextArrayLiteral(descs), sqlQuote(summary), sqlQuote(fullText), sqlQuote(srcURL),
			sqlTextArrayLiteral(citedProcs), sqlTextArrayLiteral(citedArts))
		decRows = append(decRows, row)
		record("court_decisions", len(ct.code)+len(proc)*2+len(dt)+len(rap)+len(outcome)+len(summary)+len(fullText)+len(srcURL)+180)
	}
	// Smaller batch size when full_text is 20KB-65KB to keep statements well under size caps.
	decBatch := 16
	if cfg.FullWidthBodies {
		decBatch = 4
	}
	if err := execBatchedInserts(db,
		`INSERT INTO court_decisions (id,court,process_number,proc_upper,decision_date,decision_year,rapporteur,is_auj,outcome,descriptors,summary,full_text,source_url,vertical,cited_processes,cited_aujs,cited_articles,ingested_at) VALUES `,
		decRows, decBatch); err != nil {
		return nil, fmt.Errorf("court_decisions: %w", err)
	}
	captureStemAfterInsert("court_decisions")

	stats.HotProcessNumber = decProcs[1]

	// 8. Decision Citations (power-law skewed toward early landmark rulings like decProcs[1..20])
	citeSeen := make(map[string]struct{}, cfg.Citations)
	citeRows := make([]string, 0, cfg.Citations)
	citedByCounts := make([]int, cfg.Decisions+1)
	stjCitedCounts := make([]int, cfg.Decisions+1)
	// Guarantee at least 35 incoming citations to HotProcessNumber (decProcs[1]).
	for src := 2; src <= min(cfg.Decisions, 40); src++ {
		k := decProcs[src] + "|" + decProcs[1]
		citeSeen[k] = struct{}{}
		citeRows = append(citeRows, fmt.Sprintf("(%s,%s)", sqlQuote(decProcs[src]), sqlQuote(decProcs[1])))
		citedByCounts[1]++
		if decCourts[src] == "STJ" || decCourts[src] == "STA" {
			stjCitedCounts[1]++
		}
		record("decision_citations", len(decProcs[src])+len(decProcs[1])+8)
	}
	for len(citeRows) < cfg.Citations {
		src := 2 + rng.Intn(cfg.Decisions-1)
		// Power-law target favoring lower indices
		u := rng.Float64()
		tgt := 1 + int(float64(cfg.Decisions)*u*u*u)
		if tgt >= cfg.Decisions {
			tgt = cfg.Decisions - 1
		}
		if src == tgt {
			continue
		}
		k := decProcs[src] + "|" + decProcs[tgt]
		if _, dup := citeSeen[k]; dup {
			continue
		}
		citeSeen[k] = struct{}{}
		citeRows = append(citeRows, fmt.Sprintf("(%s,%s)", sqlQuote(decProcs[src]), sqlQuote(decProcs[tgt])))
		citedByCounts[tgt]++
		if decCourts[src] == "STJ" || decCourts[src] == "STA" {
			stjCitedCounts[tgt]++
		}
		record("decision_citations", len(decProcs[src])+len(decProcs[tgt])+8)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO decision_citations (citing_proc,cited_proc) VALUES `,
		citeRows, rowBatch); err != nil {
		return nil, fmt.Errorf("decision_citations: %w", err)
	}
	captureStemAfterInsert("decision_citations")

	// 9. Decision Precedence Metrics (1:1 with court_decisions)
	dpmRows := make([]string, 0, cfg.Decisions)
	for i := 1; i <= cfg.Decisions; i++ {
		prec := float64(decRanks[i]) + math.Log1p(float64(citedByCounts[i]))*8.5
		stale := (i%40 == 0)
		note := "NULL"
		if stale {
			note = "'Cita norma alterada por reforma posterior'"
		}
		dpmRows = append(dpmRows, fmt.Sprintf("(%d,%s,%s,%s,%s,%d,%d,%d,%.2f,%t,%s,'2026-01-01T00:00:00Z')",
			i, sqlQuote(decProcs[i]), sqlQuote(decProcs[i]), sqlQuote(decCourts[i]), sqlQuote(decDates[i]),
			decRanks[i], citedByCounts[i], stjCitedCounts[i], prec, stale, note))
		record("decision_precedence_metrics", len(decProcs[i])*2+len(decCourts[i])+len(decDates[i])+56)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO decision_precedence_metrics (decision_id,process_number,proc_upper,court,decision_date,court_rank,cited_by_count,stj_cited_by_count,precedence_score,has_superseded_law,superseded_law_note,updated_at) VALUES `,
		dpmRows, rowBatch); err != nil {
		return nil, fmt.Errorf("decision_precedence_metrics: %w", err)
	}
	captureStemAfterInsert("decision_precedence_metrics")

	// 10. Doctrine Citations
	docRows := make([]string, 0, cfg.DoctrineRows)
	for i := 1; i <= cfg.DoctrineRows; i++ {
		au := ptAuthors[i%len(ptAuthors)]
		quote := synthText(rng, 510, "obrigações contrato promessa doutrina")
		dt := fmt.Sprintf("%04d-%02d-15", 2012+(i%15), 1+(i%12))
		proc := decProcs[1+(i%cfg.Decisions)]
		court := decCourts[1+(i%cfg.Decisions)]
		docRows = append(docRows, fmt.Sprintf("(%d,%s,%s,%s,%s,%d,'p. %d',%s,%s,%s,%s)",
			i, sqlQuote(au.norm), sqlQuote(au.display), sqlQuote(au.work), sqlQuote(au.pub),
			2005+(i%22), 100+(i%500), sqlQuote(quote), sqlQuote(court), sqlQuote(proc), sqlQuote(dt)))
		record("doctrine_citations", len(au.norm)+len(au.display)+len(au.work)+len(au.pub)+len(quote)+len(proc)+40)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO doctrine_citations (id,author_norm,author_display,work_title,publisher_or_journal,pub_year,page_ref,verbatim_quote,citing_court,citing_process,citing_date) VALUES `,
		docRows, rowBatch); err != nil {
		return nil, fmt.Errorf("doctrine_citations: %w", err)
	}
	captureStemAfterInsert("doctrine_citations")

	// 11. Official Legal Tables
	offRows := make([]string, 0, cfg.OfficialRows)
	tableCodes := []string{"IMT_HABITACAO_PROPRIA", "IRS_ESCALOES", "TAXA_JUSTICA_RCP", "JUROS_MORA_COMERCIAL", "RETENCAO_FONTE"}
	for i := 1; i <= cfg.OfficialRows; i++ {
		tc := tableCodes[i%len(tableCodes)]
		yr := 2020 + (i % 7)
		keyLbl := fmt.Sprintf("escalao_%03d", i)
		valJSON := fmt.Sprintf(`{"limite_eur":%d,"taxa_marginal":%.4f,"parcela_abater":%.2f}`, 100000+i*15000, 0.01+float64(i%8)*0.01, float64(i)*120.5)
		offRows = append(offRows, fmt.Sprintf("(%d,%s,%d,'',%s,%s,'OE %d','2026-01-01T00:00:00Z')",
			i, sqlQuote(tc), yr, sqlQuote(keyLbl), sqlQuote(valJSON), yr))
		record("official_legal_tables", len(tc)+len(keyLbl)+len(valJSON)+32)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO official_legal_tables (id,table_code,year,period,key_label,value_json,source_ref,updated_at) VALUES `,
		offRows, rowBatch); err != nil {
		return nil, fmt.Errorf("official_legal_tables: %w", err)
	}
	captureStemAfterInsert("official_legal_tables")

	// 12. Multi-tenant OLTP seed (workspaces, users, user_sessions, legal_cases, case_items, ranking_snapshots)
	seedOLTP := []string{
		`INSERT INTO workspaces (id,name,slug,plan,created_at) VALUES ('ws_local','Escritório Sintético','local','escritorio','2026-01-01T00:00:00Z')`,
		`INSERT INTO users (id,email,full_name,oa_cedula,password_hash,role,workspace_id,created_at) VALUES ('usr_1','advogado@sintetico.example','Dr. Teste Sintético','12345L','pbkdf2_sha256$dummy','advogado','ws_local','2026-01-01T00:00:00Z')`,
		fmt.Sprintf(`INSERT INTO user_sessions (token_hash,user_id,workspace_id,expires_at,created_at) VALUES (%s,'usr_1','ws_local','2027-12-31T23:59:59Z','2026-01-01T00:00:00Z')`, sqlQuote(stats.HotSessionToken)),
		`INSERT INTO legal_cases (id,workspace_id,name,client_ref,notes,created_at,updated_at) VALUES ('case_1','ws_local','Processo Sintético 1','CLI-001','Notas de dossiê','2026-01-01T00:00:00Z','2026-01-02T00:00:00Z')`,
		`INSERT INTO ranking_snapshots (key,payload,updated_at) VALUES ('latest','{"top_stj":100,"updated":true}','2026-01-01T00:00:00Z')`,
	}
	for _, s := range seedOLTP {
		if _, err := db.Exec(s); err != nil {
			return nil, fmt.Errorf("seed OLTP: %w", err)
		}
	}
	record("oltp_seed", 600)

	return stats, nil
}

// PopulateLexSimplexColumnarTables populates the USING columnar (VCSB) mirror
// tables for analytical scan benchmarks and columnar space efficiency audits.
func PopulateLexSimplexColumnarTables(db *sql.DB, cfg ScaleConfig) (map[string]int64, error) {
	for _, ddl := range VibeDBColumnarAnalyticsDDL() {
		if _, err := db.Exec(ddl); err != nil {
			return nil, fmt.Errorf("columnar DDL: %w", err)
		}
	}

	rng := rand.New(rand.NewSource(20261212))
	logical := make(map[string]int64)
	const colBatch = 500

	// 1. court_decisions_col
	cdRows := make([]string, 0, cfg.Decisions)
	dpmRows := make([]string, 0, cfg.Decisions)
	for i := 1; i <= cfg.Decisions; i++ {
		ct := ptCourts[i%len(ptCourts)]
		yr := 2008 + (i % 19)
		proc := fmt.Sprintf("%d/%02d.%dT8LSB.L1.S1", 100+i, yr%100, 1+(i%9))
		dt := fmt.Sprintf("%04d-%02d-%02d", yr, 1+(i%12), 1+(i%28))
		isAUJ := (i%90 == 0) && (ct.code == "STJ" || ct.code == "STA")
		outcome := ptOutcomes[i%len(ptOutcomes)]
		rap := fmt.Sprintf("Relator Sintético %d", 1+(i%120))
		cdRows = append(cdRows, fmt.Sprintf("(%d,%s,%s,%s,%d,%s,%t,%s,'notariado_imobiliario')",
			i, sqlQuote(ct.code), sqlQuote(proc), sqlQuote(dt), yr, sqlQuote(rap), isAUJ, sqlQuote(outcome)))
		logical["court_decisions_col"] += int64(len(ct.code) + len(proc) + len(dt) + len(rap) + len(outcome) + 40)

		cites := rng.Intn(40)
		prec := float64(ct.rank) + math.Log1p(float64(cites))*8.5
		dpmRows = append(dpmRows, fmt.Sprintf("(%d,%s,%s,%s,%d,%d,%d,%.2f,%t)",
			i, sqlQuote(proc), sqlQuote(ct.code), sqlQuote(dt), ct.rank, cites, cites/3, prec, i%40 == 0))
		logical["decision_precedence_metrics_col"] += int64(len(proc) + len(ct.code) + len(dt) + 36)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO court_decisions_col (id,court,process_number,decision_date,decision_year,rapporteur,is_auj,outcome,vertical) VALUES `,
		cdRows, colBatch); err != nil {
		return nil, fmt.Errorf("court_decisions_col: %w", err)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO decision_precedence_metrics_col (decision_id,process_number,court,decision_date,court_rank,cited_by_count,stj_cited_by_count,precedence_score,has_superseded_law) VALUES `,
		dpmRows, colBatch); err != nil {
		return nil, fmt.Errorf("decision_precedence_metrics_col: %w", err)
	}

	// 2. article_versions_col
	artTarget := 650
	if cfg.FullWidthBodies {
		artTarget = 1361
	}
	artRows := make([]string, 0, cfg.Articles)
	for i := 1; i <= cfg.Articles; i++ {
		dipID := 1 + (i % cfg.Diplomas)
		artNum := 1 + (i % 600)
		key := fmt.Sprintf("art_%d", artNum)
		lbl := fmt.Sprintf("Artigo %d.º", artNum)
		hier := fmt.Sprintf("CODE_%d > Livro %d > Título %d", dipID, 1+(artNum%4), 1+(artNum%8))
		body := synthText(rng, artTarget, "")
		status := "em_vigor"
		if i%50 == 0 {
			status = "revogado"
		}
		artRows = append(artRows, fmt.Sprintf("(%d,%d,%s,%s,%s,%s,%s,'2020-01-01',NULL,'2020-01-01','/eli/synthetic/%d')",
			i, dipID, sqlQuote(key), sqlQuote(lbl), sqlQuote(hier), sqlQuote(body), sqlQuote(status), dipID))
		logical["article_versions_col"] += int64(len(key) + len(lbl) + len(hier) + len(body) + len(status) + 48)
	}
	if err := execBatchedInserts(db,
		`INSERT INTO article_versions_col (id,diploma_id,article_key,article_label,hierarchy_path,body,status,valid_from,valid_to,published_at,source_eli) VALUES `,
		artRows, 200); err != nil {
		return nil, fmt.Errorf("article_versions_col: %w", err)
	}

	return logical, nil
}
