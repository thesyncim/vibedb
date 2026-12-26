package driver

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/settings"
	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	scramDefaultIterations = 4096
	scramMinSaltBytes      = 16
	maxRBACSnapshotBytes   = 4 << 20
)

var (
	// ErrRBACCASConflict reports a SaveCAS generation mismatch. Callers should
	// reload the latest RBACCatalogSnapshot and retry their mutation.
	ErrRBACCASConflict = errors.New("vibedb: RBAC catalog CAS conflict")
	// ErrCorruptRBACState reports a persisted RBAC snapshot that failed
	// checksum, JSON, or invariant validation.
	ErrCorruptRBACState = errors.New("vibedb: corrupt RBAC catalog state")
	// ErrInvalidRBACConfig reports an invalid RBAC store configuration.
	ErrInvalidRBACConfig = errors.New("vibedb: invalid RBAC store configuration")
)

// RBACObjectKind identifies the object namespace for an RBACGrant or default
// privilege rule.
type RBACObjectKind string

const (
	RBACObjectTable    RBACObjectKind = "table"
	RBACObjectSchema   RBACObjectKind = "schema"
	RBACObjectSequence RBACObjectKind = "sequence"
	RBACObjectDatabase RBACObjectKind = "database"
)

// RBACObjectKindFromAST maps a SQL parser GrantObjectType into RBACObjectKind.
func RBACObjectKindFromAST(t sqlast.GrantObjectType) RBACObjectKind {
	switch t {
	case sqlast.GrantObjectSchema:
		return RBACObjectSchema
	case sqlast.GrantObjectSequence:
		return RBACObjectSequence
	case sqlast.GrantObjectDatabase:
		return RBACObjectDatabase
	default:
		return RBACObjectTable
	}
}

func (k RBACObjectKind) valid() bool {
	switch k {
	case RBACObjectTable, RBACObjectSchema, RBACObjectSequence, RBACObjectDatabase:
		return true
	default:
		return false
	}
}

// RBACRole is the canonical durable definition of one SQL role.
type RBACRole struct {
	Name         string     `json:"name"`
	Superuser    bool       `json:"superuser,omitempty"`
	CreateDB     bool       `json:"createdb,omitempty"`
	CreateRole   bool       `json:"createrole,omitempty"`
	CanLogin     bool       `json:"canlogin,omitempty"`
	Inherit      bool       `json:"inherit"`
	BypassRLS    bool       `json:"bypassrls,omitempty"`
	Replication  bool       `json:"replication,omitempty"`
	ConnLimit    int32      `json:"connlimit"`
	PasswordHash string     `json:"password_hash,omitempty"`
	MemberOf     []string   `json:"member_of,omitempty"`
	ValidUntil   *time.Time `json:"valid_until,omitempty"`
}

// Clone returns a deep copy of r.
func (r RBACRole) Clone() RBACRole {
	out := r
	out.MemberOf = slices.Clone(r.MemberOf)
	if r.ValidUntil != nil {
		t := r.ValidUntil.UTC()
		out.ValidUntil = &t
	}
	return out
}

// RBACGrant records a granted privilege bitmask for one grantee on one object.
type RBACGrant struct {
	Grantee    string         `json:"grantee"`
	ObjectKind RBACObjectKind `json:"object_kind"`
	ObjectName string         `json:"object_name"`
	Privileges uint8          `json:"privileges"`
}

// RBACDefaultPrivilege records a default privilege entry applied to future
// objects created in Schema by OwnerRole.
type RBACDefaultPrivilege struct {
	OwnerRole  string         `json:"owner_role,omitempty"`
	Schema     string         `json:"schema,omitempty"`
	ObjectKind RBACObjectKind `json:"object_kind"`
	Grantee    string         `json:"grantee"`
	Privileges uint8          `json:"privileges"`
}

// RBACCatalogSnapshot is the JSON-serializable, CAS-versioned state of the
// cluster-wide SQL RBAC catalog.
type RBACCatalogSnapshot struct {
	Generation        uint64                 `json:"generation"`
	Roles             []RBACRole             `json:"roles,omitempty"`
	Grants            []RBACGrant            `json:"grants,omitempty"`
	DefaultPrivileges []RBACDefaultPrivilege `json:"default_privileges,omitempty"`
	// Settings holds the ALTER SYSTEM, ALTER DATABASE and ALTER ROLE ... SET
	// defaults, so they replicate and persist with the roles they name.
	Settings settings.Catalog `json:"settings,omitzero"`
}

// Clone returns a deep copy of s.
func (s RBACCatalogSnapshot) Clone() RBACCatalogSnapshot {
	out := RBACCatalogSnapshot{
		Generation: s.Generation,
	}
	if len(s.Roles) != 0 {
		out.Roles = make([]RBACRole, len(s.Roles))
		for i := range s.Roles {
			out.Roles[i] = s.Roles[i].Clone()
		}
	}
	if len(s.Grants) != 0 {
		out.Grants = slices.Clone(s.Grants)
	}
	if len(s.DefaultPrivileges) != 0 {
		out.DefaultPrivileges = slices.Clone(s.DefaultPrivileges)
	}
	out.Settings = s.Settings.Clone()
	return out
}

// Normalize sorts all slices canonically and deduplicates MemberOf lists so
// equivalent snapshots serialize to identical bytes.
func (s *RBACCatalogSnapshot) Normalize() {
	if s == nil {
		return
	}
	s.Settings.Normalize()
	for i := range s.Roles {
		if len(s.Roles[i].MemberOf) > 1 {
			slices.Sort(s.Roles[i].MemberOf)
			s.Roles[i].MemberOf = slices.Compact(s.Roles[i].MemberOf)
		}
		if s.Roles[i].ValidUntil != nil {
			t := s.Roles[i].ValidUntil.UTC()
			s.Roles[i].ValidUntil = &t
		}
	}
	slices.SortFunc(s.Roles, func(a, b RBACRole) int {
		return strings.Compare(a.Name, b.Name)
	})
	if len(s.Grants) > 0 {
		filtered := s.Grants[:0]
		for _, g := range s.Grants {
			if g.Privileges != 0 {
				filtered = append(filtered, g)
			}
		}
		s.Grants = filtered
		slices.SortFunc(s.Grants, func(a, b RBACGrant) int {
			if c := strings.Compare(a.Grantee, b.Grantee); c != 0 {
				return c
			}
			if c := strings.Compare(string(a.ObjectKind), string(b.ObjectKind)); c != 0 {
				return c
			}
			return strings.Compare(a.ObjectName, b.ObjectName)
		})
	}
	if len(s.DefaultPrivileges) > 0 {
		filtered := s.DefaultPrivileges[:0]
		for _, d := range s.DefaultPrivileges {
			if d.Privileges != 0 {
				filtered = append(filtered, d)
			}
		}
		s.DefaultPrivileges = filtered
		slices.SortFunc(s.DefaultPrivileges, func(a, b RBACDefaultPrivilege) int {
			if c := strings.Compare(a.OwnerRole, b.OwnerRole); c != 0 {
				return c
			}
			if c := strings.Compare(a.Schema, b.Schema); c != 0 {
				return c
			}
			if c := strings.Compare(string(a.ObjectKind), string(b.ObjectKind)); c != 0 {
				return c
			}
			return strings.Compare(a.Grantee, b.Grantee)
		})
	}
}

// Validate checks every structural, referential, password-format, and DAG
// acyclicity invariant of s.
func (s RBACCatalogSnapshot) Validate() error {
	if err := checkCatalogRoleCount(len(s.Roles)); err != nil {
		return err
	}
	var roleMap bytemap.Table[*RBACRole]
	roleMap.Reserve(len(s.Roles))
	for i := range s.Roles {
		r := &s.Roles[i]
		if r.Name == "" || len(r.Name) > maxCatalogTableNameBytes || sota5EqFoldASCII(r.Name, sqlast.PublicRole) {
			return fmt.Errorf("vibedb: invalid SQL role name %q", r.Name)
		}
		if roleMap.Has(byteview.Bytes(r.Name)) {
			return fmt.Errorf("vibedb: duplicate SQL role %q", r.Name)
		}
		if r.ConnLimit < -1 {
			return fmt.Errorf("vibedb: SQL role %q has invalid connection limit %d", r.Name, r.ConnLimit)
		}
		if r.PasswordHash != "" {
			if _, _, _, _, err := ParseSCRAMSHA256(r.PasswordHash); err != nil {
				return fmt.Errorf("vibedb: SQL role %q has invalid SCRAM password hash: %w", r.Name, err)
			}
		}
		roleMap.Put(byteview.Bytes(r.Name), r)
	}
	for _, r := range s.Roles {
		for _, parent := range r.MemberOf {
			if !roleMap.Has(byteview.Bytes(parent)) {
				return fmt.Errorf("vibedb: SQL role %q references unknown parent role %q", r.Name, parent)
			}
		}
	}
	var visited bytemap.Set
	visited.Reserve(len(s.Roles))
	var stack []string
	for i := range s.Roles {
		name := s.Roles[i].Name
		visited.Reset()
		if rbacRoleHasAncestor(&roleMap, &visited, &stack, name, name) {
			return fmt.Errorf("%w: role %q is in a membership cycle", ErrRoleCycle, name)
		}
	}
	type grantKey struct {
		grantee string
		kind    RBACObjectKind
		obj     string
	}
	seenGrants := make(map[grantKey]struct{}, len(s.Grants))
	for _, g := range s.Grants {
		if g.Grantee != sqlast.PublicRole {
			if !roleMap.Has(byteview.Bytes(g.Grantee)) {
				return fmt.Errorf("vibedb: SQL RBAC grant references unknown role %q", g.Grantee)
			}
		}
		if !g.ObjectKind.valid() {
			return fmt.Errorf("vibedb: invalid SQL RBAC grant object kind %q", g.ObjectKind)
		}
		if g.ObjectName == "" || len(g.ObjectName) > maxCatalogTableNameBytes {
			return fmt.Errorf("vibedb: invalid SQL RBAC grant object name %q", g.ObjectName)
		}
		if g.Privileges == 0 || g.Privileges&^uint8(sqlast.PrivAllAny) != 0 {
			return fmt.Errorf("vibedb: invalid SQL RBAC privilege bitmask %d", g.Privileges)
		}
		k := grantKey{grantee: g.Grantee, kind: g.ObjectKind, obj: g.ObjectName}
		if _, dup := seenGrants[k]; dup {
			return fmt.Errorf("vibedb: duplicate SQL RBAC grant for (%q, %s, %q)", g.Grantee, g.ObjectKind, g.ObjectName)
		}
		seenGrants[k] = struct{}{}
	}
	for _, dp := range s.DefaultPrivileges {
		if dp.OwnerRole != "" {
			if !roleMap.Has(byteview.Bytes(dp.OwnerRole)) {
				return fmt.Errorf("vibedb: default privilege references unknown owner role %q", dp.OwnerRole)
			}
		}
		if dp.Grantee != sqlast.PublicRole {
			if !roleMap.Has(byteview.Bytes(dp.Grantee)) {
				return fmt.Errorf("vibedb: default privilege references unknown grantee %q", dp.Grantee)
			}
		}
		if !dp.ObjectKind.valid() {
			return fmt.Errorf("vibedb: invalid default privilege object kind %q", dp.ObjectKind)
		}
		if dp.Privileges == 0 || dp.Privileges&^uint8(sqlast.PrivAllAny) != 0 {
			return fmt.Errorf("vibedb: invalid default privilege bitmask %d", dp.Privileges)
		}
	}
	if err := s.Settings.Validate(); err != nil {
		return fmt.Errorf("vibedb: invalid SQL setting defaults: %w", err)
	}
	for _, row := range s.Settings.DBRole {
		if row.Role != "" {
			if !roleMap.Has(byteview.Bytes(row.Role)) {
				return fmt.Errorf("vibedb: setting defaults reference unknown role %q", row.Role)
			}
		}
	}
	return nil
}

func rbacRoleHasAncestor(roles *bytemap.Table[*RBACRole], visited *bytemap.Set, stackBuf *[]string, start, target string) bool {
	if visited == nil {
		visited = bytemap.NewSet(0)
	}
	var stack []string
	if stackBuf != nil {
		stack = (*stackBuf)[:0]
	}
	stack = append(stack, start)
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		r, _ := roles.Get(byteview.Bytes(cur))
		if r == nil {
			continue
		}
		for _, parent := range r.MemberOf {
			if parent == target {
				if stackBuf != nil {
					*stackBuf = stack
				}
				return true
			}
			if visited.Add(byteview.Bytes(parent)) {
				stack = append(stack, parent)
			}
		}
	}
	if stackBuf != nil {
		*stackBuf = stack
	}
	return false
}

// RoleByName looks up one role by exact name in s.
func (s RBACCatalogSnapshot) RoleByName(name string) (RBACRole, bool) {
	for i := range s.Roles {
		if s.Roles[i].Name == name {
			return s.Roles[i].Clone(), true
		}
	}
	return RBACRole{}, false
}

// EncodeCheckedRBACSnapshot canonicalizes, validates, JSON-encodes, and appends
// a trailing SHA-256 checksum to snap.
func EncodeCheckedRBACSnapshot(snap RBACCatalogSnapshot) ([]byte, error) {
	cp := snap.Clone()
	cp.Normalize()
	if err := cp.Validate(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(cp)
	if err != nil {
		return nil, err
	}
	if len(payload)+sha256.Size > maxRBACSnapshotBytes {
		return nil, fmt.Errorf("vibedb: RBAC catalog snapshot exceeds %d byte limit", maxRBACSnapshotBytes)
	}
	sum := sha256.Sum256(payload)
	frame := make([]byte, len(payload)+sha256.Size)
	copy(frame, payload)
	copy(frame[len(payload):], sum[:])
	return frame, nil
}

// DecodeCheckedRBACSnapshot verifies the trailing SHA-256 checksum, decodes
// JSON, and validates all RBAC catalog invariants.
func DecodeCheckedRBACSnapshot(raw []byte) (RBACCatalogSnapshot, error) {
	if len(raw) <= sha256.Size || len(raw) > maxRBACSnapshotBytes {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: invalid frame size %d", ErrCorruptRBACState, len(raw))
	}
	payload := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], trailer) {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: sha256 checksum mismatch", ErrCorruptRBACState)
	}
	var snap RBACCatalogSnapshot
	if err := json.Unmarshal(payload, &snap); err != nil {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: json decode: %v", ErrCorruptRBACState, err)
	}
	if err := snap.Validate(); err != nil {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: %v", ErrCorruptRBACState, err)
	}
	snap.Normalize()
	return snap, nil
}

// --- SCRAM-SHA-256 verifier derivation & parsing -----------------------------

// HashSCRAMSHA256 derives a PostgreSQL-format SCRAM-SHA-256 verifier string
// ("SCRAM-SHA-256$<iterations>:<b64salt>$<b64storedKey>:<b64serverKey>") from
// a printable ASCII password with a fresh random 16-byte salt.
func HashSCRAMSHA256(password string) (string, error) {
	if password == "" {
		return "", errors.New("vibedb: SCRAM password may not be empty")
	}
	for i := range len(password) {
		if c := password[i]; c < 0x20 || c > 0x7e {
			return "", fmt.Errorf("vibedb: SCRAM password must be printable ASCII (byte %d is %#x)", i, c)
		}
	}
	salt := make([]byte, scramMinSaltBytes)
	if _, err := io.ReadFull(rand.Reader, salt); err != nil {
		return "", err
	}
	salted, err := pbkdf2.Key(sha256.New, password, salt, scramDefaultIterations, sha256.Size)
	if err != nil {
		return "", err
	}
	clientKey := scramHMACSHA256(salted, "Client Key")
	storedKey := sha256.Sum256(clientKey)
	serverKey := scramHMACSHA256(salted, "Server Key")
	return FormatSCRAMSHA256(salt, scramDefaultIterations, storedKey[:], serverKey), nil
}

// FormatSCRAMSHA256 formats raw SCRAM-SHA-256 verifier components in the
// canonical PostgreSQL verifier syntax.
func FormatSCRAMSHA256(salt []byte, iterations int, storedKey, serverKey []byte) string {
	return "SCRAM-SHA-256$" + strconv.Itoa(iterations) + ":" +
		base64.StdEncoding.EncodeToString(salt) + "$" +
		base64.StdEncoding.EncodeToString(storedKey) + ":" +
		base64.StdEncoding.EncodeToString(serverKey)
}

// ParseSCRAMSHA256 parses and validates a PostgreSQL SCRAM-SHA-256 verifier string.
func ParseSCRAMSHA256(encoded string) (salt []byte, iterations int, storedKey, serverKey []byte, err error) {
	rest, ok := strings.CutPrefix(encoded, "SCRAM-SHA-256$")
	if !ok {
		return nil, 0, nil, nil, errors.New("missing SCRAM-SHA-256$ prefix")
	}
	part1, part2, ok := strings.Cut(rest, "$")
	if !ok || strings.Contains(part2, "$") {
		return nil, 0, nil, nil, errors.New("malformed SCRAM-SHA-256 sections")
	}
	iterStr, saltB64, ok := strings.Cut(part1, ":")
	if !ok {
		return nil, 0, nil, nil, errors.New("malformed SCRAM-SHA-256 iterations/salt")
	}
	storedB64, serverB64, ok := strings.Cut(part2, ":")
	if !ok {
		return nil, 0, nil, nil, errors.New("malformed SCRAM-SHA-256 stored/server keys")
	}
	iterations, err = strconv.Atoi(iterStr)
	if err != nil || iterations < scramDefaultIterations {
		return nil, 0, nil, nil, fmt.Errorf("invalid SCRAM-SHA-256 iterations %q", iterStr)
	}
	salt, err = base64.StdEncoding.Strict().DecodeString(saltB64)
	if err != nil || len(salt) < scramMinSaltBytes {
		return nil, 0, nil, nil, errors.New("invalid SCRAM-SHA-256 salt")
	}
	storedKey, err = base64.StdEncoding.Strict().DecodeString(storedB64)
	if err != nil || len(storedKey) != sha256.Size {
		return nil, 0, nil, nil, errors.New("invalid SCRAM-SHA-256 stored key")
	}
	serverKey, err = base64.StdEncoding.Strict().DecodeString(serverB64)
	if err != nil || len(serverKey) != sha256.Size {
		return nil, 0, nil, nil, errors.New("invalid SCRAM-SHA-256 server key")
	}
	return salt, iterations, storedKey, serverKey, nil
}

// NormalizeSCRAMPassword keeps an already valid SCRAM-SHA-256 verifier string
// unchanged, or hashes a cleartext password with HashSCRAMSHA256.
func NormalizeSCRAMPassword(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("vibedb: password may not be empty")
	}
	if strings.HasPrefix(raw, "SCRAM-SHA-256$") {
		if _, _, _, _, err := ParseSCRAMSHA256(raw); err != nil {
			return "", fmt.Errorf("vibedb: invalid pre-hashed SCRAM-SHA-256 verifier: %w", err)
		}
		return raw, nil
	}
	return HashSCRAMSHA256(raw)
}

func scramHMACSHA256(key []byte, msg string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(msg))
	return h.Sum(nil)
}

// ParseValidUntil parses a PostgreSQL VALID UNTIL timestamp literal into UTC.
// "infinity" (case-insensitive) clears expiration and returns (nil, nil).
func ParseValidUntil(raw string) (*time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || sota5EqFoldASCII(trimmed, "infinity") {
		return nil, nil
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, trimmed); err == nil {
			utc := t.UTC()
			return &utc, nil
		}
	}
	return nil, fmt.Errorf("vibedb: invalid VALID UNTIL timestamp %q", raw)
}

// --- RBACStore interface & implementations -----------------------------------

// RBACStore provides linearizable CAS-versioned persistence for
// RBACCatalogSnapshot across restarts and across multiple cluster gateways.
type RBACStore interface {
	// Load returns the current persisted snapshot, or an empty Generation-0
	// snapshot when nothing has been persisted yet.
	Load(ctx context.Context) (RBACCatalogSnapshot, error)
	// SaveCAS atomically commits next iff the current persisted generation equals
	// expectedGen (0 for initial creation) and next.Generation == expectedGen+1.
	// On a generation mismatch it returns (observed, ErrRBACCASConflict).
	SaveCAS(ctx context.Context, expectedGen uint64, next RBACCatalogSnapshot) (RBACCatalogSnapshot, error)
	// Generation returns the current persisted generation (0 if absent).
	Generation(ctx context.Context) (uint64, error)
}

// MemoryRBACStore is a thread-safe in-memory CAS RBACStore for unit tests and
// ephemeral clusters. Reads (Generation, Load) use immutable RCU snapshots.
type MemoryRBACStore struct {
	mu      sync.RWMutex
	snap    RBACCatalogSnapshot
	snapPtr atomic.Pointer[RBACCatalogSnapshot]
}

// NewMemoryRBACStore constructs an empty Generation-0 MemoryRBACStore.
func NewMemoryRBACStore() *MemoryRBACStore {
	return &MemoryRBACStore{}
}

// Load implements RBACStore.
func (s *MemoryRBACStore) Load(ctx context.Context) (RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return RBACCatalogSnapshot{}, ctx.Err()
	}
	if p := s.snapPtr.Load(); p != nil {
		return p.Clone(), nil
	}
	return RBACCatalogSnapshot{}, nil
}

// Generation implements RBACStore.
func (s *MemoryRBACStore) Generation(ctx context.Context) (uint64, error) {
	if ctx != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if p := s.snapPtr.Load(); p != nil {
		return p.Generation, nil
	}
	return 0, nil
}

// SaveCAS implements RBACStore.
func (s *MemoryRBACStore) SaveCAS(
	ctx context.Context,
	expectedGen uint64,
	next RBACCatalogSnapshot,
) (RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return RBACCatalogSnapshot{}, ctx.Err()
	}
	cp := next.Clone()
	cp.Normalize()
	if err := cp.Validate(); err != nil {
		return RBACCatalogSnapshot{}, err
	}
	if cp.Generation != expectedGen+1 {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: expected next generation %d, got %d",
			ErrRBACCASConflict, expectedGen+1, cp.Generation)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap.Generation != expectedGen {
		return s.snap.Clone(), ErrRBACCASConflict
	}
	s.snap = cp
	published := cp.Clone()
	s.snapPtr.Store(&published)
	return s.snap.Clone(), nil
}

// FileRBACStore is a crash-safe, cross-process durable RBACStore backed by a
// SHA-256-checksummed JSON file, exclusive advisory lock, and atomic
// temp-file + fsync + rename + directory-fsync writes.
type FileRBACStore struct {
	dataPath string
	lockPath string
	dir      string
	mu       sync.Mutex
}

// NewFileRBACStore opens or prepares a durable CAS RBAC store at path.
func NewFileRBACStore(path string) (*FileRBACStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: empty RBAC store file path", ErrInvalidRBACConfig)
	}
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("vibedb: create RBAC store dir %q: %w", dir, err)
	}
	return &FileRBACStore{
		dataPath: clean,
		lockPath: clean + ".lock",
		dir:      dir,
	}, nil
}

var fileRBACPathLocks sync.Map // lockPath string -> *sync.Mutex

func fileRBACProcessMutex(lockPath string) *sync.Mutex {
	if v, ok := fileRBACPathLocks.Load(lockPath); ok {
		return v.(*sync.Mutex)
	}
	mu := new(sync.Mutex)
	actual, _ := fileRBACPathLocks.LoadOrStore(lockPath, mu)
	return actual.(*sync.Mutex)
}

func (s *FileRBACStore) withLock(ctx context.Context, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Serialize multiple in-process FileRBACStore handles referencing the same
	// path cleanly before acquiring the cross-process advisory file lock.
	pathMu := fileRBACProcessMutex(s.lockPath)
	pathMu.Lock()
	defer pathMu.Unlock()

	lf, err := os.OpenFile(s.lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("vibedb: open RBAC store lock %q: %w", s.lockPath, err)
	}
	defer lf.Close()
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		deadline = time.Now().Add(10 * time.Second)
	}
	if err := storeio.LockWriterUntil(lf, ctx, deadline); err != nil {
		return fmt.Errorf("vibedb: lock RBAC store %q: %w", s.lockPath, err)
	}
	defer func() { _ = storeio.UnlockWriter(lf) }()
	return fn()
}

func (s *FileRBACStore) readLocked() (RBACCatalogSnapshot, error) {
	raw, err := os.ReadFile(s.dataPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return RBACCatalogSnapshot{}, nil
		}
		return RBACCatalogSnapshot{}, err
	}
	return DecodeCheckedRBACSnapshot(raw)
}

func (s *FileRBACStore) writeLocked(snap RBACCatalogSnapshot) error {
	frame, err := EncodeCheckedRBACSnapshot(snap)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, ".rbac-catalog-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(frame); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := pageio.DataSync(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.dataPath); err != nil {
		return err
	}
	cleanup = false
	if d, derr := os.Open(s.dir); derr == nil {
		_ = pageio.DataSync(d)
		_ = d.Close()
	}
	return nil
}

// Load implements RBACStore.
func (s *FileRBACStore) Load(ctx context.Context) (RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return RBACCatalogSnapshot{}, ctx.Err()
	}
	var snap RBACCatalogSnapshot
	err := s.withLock(ctx, func() error {
		var rerr error
		snap, rerr = s.readLocked()
		return rerr
	})
	return snap, err
}

// Generation implements RBACStore.
func (s *FileRBACStore) Generation(ctx context.Context) (uint64, error) {
	snap, err := s.Load(ctx)
	if err != nil {
		return 0, err
	}
	return snap.Generation, nil
}

// SaveCAS implements RBACStore.
func (s *FileRBACStore) SaveCAS(
	ctx context.Context,
	expectedGen uint64,
	next RBACCatalogSnapshot,
) (RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return RBACCatalogSnapshot{}, ctx.Err()
	}
	cp := next.Clone()
	cp.Normalize()
	if err := cp.Validate(); err != nil {
		return RBACCatalogSnapshot{}, err
	}
	if cp.Generation != expectedGen+1 {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: expected next generation %d, got %d",
			ErrRBACCASConflict, expectedGen+1, cp.Generation)
	}
	var (
		observed RBACCatalogSnapshot
		conflict bool
	)
	err := s.withLock(ctx, func() error {
		cur, rerr := s.readLocked()
		if rerr != nil {
			return rerr
		}
		if cur.Generation != expectedGen {
			observed = cur
			conflict = true
			return nil
		}
		if werr := s.writeLocked(cp); werr != nil {
			return werr
		}
		observed = cp.Clone()
		return nil
	})
	if err != nil {
		return RBACCatalogSnapshot{}, err
	}
	if conflict {
		return observed, ErrRBACCASConflict
	}
	return observed, nil
}

// --- Immutable Compiled RBAC Snapshot (O(1) lock-free evaluator) -------------

func (k RBACObjectKind) byteTag() byte {
	switch k {
	case RBACObjectTable:
		return 1
	case RBACObjectSchema:
		return 2
	case RBACObjectSequence:
		return 3
	case RBACObjectDatabase:
		return 4
	default:
		return 0
	}
}

func encodeRBACObjKey(buf []byte, kind RBACObjectKind, name string) []byte {
	n := 1 + len(name)
	var out []byte
	if n <= len(buf) {
		out = buf[:n]
	} else {
		out = make([]byte, n)
	}
	out[0] = kind.byteTag()
	copy(out[1:], name)
	return out
}

type compiledRoleEntry struct {
	role        RBACRole
	tablePrivs  bytemap.Table[uint8]
	objectPrivs bytemap.Table[uint8]
	memberOf    bytemap.Set
}

// CompiledRBAC is an immutable, pre-flattened privilege evaluation index built
// from an RBACCatalogSnapshot. Readers evaluate checks lock-free in O(1).
type CompiledRBAC struct {
	snapshot    RBACCatalogSnapshot
	roles       bytemap.Table[compiledRoleEntry]
	publicTable bytemap.Table[uint8]
	publicObj   bytemap.Table[uint8]
}

// CompileRBAC compiles snap into an immutable CompiledRBAC index.
func CompileRBAC(snap RBACCatalogSnapshot) *CompiledRBAC {
	cp := snap.Clone()
	cp.Normalize()
	c := &CompiledRBAC{
		snapshot: cp,
	}
	c.roles.Reserve(len(cp.Roles))
	// Index direct grants by grantee.
	var directTable bytemap.Table[*bytemap.Table[uint8]]
	var directObj bytemap.Table[*bytemap.Table[uint8]]
	directTable.Reserve(len(cp.Roles) + 1)
	directObj.Reserve(len(cp.Roles) + 1)
	var objKeyBuf [64]byte
	for _, g := range cp.Grants {
		if g.Privileges == 0 {
			continue
		}
		granteeBytes := byteview.Bytes(g.Grantee)
		if g.ObjectKind == RBACObjectTable {
			m, _ := directTable.Get(granteeBytes)
			if m == nil {
				m = &bytemap.Table[uint8]{}
				directTable.Put(granteeBytes, m)
			}
			objNameBytes := byteview.Bytes(g.ObjectName)
			if ptr, ok := m.GetPtr(objNameBytes); ok {
				*ptr |= g.Privileges
			} else {
				m.Put(objNameBytes, g.Privileges)
			}
		}
		om, _ := directObj.Get(granteeBytes)
		if om == nil {
			om = &bytemap.Table[uint8]{}
			directObj.Put(granteeBytes, om)
		}
		okBytes := encodeRBACObjKey(objKeyBuf[:], g.ObjectKind, g.ObjectName)
		if ptr, ok := om.GetPtr(okBytes); ok {
			*ptr |= g.Privileges
		} else {
			om.Put(okBytes, g.Privileges)
		}
	}
	pubTblPtr, _ := directTable.Get(byteview.Bytes(sqlast.PublicRole))
	if pubTblPtr != nil {
		c.publicTable = *pubTblPtr
	}
	pubObjPtr, _ := directObj.Get(byteview.Bytes(sqlast.PublicRole))
	if pubObjPtr != nil {
		c.publicObj = *pubObjPtr
	}

	var roleByName bytemap.Table[*RBACRole]
	roleByName.Reserve(len(cp.Roles))
	for i := range cp.Roles {
		roleByName.Put(byteview.Bytes(cp.Roles[i].Name), &cp.Roles[i])
	}

	var inheritedFrom bytemap.Set
	var stack []string
	for i := range cp.Roles {
		r := cp.Roles[i]
		entry := compiledRoleEntry{role: r}
		// Full transitive membership closure for SET ROLE authorization.
		if len(r.MemberOf) != 0 {
			entry.memberOf.Reserve(len(r.MemberOf))
			stack = stack[:0]
			for _, p := range r.MemberOf {
				if entry.memberOf.Add(byteview.Bytes(p)) {
					stack = append(stack, p)
				}
			}
			for len(stack) > 0 {
				cur := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if pm, _ := roleByName.Get(byteview.Bytes(cur)); pm != nil {
					for _, gp := range pm.MemberOf {
						if entry.memberOf.Add(byteview.Bytes(gp)) {
							stack = append(stack, gp)
						}
					}
				}
			}
		}

		// Inheritable ancestor closure (follows edges only through roles with Inherit == true).
		inheritedFrom.Reset()
		if r.Inherit && len(r.MemberOf) != 0 {
			stack = stack[:0]
			for _, p := range r.MemberOf {
				if inheritedFrom.Add(byteview.Bytes(p)) {
					stack = append(stack, p)
				}
			}
			for len(stack) > 0 {
				cur := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if pm, _ := roleByName.Get(byteview.Bytes(cur)); pm != nil && pm.Inherit {
					for _, gp := range pm.MemberOf {
						if inheritedFrom.Add(byteview.Bytes(gp)) {
							stack = append(stack, gp)
						}
					}
				}
			}
		}

		if !r.Superuser {
			roleBytes := byteview.Bytes(r.Name)
			tblTotal := c.publicTable.Len()
			dtSelf, _ := directTable.Get(roleBytes)
			if dtSelf != nil {
				tblTotal += dtSelf.Len()
			}
			inheritedFrom.Iterate(func(parent []byte) bool {
				if dt, _ := directTable.Get(parent); dt != nil {
					tblTotal += dt.Len()
				}
				return true
			})
			if tblTotal > 0 {
				entry.tablePrivs.Reserve(tblTotal)
				mergeByteTbl := func(src *bytemap.Table[uint8]) {
					if src == nil || src.Len() == 0 {
						return
					}
					src.Iterate(func(k []byte, v uint8) bool {
						if ptr, ok := entry.tablePrivs.GetPtr(k); ok {
							*ptr |= v
						} else {
							entry.tablePrivs.Put(k, v)
						}
						return true
					})
				}
				mergeByteTbl(pubTblPtr)
				mergeByteTbl(dtSelf)
				inheritedFrom.Iterate(func(parent []byte) bool {
					if dt, _ := directTable.Get(parent); dt != nil {
						mergeByteTbl(dt)
					}
					return true
				})
			}

			objTotal := c.publicObj.Len()
			dobSelf, _ := directObj.Get(roleBytes)
			if dobSelf != nil {
				objTotal += dobSelf.Len()
			}
			inheritedFrom.Iterate(func(parent []byte) bool {
				if dob, _ := directObj.Get(parent); dob != nil {
					objTotal += dob.Len()
				}
				return true
			})
			if objTotal > 0 {
				entry.objectPrivs.Reserve(objTotal)
				mergeObjTbl := func(src *bytemap.Table[uint8]) {
					if src == nil || src.Len() == 0 {
						return
					}
					src.Iterate(func(k []byte, v uint8) bool {
						if ptr, ok := entry.objectPrivs.GetPtr(k); ok {
							*ptr |= v
						} else {
							entry.objectPrivs.Put(k, v)
						}
						return true
					})
				}
				mergeObjTbl(pubObjPtr)
				mergeObjTbl(dobSelf)
				inheritedFrom.Iterate(func(parent []byte) bool {
					if dob, _ := directObj.Get(parent); dob != nil {
						mergeObjTbl(dob)
					}
					return true
				})
			}
		}
		c.roles.Put(byteview.Bytes(r.Name), entry)
	}
	return c
}

// Generation returns the CAS generation of this compiled snapshot.
func (c *CompiledRBAC) Generation() uint64 {
	if c == nil {
		return 0
	}
	return c.snapshot.Generation
}

// HasRoles reports whether at least one role is defined in this snapshot.
func (c *CompiledRBAC) HasRoles() bool {
	return c != nil && c.roles.Len() > 0
}

// Snapshot returns a deep copy of the underlying RBACCatalogSnapshot.
func (c *CompiledRBAC) Snapshot() RBACCatalogSnapshot {
	if c == nil {
		return RBACCatalogSnapshot{}
	}
	return c.snapshot.Clone()
}

// Role looks up a role definition by exact name.
func (c *CompiledRBAC) Role(name string) (RBACRole, bool) {
	if c == nil {
		return RBACRole{}, false
	}
	e, ok := c.roles.GetPtr(byteview.Bytes(name))
	if !ok {
		return RBACRole{}, false
	}
	return e.role.Clone(), true
}

// CanAuthenticate reports whether name is an active LOGIN role with a stored
// SCRAM-SHA-256 verifier that has not expired as of now.
func (c *CompiledRBAC) CanAuthenticate(name string, now time.Time) (string, bool) {
	if c == nil || name == "" {
		return "", false
	}
	e, ok := c.roles.GetPtr(byteview.Bytes(name))
	if !ok || !e.role.CanLogin || e.role.PasswordHash == "" {
		return "", false
	}
	if e.role.ValidUntil != nil && now.After(*e.role.ValidUntil) {
		return "", false
	}
	return e.role.PasswordHash, true
}

// CheckTablePrivilege verifies that role holds all privilege bits in need on table.
func (c *CompiledRBAC) CheckTablePrivilege(role, table string, need uint8) error {
	if role == "" || need == 0 {
		return nil
	}
	if need == uint8(sqlast.PrivSelect) && IsVirtualPGCatalogTable(table) {
		return nil
	}
	if c == nil {
		return permissionDeniedError(role, table, need)
	}
	entry, ok := c.roles.GetPtr(byteview.Bytes(role))
	if !ok {
		return permissionDeniedError(role, table, need)
	}
	if entry.role.Superuser {
		return nil
	}
	if privs, ok := entry.tablePrivs.Get(byteview.Bytes(table)); ok && privs&need == need {
		return nil
	}
	return permissionDeniedError(role, table, need)
}

// CheckObjectPrivilege verifies that role holds need on (kind, name).
func (c *CompiledRBAC) CheckObjectPrivilege(role string, kind RBACObjectKind, name string, need uint8) error {
	if role == "" || need == 0 {
		return nil
	}
	if kind == RBACObjectTable {
		return c.CheckTablePrivilege(role, name, need)
	}
	if c == nil {
		return permissionDeniedError(role, name, need)
	}
	entry, ok := c.roles.GetPtr(byteview.Bytes(role))
	if !ok {
		return permissionDeniedError(role, name, need)
	}
	if entry.role.Superuser {
		return nil
	}
	var keyBuf [64]byte
	if privs, ok := entry.objectPrivs.Get(encodeRBACObjKey(keyBuf[:], kind, name)); ok && privs&need == need {
		return nil
	}
	return permissionDeniedError(role, name, need)
}

// CheckSuperuser verifies that role is "" (default admin) or a SUPERUSER role.
func (c *CompiledRBAC) CheckSuperuser(role, action string) error {
	if role == "" {
		return nil
	}
	if c == nil {
		return superuserDeniedError(role, action)
	}
	entry, ok := c.roles.GetPtr(byteview.Bytes(role))
	if !ok || !entry.role.Superuser {
		return superuserDeniedError(role, action)
	}
	return nil
}

// CheckRoleAdmin verifies whether role may manage SQL roles (CREATE/ALTER/DROP ROLE).
// Superusers may manage any role; CREATEROLE roles may manage non-superuser roles.
func (c *CompiledRBAC) CheckRoleAdmin(role string, touchesSuperuser bool, action string) error {
	if role == "" {
		return nil
	}
	if c == nil {
		return superuserDeniedError(role, action)
	}
	entry, ok := c.roles.GetPtr(byteview.Bytes(role))
	if !ok {
		return superuserDeniedError(role, action)
	}
	if entry.role.Superuser {
		return nil
	}
	if entry.role.CreateRole && !touchesSuperuser {
		return nil
	}
	return superuserDeniedError(role, action)
}

// CanSetRole checks whether a session with (activeRole, loginRole) may execute
// SET ROLE target.
func (c *CompiledRBAC) CanSetRole(activeRole, loginRole, target string) error {
	if c == nil {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, target)
	}
	if !c.roles.Has(byteview.Bytes(target)) {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, target)
	}
	if activeRole == "" || activeRole == target {
		return nil
	}
	if loginRole != "" && target == loginRole {
		return nil
	}
	curEntry, ok := c.roles.GetPtr(byteview.Bytes(activeRole))
	if !ok {
		return &PermissionDeniedError{
			Detail: fmt.Sprintf("active role %q no longer exists", activeRole),
		}
	}
	if curEntry.role.Superuser {
		return nil
	}
	if curEntry.memberOf.Has(byteview.Bytes(target)) {
		return nil
	}
	return &PermissionDeniedError{
		Detail: fmt.Sprintf("role %q is not a member of role %q", activeRole, target),
	}
}

// RoleInfos returns sorted RoleInfo entries suitable for pg_catalog.pg_roles
// and psql \du.
func (c *CompiledRBAC) RoleInfos() []RoleInfo {
	if c == nil || len(c.snapshot.Roles) == 0 {
		return nil
	}
	oids := newPGCatalogOIDAllocator()
	out := make([]RoleInfo, 0, len(c.snapshot.Roles))
	for _, r := range c.snapshot.Roles {
		validUntil := ""
		if r.ValidUntil != nil {
			validUntil = r.ValidUntil.UTC().Format(time.RFC3339)
		}
		out = append(out, RoleInfo{
			OID:         oids.oidFor("role:" + r.Name),
			Name:        r.Name,
			Superuser:   r.Superuser,
			Inherit:     r.Inherit,
			CreateRole:  r.CreateRole,
			CreateDB:    r.CreateDB,
			CanLogin:    r.CanLogin,
			Replication: r.Replication,
			BypassRLS:   r.BypassRLS,
			ConnLimit:   r.ConnLimit,
			HasPassword: r.PasswordHash != "",
			ValidUntil:  validUntil,
			MemberOf:    slices.Clone(r.MemberOf),
		})
	}
	return out
}

// --- Public Statement Privilege Requirements ---------------------------------

// RBACRequirement is one coalesced (relation, privilege bitmask) check
// extracted from a parsed SQL statement.
type RBACRequirement struct {
	Table string
	Priv  uint8
}

// StatementRBACPlan summarizes the privilege requirements of a parsed SQL statement.
type StatementRBACPlan struct {
	Checks        []RBACRequirement
	Superuser     bool
	RoleAdmin     bool
	TouchSuper    bool
	Action        string
	IsRBACControl bool
	// WritesInWith is set when a WITH clause holds an INSERT, UPDATE or DELETE.
	WritesInWith bool
}

// ExtractStatementRBAC computes the RBAC privilege requirements of tree from
// the authored AST (before view expansion so GRANT SELECT ON view works).
func ExtractStatementRBAC(tree *sqlast.Statement) StatementRBACPlan {
	var plan StatementRBACPlan
	if tree == nil {
		return plan
	}
	if isRBACStatementKind(tree.Kind) {
		plan.IsRBACControl = true
	}
	var s stmt
	populateStatementRBAC(&s, tree)
	_ = sqlast.WalkStatementSelects(tree, func(q *sqlast.SelectStmt) error {
		if q.With == nil {
			return nil
		}
		for i := range q.With.CTEs {
			text := q.With.CTEs[i].MutationSQL
			if text == "" {
				continue
			}
			plan.WritesInWith = true
			sub, err := sqlast.ParseStatement(text)
			if err != nil {
				s.rbacSuperuser, s.rbacAction = true, "WITH"
				continue
			}
			populateStatementRBAC(&s, sub)
		}
		return nil
	})
	if len(s.rbacChecks) > 0 {
		plan.Checks = make([]RBACRequirement, len(s.rbacChecks))
		for i, c := range s.rbacChecks {
			plan.Checks[i] = RBACRequirement{Table: c.table, Priv: c.priv}
		}
	}
	plan.Superuser = s.rbacSuperuser
	plan.Action = s.rbacAction
	switch tree.Kind {
	case sqlast.KindCreateRole:
		plan.RoleAdmin = true
		if tree.CreateRole != nil && tree.CreateRole.Superuser {
			plan.TouchSuper = true
		}
	case sqlast.KindAlterRole:
		plan.RoleAdmin = true
		if tree.AlterRole != nil && tree.AlterRole.HasSuperuser {
			plan.TouchSuper = true
		}
	case sqlast.KindDropRole:
		plan.RoleAdmin = true
	}
	return plan
}

// --- Pure Snapshot Mutation Engine (for CAS retry loops) ---------------------

// RBACObjectValidator checks object existence during GRANT / REVOKE.
type RBACObjectValidator struct {
	RelationExists func(name string) bool
	SequenceExists func(name string) bool
	SchemaExists   func(name string) bool
	DatabaseExists func(name string) bool
}

// ApplyCreateRole applies CREATE ROLE / CREATE USER to a copy of cur.
func ApplyCreateRole(cur RBACCatalogSnapshot, s *sqlast.CreateRoleStmt) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal CREATE ROLE statement is nil")
	}
	if sota5EqFoldASCII(s.Name, sqlast.PublicRole) {
		return cur, false, errors.New("vibedb: role name cannot be PUBLIC")
	}
	next := cur.Clone()
	for i := range next.Roles {
		if next.Roles[i].Name == s.Name {
			if s.IfNotExists {
				return cur, false, nil
			}
			return cur, false, fmt.Errorf("%w: %q", ErrRoleExists, s.Name)
		}
	}
	if err := checkCatalogRoleCount(len(next.Roles) + 1); err != nil {
		return cur, false, err
	}
	existing := make(map[string]struct{}, len(next.Roles))
	for i := range next.Roles {
		existing[next.Roles[i].Name] = struct{}{}
	}
	var inRoles []string
	if len(s.InRoles) != 0 {
		seen := make(map[string]struct{}, len(s.InRoles))
		inRoles = make([]string, 0, len(s.InRoles))
		for _, parent := range s.InRoles {
			if parent == s.Name {
				return cur, false, fmt.Errorf("%w: role %q cannot be a member of itself", ErrRoleCycle, s.Name)
			}
			if _, ok := existing[parent]; !ok {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
			}
			if _, dup := seen[parent]; !dup {
				seen[parent] = struct{}{}
				inRoles = append(inRoles, strings.Clone(parent))
			}
		}
		slices.Sort(inRoles)
	}
	var passwordHash string
	if s.HasPassword && !s.PasswordNull {
		var err error
		passwordHash, err = NormalizeSCRAMPassword(s.Password)
		if err != nil {
			return cur, false, err
		}
	}
	var validUntil *time.Time
	if s.HasValidUntil {
		var err error
		validUntil, err = ParseValidUntil(s.ValidUntil)
		if err != nil {
			return cur, false, err
		}
	}
	inherit := true
	if s.HasInherit {
		inherit = s.Inherit
	}
	connLimit := int32(-1)
	if s.HasConnLimit {
		connLimit = s.ConnLimit
	}
	next.Roles = append(next.Roles, RBACRole{
		Name:         strings.Clone(s.Name),
		Superuser:    s.Superuser,
		CreateDB:     s.CreateDB,
		CreateRole:   s.CreateRole,
		CanLogin:     s.Login,
		Inherit:      inherit,
		BypassRLS:    s.BypassRLS,
		Replication:  s.Replication,
		ConnLimit:    connLimit,
		PasswordHash: passwordHash,
		MemberOf:     inRoles,
		ValidUntil:   validUntil,
	})
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyAlterRole applies ALTER ROLE / ALTER USER to a copy of cur.
func ApplyAlterRole(cur RBACCatalogSnapshot, s *sqlast.AlterRoleStmt) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal ALTER ROLE statement is nil")
	}
	next := cur.Clone()
	idx := -1
	for i := range next.Roles {
		if next.Roles[i].Name == s.Name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, s.Name)
	}
	r := &next.Roles[idx]
	if s.HasSuperuser {
		r.Superuser = s.Superuser
	}
	if s.HasLogin {
		r.CanLogin = s.Login
	}
	if s.HasCreateDB {
		r.CreateDB = s.CreateDB
	}
	if s.HasCreateRole {
		r.CreateRole = s.CreateRole
	}
	if s.HasInherit {
		r.Inherit = s.Inherit
	}
	if s.HasBypassRLS {
		r.BypassRLS = s.BypassRLS
	}
	if s.HasReplication {
		r.Replication = s.Replication
	}
	if s.HasConnLimit {
		r.ConnLimit = s.ConnLimit
	}
	if s.HasPassword {
		if s.PasswordNull {
			r.PasswordHash = ""
		} else {
			hash, err := NormalizeSCRAMPassword(s.Password)
			if err != nil {
				return cur, false, err
			}
			r.PasswordHash = hash
		}
	}
	if s.HasValidUntil {
		if s.ValidUntilNull {
			r.ValidUntil = nil
		} else {
			ts, err := ParseValidUntil(s.ValidUntil)
			if err != nil {
				return cur, false, err
			}
			r.ValidUntil = ts
		}
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyDropRole applies DROP ROLE / DROP USER to a copy of cur.
func ApplyDropRole(cur RBACCatalogSnapshot, s *sqlast.DropRoleStmt, activeRole string) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal DROP ROLE statement is nil")
	}
	if activeRole != "" && activeRole == s.Name {
		return cur, false, &PermissionDeniedError{
			Detail: fmt.Sprintf("current active role %q cannot be dropped", s.Name),
		}
	}
	next := cur.Clone()
	idx := -1
	for i := range next.Roles {
		if next.Roles[i].Name == s.Name {
			idx = i
			break
		}
	}
	if idx < 0 {
		if s.IfExists {
			return cur, false, nil
		}
		return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, s.Name)
	}
	for _, g := range next.Grants {
		if g.Grantee == s.Name && g.Privileges != 0 {
			return cur, false, fmt.Errorf(
				"%w: role %q cannot be dropped because privileges on %q depend on it",
				ErrDependentObjects, s.Name, g.ObjectName,
			)
		}
	}
	for _, dp := range next.DefaultPrivileges {
		if dp.Grantee == s.Name || dp.OwnerRole == s.Name {
			return cur, false, fmt.Errorf(
				"%w: role %q cannot be dropped because default privileges depend on it",
				ErrDependentObjects, s.Name,
			)
		}
	}
	next.Roles = slices.Delete(next.Roles, idx, idx+1)
	next.Settings.DropRole(s.Name)
	for i := range next.Roles {
		if mi := slices.Index(next.Roles[i].MemberOf, s.Name); mi >= 0 {
			next.Roles[i].MemberOf = slices.Delete(next.Roles[i].MemberOf, mi, mi+1)
		}
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyGrant applies either role membership GRANT or object privilege GRANT to cur.
func ApplyGrant(cur RBACCatalogSnapshot, s *sqlast.GrantStmt, v RBACObjectValidator) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal GRANT statement is nil")
	}
	next := cur.Clone()
	roleMap := bytemap.NewTable[*RBACRole](len(next.Roles))
	for i := range next.Roles {
		roleMap.Put(byteview.Bytes(next.Roles[i].Name), &next.Roles[i])
	}

	if s.IsRoleGrant {
		for _, parent := range s.Roles {
			if !roleMap.Has(byteview.Bytes(parent)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
			}
		}
		for _, grantee := range s.Grantees {
			if !roleMap.Has(byteview.Bytes(grantee)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
		visited := bytemap.NewSet(len(next.Roles))
		var stack []string
		for _, parent := range s.Roles {
			for _, grantee := range s.Grantees {
				if parent == grantee {
					return cur, false, fmt.Errorf("%w: role %q cannot be a member of itself", ErrRoleCycle, grantee)
				}
				visited.Reset()
				if rbacRoleHasAncestor(roleMap, visited, &stack, parent, grantee) {
					return cur, false, fmt.Errorf("%w: role %q is already a member of %q", ErrRoleCycle, parent, grantee)
				}
			}
		}
		changed := false
		for _, grantee := range s.Grantees {
			r, _ := roleMap.Get(byteview.Bytes(grantee))
			for _, parent := range s.Roles {
				if !slices.Contains(r.MemberOf, parent) {
					r.MemberOf = append(r.MemberOf, strings.Clone(parent))
					changed = true
				}
			}
		}
		if !changed {
			return cur, false, nil
		}
		for _, grantee := range s.Grantees {
			visited.Reset()
			if rbacRoleHasAncestor(roleMap, visited, &stack, grantee, grantee) {
				return cur, false, fmt.Errorf("%w: role membership cycle detected for %q", ErrRoleCycle, grantee)
			}
		}
		next.Generation = cur.Generation + 1
		next.Normalize()
		if err := next.Validate(); err != nil {
			return cur, false, err
		}
		return next, true, nil
	}

	objKind := RBACObjectKindFromAST(s.ObjectType)
	for _, obj := range s.Objects {
		if err := validateRBACTargetObject(objKind, obj, v); err != nil {
			return cur, false, err
		}
	}
	for _, grantee := range s.Grantees {
		if grantee != sqlast.PublicRole {
			if !roleMap.Has(byteview.Bytes(grantee)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
	}
	addMask := uint8(s.Privileges)
	changed := false
	for _, grantee := range s.Grantees {
		for _, obj := range s.Objects {
			found := false
			for i := range next.Grants {
				g := &next.Grants[i]
				if g.Grantee == grantee && g.ObjectKind == objKind && g.ObjectName == obj {
					found = true
					updated := g.Privileges | addMask
					if updated != g.Privileges {
						g.Privileges = updated
						changed = true
					}
					break
				}
			}
			if !found && addMask != 0 {
				next.Grants = append(next.Grants, RBACGrant{
					Grantee:    strings.Clone(grantee),
					ObjectKind: objKind,
					ObjectName: strings.Clone(obj),
					Privileges: addMask,
				})
				changed = true
			}
		}
	}
	if !changed {
		return cur, false, nil
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyRevoke applies either role membership REVOKE or object privilege REVOKE to cur.
func ApplyRevoke(cur RBACCatalogSnapshot, s *sqlast.RevokeStmt, v RBACObjectValidator) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal REVOKE statement is nil")
	}
	next := cur.Clone()
	roleMap := bytemap.NewTable[*RBACRole](len(next.Roles))
	for i := range next.Roles {
		roleMap.Put(byteview.Bytes(next.Roles[i].Name), &next.Roles[i])
	}

	if s.IsRoleRevoke {
		for _, parent := range s.Roles {
			if !roleMap.Has(byteview.Bytes(parent)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
			}
		}
		for _, grantee := range s.Grantees {
			if !roleMap.Has(byteview.Bytes(grantee)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
		changed := false
		for _, grantee := range s.Grantees {
			r, _ := roleMap.Get(byteview.Bytes(grantee))
			for _, parent := range s.Roles {
				if idx := slices.Index(r.MemberOf, parent); idx >= 0 {
					r.MemberOf = slices.Delete(r.MemberOf, idx, idx+1)
					changed = true
				}
			}
		}
		if !changed {
			return cur, false, nil
		}
		next.Generation = cur.Generation + 1
		next.Normalize()
		if err := next.Validate(); err != nil {
			return cur, false, err
		}
		return next, true, nil
	}

	objKind := RBACObjectKindFromAST(s.ObjectType)
	for _, obj := range s.Objects {
		if err := validateRBACTargetObject(objKind, obj, v); err != nil {
			return cur, false, err
		}
	}
	for _, grantee := range s.Grantees {
		if grantee != sqlast.PublicRole {
			if !roleMap.Has(byteview.Bytes(grantee)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
	}
	clearMask := uint8(s.Privileges)
	changed := false
	for _, grantee := range s.Grantees {
		for _, obj := range s.Objects {
			for i := range next.Grants {
				g := &next.Grants[i]
				if g.Grantee == grantee && g.ObjectKind == objKind && g.ObjectName == obj {
					updated := g.Privileges &^ clearMask
					if updated != g.Privileges {
						g.Privileges = updated
						changed = true
					}
					break
				}
			}
		}
	}
	if !changed {
		return cur, false, nil
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyRemoveObjectGrants strips all grants referencing (kind, name) after a
// DROP TABLE / DROP VIEW / DROP MATERIALIZED VIEW / DROP SEQUENCE.
func ApplyRemoveObjectGrants(cur RBACCatalogSnapshot, kind RBACObjectKind, name string) (RBACCatalogSnapshot, bool) {
	if len(cur.Grants) == 0 || name == "" {
		return cur, false
	}
	next := cur.Clone()
	changed := false
	kept := next.Grants[:0]
	for _, g := range next.Grants {
		if g.ObjectKind == kind && g.ObjectName == name {
			changed = true
			continue
		}
		kept = append(kept, g)
	}
	if !changed {
		return cur, false
	}
	next.Grants = kept
	next.Generation = cur.Generation + 1
	next.Normalize()
	return next, true
}

// ApplyRenameObjectGrants migrates grants on (kind, oldName) to (kind, newName)
// after ALTER TABLE ... RENAME TO.
func ApplyRenameObjectGrants(cur RBACCatalogSnapshot, kind RBACObjectKind, oldName, newName string) (RBACCatalogSnapshot, bool) {
	if len(cur.Grants) == 0 || oldName == "" || newName == "" || oldName == newName {
		return cur, false
	}
	next := cur.Clone()
	changed := false
	for i := range next.Grants {
		if next.Grants[i].ObjectKind == kind && next.Grants[i].ObjectName == oldName {
			next.Grants[i].ObjectName = strings.Clone(newName)
			changed = true
		}
	}
	if !changed {
		return cur, false
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	return next, true
}

func validateRBACTargetObject(kind RBACObjectKind, name string, v RBACObjectValidator) error {
	switch kind {
	case RBACObjectTable:
		if v.RelationExists != nil && !v.RelationExists(name) {
			return fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
	case RBACObjectSequence:
		if v.SequenceExists != nil && !v.SequenceExists(name) {
			return fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
		}
	case RBACObjectSchema:
		if v.SchemaExists != nil && !v.SchemaExists(name) {
			return fmt.Errorf("vibedb: schema %q does not exist", name)
		}
	case RBACObjectDatabase:
		if v.DatabaseExists != nil && !v.DatabaseExists(name) {
			return fmt.Errorf("vibedb: database %q does not exist", name)
		}
	}
	return nil
}
