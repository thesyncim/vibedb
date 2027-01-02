package driver

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibekit/crc32c"
)

// Only names and verified sources are durable. Signatures and executable
// code are derived afresh using the engine linked into this database.
const (
	planCatalogFile  = "plan_functions.vdb"
	planMagic        = "VFP1"
	maxPlans         = 1024
	maxPlanFileBytes = 9 << 20
)

func (d *database) persistPlansLocked(plans []compiledPlan) error {
	if d.dataDir == "" {
		return nil
	}
	b := append([]byte(planMagic), 0, 0, 0, 0)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(plans)))
	for _, p := range plans {
		s := p.fn.Source()
		b = binary.LittleEndian.AppendUint16(b, uint16(len(p.name)))
		b = binary.LittleEndian.AppendUint16(b, uint16(len(s)))
		b = append(b, p.name...)
		b = append(b, s...)
	}
	binary.LittleEndian.PutUint32(b[4:], uint32(len(b)+4))
	b = binary.LittleEndian.AppendUint32(b, crc32c.Checksum(b))
	if len(b) > maxPlanFileBytes {
		return errors.New("vibedb: plan catalog too large")
	}
	if err := atomicWriteFile(filepath.Join(d.dataDir, planCatalogFile), b, nil); err != nil {
		return err
	}
	// The rename is visible. Use the same namespace fence as durable table
	// changes so later DDL retries a failed directory sync before proceeding.
	d.tableDirFencePending = true
	return d.syncFenceLocked(&d.tableDirFencePending, d.dataDir, "publish plan catalog")
}

func (d *database) functionRegistryLocked() (*functionRegistry, error) {
	if d.routines != nil {
		return d.routines, nil
	}
	r := newFunctionRegistry()
	if err := d.loadSQLFuncsIntoLocked(r); err != nil {
		return nil, err
	}
	sql := rebuildSQLFuncSlice(r.sqlReg)
	r.snap.Store(buildFunctionSnapshot(nil, sql))
	plans, err := d.readPlansLocked(r)
	if err != nil {
		r.CloseAll()
		return nil, fmt.Errorf("vibedb: restore plan functions: %w", err)
	}
	if len(plans) > 0 {
		r.snap.Store(buildFunctionSnapshot(plans, sql))
	}
	d.routines = r
	return r, nil
}

func (d *database) readPlansLocked(r *functionRegistry) ([]compiledPlan, error) {
	if d.dataDir == "" {
		return nil, nil
	}
	f, err := os.Open(filepath.Join(d.dataDir, planCatalogFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxPlanFileBytes+1))
	if err != nil {
		return nil, err
	}
	return d.decodePlansLocked(r, b)
}

var errPlanCatalog = errors.New("invalid or corrupt plan function catalog")

func (d *database) decodePlansLocked(r *functionRegistry, b []byte) ([]compiledPlan, error) {
	if len(b) < 16 || len(b) > maxPlanFileBytes || string(b[:4]) != planMagic || binary.LittleEndian.Uint32(b[4:]) != uint32(len(b)) || crc32c.Checksum(b[:len(b)-4]) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, errPlanCatalog
	}
	n := binary.LittleEndian.Uint32(b[8:])
	if n > maxPlans {
		return nil, errPlanCatalog
	}
	b = b[12 : len(b)-4]
	plans := make([]compiledPlan, 0, n)
	var prev string
	for range n {
		if len(b) < 4 {
			return nil, errPlanCatalog
		}
		k, size := int(binary.LittleEndian.Uint16(b)), int(binary.LittleEndian.Uint16(b[2:]))
		b = b[4:]
		if len(b) < k+size {
			return nil, errPlanCatalog
		}
		name := string(b[:k])
		if name <= prev || r.HasFunc(name) {
			return nil, errPlanCatalog
		}
		prev = name
		fn, err := parsePlan(name, string(b[k:k+size]), d.extensions)
		if err != nil {
			return nil, err
		}
		b = b[k+size:]
		plans = append(plans, compiledPlan{name, fn})
	}
	if len(b) != 0 {
		return nil, errPlanCatalog
	}
	for i := range plans {
		fn, err := r.bindPlan(plans[i].fn)
		if err != nil {
			return nil, err
		}
		plans[i].fn = fn
	}
	return plans, nil
}
