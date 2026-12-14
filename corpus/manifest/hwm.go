package manifest

import (
	"errors"
	"fmt"
	"os"
)

// readGenHWM reads the generation high-water mark. A missing file reports
// (0, false, nil); a malformed file fails closed with ErrCorruptManifest.
func readGenHWM(root *os.Root, dirFile *os.File) (hwm uint64, present bool, err error) {
	raw, err := readBoundedRegularFile(root, dirFile, GenHWMFilename, maxCurrentFileBytes)
	if err != nil {
		if errors.Is(err, ErrMissingArtifact) {
			return 0, false, nil
		}
		return 0, false, err
	}
	gen, perr := parseCurrentPointer(raw)
	if perr != nil {
		return 0, false, fmt.Errorf("%w: invalid %s: %w", ErrCorruptManifest, GenHWMFilename, perr)
	}
	return gen, true, nil
}

// writeGenHWM atomically and durably advances the generation high-water mark.
func writeGenHWM(root *os.Root, dirFile *os.File, gen uint64) error {
	if _, err := writeFileAtomic(root, dirFile, GenHWMFilename, formatCurrentPointer(gen), nil, nil); err != nil {
		return fmt.Errorf("manifest: advance %s to %d: %w", GenHWMFilename, gen, err)
	}
	return nil
}

// checkNotRegressed fails closed when CURRENT is behind the high-water mark.
// The error wraps both ErrGenerationRegressed and ErrCorruptManifest.
func checkNotRegressed(hasCurrent bool, currentGen uint64, hwmPresent bool, hwm uint64) error {
	if !hwmPresent {
		return nil
	}
	if !hasCurrent {
		return fmt.Errorf("%w: %w: %s is missing while %s records generation %d",
			ErrGenerationRegressed, ErrCorruptManifest, CurrentFilename, GenHWMFilename, hwm)
	}
	if currentGen < hwm {
		return fmt.Errorf("%w: %w: %s=%d, %s=%d",
			ErrGenerationRegressed, ErrCorruptManifest, CurrentFilename, currentGen, GenHWMFilename, hwm)
	}
	return nil
}
