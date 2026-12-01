package spill

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strconv"

	"github.com/z5labs/humus"
)

// Dir describes a data directory.
type Dir struct {
	// FSType is the file system holding it, from statfs: nfs, ext4, xfs,
	// btrfs, overlay, fuse, tmpfs and so on, or its magic number in hex.
	FSType string
	// DirectIO says whether it accepted a direct write.
	DirectIO bool
}

// ProbeDir checks that dir is a directory the sidecar can write run files
// in, by creating a file in it, writing a page to it, directly if the file
// system lets it, and removing it, and describes it. fsys holds dir, which
// statfs reads on the real file system, as humus.FS has no Statfs.
func ProbeDir(fsys humus.FS, dir string) (Dir, error) {
	// A random name, as os.CreateTemp's, so that a probe file a killed
	// sidecar left behind can't fail the next one's probe.
	name := filepath.Join(dir, ".write-probe-"+strconv.FormatUint(rand.Uint64(), 36))
	f, direct, err := openDirect(fsys, name)
	if err != nil {
		return Dir{}, fmt.Errorf("not writable: %w", err)
	}
	page := AlignedBuffer(Align)
	_, err = f.Write(page)
	if err != nil && direct && errors.Is(err, errInvalid) {
		// It took the flag at open but refuses the write, as Writer finds.
		if err = clearDirect(f); err == nil {
			direct = false
			_, err = f.Write(page)
		}
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if rerr := fsys.Remove(name); err == nil {
		err = rerr
	}
	if err != nil {
		return Dir{}, fmt.Errorf("not writable: %w", err)
	}
	fsType, err := fsType(dir)
	if err != nil {
		return Dir{}, fmt.Errorf("statfs: %w", err)
	}
	return Dir{FSType: fsType, DirectIO: direct}, nil
}
