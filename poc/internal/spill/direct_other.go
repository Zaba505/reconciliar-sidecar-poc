//go:build !linux

package spill

import (
	"errors"
	"os"
)

// Direct I/O is Linux's: elsewhere run files go through the page cache.
const oDirect = 0

var errInvalid = errors.New("spill: invalid argument")

func clearDirect(*os.File) error { return nil }

func noReadahead(*os.File) {}

// fsType returns the name of the file system holding dir, which only Linux
// reports here.
func fsType(dir string) (string, error) {
	if _, err := os.Stat(dir); err != nil {
		return "", err
	}
	return "unknown", nil
}
