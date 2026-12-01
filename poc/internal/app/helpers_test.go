package app

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/z5labs/bedrock/bedrocktest"
	"github.com/z5labs/bedrock/config"
	"github.com/z5labs/humus"
	"github.com/z5labs/humus/humustest"
	"golang.org/x/sys/unix"

	"poc/internal/spill"
)

// testEnv is a host with a certificate, a data directory and a cgroup
// memory.max, and an environment that names them.
type testEnv struct {
	host   *humustest.Host
	ca     *humustest.CA
	env    map[string]string
	cgroup string
}

const testCgroupLimit = 1 << 30

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	ca := humustest.NewCA(t)
	certPEM, keyPEM := pemPair(t, ca.Issue(t, "localhost").TLS())
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{
		"tls/server.pem":      certPEM,
		"tls/server-key.pem":  keyPEM,
		"data/.keep":          nil,
		"cgroup/memory.max":   []byte("1073741824\n"),
		"cgroup/nolimit.max":  []byte("max\n"),
		"tls/other-key.pem":   otherKey(t, ca),
		"tls/not-a-cert.pem":  []byte("not PEM"),
		"cgroup/garbage.max":  []byte("lots"),
		"cgroup/negative.max": []byte("-1"),
	}))
	return &testEnv{
		host: h,
		ca:   ca,
		env: map[string]string{
			"VENN_TLS_CERT_FILE":    h.Path("tls/server.pem"),
			"VENN_TLS_KEY_FILE":     h.Path("tls/server-key.pem"),
			"VENN_DATA_DIR":         h.Path("data"),
			"VENN_DISK_LIMIT_BYTES": "1GiB",
		},
		cgroup: h.Path("cgroup/memory.max"),
	}
}

// with returns a copy of the environment with changes applied; an empty
// value unsets the variable.
func (e *testEnv) with(changes map[string]string) map[string]string {
	env := maps.Clone(e.env)
	for k, v := range changes {
		if v == "" {
			delete(env, k)
			continue
		}
		env[k] = v
	}
	return env
}

func (e *testEnv) setup(t *testing.T, env map[string]string) *humus.Setup {
	t.Helper()
	return &humus.Setup{
		Process: bedrocktest.NewProcess(t, bedrocktest.WithEnv(env)).Process(),
		Host:    e.host.Host(),
	}
}

// pemPair encodes cert's chain and key as PEM.
func pemPair(t *testing.T, cert tls.Certificate) (certPEM, keyPEM []byte) {
	t.Helper()
	for _, der := range cert.Certificate {
		certPEM = append(certPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	der, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	return certPEM, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

// otherKey returns the PEM key of a certificate other than the server's.
func otherKey(t *testing.T, ca *humustest.CA) []byte {
	t.Helper()
	_, key := pemPair(t, ca.Issue(t, "other").TLS())
	return key
}

// failedNames returns the names of every *config.Error in err's tree.
func failedNames(err error) []string {
	var names []string
	var walk func(error)
	walk = func(err error) {
		if j, ok := err.(interface{ Unwrap() []error }); ok {
			for _, e := range j.Unwrap() {
				walk(e)
			}
			return
		}
		if ce, ok := errors.AsType[*config.Error](err); ok {
			names = append(names, ce.Name)
		}
	}
	walk(err)
	return names
}

// dataDirOf describes dir independently of spill.ProbeDir: its file system
// is the type /proc/self/mountinfo gives the mount holding it, nfs4 as nfs
// and fuse.<subtype> as fuse, and it accepts direct I/O if a page written
// to a file opened O_DIRECT is.
func dataDirOf(t *testing.T, dir string) spill.Dir {
	t.Helper()
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Skipf("no mountinfo to check the data directory's file system against: %v", err)
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	var mount, fsType string
	for line := range strings.Lines(string(b)) {
		// id parent major:minor root mountpoint options [optional...] - fstype source superoptions
		fields := strings.Fields(line)
		sep := slices.Index(fields, "-")
		if len(fields) < 5 || sep < 0 || sep+1 >= len(fields) {
			continue
		}
		mp := unescapeMount(fields[4])
		if (dir == mp || strings.HasPrefix(dir, strings.TrimSuffix(mp, "/")+"/")) && len(mp) >= len(mount) {
			mount, fsType = mp, fields[sep+1]
		}
	}
	switch {
	case fsType == "nfs4":
		fsType = "nfs"
	case strings.HasPrefix(fsType, "fuse"):
		fsType = "fuse"
	case fsType == "ext2" || fsType == "ext3":
		fsType = "ext4" // they share a magic number
	case fsType == "devtmpfs":
		fsType = "tmpfs" // and so do these
	}
	if !slices.Contains(namedFSTypes, fsType) {
		t.Skipf("%s is on %s, which spill.ProbeDir doesn't name, so there is nothing to check its name against", dir, fsType)
	}
	oracle := filepath.Join(dir, ".direct-oracle")
	f, err := os.OpenFile(oracle, os.O_WRONLY|os.O_CREATE|unix.O_DIRECT, 0o600)
	direct := err == nil
	if direct {
		_, werr := f.Write(spill.AlignedBuffer(spill.Align))
		direct = werr == nil
		_ = f.Close()
	}
	// Linux creates the file before it refuses O_DIRECT.
	_ = os.Remove(oracle)
	return spill.Dir{FSType: fsType, DirectIO: direct}
}

// namedFSTypes are the file systems spill.ProbeDir names; it gives any
// other's magic number.
var namedFSTypes = []string{"nfs", "ext4", "xfs", "btrfs", "overlay", "fuse", "tmpfs", "cifs", "smb2", "ceph", "f2fs", "zfs", "squashfs", "ramfs"}

// unescapeMount undoes mountinfo's octal escapes of a mount point's space,
// tab, newline and backslash.
func unescapeMount(s string) string {
	return strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, "\\").Replace(s)
}
