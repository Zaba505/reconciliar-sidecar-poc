package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"strings"

	"github.com/z5labs/bedrock/config"
	"github.com/z5labs/humus"
	"github.com/z5labs/humus/grpc/grpchealth"
	"github.com/z5labs/humus/grpc/grpcserver"
	"golang.org/x/sys/unix"

	"poc/internal/spill"
)

// cgroupMemoryMax is the cgroup v2 file holding the container's memory limit.
const cgroupMemoryMax = "/sys/fs/cgroup/memory.max"

// Settings is the sidecar's configuration, read from the VENN_ variables.
type Settings struct {
	// GRPC is the API server's address (VENN_LISTEN) and TLS config
	// (VENN_TLS_CERT_FILE, VENN_TLS_KEY_FILE).
	GRPC grpcserver.Settings

	HealthAddr          string      // VENN_HEALTH_ADDR
	DataDir             string      // VENN_DATA_DIR
	MemoryLimit         int64       // VENN_MEMORY_LIMIT_BYTES
	DiskLimit           int64       // VENN_DISK_LIMIT_BYTES; 0 until Init sets the default
	JoinParallelism     int         // VENN_JOIN_PARALLELISM
	MaxRuns             int         // VENN_MAX_RUNS
	MaxRecvMessageBytes int         // VENN_MAX_RECV_MESSAGE_BYTES
	OutputBatchBytes    int64       // VENN_OUTPUT_BATCH_BYTES
	MaxMatchBytes       int64       // VENN_MAX_MATCH_BYTES
	SpillCodec          spill.Codec // VENN_SPILL_CODEC
	LogKeys             bool        // VENN_LOG_KEYS
}

// readSettings reads Settings from s's environment. Every bad value is
// reported in one error, each a *config.Error naming its variable, so Init
// fails with humus.ExitConfig. cgroupFile is the cgroup's memory.max, read
// through s.Host.FS for the default memory limit.
func readSettings(ctx context.Context, s *humus.Setup, cgroupFile string) (Settings, error) {
	env := func(name string) config.Value[string] { return config.Env(s.Process.Environment, name) }
	bytesVar := func(name string) config.Value[int64] { return env(name).Parse(parseBytes) }
	intVar := func(name string) config.Value[int] { return env(name).Parse(strconv.Atoi) }
	fsys := s.Host.FS

	cgroupLimit, hasCgroupLimit := readCgroupLimit(fsys, cgroupFile)

	cfg, err := config.Struct(func(r *config.Resolver) Settings {
		return Settings{
			GRPC: grpcserver.Settings{
				Addr: r.Get(env("VENN_LISTEN").Default("127.0.0.1:7443").Validate(grpcserver.CheckAddr)),
				TLS: r.Get(env("VENN_TLS_CERT_FILE").Parse(readFile(fsys)).FlatMap(func(cert []byte) config.Value[*tls.Config] {
					return env("VENN_TLS_KEY_FILE").Parse(readFile(fsys)).Parse(keyPair(cert))
				}).Validate(grpcserver.CheckTLS)),
			},
			HealthAddr: r.Get(env("VENN_HEALTH_ADDR").Default(":8081").Validate(grpchealth.CheckAddr)),
			DataDir:    r.Get(env("VENN_DATA_DIR").Default("/var/lib/venn").Validate(writableDir(fsys))),
			MemoryLimit: r.Get(bytesVar("VENN_MEMORY_LIMIT_BYTES").
				Or(config.Func("VENN_MEMORY_LIMIT_BYTES", func(context.Context) (int64, error) {
					if !hasCgroupLimit {
						return 0, errors.New("required: the container has no cgroup memory limit to default from")
					}
					return cgroupLimit * 7 / 10, nil
				})).
				Validate(atLeastOne).
				Validate(func(n int64) error {
					if hasCgroupLimit && n > cgroupLimit {
						return fmt.Errorf("%d exceeds the cgroup memory limit of %d", n, cgroupLimit)
					}
					return nil
				})),
			DiskLimit:           r.Get(bytesVar("VENN_DISK_LIMIT_BYTES").Validate(atLeastOne).Default(0)),
			JoinParallelism:     r.Get(intVar("VENN_JOIN_PARALLELISM").Default(min(runtime.GOMAXPROCS(0), 4)).Validate(atLeastOne)),
			MaxRuns:             r.Get(intVar("VENN_MAX_RUNS").Default(8).Validate(atLeastOne)),
			MaxRecvMessageBytes: r.Get(bytesVar("VENN_MAX_RECV_MESSAGE_BYTES").Parse(toInt).Default(16 << 20).Validate(atLeastOne)),
			OutputBatchBytes:    r.Get(bytesVar("VENN_OUTPUT_BATCH_BYTES").Default(1 << 20).Validate(atLeastOne)),
			MaxMatchBytes:       r.Get(bytesVar("VENN_MAX_MATCH_BYTES").Default(3 << 20).Validate(atLeastOne)),
			SpillCodec:          r.Get(env("VENN_SPILL_CODEC").Parse(spill.ParseCodec).Default(spill.None)),
			LogKeys:             r.Get(env("VENN_LOG_KEYS").Parse(strconv.ParseBool).Default(false)),
		}
	}).Read(ctx)
	if least := cfg.SpillCodec.MinLimit(); err == nil && cfg.MemoryLimit < least {
		err = &config.Error{Name: "VENN_SPILL_CODEC", Err: fmt.Errorf("%v needs a memory limit of at least %d bytes, and VENN_MEMORY_LIMIT_BYTES is %d", cfg.SpillCodec, least, cfg.MemoryLimit)}
	}
	return cfg, err
}

// readCgroupLimit returns the memory limit in the cgroup's memory.max, and
// false when the cgroup sets none ("max") or the file can't be read, as on
// a host without cgroup v2. VENN_MEMORY_LIMIT_BYTES is then required.
func readCgroupLimit(fsys humus.FS, name string) (int64, bool) {
	b, err := readFile(fsys)(name)
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// readFile returns a parser that reads the whole file a variable names.
func readFile(fsys humus.FS) func(name string) ([]byte, error) {
	return func(name string) ([]byte, error) {
		f, err := fsys.Open(name)
		if err != nil {
			return nil, err
		}
		defer func() { _ = f.Close() }()
		return io.ReadAll(f)
	}
}

// keyPair returns a parser that builds a server TLS config from cert and
// the PEM key it is given.
func keyPair(cert []byte) func(key []byte) (*tls.Config, error) {
	return func(key []byte) (*tls.Config, error) {
		pair, err := tls.X509KeyPair(cert, key)
		if err != nil {
			return nil, err
		}
		return &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}, nil
	}
}

// writableDir returns a check that dir is a directory the sidecar can
// create files in, by creating and removing a probe file.
func writableDir(fsys humus.FS) func(dir string) error {
	return func(dir string) error {
		f, err := fsys.CreateTemp(dir, ".write-probe-*")
		if err != nil {
			return fmt.Errorf("not writable: %w", err)
		}
		name := f.Name()
		if err := f.Close(); err != nil {
			return fmt.Errorf("not writable: %w", err)
		}
		if err := fsys.Remove(name); err != nil {
			return fmt.Errorf("not writable: %w", err)
		}
		return nil
	}
}

// defaultDiskLimit reads VENN_DISK_LIMIT_BYTES's default: 90% of the space
// available to unprivileged users on the filesystem holding dir. Init calls
// it after the wipe, so the spill files a restarted sidecar left behind don't
// shrink it. humus.FS has no Statfs, so it reads the real filesystem.
func defaultDiskLimit(ctx context.Context, dir string) (int64, error) {
	return config.Func("VENN_DISK_LIMIT_BYTES", func(context.Context) (int64, error) {
		var st unix.Statfs_t
		if err := unix.Statfs(dir, &st); err != nil {
			return 0, fmt.Errorf("no default: %w", err)
		}
		return int64(float64(st.Bavail) * float64(st.Bsize) * 0.9), nil
	}).Validate(atLeastOne).Read(ctx)
}

func toInt(n int64) (int, error) {
	if int64(int(n)) != n {
		return 0, fmt.Errorf("%d is too large", n)
	}
	return int(n), nil
}

func atLeastOne[T int | int64](n T) error {
	if n < 1 {
		return fmt.Errorf("%d is below the minimum of 1", n)
	}
	return nil
}
