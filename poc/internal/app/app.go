// Package app wires the sidecar together on humus: its settings, telemetry,
// API server and health probes.
package app

import (
	"context"

	"github.com/z5labs/humus"
	"github.com/z5labs/humus/grpc/grpchealth"
	"github.com/z5labs/humus/grpc/grpcserver"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"google.golang.org/grpc"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/api"
	"poc/internal/mem"
	"poc/internal/run"
	"poc/internal/spill"
)

// loggerName is the instrumentation scope of the sidecar's own log records.
const loggerName = "poc/internal/app"

// Init reads the settings, wipes the data directory and returns the API
// server and the probes Service. A bad setting fails with a *config.Error
// naming its variable, so the process exits humus.ExitConfig.
func Init(ctx context.Context, s *humus.Setup) ([]humus.Service, error) {
	return initWith(ctx, s, cgroupMemoryMax)
}

// initWith is Init with the cgroup's memory.max at cgroupFile, so tests on
// a humustest Host can provide one.
func initWith(ctx context.Context, s *humus.Setup, cgroupFile string) ([]humus.Service, error) {
	cfg, err := readSettings(ctx, s, cgroupFile)
	if err != nil {
		return nil, err
	}
	if err := spill.Wipe(s.Host.FS, cfg.DataDir); err != nil {
		return nil, err
	}
	if cfg.DiskLimit == 0 {
		if cfg.DiskLimit, err = defaultDiskLimit(ctx, cfg.DataDir); err != nil {
			return nil, err
		}
	}

	log := otelslog.NewLogger(loggerName, otelslog.WithLoggerProvider(s.Telemetry.LoggerProvider))
	pool := mem.NewPool(cfg.MemoryLimit)
	runs, err := run.NewManager(s.Host.FS, pool, spill.NewDisk(s.Host.FS, cfg.DiskLimit), run.Config{
		DataDir:          cfg.DataDir,
		MaxRuns:          cfg.MaxRuns,
		OutputBatchBytes: cfg.OutputBatchBytes,
		JoinParallelism:  cfg.JoinParallelism,
		MaxMatchBytes:    cfg.MaxMatchBytes,
		SpillCodec:       cfg.SpillCodec,
		Logger:           log,
	})
	if err != nil {
		return nil, err
	}
	s.OnStop(runs.Close)

	svc, err := grpcserver.NewService(s, cfg.GRPC, grpc.MaxRecvMsgSize(cfg.MaxRecvMessageBytes))
	if err != nil {
		return nil, err
	}
	vennv1.RegisterVennServer(svc, api.New(runs))

	probes, err := grpchealth.NewService(s, grpchealth.Settings{Addr: cfg.HealthAddr})
	if err != nil {
		return nil, err
	}

	log.InfoContext(ctx, "effective limits",
		"venn.memory_limit_bytes", cfg.MemoryLimit,
		"venn.disk_limit_bytes", cfg.DiskLimit,
		"venn.join_parallelism", cfg.JoinParallelism,
		"venn.max_runs", cfg.MaxRuns,
		"venn.max_recv_message_bytes", cfg.MaxRecvMessageBytes,
		"venn.output_batch_bytes", cfg.OutputBatchBytes,
		"venn.max_match_bytes", cfg.MaxMatchBytes,
		"venn.spill_codec", cfg.SpillCodec.String(),
	)
	return []humus.Service{svc, probes}, nil
}
