// Package app wires the sidecar together on humus: its settings, telemetry,
// API server and health probes.
package app

import (
	"context"

	"github.com/z5labs/humus"
	"github.com/z5labs/humus/grpc/grpchealth"
	"github.com/z5labs/humus/grpc/grpcserver"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"google.golang.org/grpc"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/api"
	"poc/internal/mem"
	"poc/internal/metrics"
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
	mp := s.Telemetry.MeterProvider
	inst, err := metrics.New(mp)
	if err != nil {
		return nil, err
	}
	pool := mem.NewPool(cfg.MemoryLimit)
	disk := spill.NewDisk(s.Host.FS, cfg.DiskLimit)
	runs, err := run.NewManager(s.Host.FS, pool, disk, run.Config{
		DataDir:          cfg.DataDir,
		MaxRuns:          cfg.MaxRuns,
		OutputBatchBytes: cfg.OutputBatchBytes,
		JoinParallelism:  cfg.JoinParallelism,
		MaxMatchBytes:    cfg.MaxMatchBytes,
		SpillCodec:       cfg.SpillCodec,
		Workloads:        cfg.Workloads,
		InstanceID:       instanceID(s.Process.Environment),
		Dir:              cfg.DataDirInfo,
		Logger:           log,
		Metrics:          inst,
	})
	if err != nil {
		return nil, err
	}
	s.OnStop(runs.Close)
	if err := inst.Observe(metrics.Sources{Memory: pool, Disk: disk, Runs: runs.Counts, Settings: settingsOf(cfg)}); err != nil {
		return nil, err
	}
	// humus v0.16.0 doesn't start the Go runtime's metrics, so the sidecar
	// does. go.schedule.duration comes from the producer Telemetry adds.
	if err := runtime.Start(runtime.WithMeterProvider(mp)); err != nil {
		return nil, err
	}

	svc, err := grpcserver.NewService(s, cfg.GRPC, grpc.MaxRecvMsgSize(cfg.MaxRecvMessageBytes))
	if err != nil {
		return nil, err
	}
	vennv1.RegisterVennServer(svc, api.New(runs, inst))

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
		"venn.data_dir.fs_type", cfg.DataDirInfo.FSType,
		"venn.data_dir.direct_io", cfg.DataDirInfo.DirectIO,
	)
	return []humus.Service{svc, probes}, nil
}

// settingsOf returns cfg's numeric settings, for venn.config.
func settingsOf(cfg Settings) []metrics.Setting {
	return []metrics.Setting{
		{Name: "memory_budget", Value: cfg.MemoryLimit},
		{Name: "disk_limit", Value: cfg.DiskLimit},
		{Name: "join_parallelism", Value: int64(cfg.JoinParallelism)},
		{Name: "max_runs", Value: int64(cfg.MaxRuns)},
		{Name: "max_match_bytes", Value: cfg.MaxMatchBytes},
		{Name: "output_batch_bytes", Value: cfg.OutputBatchBytes},
	}
}
