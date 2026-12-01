package run

import (
	"encoding/binary"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"testing"

	"github.com/z5labs/humus"
	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"

	"poc/internal/buffer"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/oracle"
	"poc/internal/spill"
)

// blockLog is a humus.FS that keeps what the blocks of every run file
// removed held: what a run's codec metrics should count, read from the
// files' headers rather than from the counting layer.
type blockLog struct {
	humus.FS

	mu      sync.Mutex
	in, out int64
}

func (l *blockLog) Remove(name string) error {
	data, rerr := os.ReadFile(name)
	err := l.FS.Remove(name)
	if err == nil && rerr == nil && isRunFile(name) {
		in, out := blockBytes(data)
		l.mu.Lock()
		l.in += in
		l.out += out
		l.mu.Unlock()
	}
	return err
}

// blockBytes returns the bytes of records of the blocks of a file of
// blocks, and those they store, but for blocks of one large record, which
// aren't encoded. A header is a u64, little endian: the kind in its low two
// bits, 2 for a large record; a raw or compressed block's records' bytes
// in bits 2 to 32, and its body's in bits 33 to 63 (internal/spill,
// block.go).
func blockBytes(data []byte) (in, out int64) {
	for at := 0; at < len(data); {
		h := binary.LittleEndian.Uint64(data[at:])
		stored := int64(h >> 33)
		if h&3 == 2 {
			stored = int64(h >> 2)
		} else {
			in += int64(h >> 2 & (1<<31 - 1))
			out += stored
		}
		at += 8 + int(stored)
	}
	return in, out
}

// compressible returns n records of about valueSize bytes of value each,
// in about keys keys, which compress about as realistic ones do: words
// from a small vocabulary, with a random byte now and then.
func compressible(rng *rand.Rand, n, keys, valueSize int) []oracle.Record {
	words := []string{"payment", "account", "EUR", "USD", "settled", "pending", "2026-12-01", "ref", "amount", "id"}
	out := randomRecords(rng, n, keys, 1)
	for i := range out {
		size := rng.IntN(valueSize)
		var v []byte
		for len(v) < size {
			if rng.IntN(4) == 0 {
				v = append(v, byte(rng.Uint32()))
			} else {
				v = append(v, words[rng.IntN(len(words))]...)
			}
		}
		out[i].Value = v[:size]
	}
	return out
}

// codecEnv returns a Manager of codec whose budget is limit, recording
// into tel, with the FS log of its files' blocks.
func codecEnv(t *testing.T, codec spill.Codec, limit int64, tel *humustest.Telemetry) (*env, *blockLog, *recorder) {
	t.Helper()
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	fsys := &blockLog{FS: h.FS()}
	pool := mem.NewPool(limit + shapeBytes)
	inst, err := metrics.New(meterProvider(t, tel))
	if err != nil {
		t.Fatal(err)
	}
	logs := &recorder{}
	m, err := NewManager(fsys, pool, spill.NewDisk(fsys, 1<<30), Config{
		DataDir:          h.Path("data"),
		MaxRuns:          3,
		OutputBatchBytes: 4096,
		JoinParallelism:  2,
		SpillCodec:       codec,
		Logger:           slog.New(logs),
		Metrics:          inst,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &env{host: h, pool: pool, disk: m.disk, m: m}, fsys, logs
}

func codecAttrs(codec string, trial bool, extra ...attribute.KeyValue) []attribute.KeyValue {
	return append([]attribute.KeyValue{metrics.CodecKey.String(codec), metrics.TrialKey.Bool(trial)}, extra...)
}

// TestCodec_metrics_of_a_run_that_spilled_merged_and_was_classified runs
// a run with each codec through spills, Seal and a Classify. Its
// venn.codec.bytes in and out are the bytes of records of every block of
// every file it wrote, and those the blocks stored; venn.codec.time counts
// encoding at its spills, and decoding at Seal's merges and at the
// Classify, and nothing is counted as a trial's.
func TestCodec_metrics_of_a_run_that_spilled_merged_and_was_classified(t *testing.T) {
	for _, c := range []struct {
		codec spill.Codec
		limit int64
		// The records, of about 120 bytes each, and whether Seal merges
		// files at this budget: at 8 MiB, it would take hundreds of spills.
		n      int
		merges bool
	}{
		{spill.S2, 512 << 10, 100_000, true},
		{spill.Zstd, 8 << 20, 250_000, false},
	} {
		t.Run(c.codec.String(), func(t *testing.T) {
			tel := humustest.NewTelemetry()
			e, fsys, logs := codecEnv(t, c.codec, c.limit, tel)
			if e.m.spill.Format().Codec != c.codec {
				t.Fatalf("the Manager spills with %v, want %v", e.m.spill.Format().Codec, c.codec)
			}
			_, r := e.create(t)
			name := c.codec.String()
			encode := func() float64 {
				return floatSum(t, tel, "venn.codec.time", codecAttrs(name, false, metrics.CodecOpKey.String(metrics.CodecEncode))...)
			}
			decode := func() float64 {
				return floatSum(t, tel, "venn.codec.time", codecAttrs(name, false, metrics.CodecOpKey.String(metrics.CodecDecode))...)
			}

			msgs, _ := messages(compressible(rand.New(rand.NewPCG(5, 6)), c.n, c.n/5, 200), 100)
			if err := ingestStreams(r, 2, msgs); err != nil {
				t.Fatal(err)
			}
			if sm(r).Spills() < 2 {
				t.Fatalf("%d spills, want a run that spills", sm(r).Spills())
			}
			if enc, dec := encode(), decode(); enc <= 0 || dec != 0 {
				t.Errorf("after ingest: %v s encoding and %v s decoding, want encoding at the spills and no decoding", enc, dec)
			}

			if _, err := r.Seal(); err != nil {
				t.Fatal(err)
			}
			merges := logs.find("run sealed")[0]["venn.merges"].Int64()
			if c.merges && merges == 0 {
				t.Fatal("Seal merged no files; want a run that merges")
			}
			atSeal := decode()
			if (merges > 0) != (atSeal > 0) {
				t.Errorf("after Seal's %d merges, %v s decoding, want some exactly when it merged", merges, atSeal)
			}

			if _, _, err := classifyReport(t, r, nil); err != nil {
				t.Fatal(err)
			}
			if got := decode(); got <= atSeal {
				t.Errorf("after the Classify, %v s decoding, want more than Seal's %v", got, atSeal)
			}

			// Every file the run wrote: those merged and removed, and those
			// it still has.
			in, out := fsys.in, fsys.out
			for _, f := range sm(r).Files() {
				data, err := os.ReadFile(f.Path)
				if err != nil {
					t.Fatal(err)
				}
				i, o := blockBytes(data)
				in, out = in+i, out+o
			}
			stage := func(s string) attribute.KeyValue { return metrics.StageKey.String(s) }
			if got := sum(t, tel, "venn.codec.bytes", codecAttrs(name, false, stage(metrics.StageIn))...); got != in || in == 0 {
				t.Errorf("venn.codec.bytes{in} = %d, want the %d bytes of records of the blocks of the run's files", got, in)
			}
			if got := sum(t, tel, "venn.codec.bytes", codecAttrs(name, false, stage(metrics.StageOut))...); got != out || out >= in {
				t.Errorf("venn.codec.bytes{out} = %d, want the %d bytes the blocks stored, fewer than their records' %d", got, out, in)
			}
			if got := sum(t, tel, "venn.codec.bytes", metrics.TrialKey.Bool(true)); got != 0 {
				t.Errorf("venn.codec.bytes{trial} = %d with a codec, want none", got)
			}
			if got := floatSum(t, tel, "venn.codec.time", metrics.TrialKey.Bool(true)); got != 0 {
				t.Errorf("venn.codec.time{trial} = %v with a codec, want none", got)
			}
		})
	}
}

// TestCodec_trial_of_a_run_without_a_codec spills a run without a codec,
// under budgets on each side of zstd's floor. The trial encodes with s2,
// and with zstd only at the floor and above, and counts as a trial's;
// nothing counts as a codec's own. The Manager reserves the trial's
// encoders for its life, and a Manager with a codec reserves none.
func TestCodec_trial_of_a_run_without_a_codec(t *testing.T) {
	for _, c := range []struct {
		limit int64
		n     int
		zstd  bool
	}{
		{512 << 10, 10_000, false},
		{8 << 20, 80_000, true},
	} {
		t.Run(fmt.Sprint(c.limit>>10, "KiB"), func(t *testing.T) {
			tel := humustest.NewTelemetry()
			e, _, _ := codecEnv(t, spill.None, c.limit, tel)
			limit := e.pool.Limit()
			want := int64(buffer.BlockSize(limit)&^(spill.Align-1)) + spill.Align + spill.TrialBytes(limit)
			if e.m.spill.Reserved() != want || e.m.spill.Trial() == nil || e.m.spill.Trial().Zstd() != c.zstd || e.pool.Used() != want {
				t.Fatalf("the Manager reserved %d bytes, and the pool %d; want %d, the write buffer and a trial (zstd %v)", e.m.spill.Reserved(), e.pool.Used(), want, c.zstd)
			}

			_, r := e.create(t)
			msgs, _ := messages(compressible(rand.New(rand.NewPCG(7, 8)), c.n, c.n/5, 200), 100)
			if err := ingestStreams(r, 2, msgs); err != nil {
				t.Fatal(err)
			}
			if sm(r).Spills() == 0 {
				t.Fatal("the run never spilled")
			}
			stage := func(s string) attribute.KeyValue { return metrics.StageKey.String(s) }
			s2In := sum(t, tel, "venn.codec.bytes", codecAttrs(metrics.CodecS2, true, stage(metrics.StageIn))...)
			s2Out := sum(t, tel, "venn.codec.bytes", codecAttrs(metrics.CodecS2, true, stage(metrics.StageOut))...)
			// The trial samples one block in 64 of what the spills wrote: a
			// few blocks here, so only roughly a 64th of the bytes.
			share := sm(r).SpillRaw() / spill.TrialS2
			if s2In < share/4 || s2In > 4*share || s2Out <= 0 || s2Out >= s2In {
				t.Errorf("s2's trial encoded %d bytes into %d, of %d spilled: want about one block in %d, and some saved", s2In, s2Out, sm(r).SpillRaw(), spill.TrialS2)
			}
			if got := floatSum(t, tel, "venn.codec.time", codecAttrs(metrics.CodecS2, true, metrics.CodecOpKey.String(metrics.CodecEncode))...); got <= 0 {
				t.Errorf("s2's trial took %v s, want some", got)
			}
			zIn := sum(t, tel, "venn.codec.bytes", codecAttrs(metrics.CodecZstd, true, stage(metrics.StageIn))...)
			if c.zstd != (zIn > 0) || zIn > s2In {
				t.Errorf("zstd's trial encoded %d bytes, s2's %d: want some exactly at its floor (%v), and no more than s2's", zIn, s2In, c.zstd)
			}
			if got := sum(t, tel, "venn.codec.bytes", metrics.TrialKey.Bool(false)); got != 0 {
				t.Errorf("venn.codec.bytes{trial=false} = %d without a codec, want none", got)
			}
		})
	}

	// A Manager with a codec has its encoder, and no trial.
	e, _, _ := codecEnv(t, spill.S2, 512<<10, humustest.NewTelemetry())
	limit := e.pool.Limit()
	if want := int64(buffer.BlockSize(limit)&^(spill.Align-1)) + spill.Align + e.m.spill.Format().EncoderBytes(); e.m.spill.Reserved() != want || e.m.spill.Trial() != nil {
		t.Errorf("a Manager of s2 reserved %d bytes, with a trial %v; want %d and none", e.m.spill.Reserved(), e.m.spill.Trial() != nil, want)
	}
}
