// Package api implements venn.v1.Venn: request validation, state
// checks and error mapping.
package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/engine"
	"poc/internal/join"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/record"
	"poc/internal/run"
	"poc/internal/spill"
)

// Server is the venn.v1.Venn service.
type Server struct {
	vennv1.UnimplementedVennServer
	runs *run.Manager
	inst *metrics.Instruments
}

// New returns a Server of runs that counts its errors in inst's
// venn.errors. A nil inst records nothing.
func New(runs *run.Manager, inst *metrics.Instruments) *Server {
	if inst == nil {
		inst = metrics.Discard()
	}
	return &Server{runs: runs, inst: inst}
}

// The methods, as otelgrpc's rpc.method names them.
var (
	methodCreateRun = strings.TrimPrefix(vennv1.Venn_CreateRun_FullMethodName, "/")
	methodIngest    = strings.TrimPrefix(vennv1.Venn_Ingest_FullMethodName, "/")
	methodSealRun   = strings.TrimPrefix(vennv1.Venn_SealRun_FullMethodName, "/")
	methodClassify  = strings.TrimPrefix(vennv1.Venn_Classify_FullMethodName, "/")
	methodDeleteRun = strings.TrimPrefix(vennv1.Venn_DeleteRun_FullMethodName, "/")
)

// fail returns err's status. If it carries an ErrorDetail, it counts it in
// venn.errors, with r's attributes when the run is known; r is nil when it
// isn't.
func (s *Server) fail(ctx context.Context, method string, r *run.Run, err error) error {
	err = toStatus(err)
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	for _, d := range st.Details() {
		detail, ok := d.(*vennv1.ErrorDetail)
		if !ok {
			continue
		}
		var attrs *metrics.Run
		if r != nil {
			a := r.Attrs()
			attrs = &a
		}
		s.inst.Error(ctx, method, detail.GetReason().String(), attrs)
		break
	}
	return err
}

// CreateRun creates a run of the algorithm the request names, labelled with
// its workload, and returns the algorithm's settings resolved.
func (s *Server) CreateRun(ctx context.Context, req *vennv1.CreateRunRequest) (*vennv1.CreateRunResponse, error) {
	id, settings, err := s.runs.Create(req.GetJoinAlgorithm(), req.GetWorkload())
	if err != nil {
		return nil, s.fail(ctx, methodCreateRun, nil, err)
	}
	return &vennv1.CreateRunResponse{RunId: &vennv1.RunId{Value: id}, JoinAlgorithm: settings}, nil
}

func (s *Server) SealRun(ctx context.Context, req *vennv1.SealRunRequest) (*vennv1.SealRunResponse, error) {
	r, err := s.lookup(req.GetRunId())
	if err != nil {
		return nil, s.fail(ctx, methodSealRun, nil, err)
	}
	resp, err := r.Seal()
	if err != nil {
		return nil, s.fail(ctx, methodSealRun, r, err)
	}
	return resp, nil
}

func (s *Server) DeleteRun(ctx context.Context, req *vennv1.DeleteRunRequest) (*vennv1.DeleteRunResponse, error) {
	id, err := run.ParseID(req.GetRunId())
	if err == nil {
		err = s.runs.Delete(id)
	}
	if err != nil {
		return nil, s.fail(ctx, methodDeleteRun, nil, err)
	}
	return &vennv1.DeleteRunResponse{}, nil
}

func (s *Server) Classify(req *vennv1.ClassifyRequest, stream grpc.ServerStreamingServer[vennv1.ClassifyResponse]) error {
	ctx := stream.Context()
	for _, rg := range req.GetRegions() {
		if rg < vennv1.Region_REGION_LEFT_ONLY || rg > vennv1.Region_REGION_BOTH {
			return s.fail(ctx, methodClassify, nil, invalid("regions holds %v, which is not a region", rg))
		}
	}
	r, err := s.lookup(req.GetRunId())
	if err != nil {
		return s.fail(ctx, methodClassify, nil, err)
	}
	if err := r.Classify(ctx, engine.NewFilter(req.GetRegions()), stream.Send); err != nil {
		return s.fail(ctx, methodClassify, r, err)
	}
	return nil
}

func (s *Server) Ingest(stream grpc.ClientStreamingServer[vennv1.IngestRequest, vennv1.IngestResponse]) error {
	r, err := s.ingest(stream)
	if err != nil {
		return s.fail(stream.Context(), methodIngest, r, err)
	}
	return nil
}

// ingest receives one Ingest stream. It returns the run, once the first
// message named one that exists, and the stream's error.
func (s *Server) ingest(stream grpc.ClientStreamingServer[vennv1.IngestRequest, vennv1.IngestResponse]) (*run.Run, error) {
	rx := receiver{stream: stream, ch: make(chan received, 1)}
	msg, err := rx.next(stream.Context())
	if errors.Is(err, io.EOF) {
		return nil, stream.SendAndClose(&vennv1.IngestResponse{})
	}
	if err != nil {
		return nil, err
	}

	// Everything about the first message is checked before a record is
	// accepted, so that rejecting it leaves the run as it was (§10).
	r, err := s.lookup(msg.GetRunId())
	if err != nil {
		return nil, err
	}
	side, batch, err := batchOf(msg)
	if err != nil {
		return r, err
	}
	in, err := r.BeginIngest()
	if err != nil {
		return r, err
	}
	defer in.Abandon()
	ctx, cancel := r.WithContext(stream.Context())
	defer cancel()

	id := msg.GetRunId().GetValue()
	for {
		if err := in.Append(side, batch.GetRecords(), int64(proto.Size(msg))); err != nil {
			return r, err
		}
		waiting := time.Now()
		msg, err = rx.next(ctx)
		in.Waited(time.Since(waiting))
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return r, err
		}
		if msg.GetRunId().GetValue() != id {
			return r, invalid("every message of an Ingest stream must name the same run")
		}
		if side, batch, err = batchOf(msg); err != nil {
			return r, err
		}
	}
	if err := in.Commit(); err != nil {
		return r, err
	}
	return r, stream.SendAndClose(&vennv1.IngestResponse{})
}

// batchOf returns the side and records of an IngestRequest.
func batchOf(msg *vennv1.IngestRequest) (record.Side, *vennv1.RecordBatch, error) {
	switch b := msg.GetBatch().(type) {
	case *vennv1.IngestRequest_Left:
		return record.Left, b.Left, nil
	case *vennv1.IngestRequest_Right:
		return record.Right, b.Right, nil
	default:
		return 0, nil, invalid("an IngestRequest must set left or right")
	}
}

type received struct {
	msg *vennv1.IngestRequest
	err error
}

// receiver receives from an Ingest stream in a goroutine, so that a
// handler waiting for the next message still sees its context end: grpc-go
// doesn't unblock Recv when it does. At most one Recv is in flight, and its
// result is buffered, so the goroutine never outlives the stream.
type receiver struct {
	stream  grpc.ClientStreamingServer[vennv1.IngestRequest, vennv1.IngestResponse]
	ch      chan received
	pending bool
}

// next returns the next message, or context.Cause(ctx) once ctx is done.
func (rx *receiver) next(ctx context.Context) (*vennv1.IngestRequest, error) {
	if !rx.pending {
		rx.pending = true
		go func() {
			msg, err := rx.stream.Recv()
			rx.ch <- received{msg, err}
		}()
	}
	select {
	case r := <-rx.ch:
		rx.pending = false
		return r.msg, r.err
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

func (s *Server) lookup(id *vennv1.RunId) (*run.Run, error) {
	v, err := run.ParseID(id)
	if err != nil {
		return nil, err
	}
	return s.runs.Get(v)
}

func invalid(format string, args ...any) error {
	return &run.Error{Reason: vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST, Detail: fmt.Sprintf(format, args...)}
}

// reasonCodes maps each ErrorReason to its gRPC code (§6.4).
var reasonCodes = map[vennv1.ErrorReason]codes.Code{
	vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST:      codes.InvalidArgument,
	vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND:        codes.NotFound,
	vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE:      codes.FailedPrecondition,
	vennv1.ErrorReason_ERROR_REASON_RUN_FAILED:           codes.FailedPrecondition,
	vennv1.ErrorReason_ERROR_REASON_INGEST_IN_PROGRESS:   codes.FailedPrecondition,
	vennv1.ErrorReason_ERROR_REASON_CLASSIFY_IN_PROGRESS: codes.FailedPrecondition,
	vennv1.ErrorReason_ERROR_REASON_MEMORY_EXHAUSTED:     codes.ResourceExhausted,
	vennv1.ErrorReason_ERROR_REASON_DISK_EXHAUSTED:       codes.ResourceExhausted,
	vennv1.ErrorReason_ERROR_REASON_TOO_MANY_RUNS:        codes.ResourceExhausted,
	vennv1.ErrorReason_ERROR_REASON_HOT_KEY:              codes.ResourceExhausted,
}

// toStatus maps every failure an RPC returns to its status. A failure with
// an ErrorReason carries a ErrorDetail detail. A cancelled stream keeps its
// context's code, which grpcserver turns into UNAVAILABLE at shutdown.
func toStatus(err error) error {
	if err == nil {
		return nil
	}
	if re, ok := errors.AsType[*run.Error](err); ok {
		return withReason(&vennv1.ErrorDetail{Reason: re.Reason, Detail: re.Detail})
	}
	if hk, ok := errors.AsType[*join.HotKeyError](err); ok {
		return withReason(&vennv1.ErrorDetail{
			Reason: vennv1.ErrorReason_ERROR_REASON_HOT_KEY,
			Detail: hk.Error(),
			HotKey: &vennv1.HotKey{Key: hk.Key, LeftRecords: hk.Left, RightRecords: hk.Right},
		})
	}
	switch {
	case errors.Is(err, mem.ErrExhausted):
		return withReason(&vennv1.ErrorDetail{Reason: vennv1.ErrorReason_ERROR_REASON_MEMORY_EXHAUSTED, Detail: err.Error()})
	case errors.Is(err, spill.ErrDiskExhausted):
		return withReason(&vennv1.ErrorDetail{Reason: vennv1.ErrorReason_ERROR_REASON_DISK_EXHAUSTED, Detail: err.Error()})
	case errors.Is(err, run.ErrAborted):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, join.ErrControlTotals):
		return status.Error(codes.Internal, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, err.Error())
}

func withReason(re *vennv1.ErrorDetail) error {
	code := reasonCodes[re.GetReason()]
	st, err := status.New(code, re.GetDetail()).WithDetails(re)
	if err != nil {
		return status.Error(code, re.GetDetail())
	}
	return st.Err()
}
