// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateworker/execs"
	"go.ate.dev/substrate/internal/ateworkervalidation"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// The exec RPCs do not take the actor's lifecycle lock, which is held across
// whole boots and checkpoints: a command runs for as long as it likes, and a
// checkpoint must not wait for it. An exec belongs to the activation that
// started it, so checkpointing or terminating the actor ends every call on
// its execs with NOT_FOUND.

// hostedExec returns an exec of the activation this worker is executing.
func (s *AteWorkerService) hostedExec(actorUID, execID string) (*execs.Exec, error) {
	hosted := s.lookupActor(actorUID)
	if hosted == nil {
		return nil, apierror.NotFound("worker is not executing actor %q", actorUID)
	}
	return hosted.execs.Get(execID)
}

func execProto(e *execs.Exec) *ateworkerpb.Exec {
	out := &ateworkerpb.Exec{ExecId: e.ID(), CreateTime: timestamppb.New(e.CreateTime())}
	if code, exited := e.ExitCode(); exited {
		out.ExitCode = &code
	}
	return out
}

// CreateExec implements ateworkerpb.Worker/CreateExec.
func (s *AteWorkerService) CreateExec(ctx context.Context, req *ateworkerpb.CreateExecRequest) (*ateworkerpb.CreateExecResponse, error) {
	if err := ateworkervalidation.ValidateCreateExecRequest(ctx, req); err != nil {
		return nil, err
	}
	if err := s.rejectIfDraining(); err != nil {
		return nil, err
	}
	hosted := s.lookupActor(req.GetActorUid())
	if hosted == nil {
		return nil, apierror.NotFound("worker is not executing actor %q", req.GetActorUid())
	}
	session := s.sessionOf(hosted)
	if session == nil {
		return nil, apierror.FailedPrecondition("actor %q is starting", req.GetActorUid())
	}
	container := req.GetContainer()
	if container == "" {
		if len(session.containers) == 0 {
			return nil, apierror.FailedPrecondition("actor %q has no container", req.GetActorUid())
		}
		container = session.containers[0]
	}
	e, err := hosted.execs.Start(req.GetExecId(), func(stdout, stderr io.Writer) (*execs.Process, error) {
		return session.exec.startExec(container, req.GetCommand(), req.GetEnv(), stdout, stderr)
	})
	if err != nil {
		return nil, err
	}
	return &ateworkerpb.CreateExecResponse{Exec: execProto(e)}, nil
}

// ReadExecOutput implements ateworkerpb.Worker/ReadExecOutput.
func (s *AteWorkerService) ReadExecOutput(req *ateworkerpb.ReadExecOutputRequest, stream grpc.ServerStreamingServer[ateworkerpb.ReadExecOutputResponse]) error {
	ctx := stream.Context()
	if err := ateworkervalidation.ValidateReadExecOutputRequest(ctx, req); err != nil {
		return err
	}
	e, err := s.hostedExec(req.GetActorUid(), req.GetExecId())
	if err != nil {
		return err
	}
	return e.Read(ctx, req.StdoutOffset, req.StderrOffset, func(c execs.Chunk) error {
		chunk := &ateworkerpb.ExecOutputChunk{Offset: c.Offset, Data: c.Data, Eof: c.EOF}
		if c.Stream == execs.Stdout {
			return stream.Send(&ateworkerpb.ReadExecOutputResponse{Stdout: chunk})
		}
		return stream.Send(&ateworkerpb.ReadExecOutputResponse{Stderr: chunk})
	})
}

// WriteExecInput implements ateworkerpb.Worker/WriteExecInput.
func (s *AteWorkerService) WriteExecInput(stream grpc.ClientStreamingServer[ateworkerpb.WriteExecInputRequest, ateworkerpb.WriteExecInputResponse]) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return apierror.InvalidArgument("the first frame must name the exec")
	}
	if err != nil {
		return err
	}
	if err := ateworkervalidation.ValidateWriteExecInputRequest(ctx, first); err != nil {
		return err
	}
	target := first.GetTarget()
	if target == nil {
		return apierror.InvalidArgument("the first frame must name the exec")
	}
	e, err := s.hostedExec(target.GetActorUid(), target.GetExecId())
	if err != nil {
		return err
	}
	w, err := e.Writer()
	if err != nil {
		return err
	}
	defer w.Release()
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&ateworkerpb.WriteExecInputResponse{})
		}
		if err != nil {
			return err
		}
		if err := ateworkervalidation.ValidateWriteExecInputRequest(ctx, frame); err != nil {
			return err
		}
		chunk := frame.GetStdin()
		if chunk == nil {
			return apierror.InvalidArgument("only the first frame names the exec")
		}
		if len(chunk.GetData()) > 0 {
			if err := w.Write(ctx, chunk.GetData()); err != nil {
				return err
			}
		}
		if !chunk.GetEof() {
			continue
		}
		if err := w.Close(); err != nil {
			return err
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			if err != nil {
				return err
			}
			return apierror.InvalidArgument("the frame that closes stdin must be the last")
		}
		return stream.SendAndClose(&ateworkerpb.WriteExecInputResponse{})
	}
}

// WaitExec implements ateworkerpb.Worker/WaitExec.
func (s *AteWorkerService) WaitExec(ctx context.Context, req *ateworkerpb.WaitExecRequest) (*ateworkerpb.WaitExecResponse, error) {
	if err := ateworkervalidation.ValidateWaitExecRequest(ctx, req); err != nil {
		return nil, err
	}
	e, err := s.hostedExec(req.GetActorUid(), req.GetExecId())
	if err != nil {
		return nil, err
	}
	if _, err := e.Wait(ctx); err != nil {
		return nil, err
	}
	return &ateworkerpb.WaitExecResponse{Exec: execProto(e)}, nil
}

// SignalExec implements ateworkerpb.Worker/SignalExec.
func (s *AteWorkerService) SignalExec(ctx context.Context, req *ateworkerpb.SignalExecRequest) (*ateworkerpb.SignalExecResponse, error) {
	if err := ateworkervalidation.ValidateSignalExecRequest(ctx, req); err != nil {
		return nil, err
	}
	e, err := s.hostedExec(req.GetActorUid(), req.GetExecId())
	if err != nil {
		return nil, err
	}
	// EXEC_SIGNAL_KILL is the one signal the request admits.
	if err := e.Kill(ctx); err != nil {
		return nil, err
	}
	return &ateworkerpb.SignalExecResponse{}, nil
}
