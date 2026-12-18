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

	"go.ate.dev/substrate/cmd/atelet/internal/apivalidation"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
)

// The exec RPCs relay to the worker that executes the actor, and answer with
// the worker's status code. They do not take the actor's lock: a command runs
// for as long as it likes, and a Checkpoint or Terminate must not wait for it.

func toAteletExec(e *ateworkerpb.Exec) *ateletpb.Exec {
	if e == nil {
		return nil
	}
	return &ateletpb.Exec{ExecId: e.GetExecId(), CreateTime: e.GetCreateTime(), ExitCode: e.ExitCode}
}

func toAteletOutputChunk(c *ateworkerpb.ExecOutputChunk) *ateletpb.ExecOutputChunk {
	if c == nil {
		return nil
	}
	return &ateletpb.ExecOutputChunk{Offset: c.GetOffset(), Data: c.GetData(), Eof: c.GetEof()}
}

// CreateExec implements ateletpb.Atelet/CreateExec.
func (s *Atelet) CreateExec(ctx context.Context, req *ateletpb.CreateExecRequest) (*ateletpb.CreateExecResponse, error) {
	if errs := apivalidation.ValidateCreateExecRequest(ctx, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	worker, err := s.dialWorker(ctx, req.GetExec().GetWorkerPodUid())
	if err != nil {
		return nil, err
	}
	env := make([]string, 0, len(req.GetEnv()))
	for _, e := range req.GetEnv() {
		env = append(env, e.GetName()+"="+e.GetValue())
	}
	resp, err := worker.CreateExec(ctx, &ateworkerpb.CreateExecRequest{
		ActorUid:  req.GetExec().GetActorUid(),
		ExecId:    req.GetExec().GetExecId(),
		Container: req.GetContainer(),
		Command:   req.GetCommand(),
		Env:       env,
	})
	if err != nil {
		return nil, apierror.Relay(err)
	}
	return &ateletpb.CreateExecResponse{Exec: toAteletExec(resp.GetExec())}, nil
}

// ReadExecOutput implements ateletpb.Atelet/ReadExecOutput.
func (s *Atelet) ReadExecOutput(req *ateletpb.ReadExecOutputRequest, stream grpc.ServerStreamingServer[ateletpb.ReadExecOutputResponse]) error {
	ctx := stream.Context()
	if errs := apivalidation.ValidateReadExecOutputRequest(ctx, req); len(errs) > 0 {
		return resources.ToAPIError(errs)
	}
	worker, err := s.dialWorker(ctx, req.GetExec().GetWorkerPodUid())
	if err != nil {
		return err
	}
	output, err := worker.ReadExecOutput(ctx, &ateworkerpb.ReadExecOutputRequest{
		ActorUid:     req.GetExec().GetActorUid(),
		ExecId:       req.GetExec().GetExecId(),
		StdoutOffset: req.StdoutOffset,
		StderrOffset: req.StderrOffset,
	})
	if err != nil {
		return apierror.Relay(err)
	}
	for {
		resp, err := output.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return apierror.Relay(err)
		}
		if err := stream.Send(&ateletpb.ReadExecOutputResponse{
			Stdout: toAteletOutputChunk(resp.GetStdout()),
			Stderr: toAteletOutputChunk(resp.GetStderr()),
		}); err != nil {
			return err
		}
	}
}

// WriteExecInput implements ateletpb.Atelet/WriteExecInput.
func (s *Atelet) WriteExecInput(stream grpc.ClientStreamingServer[ateletpb.WriteExecInputRequest, ateletpb.WriteExecInputResponse]) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return apierror.InvalidArgument("the first frame must name the exec")
	}
	if err != nil {
		return err
	}
	if errs := apivalidation.ValidateWriteExecInputRequest(ctx, first); len(errs) > 0 {
		return resources.ToAPIError(errs)
	}
	ref := first.GetExec()
	if ref == nil {
		return apierror.InvalidArgument("the first frame must name the exec")
	}
	worker, err := s.dialWorker(ctx, ref.GetWorkerPodUid())
	if err != nil {
		return err
	}
	input, err := worker.WriteExecInput(ctx)
	if err != nil {
		return apierror.Relay(err)
	}
	// finish ends the worker's stream and answers with its status.
	finish := func() error {
		if _, err := input.CloseAndRecv(); err != nil {
			return apierror.Relay(err)
		}
		return stream.SendAndClose(&ateletpb.WriteExecInputResponse{})
	}
	// A Send that fails with io.EOF means the worker ended the stream; finish
	// reads why.
	if err := input.Send(&ateworkerpb.WriteExecInputRequest{Target: &ateworkerpb.ExecInputTarget{ActorUid: ref.GetActorUid(), ExecId: ref.GetExecId()}}); err != nil {
		return finish()
	}
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return finish()
		}
		if err != nil {
			return err
		}
		if errs := apivalidation.ValidateWriteExecInputRequest(ctx, frame); len(errs) > 0 {
			return resources.ToAPIError(errs)
		}
		chunk := frame.GetStdin()
		if chunk == nil {
			return apierror.InvalidArgument("only the first frame names the exec")
		}
		if err := input.Send(&ateworkerpb.WriteExecInputRequest{Stdin: &ateworkerpb.ExecInputChunk{Data: chunk.GetData(), Eof: chunk.GetEof()}}); err != nil {
			return finish()
		}
	}
}

// WaitExec implements ateletpb.Atelet/WaitExec.
func (s *Atelet) WaitExec(ctx context.Context, req *ateletpb.WaitExecRequest) (*ateletpb.WaitExecResponse, error) {
	if errs := apivalidation.ValidateWaitExecRequest(ctx, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	worker, err := s.dialWorker(ctx, req.GetExec().GetWorkerPodUid())
	if err != nil {
		return nil, err
	}
	resp, err := worker.WaitExec(ctx, &ateworkerpb.WaitExecRequest{ActorUid: req.GetExec().GetActorUid(), ExecId: req.GetExec().GetExecId()})
	if err != nil {
		return nil, apierror.Relay(err)
	}
	return &ateletpb.WaitExecResponse{Exec: toAteletExec(resp.GetExec())}, nil
}

// SignalExec implements ateletpb.Atelet/SignalExec.
func (s *Atelet) SignalExec(ctx context.Context, req *ateletpb.SignalExecRequest) (*ateletpb.SignalExecResponse, error) {
	if errs := apivalidation.ValidateSignalExecRequest(ctx, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	worker, err := s.dialWorker(ctx, req.GetExec().GetWorkerPodUid())
	if err != nil {
		return nil, err
	}
	// The signal enums of the two hops have the same values.
	if _, err := worker.SignalExec(ctx, &ateworkerpb.SignalExecRequest{
		ActorUid: req.GetExec().GetActorUid(),
		ExecId:   req.GetExec().GetExecId(),
		Signal:   ateworkerpb.ExecSignal(req.GetSignal()),
	}); err != nil {
		return nil, apierror.Relay(err)
	}
	return &ateletpb.SignalExecResponse{}, nil
}
