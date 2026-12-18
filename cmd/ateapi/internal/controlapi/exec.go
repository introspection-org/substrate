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

package controlapi

import (
	"context"
	"errors"
	"fmt"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
)

// execStore is the storage ExecService reads. It writes none: an exec lives on
// the Worker that executes the Actor.
type execStore interface {
	GetActor(ctx context.Context, actorRef resources.ActorRef) (*ateapi.Actor, error)
	actorTemplateGetter
}

// ExecService implements ateapi.ExecService. Each RPC reads the Actor, and
// relays to the atelet on the node of the Worker that executes it.
type ExecService struct {
	ateapi.UnimplementedExecServiceServer
	store  execStore
	dialer *AteletDialer
	gates  *preview.Gates
}

var _ ateapi.ExecServiceServer = (*ExecService)(nil)

// NewExecService returns the ExecService that reads Actors from persistence
// and reaches atelets through dialer.
func NewExecService(persistence execStore, dialer *AteletDialer, gates *preview.Gates) *ExecService {
	return &ExecService{store: persistence, dialer: dialer, gates: gates}
}

// execTarget is an exec's address on the node that holds it.
type execTarget struct {
	atelet ateletpb.AteletClient
	ref    *ateletpb.ExecRef
}

// runningActor returns the stored Actor. An Actor that is not RUNNING has no
// execs, which notRunning turns into the RPC's error.
func (s *ExecService) runningActor(ctx context.Context, actor *ateapi.ObjectRef, notRunning func(format string, args ...any) *apierror.Error) (*ateapi.Actor, error) {
	actorRef := resources.ActorRefFromObjectRef(actor)
	stored, err := s.store.GetActor(ctx, actorRef)
	if errors.Is(err, store.ErrNotFound) {
		return nil, apierror.NotFound("Actor %s not found", actorRef).WithCause(err)
	} else if err != nil {
		return nil, fmt.Errorf("while getting actor from DB: %w", err)
	}
	if state := stored.GetStatus().GetState(); state != ateapi.ActorState_ACTOR_STATE_RUNNING {
		return nil, notRunning("Actor %s is %s, and only a RUNNING Actor has execs", actorRef, state)
	}
	return stored, nil
}

// refuseMemorySnapshots fails when the Actor's template takes memory
// snapshots. Restoring one ends every command started in the Actor, so a
// command and a memory snapshot do not go together.
func (s *ExecService) refuseMemorySnapshots(ctx context.Context, stored *ateapi.Actor) error {
	template, err := resolveActorTemplate(ctx, s.store, stored)
	if err != nil {
		return err
	}
	switch template.GetSnapshotConfig().GetPreferredFidelity() {
	case ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS:
		return nil
	}
	return apierror.FailedPrecondition(
		"Actor %s takes memory snapshots, and a memory snapshot does not keep a command; run commands in an Actor whose ActorTemplate sets snapshot_config.preferred_fidelity to ROOTFS or VOLUMES",
		resources.ActorRefFromActor(stored))
}

// target returns where the exec execID of the Actor is. An Actor that is not
// RUNNING has no execs, which notRunning turns into the RPC's error.
func (s *ExecService) target(ctx context.Context, actor *ateapi.ObjectRef, execID string, notRunning func(format string, args ...any) *apierror.Error) (*execTarget, error) {
	stored, err := s.runningActor(ctx, actor, notRunning)
	if err != nil {
		return nil, err
	}
	return s.targetOf(stored, execID)
}

// targetOf returns where the exec execID of the stored, RUNNING Actor is.
func (s *ExecService) targetOf(stored *ateapi.Actor, execID string) (*execTarget, error) {
	actorRef := resources.ActorRefFromActor(stored)
	assignment := stored.GetStatus().GetWorkerAssignment()
	conn, err := s.dialer.DialForAteletOnNode(assignment.GetNodeName())
	if errors.Is(err, ErrNoAteletOnNode) {
		return nil, apierror.Unavailable("the node of Actor %s has no atelet to reach it through", actorRef).WithCause(err)
	} else if err != nil {
		return nil, fmt.Errorf("while getting atelet conn for node %q: %w", assignment.GetNodeName(), err)
	}
	return &execTarget{
		atelet: ateletpb.NewAteletClient(conn),
		ref: &ateletpb.ExecRef{
			WorkerPodUid: assignment.GetWorkerPodUid(),
			ActorUid:     stored.GetMetadata().GetUid(),
			ExecId:       execID,
		},
	}, nil
}

// relayedExecCodes are the codes of the Worker's answers that are part of
// ExecService's contract. A Worker of a sandbox class that serves no execs
// answers Unimplemented.
var relayedExecCodes = map[codes.Code]bool{
	codes.InvalidArgument:    true,
	codes.NotFound:           true,
	codes.AlreadyExists:      true,
	codes.FailedPrecondition: true,
	codes.ResourceExhausted:  true,
	codes.Aborted:            true,
	codes.Unavailable:        true,
	codes.Unimplemented:      true,
	codes.Canceled:           true,
	codes.DeadlineExceeded:   true,
}

// execError returns the error for a failed call to atelet. The caller gets the
// Worker's answer where it is one of relayedExecCodes, and Internal otherwise.
func execError(rpc string, err error) error {
	if relayedExecCodes[status.Code(err)] {
		return apierror.Relay(err)
	}
	return fmt.Errorf("while calling atelet %s: %w", rpc, err)
}

func toAPIExec(e *ateletpb.Exec) *ateapi.Exec {
	if e == nil {
		return nil
	}
	st := &ateapi.ExecStatus{State: ateapi.ExecState_EXEC_STATE_RUNNING, ExitCode: e.ExitCode}
	if e.ExitCode != nil {
		st.State = ateapi.ExecState_EXEC_STATE_EXITED
	}
	return &ateapi.Exec{ExecId: e.GetExecId(), CreateTime: e.GetCreateTime(), Status: st}
}

func toAPIOutputChunk(c *ateletpb.ExecOutputChunk) *ateapi.ActorExecOutputChunk {
	if c == nil {
		return nil
	}
	return &ateapi.ActorExecOutputChunk{Offset: c.GetOffset(), Data: c.GetData(), Eof: c.GetEof()}
}

func (s *ExecService) CreateActorExec(ctx context.Context, req *ateapi.CreateActorExecRequest) (*ateapi.CreateActorExecResponse, error) {
	if errs := apivalidation.ValidateCreateActorExecRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	stored, err := s.runningActor(ctx, req.GetActor(), apierror.FailedPrecondition)
	if err != nil {
		return nil, err
	}
	if err := s.refuseMemorySnapshots(ctx, stored); err != nil {
		return nil, err
	}
	target, err := s.targetOf(stored, req.GetExecId())
	if err != nil {
		return nil, err
	}
	env := make([]*ateletpb.EnvVar, 0, len(req.GetSpec().GetEnv()))
	for _, e := range req.GetSpec().GetEnv() {
		env = append(env, &ateletpb.EnvVar{Name: e.GetName(), Value: e.GetValue()})
	}
	resp, err := target.atelet.CreateExec(ctx, &ateletpb.CreateExecRequest{
		Exec:      target.ref,
		Container: req.GetSpec().GetContainer(),
		Command:   req.GetSpec().GetCommand(),
		Env:       env,
	})
	if err != nil {
		return nil, execError("CreateExec", err)
	}
	return &ateapi.CreateActorExecResponse{Exec: toAPIExec(resp.GetExec())}, nil
}

func (s *ExecService) ReadActorExecOutput(req *ateapi.ReadActorExecOutputRequest, stream grpc.ServerStreamingServer[ateapi.ReadActorExecOutputResponse]) error {
	ctx := stream.Context()
	if errs := apivalidation.ValidateReadActorExecOutputRequest(ctx, s.gates, req); len(errs) > 0 {
		return resources.ToAPIError(errs)
	}
	target, err := s.target(ctx, req.GetActor(), req.GetExecId(), apierror.NotFound)
	if err != nil {
		return err
	}
	output, err := target.atelet.ReadExecOutput(ctx, &ateletpb.ReadExecOutputRequest{
		Exec:         target.ref,
		StdoutOffset: req.StdoutOffset,
		StderrOffset: req.StderrOffset,
	})
	if err != nil {
		return execError("ReadExecOutput", err)
	}
	for {
		resp, err := output.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return execError("ReadExecOutput", err)
		}
		if err := stream.Send(&ateapi.ReadActorExecOutputResponse{
			Stdout: toAPIOutputChunk(resp.GetStdout()),
			Stderr: toAPIOutputChunk(resp.GetStderr()),
		}); err != nil {
			return err
		}
	}
}

func (s *ExecService) WriteActorExecInput(stream grpc.ClientStreamingServer[ateapi.WriteActorExecInputRequest, ateapi.WriteActorExecInputResponse]) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return apierror.InvalidArgument("the first frame must name the exec")
	}
	if err != nil {
		return err
	}
	if errs := apivalidation.ValidateWriteActorExecInputRequest(ctx, s.gates, first); len(errs) > 0 {
		return resources.ToAPIError(errs)
	}
	if first.GetTarget() == nil {
		return apierror.InvalidArgument("the first frame must name the exec")
	}
	target, err := s.target(ctx, first.GetTarget().GetActor(), first.GetTarget().GetExecId(), apierror.NotFound)
	if err != nil {
		return err
	}
	input, err := target.atelet.WriteExecInput(ctx)
	if err != nil {
		return execError("WriteExecInput", err)
	}
	// finish ends atelet's stream and answers with its status.
	finish := func() error {
		if _, err := input.CloseAndRecv(); err != nil {
			return execError("WriteExecInput", err)
		}
		return stream.SendAndClose(&ateapi.WriteActorExecInputResponse{})
	}
	// A Send that fails means atelet ended the stream; finish reads why.
	if err := input.Send(&ateletpb.WriteExecInputRequest{Exec: target.ref}); err != nil {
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
		if errs := apivalidation.ValidateWriteActorExecInputRequest(ctx, s.gates, frame); len(errs) > 0 {
			return resources.ToAPIError(errs)
		}
		chunk := frame.GetStdin()
		if chunk == nil {
			return apierror.InvalidArgument("only the first frame names the exec")
		}
		if err := input.Send(&ateletpb.WriteExecInputRequest{Stdin: &ateletpb.ExecInputChunk{Data: chunk.GetData(), Eof: chunk.GetEof()}}); err != nil {
			return finish()
		}
	}
}

func (s *ExecService) WaitActorExec(ctx context.Context, req *ateapi.WaitActorExecRequest) (*ateapi.WaitActorExecResponse, error) {
	if errs := apivalidation.ValidateWaitActorExecRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	target, err := s.target(ctx, req.GetActor(), req.GetExecId(), apierror.NotFound)
	if err != nil {
		return nil, err
	}
	resp, err := target.atelet.WaitExec(ctx, &ateletpb.WaitExecRequest{Exec: target.ref})
	if err != nil {
		return nil, execError("WaitExec", err)
	}
	return &ateapi.WaitActorExecResponse{Exec: toAPIExec(resp.GetExec())}, nil
}

func (s *ExecService) SignalActorExec(ctx context.Context, req *ateapi.SignalActorExecRequest) (*ateapi.SignalActorExecResponse, error) {
	if errs := apivalidation.ValidateSignalActorExecRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	target, err := s.target(ctx, req.GetActor(), req.GetExecId(), apierror.NotFound)
	if err != nil {
		return nil, err
	}
	// The signal enums of the two APIs have the same values.
	if _, err := target.atelet.SignalExec(ctx, &ateletpb.SignalExecRequest{Exec: target.ref, Signal: ateletpb.ExecSignal(req.GetSignal())}); err != nil {
		return nil, execError("SignalExec", err)
	}
	return &ateapi.SignalActorExecResponse{}, nil
}
