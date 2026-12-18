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

package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.ate.dev/substrate/internal/proto/ateletpb"
)

// ExecKilledExitCode is the exit code of a fake command that was killed, as
// of a real one: 128 plus SIGKILL's number.
const ExecKilledExitCode = 137

// fakeExec is a command a fake sandbox runs. Whatever its argv, it first
// writes ExecStderr of its request to stderr, then copies stdin to stdout,
// and exits with 0 when stdin closes or with ExecKilledExitCode when killed.
// It keeps all its output, unlike a worker.
type fakeExec struct {
	createTime *timestamppb.Timestamp

	mu          sync.Mutex
	stdout      []byte
	stderr      []byte
	stdinClosed bool
	exitCode    *int32
	// gone is set when the sandbox the command ran in stopped.
	gone bool
	// changed is closed, and replaced, on every change to the fields above.
	changed chan struct{}
}

// ExecStderr is what the fake command of a CreateActorExec request for these
// values writes to stderr, so a test sees what ate-api handed atelet.
func ExecStderr(container string, command []string, env map[string]string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "container=%q command=%q", container, command)
	for _, name := range slices.Sorted(maps.Keys(env)) {
		fmt.Fprintf(&b, " %s=%q", name, env[name])
	}
	return b.String()
}

// update changes e under its lock and wakes everything that waits on it.
func (e *fakeExec) update(change func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	change()
	close(e.changed)
	e.changed = make(chan struct{})
}

func (e *fakeExec) proto(execID string) *ateletpb.Exec {
	e.mu.Lock()
	defer e.mu.Unlock()
	return &ateletpb.Exec{ExecId: execID, CreateTime: e.createTime, ExitCode: e.exitCode}
}

// endExecsLocked ends the execs of the actor's sandbox, which stopped or was
// replaced. a.mu must be held.
func (a *Atelet) endExecsLocked(actorUID string) {
	for _, e := range a.execsByActorUID[actorUID] {
		e.update(func() { e.gone = true })
	}
	delete(a.execsByActorUID, actorUID)
}

var errNoSuchExec = status.Error(codes.NotFound, "harness: the worker has no such exec")

// exec returns the exec ref names, if the worker it names runs the actor's
// sandbox and has it.
func (a *Atelet) exec(ref *ateletpb.ExecRef) (*fakeExec, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if sandbox, ok := a.sandboxesByActorUID[ref.GetActorUid()]; !ok || sandbox.WorkerUID != ref.GetWorkerPodUid() {
		return nil, status.Errorf(codes.NotFound, "harness: worker %s is not executing actor %s", ref.GetWorkerPodUid(), ref.GetActorUid())
	}
	e, ok := a.execsByActorUID[ref.GetActorUid()][ref.GetExecId()]
	if !ok {
		return nil, errNoSuchExec
	}
	return e, nil
}

func (s ateletServer) CreateExec(_ context.Context, req *ateletpb.CreateExecRequest) (*ateletpb.CreateExecResponse, error) {
	a := s.atelet
	ref := req.GetExec()
	a.mu.Lock()
	defer a.mu.Unlock()
	if sandbox, ok := a.sandboxesByActorUID[ref.GetActorUid()]; !ok || sandbox.WorkerUID != ref.GetWorkerPodUid() {
		return nil, status.Errorf(codes.NotFound, "harness: worker %s is not executing actor %s", ref.GetWorkerPodUid(), ref.GetActorUid())
	}
	execs := a.execsByActorUID[ref.GetActorUid()]
	if execs == nil {
		execs = map[string]*fakeExec{}
		a.execsByActorUID[ref.GetActorUid()] = execs
	}
	if _, ok := execs[ref.GetExecId()]; ok {
		return nil, status.Errorf(codes.AlreadyExists, "harness: exec %s already exists", ref.GetExecId())
	}
	env := map[string]string{}
	for _, v := range req.GetEnv() {
		env[v.GetName()] = v.GetValue()
	}
	e := &fakeExec{
		createTime: timestamppb.Now(),
		stderr:     []byte(ExecStderr(req.GetContainer(), req.GetCommand(), env)),
		changed:    make(chan struct{}),
	}
	execs[ref.GetExecId()] = e
	return &ateletpb.CreateExecResponse{Exec: e.proto(ref.GetExecId())}, nil
}

// ReadExecOutput streams the command's output from the offsets asked for, or
// from the start, and ends once the command exited and all of it is sent.
func (s ateletServer) ReadExecOutput(req *ateletpb.ReadExecOutputRequest, stream grpc.ServerStreamingServer[ateletpb.ReadExecOutputResponse]) error {
	e, err := s.atelet.exec(req.GetExec())
	if err != nil {
		return err
	}
	stdoutAt, stderrAt := req.GetStdoutOffset(), req.GetStderrOffset()
	for {
		e.mu.Lock()
		gone, exited, changed := e.gone, e.exitCode != nil, e.changed
		stdout := append([]byte(nil), e.stdout[min(stdoutAt, uint64(len(e.stdout))):]...)
		stderr := append([]byte(nil), e.stderr[min(stderrAt, uint64(len(e.stderr))):]...)
		e.mu.Unlock()
		if gone {
			return errNoSuchExec
		}
		if len(stderr) > 0 || exited {
			if err := stream.Send(&ateletpb.ReadExecOutputResponse{Stderr: &ateletpb.ExecOutputChunk{Offset: stderrAt, Data: stderr, Eof: exited}}); err != nil {
				return err
			}
			stderrAt += uint64(len(stderr))
		}
		if len(stdout) > 0 || exited {
			if err := stream.Send(&ateletpb.ReadExecOutputResponse{Stdout: &ateletpb.ExecOutputChunk{Offset: stdoutAt, Data: stdout, Eof: exited}}); err != nil {
				return err
			}
			stdoutAt += uint64(len(stdout))
		}
		if exited {
			return nil
		}
		select {
		case <-changed:
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		}
	}
}

func (s ateletServer) WriteExecInput(stream grpc.ClientStreamingServer[ateletpb.WriteExecInputRequest, ateletpb.WriteExecInputResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return status.Error(codes.InvalidArgument, "harness: the first frame must name the exec")
	}
	e, err := s.atelet.exec(first.GetExec())
	if err != nil {
		return err
	}
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&ateletpb.WriteExecInputResponse{})
		}
		if err != nil {
			return err
		}
		var failed error
		e.update(func() {
			switch {
			case e.gone:
				failed = errNoSuchExec
			case e.stdinClosed:
				failed = status.Error(codes.FailedPrecondition, "harness: the input of the exec is closed")
			default:
				e.stdout = append(e.stdout, frame.GetStdin().GetData()...)
				if frame.GetStdin().GetEof() {
					e.stdinClosed = true
					e.exitCode = new(int32)
				}
			}
		})
		if failed != nil {
			return failed
		}
	}
}

func (s ateletServer) WaitExec(ctx context.Context, req *ateletpb.WaitExecRequest) (*ateletpb.WaitExecResponse, error) {
	e, err := s.atelet.exec(req.GetExec())
	if err != nil {
		return nil, err
	}
	for {
		e.mu.Lock()
		gone, exited, changed := e.gone, e.exitCode != nil, e.changed
		e.mu.Unlock()
		if gone {
			return nil, errNoSuchExec
		}
		if exited {
			return &ateletpb.WaitExecResponse{Exec: e.proto(req.GetExec().GetExecId())}, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
}

func (s ateletServer) SignalExec(_ context.Context, req *ateletpb.SignalExecRequest) (*ateletpb.SignalExecResponse, error) {
	e, err := s.atelet.exec(req.GetExec())
	if err != nil {
		return nil, err
	}
	var failed error
	e.update(func() {
		if e.exitCode != nil {
			failed = status.Error(codes.FailedPrecondition, "harness: the exec already exited")
			return
		}
		code := int32(ExecKilledExitCode)
		e.stdinClosed = true
		e.exitCode = &code
	})
	if failed != nil {
		return nil, failed
	}
	return &ateletpb.SignalExecResponse{}, nil
}
