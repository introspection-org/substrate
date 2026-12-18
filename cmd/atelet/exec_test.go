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
	"net"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

const (
	execTestWorkerPodUID = "11111111-0000-4000-8000-000000000001"
	execTestActorUID     = "aaaaaaaa-0000-4000-8000-000000000001"
	execTestExecID       = "eeeeeeee-0000-4000-8000-000000000001"
)

// execWorker is a worker that records the exec calls it gets and answers each
// with err when it is set.
type execWorker struct {
	ateworkerpb.UnimplementedWorkerServer
	err error

	created  *ateworkerpb.CreateExecRequest
	read     *ateworkerpb.ReadExecOutputRequest
	written  []*ateworkerpb.WriteExecInputRequest
	waited   *ateworkerpb.WaitExecRequest
	signaled *ateworkerpb.SignalExecRequest
}

var execWorkerCreateTime = timestamppb.New(timestamppb.Now().AsTime())

func (w *execWorker) exec(exitCode *int32) *ateworkerpb.Exec {
	return &ateworkerpb.Exec{ExecId: execTestExecID, CreateTime: execWorkerCreateTime, ExitCode: exitCode}
}

func (w *execWorker) CreateExec(_ context.Context, req *ateworkerpb.CreateExecRequest) (*ateworkerpb.CreateExecResponse, error) {
	w.created = req
	if w.err != nil {
		return nil, w.err
	}
	return &ateworkerpb.CreateExecResponse{Exec: w.exec(nil)}, nil
}

func (w *execWorker) ReadExecOutput(req *ateworkerpb.ReadExecOutputRequest, stream grpc.ServerStreamingServer[ateworkerpb.ReadExecOutputResponse]) error {
	w.read = req
	for _, resp := range []*ateworkerpb.ReadExecOutputResponse{
		{Stdout: &ateworkerpb.ExecOutputChunk{Offset: 7, Data: []byte("out")}},
		{Stderr: &ateworkerpb.ExecOutputChunk{Offset: 9, Data: []byte("err"), Eof: true}},
		{Stdout: &ateworkerpb.ExecOutputChunk{Offset: 10, Eof: true}},
	} {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	return w.err
}

func (w *execWorker) WriteExecInput(stream grpc.ClientStreamingServer[ateworkerpb.WriteExecInputRequest, ateworkerpb.WriteExecInputResponse]) error {
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		w.written = append(w.written, frame)
		if w.err != nil {
			return w.err
		}
	}
	return stream.SendAndClose(&ateworkerpb.WriteExecInputResponse{})
}

func (w *execWorker) WaitExec(_ context.Context, req *ateworkerpb.WaitExecRequest) (*ateworkerpb.WaitExecResponse, error) {
	w.waited = req
	if w.err != nil {
		return nil, w.err
	}
	exitCode := int32(3)
	return &ateworkerpb.WaitExecResponse{Exec: w.exec(&exitCode)}, nil
}

func (w *execWorker) SignalExec(_ context.Context, req *ateworkerpb.SignalExecRequest) (*ateworkerpb.SignalExecResponse, error) {
	w.signaled = req
	if w.err != nil {
		return nil, w.err
	}
	return &ateworkerpb.SignalExecResponse{}, nil
}

// execAtelet serves an atelet, with the server options atelet runs with, that
// reaches worker.
func execAtelet(t *testing.T, worker *execWorker) ateletpb.AteletClient {
	t.Helper()
	serveFakeWorker(t, worker)
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(ateletServerOptions(insecure.NewCredentials())...)
	ateletpb.RegisterAteletServer(srv, &Atelet{workerDialer: newWorkerDialer(1)})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return ateletpb.NewAteletClient(conn)
}

func execRef() *ateletpb.ExecRef {
	return &ateletpb.ExecRef{WorkerPodUid: execTestWorkerPodUID, ActorUid: execTestActorUID, ExecId: execTestExecID}
}

func wantProto(t *testing.T, what string, got, want any) {
	t.Helper()
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("%s (-want +got):\n%s", what, diff)
	}
}

func TestExecRelay(t *testing.T) {
	worker := &execWorker{}
	client := execAtelet(t, worker)
	ctx := t.Context()

	created, err := client.CreateExec(ctx, &ateletpb.CreateExecRequest{
		Exec:      execRef(),
		Container: "app",
		Command:   []string{"sh", "-c", "true"},
		Env:       []*ateletpb.EnvVar{{Name: "A", Value: "1=2"}, {Name: "EMPTY"}},
	})
	if err != nil {
		t.Fatalf("CreateExec: %v", err)
	}
	wantProto(t, "CreateExec response", created, &ateletpb.CreateExecResponse{Exec: &ateletpb.Exec{ExecId: execTestExecID, CreateTime: execWorkerCreateTime}})
	wantProto(t, "the worker's CreateExec request", worker.created, &ateworkerpb.CreateExecRequest{
		ActorUid:  execTestActorUID,
		ExecId:    execTestExecID,
		Container: "app",
		Command:   []string{"sh", "-c", "true"},
		Env:       []string{"A=1=2", "EMPTY="},
	})

	stdoutOffset := uint64(7)
	output, err := client.ReadExecOutput(ctx, &ateletpb.ReadExecOutputRequest{Exec: execRef(), StdoutOffset: &stdoutOffset})
	if err != nil {
		t.Fatal(err)
	}
	var chunks []*ateletpb.ReadExecOutputResponse
	for {
		resp, err := output.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("ReadExecOutput: %v", err)
		}
		chunks = append(chunks, resp)
	}
	wantProto(t, "ReadExecOutput responses", chunks, []*ateletpb.ReadExecOutputResponse{
		{Stdout: &ateletpb.ExecOutputChunk{Offset: 7, Data: []byte("out")}},
		{Stderr: &ateletpb.ExecOutputChunk{Offset: 9, Data: []byte("err"), Eof: true}},
		{Stdout: &ateletpb.ExecOutputChunk{Offset: 10, Eof: true}},
	})
	wantProto(t, "the worker's ReadExecOutput request", worker.read, &ateworkerpb.ReadExecOutputRequest{ActorUid: execTestActorUID, ExecId: execTestExecID, StdoutOffset: &stdoutOffset})

	input, err := client.WriteExecInput(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range []*ateletpb.WriteExecInputRequest{
		{Exec: execRef()},
		{Stdin: &ateletpb.ExecInputChunk{Data: []byte("in")}},
		{Stdin: &ateletpb.ExecInputChunk{Eof: true}},
	} {
		if err := input.Send(frame); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := input.CloseAndRecv(); err != nil {
		t.Fatalf("WriteExecInput: %v", err)
	}
	wantProto(t, "the worker's WriteExecInput frames", worker.written, []*ateworkerpb.WriteExecInputRequest{
		{Target: &ateworkerpb.ExecInputTarget{ActorUid: execTestActorUID, ExecId: execTestExecID}},
		{Stdin: &ateworkerpb.ExecInputChunk{Data: []byte("in")}},
		{Stdin: &ateworkerpb.ExecInputChunk{Eof: true}},
	})

	waited, err := client.WaitExec(ctx, &ateletpb.WaitExecRequest{Exec: execRef()})
	if err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	exitCode := int32(3)
	wantProto(t, "WaitExec response", waited, &ateletpb.WaitExecResponse{Exec: &ateletpb.Exec{ExecId: execTestExecID, CreateTime: execWorkerCreateTime, ExitCode: &exitCode}})
	wantProto(t, "the worker's WaitExec request", worker.waited, &ateworkerpb.WaitExecRequest{ActorUid: execTestActorUID, ExecId: execTestExecID})

	if _, err := client.SignalExec(ctx, &ateletpb.SignalExecRequest{Exec: execRef(), Signal: ateletpb.ExecSignal_EXEC_SIGNAL_KILL}); err != nil {
		t.Fatalf("SignalExec: %v", err)
	}
	wantProto(t, "the worker's SignalExec request", worker.signaled, &ateworkerpb.SignalExecRequest{ActorUid: execTestActorUID, ExecId: execTestExecID, Signal: ateworkerpb.ExecSignal_EXEC_SIGNAL_KILL})
}

// execCalls makes each exec call with a valid request, and returns its error.
func execCalls(ctx context.Context, client ateletpb.AteletClient) map[string]func() error {
	return map[string]func() error{
		"CreateExec": func() error {
			_, err := client.CreateExec(ctx, &ateletpb.CreateExecRequest{Exec: execRef(), Command: []string{"true"}})
			return err
		},
		"ReadExecOutput": func() error {
			output, err := client.ReadExecOutput(ctx, &ateletpb.ReadExecOutputRequest{Exec: execRef()})
			if err != nil {
				return err
			}
			for {
				if _, err := output.Recv(); errors.Is(err, io.EOF) {
					return nil
				} else if err != nil {
					return err
				}
			}
		},
		"WriteExecInput": func() error {
			input, err := client.WriteExecInput(ctx)
			if err != nil {
				return err
			}
			// The server may end the stream before the second frame.
			for _, frame := range []*ateletpb.WriteExecInputRequest{{Exec: execRef()}, {Stdin: &ateletpb.ExecInputChunk{Eof: true}}} {
				if err := input.Send(frame); err != nil && !errors.Is(err, io.EOF) {
					return err
				}
			}
			_, err = input.CloseAndRecv()
			return err
		},
		"WaitExec": func() error {
			_, err := client.WaitExec(ctx, &ateletpb.WaitExecRequest{Exec: execRef()})
			return err
		},
		"SignalExec": func() error {
			_, err := client.SignalExec(ctx, &ateletpb.SignalExecRequest{Exec: execRef(), Signal: ateletpb.ExecSignal_EXEC_SIGNAL_KILL})
			return err
		},
	}
}

// The worker's status is the caller's: an exec that is gone, a command that
// exited, and a worker that is full each mean something to the caller.
func TestExecRelaysTheWorkersStatus(t *testing.T) {
	for _, code := range []codes.Code{codes.NotFound, codes.FailedPrecondition, codes.ResourceExhausted, codes.Unavailable} {
		worker := &execWorker{err: status.Error(code, "the worker's reason")}
		client := execAtelet(t, worker)
		for name, call := range execCalls(t.Context(), client) {
			t.Run(code.String()+"/"+name, func(t *testing.T) {
				err := call()
				if status.Code(err) != code || status.Convert(err).Message() != "the worker's reason" {
					t.Errorf("%s = %v, want %v with the worker's message", name, err, code)
				}
			})
		}
	}
}

func TestExecRequestsAreValidated(t *testing.T) {
	worker := &execWorker{}
	client := execAtelet(t, worker)
	ctx := t.Context()
	wantInvalid := func(what string, err error) {
		t.Helper()
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s = %v, want InvalidArgument", what, err)
		}
	}

	_, err := client.CreateExec(ctx, &ateletpb.CreateExecRequest{Exec: execRef()})
	wantInvalid("CreateExec without a command", err)
	_, err = client.CreateExec(ctx, &ateletpb.CreateExecRequest{Exec: &ateletpb.ExecRef{ActorUid: execTestActorUID, ExecId: execTestExecID}, Command: []string{"true"}})
	wantInvalid("CreateExec without a worker", err)
	_, err = client.CreateExec(ctx, &ateletpb.CreateExecRequest{Exec: execRef(), Command: []string{"true"}, Env: []*ateletpb.EnvVar{{Name: "A=B"}}})
	wantInvalid("CreateExec with '=' in a variable's name", err)
	_, err = client.WaitExec(ctx, &ateletpb.WaitExecRequest{})
	wantInvalid("WaitExec without an exec", err)
	_, err = client.SignalExec(ctx, &ateletpb.SignalExecRequest{Exec: execRef()})
	wantInvalid("SignalExec without a signal", err)

	output, err := client.ReadExecOutput(ctx, &ateletpb.ReadExecOutputRequest{})
	if err == nil {
		_, err = output.Recv()
	}
	wantInvalid("ReadExecOutput without an exec", err)

	for name, frames := range map[string][]*ateletpb.WriteExecInputRequest{
		"no frame":                nil,
		"bytes before the exec":   {{Stdin: &ateletpb.ExecInputChunk{Data: []byte("x")}}},
		"a second exec":           {{Exec: execRef()}, {Exec: execRef()}},
		"a frame with no content": {{Exec: execRef()}, {Stdin: &ateletpb.ExecInputChunk{}}},
		"a frame over 64 KiB":     {{Exec: execRef()}, {Stdin: &ateletpb.ExecInputChunk{Data: make([]byte, 64<<10+1)}}},
	} {
		input, err := client.WriteExecInput(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, frame := range frames {
			if err := input.Send(frame); err != nil && !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
		}
		_, err = input.CloseAndRecv()
		wantInvalid("WriteExecInput with "+name, err)
	}
	if worker.created != nil || worker.waited != nil || worker.signaled != nil || worker.read != nil {
		t.Errorf("an invalid request reached the worker")
	}
}
