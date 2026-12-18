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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"github.com/opencontainers/runtime-spec/specs-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/ateworker/execs"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

const (
	testExecID  = "eeeeeeee-0000-4000-8000-000000000001"
	otherExecID = "eeeeeeee-0000-4000-8000-000000000002"
)

func TestExecArgs(t *testing.T) {
	r := &runsc{path: "/usr/bin/runsc", actorUID: "test-actor-123", actorDirs: testActorDirs, flags: mustFlagStore(t)}
	got := r.execArgs("app", "/tmp/x/process.json", "/tmp/x/pid")
	// The log flags follow the configured global flags, so they win over a
	// configured --alsologtostderr.
	want := []string{
		"-global1", "-global2",
		"--log-fd=3", "--alsologtostderr=false",
		"-root", "/node/actors/test-actor-123/runsc-state",
		"exec",
		"-process", "/tmp/x/process.json",
		"-internal-pid-file", "/tmp/x/pid",
		"app",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("execArgs = %v, want %v", got, want)
	}
}

// execScriptRunsc is a runsc whose exec writes the command's pid, prints the
// process it was given to stdout, copies its stdin to stderr, and ends as
// ending says. Every other command appends its arguments to the returned
// file.
func execScriptRunsc(t *testing.T, ending string) (*runsc, string) {
	t.Helper()
	return execScriptRunscThatStarts(t, `echo 42 > "$pidfile"`, ending)
}

// execScriptRunscThatStarts is execScriptRunsc with start in place of writing
// the command's pid to $pidfile.
func execScriptRunscThatStarts(t *testing.T, start, ending string) (*runsc, string) {
	t.Helper()
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	script := `#!/bin/sh
case " $* " in
*" exec "*) ;;
*) echo "$*" >> ` + calls + `; exit 0 ;;
esac
while [ $# -gt 0 ]; do
  case "$1" in
  -process) process=$2 ;;
  -internal-pid-file) pidfile=$2 ;;
  esac
  shift
done
` + start + `
cat "$process"
cat >&2
` + ending + "\n"
	path := filepath.Join(dir, "runsc")
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return &runsc{
		path:      path,
		actorUID:  testActor.UID,
		actorDirs: testActorDirs,
		flags:     mustFlagStore(t),
		containers: []*ateworkerpb.Container{{
			Name: "app",
			ContainerSpec: &ateworkerpb.ContainerSpec{
				Args: []string{"/entrypoint"},
				Env:  []string{"PATH=/bin", "MODE=serve"},
				Cwd:  "/work",
				User: &ateworkerpb.ProcessUser{Uid: 1000, Gid: 1000},
			},
		}},
	}, calls
}

func TestStartExec(t *testing.T) {
	r, calls := execScriptRunsc(t, "exit 7")
	stdout, stdoutWriter := io.Pipe()
	var stderr bytes.Buffer
	process, err := r.startExec("app", []string{"python3", "-c", "pass"}, []string{"MODE=exec", "EXTRA=1"}, stdoutWriter, &stderr)
	if err != nil {
		t.Fatal(err)
	}
	// runsc wrote the command's pid before it printed the process.
	var got specs.Process
	if err := json.NewDecoder(stdout).Decode(&got); err != nil {
		t.Fatalf("the process runsc was given is not JSON: %v", err)
	}
	go io.Copy(io.Discard, stdout)
	want := specs.Process{
		Args: []string{"python3", "-c", "pass"},
		Env:  []string{"PATH=/bin", "MODE=exec", "EXTRA=1"},
		Cwd:  "/work",
		User: specs.User{UID: 1000, GID: 1000},
	}
	if !reflect.DeepEqual(got.Args, want.Args) || !reflect.DeepEqual(got.Env, want.Env) || got.Cwd != want.Cwd || got.User.UID != want.User.UID || got.User.GID != want.User.GID {
		t.Errorf("process = %+v, want the container's with args and env replaced: %+v", got, want)
	}

	if err := process.Kill(t.Context()); err != nil {
		t.Errorf("Kill: %v", err)
	}
	killed, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(strings.TrimSpace(string(killed)), "kill -pid 42 app KILL") {
		t.Errorf("runsc was called with %q, want a kill of the pid runsc exec wrote", killed)
	}

	if _, err := process.Stdin.Write([]byte("input")); err != nil {
		t.Fatal(err)
	}
	if err := process.Stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if code := process.Wait(); code != 7 {
		t.Errorf("exit code = %d, want 7", code)
	}
	if stderr.String() != "input" {
		t.Errorf("the command read %q from stdin, want %q", stderr.String(), "input")
	}
}

func TestStartExecReportsASignalAsAnExitCode(t *testing.T) {
	r, _ := execScriptRunsc(t, "kill -TERM $$")
	process, err := r.startExec("app", []string{"true"}, nil, io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	process.Stdin.Close()
	if code := process.Wait(); code != 128+15 {
		t.Errorf("exit code = %d, want 143", code)
	}
}

// A kill waits for the sandbox to start the command, which is when runsc
// writes the command's pid.
func TestStartExecKillWaitsForTheCommandToStart(t *testing.T) {
	gate := filepath.Join(t.TempDir(), "gate")
	if err := syscall.Mkfifo(gate, 0o600); err != nil {
		t.Fatal(err)
	}
	// runsc writes the pid once something opens the gate for writing.
	r, calls := execScriptRunscThatStarts(t, `cat "`+gate+`" > /dev/null; echo 42 > "$pidfile"`, "exit 0")
	process, err := r.startExec("app", []string{"true"}, nil, io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		process.Stdin.Close()
		process.Wait()
	})

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := process.Kill(canceled); !errors.Is(err, context.Canceled) {
		t.Errorf("Kill of a command that has not started, with a canceled context = %v, want it to wait until the context ends", err)
	}
	if _, err := os.Stat(calls); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("runsc was called before the command started (%v)", err)
	}

	open, err := os.OpenFile(gate, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	open.Close()
	if err := process.Kill(t.Context()); err != nil {
		t.Fatalf("Kill: %v", err)
	}
	killed, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(strings.TrimSpace(string(killed)), "kill -pid 42 app KILL") {
		t.Errorf("runsc was called with %q, want a kill of the pid runsc exec wrote", killed)
	}
}

// runsc exits without a pid when the sandbox cannot start the command, such
// as one whose program does not exist.
func TestStartExecKillOfACommandThatNeverStarted(t *testing.T) {
	r, calls := execScriptRunscThatStarts(t, "exit 128", "")
	process, err := r.startExec("app", []string{"/no/such/program"}, nil, io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	process.Stdin.Close()
	if code := process.Wait(); code != 128 {
		t.Errorf("exit code = %d, want 128", code)
	}
	if err := process.Kill(t.Context()); apierror.Code(err) != codes.FailedPrecondition {
		t.Errorf("Kill = %v, want FailedPrecondition", err)
	}
	if _, err := os.Stat(calls); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("runsc was called for a command that never started (%v)", err)
	}
}

func TestStartExecInAnUnknownContainer(t *testing.T) {
	r, _ := execScriptRunsc(t, "exit 0")
	if _, err := r.startExec("sidecar", []string{"true"}, nil, io.Discard, io.Discard); apierror.Code(err) != codes.NotFound {
		t.Errorf("startExec = %v, want NotFound", err)
	}
}

// fakeCommand is a command a test drives.
type fakeCommand struct {
	container string
	args      []string
	stdout    io.Writer
	stderr    io.Writer
	stdin     *os.File
	exit      chan int32
	killed    chan struct{}
}

// fakeExecRuntime starts fakeCommands in place of runsc.
type fakeExecRuntime struct {
	t       *testing.T
	started chan *fakeCommand
}

func (f *fakeExecRuntime) startExec(containerName string, args, _ []string, stdout, stderr io.Writer) (*execs.Process, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	f.t.Cleanup(func() { r.Close() })
	c := &fakeCommand{container: containerName, args: args, stdout: stdout, stderr: stderr, stdin: r, exit: make(chan int32, 1), killed: make(chan struct{})}
	f.started <- c
	return &execs.Process{
		Stdin: w,
		Wait:  func() int32 { return <-c.exit },
		Kill: func(context.Context) error {
			close(c.killed)
			return nil
		},
	}, nil
}

// execService serves a worker that hosts testActor, whose commands the
// returned runtime starts.
func execService(t *testing.T) (*AteWorkerService, ateworkerpb.WorkerClient, *fakeExecRuntime) {
	t.Helper()
	s := &AteWorkerService{locks: actorlock.New(), actors: map[string]*hostedActor{}, maxActors: 1000}
	if _, _, err := s.admitActor(testActor, "", 0); err != nil {
		t.Fatal(err)
	}
	runtime := &fakeExecRuntime{t: t, started: make(chan *fakeCommand, 1)}
	s.setSession(testActor.UID, &workloadSession{exec: runtime, containers: []string{"app", "sidecar"}})

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(
		grpc.UnaryInterceptor(ateinterceptors.InternalServerUnaryInterceptor),
		grpc.StreamInterceptor(ateinterceptors.InternalServerStreamInterceptor),
	)
	ateworkerpb.RegisterWorkerServer(srv, s)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return s, ateworkerpb.NewWorkerClient(conn), runtime
}

func createExec(t *testing.T, client ateworkerpb.WorkerClient, runtime *fakeExecRuntime, execID string) *fakeCommand {
	t.Helper()
	resp, err := client.CreateExec(t.Context(), &ateworkerpb.CreateExecRequest{ActorUid: testActor.UID, ExecId: execID, Command: []string{"cat"}})
	if err != nil {
		t.Fatalf("CreateExec: %v", err)
	}
	if resp.GetExec().GetExecId() != execID || resp.GetExec().ExitCode != nil || resp.GetExec().GetCreateTime() == nil {
		t.Fatalf("CreateExec = %v, want a running exec %q", resp, execID)
	}
	return <-runtime.started
}

func wantStatus(t *testing.T, what string, err error, want codes.Code) {
	t.Helper()
	if status.Code(err) != want {
		t.Errorf("%s = %v, want %v", what, err, want)
	}
}

func TestExecRoundTrip(t *testing.T) {
	_, client, runtime := execService(t)
	cmd := createExec(t, client, runtime, testExecID)
	if cmd.container != "app" || !reflect.DeepEqual(cmd.args, []string{"cat"}) {
		t.Errorf("started %v in %q, want cat in the first container", cmd.args, cmd.container)
	}

	in, err := client.WriteExecInput(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range []*ateworkerpb.WriteExecInputRequest{
		{Target: &ateworkerpb.ExecInputTarget{ActorUid: testActor.UID, ExecId: testExecID}},
		{Stdin: &ateworkerpb.ExecInputChunk{Data: []byte("hel")}},
		{Stdin: &ateworkerpb.ExecInputChunk{Data: []byte("lo"), Eof: true}},
	} {
		if err := in.Send(frame); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := in.CloseAndRecv(); err != nil {
		t.Fatalf("WriteExecInput: %v", err)
	}
	input, err := io.ReadAll(cmd.stdin)
	if err != nil || string(input) != "hello" {
		t.Fatalf("the command read %q, %v, want %q then end of file", input, err, "hello")
	}

	fmt.Fprint(cmd.stdout, "out")
	fmt.Fprint(cmd.stderr, "err")
	cmd.exit <- 3
	out, err := client.ReadExecOutput(t.Context(), &ateworkerpb.ReadExecOutputRequest{ActorUid: testActor.UID, ExecId: testExecID})
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	ended := 0
	for {
		resp, err := out.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("ReadExecOutput: %v", err)
		}
		if (resp.GetStdout() == nil) == (resp.GetStderr() == nil) {
			t.Fatalf("a response carries %v, want exactly one stream", resp)
		}
		for chunk, buf := range map[*ateworkerpb.ExecOutputChunk]*bytes.Buffer{resp.GetStdout(): &stdout, resp.GetStderr(): &stderr} {
			if chunk == nil {
				continue
			}
			if chunk.GetOffset() != uint64(buf.Len()) {
				t.Errorf("a chunk is at offset %d, want %d", chunk.GetOffset(), buf.Len())
			}
			buf.Write(chunk.GetData())
			if chunk.GetEof() {
				ended++
			}
		}
	}
	if stdout.String() != "out" || stderr.String() != "err" || ended != 2 {
		t.Errorf("read stdout %q and stderr %q with %d streams ended, want %q and %q with both ended", stdout.String(), stderr.String(), ended, "out", "err")
	}

	waited, err := client.WaitExec(t.Context(), &ateworkerpb.WaitExecRequest{ActorUid: testActor.UID, ExecId: testExecID})
	if err != nil || waited.GetExec().ExitCode == nil || waited.GetExec().GetExitCode() != 3 {
		t.Errorf("WaitExec = %v, %v, want exit code 3", waited, err)
	}
}

func TestCreateExecRefusals(t *testing.T) {
	s, client, runtime := execService(t)
	create := func(req *ateworkerpb.CreateExecRequest) error {
		_, err := client.CreateExec(t.Context(), req)
		return err
	}
	wantStatus(t, "CreateExec without a command", create(&ateworkerpb.CreateExecRequest{ActorUid: testActor.UID, ExecId: testExecID}), codes.InvalidArgument)
	wantStatus(t, "CreateExec on an actor that is not here", create(&ateworkerpb.CreateExecRequest{ActorUid: otherActorUID, ExecId: testExecID, Command: []string{"true"}}), codes.NotFound)

	createExec(t, client, runtime, testExecID)
	wantStatus(t, "CreateExec of a used ID", create(&ateworkerpb.CreateExecRequest{ActorUid: testActor.UID, ExecId: testExecID, Command: []string{"true"}}), codes.AlreadyExists)

	if err := create(&ateworkerpb.CreateExecRequest{ActorUid: testActor.UID, ExecId: otherExecID, Container: "sidecar", Command: []string{"true"}}); err != nil {
		t.Fatal(err)
	}
	if cmd := <-runtime.started; cmd.container != "sidecar" {
		t.Errorf("started in %q, want the named container", cmd.container)
	}

	// A new activation has no session until its containers exist, and none of
	// the earlier activation's execs.
	if _, _, err := s.admitActor(testActor, "", 0); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, "CreateExec while the actor starts", create(&ateworkerpb.CreateExecRequest{ActorUid: testActor.UID, ExecId: testExecID, Command: []string{"true"}}), codes.FailedPrecondition)
	_, err := client.WaitExec(t.Context(), &ateworkerpb.WaitExecRequest{ActorUid: testActor.UID, ExecId: testExecID})
	wantStatus(t, "WaitExec after the activation ended", err, codes.NotFound)
}

func TestWaitExecEndsWithTheActivation(t *testing.T) {
	s, client, runtime := execService(t)
	createExec(t, client, runtime, testExecID)
	out, err := client.ReadExecOutput(t.Context(), &ateworkerpb.ReadExecOutputRequest{ActorUid: testActor.UID, ExecId: testExecID})
	if err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() {
		_, err := client.WaitExec(t.Context(), &ateworkerpb.WaitExecRequest{ActorUid: testActor.UID, ExecId: testExecID})
		waited <- err
	}()
	if err := s.unhostActor(t.Context(), testActor.UID); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, "WaitExec", <-waited, codes.NotFound)
	_, err = out.Recv()
	wantStatus(t, "ReadExecOutput", err, codes.NotFound)
}

func TestWriteExecInputFrames(t *testing.T) {
	_, client, runtime := execService(t)
	createExec(t, client, runtime, testExecID)
	target := &ateworkerpb.WriteExecInputRequest{Target: &ateworkerpb.ExecInputTarget{ActorUid: testActor.UID, ExecId: testExecID}}
	for _, tc := range []struct {
		name   string
		frames []*ateworkerpb.WriteExecInputRequest
		want   codes.Code
	}{
		{"no frame", nil, codes.InvalidArgument},
		{"bytes before the target", []*ateworkerpb.WriteExecInputRequest{{Stdin: &ateworkerpb.ExecInputChunk{Data: []byte("x")}}}, codes.InvalidArgument},
		{"a second target", []*ateworkerpb.WriteExecInputRequest{target, target}, codes.InvalidArgument},
		{"a frame with neither bytes nor eof", []*ateworkerpb.WriteExecInputRequest{target, {Stdin: &ateworkerpb.ExecInputChunk{}}}, codes.InvalidArgument},
		{"a frame over 64 KiB", []*ateworkerpb.WriteExecInputRequest{target, {Stdin: &ateworkerpb.ExecInputChunk{Data: make([]byte, 64<<10+1)}}}, codes.InvalidArgument},
		{"an exec that is not here", []*ateworkerpb.WriteExecInputRequest{{Target: &ateworkerpb.ExecInputTarget{ActorUid: testActor.UID, ExecId: otherExecID}}}, codes.NotFound},
		{"a frame after stdin closed", []*ateworkerpb.WriteExecInputRequest{target, {Stdin: &ateworkerpb.ExecInputChunk{Eof: true}}, {Stdin: &ateworkerpb.ExecInputChunk{Data: []byte("x")}}}, codes.InvalidArgument},
		{"a write to closed stdin", []*ateworkerpb.WriteExecInputRequest{target, {Stdin: &ateworkerpb.ExecInputChunk{Data: []byte("x")}}}, codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in, err := client.WriteExecInput(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for _, frame := range tc.frames {
				// The server may have ended the stream on an earlier frame.
				if err := in.Send(frame); err != nil && err != io.EOF {
					t.Fatal(err)
				}
			}
			_, err = in.CloseAndRecv()
			wantStatus(t, "WriteExecInput", err, tc.want)
		})
	}
}

func TestSignalExec(t *testing.T) {
	_, client, runtime := execService(t)
	cmd := createExec(t, client, runtime, testExecID)
	signal := func(sig ateworkerpb.ExecSignal) error {
		_, err := client.SignalExec(t.Context(), &ateworkerpb.SignalExecRequest{ActorUid: testActor.UID, ExecId: testExecID, Signal: sig})
		return err
	}
	wantStatus(t, "SignalExec without a signal", signal(ateworkerpb.ExecSignal_EXEC_SIGNAL_UNSPECIFIED), codes.InvalidArgument)
	if err := signal(ateworkerpb.ExecSignal_EXEC_SIGNAL_KILL); err != nil {
		t.Fatal(err)
	}
	<-cmd.killed
	cmd.exit <- 137
	if _, err := client.WaitExec(t.Context(), &ateworkerpb.WaitExecRequest{ActorUid: testActor.UID, ExecId: testExecID}); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, "SignalExec of an exited command", signal(ateworkerpb.ExecSignal_EXEC_SIGNAL_KILL), codes.FailedPrecondition)
}
