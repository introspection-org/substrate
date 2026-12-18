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

package functionaltest

import (
	"context"
	"errors"
	"io"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
)

const (
	testExecID  = "eeeeeeee-0000-4000-8000-000000000001"
	otherExecID = "eeeeeeee-0000-4000-8000-000000000002"
)

// runningActorForExec returns the ref of a running actor on a new node. Its
// template takes no memory snapshots, so the actor may run commands.
func runningActorForExec(t *testing.T, h *harness.Harness) (*ateapi.ObjectRef, *harness.Node) {
	t.Helper()
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	node := h.Node("a")
	h.AddWorker(pool, node)
	tmpl := h.NewTemplate(as, pool, harness.WithPreferredFidelity(ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS))
	return harness.ActorRef(h.RunningActor(as, tmpl)), node
}

func createExec(t *testing.T, client ateapi.ExecServiceClient, actor *ateapi.ObjectRef, execID string) *ateapi.Exec {
	t.Helper()
	resp, err := client.CreateActorExec(t.Context(), &ateapi.CreateActorExecRequest{Actor: actor, ExecId: execID, Spec: &ateapi.ExecSpec{Command: []string{"cat"}}})
	if err != nil {
		t.Fatalf("CreateActorExec: %v", err)
	}
	return resp.GetExec()
}

// writeExecInput sends frames on one WriteActorExecInput stream and returns
// how the stream ended.
func writeExecInput(ctx context.Context, client ateapi.ExecServiceClient, frames ...*ateapi.WriteActorExecInputRequest) error {
	stream, err := client.WriteActorExecInput(ctx)
	if err != nil {
		return err
	}
	for _, frame := range frames {
		// The server may end the stream on an earlier frame; CloseAndRecv
		// says why.
		if err := stream.Send(frame); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
	}
	_, err = stream.CloseAndRecv()
	return err
}

func execInputTarget(actor *ateapi.ObjectRef, execID string) *ateapi.WriteActorExecInputRequest {
	return &ateapi.WriteActorExecInputRequest{Target: &ateapi.ActorExecInputTarget{Actor: actor, ExecId: execID}}
}

func execStdin(data string, eof bool) *ateapi.WriteActorExecInputRequest {
	return &ateapi.WriteActorExecInputRequest{Stdin: &ateapi.ActorExecInputChunk{Data: []byte(data), Eof: eof}}
}

// readExecOutput reads a ReadActorExecOutput stream to its end, and returns
// each output stream's bytes, how many of the two ended with eof, and the
// stream's error.
func readExecOutput(ctx context.Context, client ateapi.ExecServiceClient, req *ateapi.ReadActorExecOutputRequest) (stdout, stderr string, ended int, err error) {
	stream, err := client.ReadActorExecOutput(ctx, req)
	if err != nil {
		return "", "", 0, err
	}
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stdout, stderr, ended, nil
		}
		if err != nil {
			return stdout, stderr, ended, err
		}
		stdout += string(resp.GetStdout().GetData())
		stderr += string(resp.GetStderr().GetData())
		if resp.GetStdout().GetEof() {
			ended++
		}
		if resp.GetStderr().GetEof() {
			ended++
		}
	}
}

// execCalls makes each ExecService RPC for an exec of actor with a valid
// request, and returns its error.
func execCalls(ctx context.Context, client ateapi.ExecServiceClient, actor *ateapi.ObjectRef, execID string) map[string]func() error {
	return map[string]func() error{
		"CreateActorExec": func() error {
			_, err := client.CreateActorExec(ctx, &ateapi.CreateActorExecRequest{Actor: actor, ExecId: execID, Spec: &ateapi.ExecSpec{Command: []string{"cat"}}})
			return err
		},
		"ReadActorExecOutput": func() error {
			_, _, _, err := readExecOutput(ctx, client, &ateapi.ReadActorExecOutputRequest{Actor: actor, ExecId: execID})
			return err
		},
		"WriteActorExecInput": func() error {
			return writeExecInput(ctx, client, execInputTarget(actor, execID), execStdin("x", false))
		},
		"WaitActorExec": func() error {
			_, err := client.WaitActorExec(ctx, &ateapi.WaitActorExecRequest{Actor: actor, ExecId: execID})
			return err
		},
		"SignalActorExec": func() error {
			_, err := client.SignalActorExec(ctx, &ateapi.SignalActorExecRequest{Actor: actor, ExecId: execID, Signal: ateapi.ExecSignal_EXEC_SIGNAL_KILL})
			return err
		},
	}
}

// Starts a command in a running actor, in a named container with an
// environment variable. The response is the exec, RUNNING, with the ID the
// client chose and a create time. Writing bytes to its stdin in two frames,
// the second closing stdin, succeeds. Reading its output returns those bytes
// on stdout, and on stderr the container, command and environment the worker
// was handed, and both streams end. Reading again from an offset returns the
// rest of stdout only. Waiting returns the exec, EXITED, with exit code 0.
func TestCreateActorExec(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	actor, _ := runningActorForExec(t, h)

	spec := &ateapi.ExecSpec{Container: "main", Command: []string{"sh", "-c", "cat"}, Env: []*ateapi.EnvVar{{Name: "MODE", Value: "exec"}}}
	created, err := h.Exec.CreateActorExec(t.Context(), &ateapi.CreateActorExecRequest{Actor: actor, ExecId: testExecID, Spec: spec})
	if err != nil {
		t.Fatalf("CreateActorExec: %v", err)
	}
	exec := created.GetExec()
	if exec.GetExecId() != testExecID || exec.GetCreateTime() == nil || exec.GetStatus().GetState() != ateapi.ExecState_EXEC_STATE_RUNNING || exec.GetStatus().ExitCode != nil {
		t.Errorf("CreateActorExec = %v, want exec %s RUNNING with a create time and no exit code", exec, testExecID)
	}

	if err := writeExecInput(t.Context(), h.Exec, execInputTarget(actor, testExecID), execStdin("hel", false), execStdin("lo", true)); err != nil {
		t.Fatalf("WriteActorExecInput: %v", err)
	}

	stdout, stderr, ended, err := readExecOutput(t.Context(), h.Exec, &ateapi.ReadActorExecOutputRequest{Actor: actor, ExecId: testExecID})
	if err != nil {
		t.Fatalf("ReadActorExecOutput: %v", err)
	}
	wantStderr := harness.ExecStderr("main", []string{"sh", "-c", "cat"}, map[string]string{"MODE": "exec"})
	if stdout != "hello" || stderr != wantStderr || ended != 2 {
		t.Errorf("ReadActorExecOutput = stdout %q, stderr %q, %d streams ended; want %q, %q, both ended", stdout, stderr, ended, "hello", wantStderr)
	}

	stdoutOffset, stderrOffset := uint64(3), uint64(len(wantStderr))
	stdout, stderr, _, err = readExecOutput(t.Context(), h.Exec, &ateapi.ReadActorExecOutputRequest{Actor: actor, ExecId: testExecID, StdoutOffset: &stdoutOffset, StderrOffset: &stderrOffset})
	if err != nil || stdout != "lo" || stderr != "" {
		t.Errorf("ReadActorExecOutput from offsets = stdout %q, stderr %q, %v; want %q and nothing", stdout, stderr, err, "lo")
	}

	waited, err := h.Exec.WaitActorExec(t.Context(), &ateapi.WaitActorExecRequest{Actor: actor, ExecId: testExecID})
	if err != nil {
		t.Fatalf("WaitActorExec: %v", err)
	}
	if st := waited.GetExec().GetStatus(); waited.GetExec().GetExecId() != testExecID || st.GetState() != ateapi.ExecState_EXEC_STATE_EXITED || st.ExitCode == nil || st.GetExitCode() != 0 {
		t.Errorf("WaitActorExec = %v, want exec %s EXITED with exit code 0", waited.GetExec(), testExecID)
	}
}

// Killing a running command succeeds, and waiting for it then returns the
// exec, EXITED, with exit code 137. Killing it again fails with
// FAILED_PRECONDITION, and so does writing to its stdin.
func TestSignalActorExec(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	actor, _ := runningActorForExec(t, h)
	createExec(t, h.Exec, actor, testExecID)
	kill := func() error {
		_, err := h.Exec.SignalActorExec(t.Context(), &ateapi.SignalActorExecRequest{Actor: actor, ExecId: testExecID, Signal: ateapi.ExecSignal_EXEC_SIGNAL_KILL})
		return err
	}

	if err := kill(); err != nil {
		t.Fatalf("SignalActorExec: %v", err)
	}
	waited, err := h.Exec.WaitActorExec(t.Context(), &ateapi.WaitActorExecRequest{Actor: actor, ExecId: testExecID})
	if err != nil {
		t.Fatalf("WaitActorExec: %v", err)
	}
	if st := waited.GetExec().GetStatus(); st.GetState() != ateapi.ExecState_EXEC_STATE_EXITED || st.GetExitCode() != harness.ExecKilledExitCode {
		t.Errorf("WaitActorExec after a kill = %v, want EXITED with exit code %d", waited.GetExec(), harness.ExecKilledExitCode)
	}
	if err := kill(); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("SignalActorExec of an exited command = %v, want FailedPrecondition", err)
	}
	if err := writeExecInput(t.Context(), h.Exec, execInputTarget(actor, testExecID), execStdin("x", false)); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("WriteActorExecInput to an exited command = %v, want FailedPrecondition", err)
	}
}

// On a suspended actor, starting a command fails with FAILED_PRECONDITION,
// and every other ExecService RPC fails with NOT_FOUND. Every RPC fails with
// NOT_FOUND for an actor that does not exist.
func TestExec_ActorNotRunning(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	suspended := harness.ActorRef(h.SuspendedActor(as, h.NewTemplate(as, pool)))

	for name, call := range execCalls(t.Context(), h.Exec, suspended, testExecID) {
		want := codes.NotFound
		if name == "CreateActorExec" {
			want = codes.FailedPrecondition
		}
		if err := call(); status.Code(err) != want {
			t.Errorf("%s on a suspended actor = %v, want %v", name, err, want)
		}
	}
	missing := &ateapi.ObjectRef{Atespace: as, Name: "actor-missing"}
	for name, call := range execCalls(t.Context(), h.Exec, missing, testExecID) {
		if err := call(); status.Code(err) != codes.NotFound {
			t.Errorf("%s on a missing actor = %v, want NotFound", name, err)
		}
	}
}

// An actor whose template takes memory snapshots runs no commands: restoring
// a memory snapshot ends every command started in the actor. Starting a
// command in one fails with FAILED_PRECONDITION, whether the template names
// MEMORY or leaves the fidelity to its default. In an actor whose template
// keeps volumes only, it succeeds.
func TestCreateActorExec_MemorySnapshots(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	// A worker executes one actor, and the test runs three.
	for _, node := range []string{"a", "b", "c"} {
		h.AddWorker(pool, h.Node(node))
	}
	create := func(tmpl *ateapi.ActorTemplate) error {
		actor := harness.ActorRef(h.RunningActor(as, tmpl))
		_, err := h.Exec.CreateActorExec(t.Context(), &ateapi.CreateActorExecRequest{Actor: actor, ExecId: testExecID, Spec: &ateapi.ExecSpec{Command: []string{"cat"}}})
		return err
	}

	for name, tmpl := range map[string]*ateapi.ActorTemplate{
		"the default fidelity": h.NewTemplate(as, pool),
		"MEMORY":               h.NewTemplate(as, pool, harness.WithPreferredFidelity(ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY)),
	} {
		if err := create(tmpl); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("CreateActorExec in an actor of a template with %s = %v, want FailedPrecondition", name, err)
		}
	}
	if err := create(h.NewTemplate(as, pool, harness.WithPreferredFidelity(ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES))); err != nil {
		t.Errorf("CreateActorExec in an actor of a template with VOLUMES: %v", err)
	}
}

// A command does not outlive the actor's activation. After the actor is
// suspended and resumed, waiting for a command started before the suspend
// fails with NOT_FOUND, and so does reading its output, writing its input and
// killing it. Starting a command with the same ID then succeeds.
func TestExec_EndsWithTheActivation(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	actor, _ := runningActorForExec(t, h)
	createExec(t, h.Exec, actor, testExecID)

	if _, err := h.Control.SuspendActor(t.Context(), &ateapi.SuspendActorRequest{Actor: actor}); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	if _, err := h.ResumeActorWithRetries(t.Context(), &ateapi.ResumeActorRequest{Actor: actor}); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}

	for name, call := range execCalls(t.Context(), h.Exec, actor, testExecID) {
		if name == "CreateActorExec" {
			continue
		}
		if err := call(); status.Code(err) != codes.NotFound {
			t.Errorf("%s of a command from before the suspend = %v, want NotFound", name, err)
		}
	}
	createExec(t, h.Exec, actor, testExecID)
}

// The worker's refusals reach the client with their codes. Starting a command
// with an ID the actor already has fails with ALREADY_EXISTS. When the worker
// has no room for another exec, starting one fails with RESOURCE_EXHAUSTED.
// When the atelet is unreachable, it fails with UNAVAILABLE. Every RPC on an
// exec the actor does not have fails with NOT_FOUND. When the sandbox itself
// fails, starting a command fails with INTERNAL.
func TestExec_WorkerRefusals(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	actor, node := runningActorForExec(t, h)
	createExec(t, h.Exec, actor, testExecID)
	create := func(execID string) error {
		_, err := h.Exec.CreateActorExec(t.Context(), &ateapi.CreateActorExecRequest{Actor: actor, ExecId: execID, Spec: &ateapi.ExecSpec{Command: []string{"cat"}}})
		return err
	}

	if err := create(testExecID); status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreateActorExec with a used ID = %v, want AlreadyExists", err)
	}
	for _, fault := range []*status.Status{
		status.New(codes.ResourceExhausted, "harness: the actor has 128 execs"),
		harness.ErrUnavailable,
		harness.ErrSandboxFailed,
	} {
		node.Atelet.On(harness.AteletCreateExec).FailNext(fault)
		if err := create(otherExecID); status.Code(err) != fault.Code() {
			t.Errorf("CreateActorExec when atelet answers %v = %v, want %v", fault.Code(), err, fault.Code())
		}
	}
	for name, call := range execCalls(t.Context(), h.Exec, actor, otherExecID) {
		if name == "CreateActorExec" {
			continue
		}
		if err := call(); status.Code(err) != codes.NotFound {
			t.Errorf("%s of an exec the actor does not have = %v, want NotFound", name, err)
		}
	}
}

// Every ExecService RPC needs the ActorExec preview gate, which ate-api has
// enabled, and the preview header: a client that does not send the header
// gets FAILED_PRECONDITION naming the gate.
func TestExec_NeedsPreviewOptIn(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	actor, _ := runningActorForExec(t, h)

	for name, call := range execCalls(t.Context(), h.ExecWithoutPreview(), actor, testExecID) {
		if err := call(); !preview.IsGateDisabledError(err, preview.GateActorExec) {
			t.Errorf("%s without the preview header = %v, want FailedPrecondition naming the %s gate", name, err, preview.GateActorExec)
		}
	}
}

// Every ExecService RPC needs the editor role in the actor's atespace. A
// client holding no role, and one holding viewer, get PERMISSION_DENIED from
// each; once bound to editor, each RPC is allowed.
func TestExec_NeedsEditor(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	actor, _ := runningActorForExec(t, h)
	as := &ateapi.ObjectRef{Name: actor.GetAtespace()}
	alice := h.ExecAs("alice")
	// Killing the command first makes every later call's outcome final:
	// creating it again fails with ALREADY_EXISTS, and writing to it with
	// FAILED_PRECONDITION.
	createExec(t, h.Exec, actor, testExecID)
	if _, err := h.Exec.SignalActorExec(t.Context(), &ateapi.SignalActorExecRequest{Actor: actor, ExecId: testExecID, Signal: ateapi.ExecSignal_EXEC_SIGNAL_KILL}); err != nil {
		t.Fatalf("SignalActorExec: %v", err)
	}
	allowed := map[string]codes.Code{
		"CreateActorExec":     codes.AlreadyExists,
		"ReadActorExecOutput": codes.OK,
		"WriteActorExecInput": codes.FailedPrecondition,
		"WaitActorExec":       codes.OK,
		"SignalActorExec":     codes.FailedPrecondition,
	}

	calls := execCalls(t.Context(), alice, actor, testExecID)
	for name, call := range calls {
		if err := call(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("%s holding no role = %v, want PermissionDenied", name, err)
		}
	}
	setAtespaceBinding(t, h, as, "viewer", harness.Member("alice"))
	for name, call := range calls {
		if err := call(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("%s holding viewer = %v, want PermissionDenied", name, err)
		}
	}
	setAtespaceBinding(t, h, as, "editor", harness.Member("alice"))
	for name, call := range calls {
		eventuallyAllowed(t, h, name+" holding editor", allowed[name], call)
	}
}

// A request the API refuses is INVALID_ARGUMENT: a command with no argv, an
// exec ID that is not a UUID, a signal that is not set, input whose first
// frame carries bytes, input that names the exec twice, and a frame of input
// with neither bytes nor eof.
func TestExec_InvalidRequests(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	actor, _ := runningActorForExec(t, h)
	createExec(t, h.Exec, actor, testExecID)
	ctx := t.Context()

	_, err := h.Exec.CreateActorExec(ctx, &ateapi.CreateActorExecRequest{Actor: actor, ExecId: otherExecID, Spec: &ateapi.ExecSpec{}})
	wantInvalidArgument(t, "CreateActorExec with no command", err)
	_, err = h.Exec.CreateActorExec(ctx, &ateapi.CreateActorExecRequest{Actor: actor, ExecId: "exec-1", Spec: &ateapi.ExecSpec{Command: []string{"cat"}}})
	wantInvalidArgument(t, "CreateActorExec with an ID that is not a UUID", err)
	_, err = h.Exec.SignalActorExec(ctx, &ateapi.SignalActorExecRequest{Actor: actor, ExecId: testExecID})
	wantInvalidArgument(t, "SignalActorExec with no signal", err)
	_, _, _, err = readExecOutput(ctx, h.Exec, &ateapi.ReadActorExecOutputRequest{Actor: actor, ExecId: "exec-1"})
	wantInvalidArgument(t, "ReadActorExecOutput with an ID that is not a UUID", err)
	wantInvalidArgument(t, "WriteActorExecInput that starts with bytes", writeExecInput(ctx, h.Exec, execStdin("x", false)))
	wantInvalidArgument(t, "WriteActorExecInput that names the exec twice", writeExecInput(ctx, h.Exec, execInputTarget(actor, testExecID), execInputTarget(actor, testExecID)))
	wantInvalidArgument(t, "WriteActorExecInput with an empty frame", writeExecInput(ctx, h.Exec, execInputTarget(actor, testExecID), execStdin("", false)))
}

func wantInvalidArgument(t *testing.T, what string, err error) {
	t.Helper()
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("%s = %v, want InvalidArgument", what, err)
	}
}
