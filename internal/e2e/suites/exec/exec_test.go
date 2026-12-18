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

package exec

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
)

// probeBinary is the probe in its image. Run as "exec-echo <code>" it reports
// where it runs on stderr, copies stdin to stdout, and exits with the code.
const probeBinary = "/ko-app/probe"

// execTimeout bounds each wait for a command in these tests.
const execTimeout = 2 * time.Minute

func createAndResumeActor(t *testing.T, ctx context.Context, clients *e2e.Clients, atespace, template, name string) *ateapi.ObjectRef {
	t.Helper()
	ref := &ateapi.ObjectRef{Atespace: atespace, Name: name}
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: atespace, Name: template},
	}}); err != nil {
		t.Fatalf("CreateActor %q: %v", name, err)
	}
	t.Cleanup(func() {
		// DeleteActor requires the actor to be suspended.
		_, _ = clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref})
		_, _ = clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref})
	})
	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
		t.Fatalf("ResumeActor %q: %v", name, err)
	}
	return ref
}

// output reads a command's output to the end of both streams.
func output(ctx context.Context, client ateapi.ExecServiceClient, actor *ateapi.ObjectRef, execID string) (stdout, stderr string, err error) {
	stream, err := client.ReadActorExecOutput(ctx, &ateapi.ReadActorExecOutputRequest{Actor: actor, ExecId: execID})
	if err != nil {
		return "", "", err
	}
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stdout, stderr, nil
		}
		if err != nil {
			return stdout, stderr, err
		}
		stdout += string(resp.GetStdout().GetData())
		stderr += string(resp.GetStderr().GetData())
	}
}

// TestActorExec runs commands in a running actor through ExecService, against
// the worker's real sandbox runtime. A command gets the container's user and
// working directory, the request's environment variable, and the actor's own
// files; what the client writes reaches its stdin, what it writes comes back
// by stream, and its exit code is the one it exited with. A killed command
// exits with 137. A command does not outlive a suspend.
//
// Only gVisor workers serve execs: on microVM every call is UNIMPLEMENTED.
func TestActorExec(t *testing.T) {
	e2e.RequirePreview(t, preview.GateActorExec)
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*execTimeout)
	defer cancel()
	clients := e2e.GetClients()
	execs := clients.SubstrateAPI.Exec
	// An actor that takes memory snapshots runs no commands, so the probe's
	// template keeps the root filesystem only.
	atespace, template := e2e.DeployProbe(t, "exec", e2e.WithProbeFidelity(ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS))
	actorName := "exec-actor"
	actor := createAndResumeActor(t, ctx, clients, atespace, template.GetMetadata().GetName(), actorName)

	create := func(execID string, command ...string) error {
		_, err := execs.CreateActorExec(ctx, &ateapi.CreateActorExecRequest{Actor: actor, ExecId: execID, Spec: &ateapi.ExecSpec{
			Command: command,
			Env:     []*ateapi.EnvVar{{Name: "PROBE_EXEC", Value: "from the request"}},
		}})
		return err
	}

	if e2e.IsMicroVM() {
		if err := create(uuid.NewString(), probeBinary, "exec-echo", "0"); status.Code(err) != codes.Unimplemented {
			t.Fatalf("CreateActorExec on a microVM actor = %v, want Unimplemented", err)
		}
		return
	}

	t.Run("input, output and exit code", func(t *testing.T) {
		execID := uuid.NewString()
		if err := create(execID, probeBinary, "exec-echo", "3"); err != nil {
			t.Fatalf("CreateActorExec: %v", err)
		}
		if err := create(execID, probeBinary, "exec-echo", "3"); status.Code(err) != codes.AlreadyExists {
			t.Errorf("CreateActorExec with a used ID = %v, want AlreadyExists", err)
		}

		input, err := execs.WriteActorExecInput(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, frame := range []*ateapi.WriteActorExecInputRequest{
			{Target: &ateapi.ActorExecInputTarget{Actor: actor, ExecId: execID}},
			{Stdin: &ateapi.ActorExecInputChunk{Data: []byte("hel")}},
			{Stdin: &ateapi.ActorExecInputChunk{Data: []byte("lo"), Eof: true}},
		} {
			if err := input.Send(frame); err != nil {
				t.Fatalf("WriteActorExecInput: %v", err)
			}
		}
		if _, err := input.CloseAndRecv(); err != nil {
			t.Fatalf("WriteActorExecInput: %v", err)
		}

		stdout, stderr, err := output(ctx, execs, actor, execID)
		if err != nil {
			t.Fatalf("ReadActorExecOutput: %v", err)
		}
		if stdout != "hello" {
			t.Errorf("stdout = %q, want the bytes written to stdin, %q", stdout, "hello")
		}
		// The probe template sets no user or working directory, so the
		// command runs as the container does: as root, in /.
		if want := fmt.Sprintf("cwd=/ uid=0 PROBE_EXEC=from the request actor=%s", actorName); stderr != want {
			t.Errorf("stderr = %q, want %q", stderr, want)
		}

		waited, err := execs.WaitActorExec(ctx, &ateapi.WaitActorExecRequest{Actor: actor, ExecId: execID})
		if err != nil {
			t.Fatalf("WaitActorExec: %v", err)
		}
		if st := waited.GetExec().GetStatus(); st.GetState() != ateapi.ExecState_EXEC_STATE_EXITED || st.GetExitCode() != 3 {
			t.Errorf("WaitActorExec = %v, want EXITED with exit code 3", waited.GetExec())
		}
	})

	t.Run("kill", func(t *testing.T) {
		execID := uuid.NewString()
		// The command waits for stdin, which nothing closes.
		if err := create(execID, probeBinary, "exec-echo", "0"); err != nil {
			t.Fatalf("CreateActorExec: %v", err)
		}
		if _, err := execs.SignalActorExec(ctx, &ateapi.SignalActorExecRequest{Actor: actor, ExecId: execID, Signal: ateapi.ExecSignal_EXEC_SIGNAL_KILL}); err != nil {
			t.Fatalf("SignalActorExec: %v", err)
		}
		waited, err := execs.WaitActorExec(ctx, &ateapi.WaitActorExecRequest{Actor: actor, ExecId: execID})
		if err != nil {
			t.Fatalf("WaitActorExec: %v", err)
		}
		if st := waited.GetExec().GetStatus(); st.GetState() != ateapi.ExecState_EXEC_STATE_EXITED || st.GetExitCode() != 137 {
			t.Errorf("WaitActorExec after a kill = %v, want EXITED with exit code 137", waited.GetExec())
		}
	})

	t.Run("a suspend ends the command", func(t *testing.T) {
		execID := uuid.NewString()
		if err := create(execID, probeBinary, "exec-echo", "0"); err != nil {
			t.Fatalf("CreateActorExec: %v", err)
		}
		if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: actor}); err != nil {
			t.Fatalf("SuspendActor: %v", err)
		}
		if err := create(uuid.NewString(), probeBinary, "exec-echo", "0"); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("CreateActorExec on a suspended actor = %v, want FailedPrecondition", err)
		}
		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actor}); err != nil {
			t.Fatalf("ResumeActor: %v", err)
		}
		if _, err := execs.WaitActorExec(ctx, &ateapi.WaitActorExecRequest{Actor: actor, ExecId: execID}); status.Code(err) != codes.NotFound {
			t.Errorf("WaitActorExec of a command from before the suspend = %v, want NotFound", err)
		}
	})
}
