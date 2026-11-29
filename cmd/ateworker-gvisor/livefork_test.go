//go:build linux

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
	"fmt"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

func TestCheckLiveFork(t *testing.T) {
	tests := []struct {
		name     string
		gates    []string
		liveFork bool
		wantErr  bool
	}{
		{name: "gate off, not asked for"},
		{name: "gate off, asked for", liveFork: true, wantErr: true},
		{name: "gate on, asked for", gates: []string{string(preview.GateLiveFork)}, liveFork: true},
		{name: "gate on, not asked for", gates: []string{string(preview.GateLiveFork)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			preview.InitForTest(t, tt.gates...)
			if err := checkLiveFork(tt.liveFork); (err != nil) != tt.wantErr {
				t.Errorf("checkLiveFork(%v) = %v, want error %v", tt.liveFork, err, tt.wantErr)
			}
		})
	}
}

// A forkable Sentry booted outside the actor's network namespace would dial
// out around the actor's egress path, so there is no fallback to cmd.Run.
func TestRunBootNeedsANamespaceForLiveFork(t *testing.T) {
	r := &runsc{liveFork: true}
	if err := r.runBoot(context.Background(), exec.Command("true")); err == nil {
		t.Error("runBoot() with liveFork and no namespace = nil, want an error")
	}

	started := false
	r.startInSandboxNetNS = func(_ context.Context, cmd *exec.Cmd) error {
		started = true
		return cmd.Start()
	}
	if err := r.runBoot(context.Background(), exec.Command("true")); err != nil {
		t.Errorf("runBoot() = %v, want nil", err)
	}
	if !started {
		t.Error("runBoot() with liveFork did not start the command in the namespace")
	}
}

func TestNewLiveForkSandboxNeedsAContainer(t *testing.T) {
	if _, err := newLiveForkSandbox(&runsc{}, nil, nil); err == nil {
		t.Error("newLiveForkSandbox() with no containers = nil error, want one")
	}
	l, err := newLiveForkSandbox(&runsc{}, nil, []*ateworkerpb.Container{{Name: "app"}, {Name: "sidecar"}})
	if err != nil {
		t.Fatalf("newLiveForkSandbox() = %v", err)
	}
	if l.container != "app" {
		t.Errorf("forwarders name container %q, want the first, app", l.container)
	}
}

// The refusals come before runsc is run, so a sandbox with no runsc shows them.
func TestForkRefusals(t *testing.T) {
	const limit = 1 << 30
	newSandbox := func(branches int) *liveForkSandbox {
		l, err := newLiveForkSandbox(&runsc{path: "/nonexistent/runsc", actorDirs: testActorDirs, flags: mustFlagStore(t)}, nil, []*ateworkerpb.Container{{Name: "app"}})
		if err != nil {
			t.Fatalf("newLiveForkSandbox() = %v", err)
		}
		for i := range branches {
			l.branches[fmt.Sprintf("b%d", i)] = &liveBranch{ttl: time.Hour, idle: time.NewTimer(time.Hour), lifetime: time.NewTimer(time.Hour)}
		}
		t.Cleanup(l.stop)
		return l
	}
	tests := []struct {
		name     string
		branches int
		branch   string
		source   string
		current  int64
		limit    int64
		want     codes.Code
	}{
		{name: "a source that does not exist", branch: "new", source: "missing", want: codes.NotFound},
		// Passes the checks and fails only at the missing runsc.
		{name: "a source that exists", branches: 1, branch: "new", source: "b0", want: codes.Internal},
		{name: "the main branch", branch: mainBranch, want: codes.InvalidArgument},
		{name: "a branch that exists", branches: 1, branch: "b0", want: codes.AlreadyExists},
		{name: "one branch too many", branches: maxBranches, branch: "new", want: codes.ResourceExhausted},
		{name: "above half the memory limit", branch: "new", current: limit/2 + 1, limit: limit, want: codes.ResourceExhausted},
		// Passes the checks and fails only at the missing runsc.
		{name: "at half the memory limit", branch: "new", current: limit / 2, limit: limit, want: codes.Internal},
		{name: "no memory limit", branch: "new", current: limit, want: codes.Internal},
		{name: "the last branch allowed", branches: maxBranches - 1, branch: "new", want: codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newSandbox(tt.branches)
			err := l.fork(context.Background(), tt.branch, tt.source, time.Minute, tt.current, tt.limit)
			if got := apierror.Code(err); got != tt.want {
				t.Errorf("fork() = %v (%v), want code %v", err, got, tt.want)
			}
			if _, ok := l.branches["new"]; ok {
				t.Error("fork() recorded a branch it did not make")
			}
		})
	}
}

func TestDestroyUnknownBranch(t *testing.T) {
	l, err := newLiveForkSandbox(&runsc{}, nil, []*ateworkerpb.Container{{Name: "app"}})
	if err != nil {
		t.Fatalf("newLiveForkSandbox() = %v", err)
	}
	if got := apierror.Code(l.destroy(context.Background(), "missing")); got != codes.NotFound {
		t.Errorf("destroy() of an unknown branch = %v, want NotFound", got)
	}
}

func TestBranchArgs(t *testing.T) {
	r := &runsc{path: "/usr/bin/runsc", actorUID: "test-actor-123", actorDirs: testActorDirs, flags: mustFlagStore(t), liveFork: true}
	got := r.branchArgs("fork", "b0")
	want := append([]string{"-global1", "-global2"}, liveForkFlags...)
	want = append(want, "-root", "/node/actors/test-actor-123/runsc-state", "timetravel", ocispec.SandboxID, "fork", "b0")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("branchArgs() = %v, want %v", got, want)
	}
}

func TestForkArgs(t *testing.T) {
	r := &runsc{path: "/usr/bin/runsc", actorUID: "test-actor-123", actorDirs: testActorDirs, flags: mustFlagStore(t), liveFork: true}
	got := r.forkArgs("b0", "b1")
	want := append([]string{"-global1", "-global2"}, liveForkFlags...)
	want = append(want, "-root", "/node/actors/test-actor-123/runsc-state", "timetravel", "-source", "b0", ocispec.SandboxID, "fork", "b1")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("forkArgs() = %v, want %v", got, want)
	}
}

func TestBranchTTL(t *testing.T) {
	tests := []struct {
		seconds int64
		want    time.Duration
		code    codes.Code
	}{
		{seconds: 0, want: defaultBranchTTL},
		{seconds: 1, want: time.Second},
		{seconds: 3600, want: time.Hour},
		{seconds: 3601, code: codes.InvalidArgument},
		{seconds: -1, code: codes.InvalidArgument},
	}
	for _, tt := range tests {
		got, err := branchTTL(tt.seconds, defaultBranchTTL)
		if apierror.Code(err) != tt.code || got != tt.want {
			t.Errorf("branchTTL(%d) = %v, %v; want %v and code %v", tt.seconds, got, err, tt.want, tt.code)
		}
	}
}

// A use of a branch, or an extend, starts its TTL anew; an extend can change it.
func TestExtendBranch(t *testing.T) {
	l, err := newLiveForkSandbox(&runsc{}, nil, []*ateworkerpb.Container{{Name: "app"}})
	if err != nil {
		t.Fatalf("newLiveForkSandbox() = %v", err)
	}
	t.Cleanup(l.stop)
	b := &liveBranch{ttl: time.Hour, idle: time.NewTimer(time.Hour), lifetime: time.NewTimer(time.Hour)}
	l.branches["b0"] = b
	if err := l.extend("b0", 0); err != nil || b.ttl != time.Hour {
		t.Errorf("extend(0) = %v with TTL %v, want the TTL kept", err, b.ttl)
	}
	if err := l.extend("b0", time.Minute); err != nil || b.ttl != time.Minute {
		t.Errorf("extend(1m) = %v with TTL %v, want one minute", err, b.ttl)
	}
	if got := apierror.Code(l.extend("missing", time.Minute)); got != codes.NotFound {
		t.Errorf("extend() of an unknown branch = %v, want NotFound", got)
	}
}

// A sandbox the runtime can fork keeps its rootfs writes in memory, so its
// snapshot has no rootfs bundle to restore or wait for.
func TestLiveForkRestoresWithoutRootfsBundle(t *testing.T) {
	memory := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	args, err := fsRestoreArgs(t.TempDir(), memory, true)
	if err != nil || len(args) != 0 {
		t.Errorf("fsRestoreArgs(liveFork) = %v, %v, want no arguments and no error", args, err)
	}
	containers := []*ateworkerpb.Container{{Name: "app"}}
	if got := fsRestoreContainers(memory, containers, true); len(got) != 0 {
		t.Errorf("fsRestoreContainers(liveFork) = %v, want none", got)
	}
}
