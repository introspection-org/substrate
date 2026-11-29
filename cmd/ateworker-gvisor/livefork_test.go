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
	"os/exec"
	"testing"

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
