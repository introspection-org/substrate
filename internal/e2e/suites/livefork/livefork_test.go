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

// Package livefork covers forking a running actor: a branch starts with the
// actor's state, the two diverge, a branch can be forked in turn, a branch ends
// when it is discarded, and an actor that has branches is not suspended. It needs a gVisor runtime that can fork, which no
// install ships, so it skips unless the lane staged one (see
// hack/stage-livefork-runtime-kind.sh) and named it in E2E_LIVEFORK_GVISOR_URL
// and E2E_LIVEFORK_GVISOR_SHA256. E2E_REQUIRE_LIVEFORK=true turns that skip
// into a failure.
package livefork

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/atunnel/ingress"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// sandboxConfigName is the SandboxConfig probe-livefork.yaml.tmpl names.
	sandboxConfigName = "e2e-livefork"
	templateName      = "probe-livefork"
	statePath         = "/livefork-state"

	runtimeURLEnv    = "E2E_LIVEFORK_GVISOR_URL"
	runtimeSHA256Env = "E2E_LIVEFORK_GVISOR_SHA256"
	requiredEnv      = "E2E_REQUIRE_LIVEFORK"
)

func TestForkActor(t *testing.T) {
	e2e.RequirePreview(t, preview.GateLiveFork)
	if e2e.IsMicroVM() {
		t.Skip("live fork is gVisor only")
	}
	if e2e.IsAgentGateway() {
		t.Skip("only the envoy router routes a request to a branch")
	}
	url, sum := os.Getenv(runtimeURLEnv), os.Getenv(runtimeSHA256Env)
	if url == "" || sum == "" {
		if os.Getenv(requiredEnv) == "true" {
			t.Fatalf("%s=true but %s and %s do not name a runtime", requiredEnv, runtimeURLEnv, runtimeSHA256Env)
		}
		t.Skipf("no fork-capable gVisor runtime staged (%s, %s)", runtimeURLEnv, runtimeSHA256Env)
	}
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	clients := e2e.GetClients()

	liveFork := true
	if _, err := clients.SubstrateK8s.AteV1().SandboxConfigs().Create(ctx, &atev1.SandboxConfig{
		ObjectMeta: metav1.ObjectMeta{Name: sandboxConfigName},
		Spec: atev1.SandboxConfigSpec{
			SandboxClass:   atev1.SandboxClassGvisor,
			DefaultVersion: "v1",
			Versions: []atev1.SandboxVersionConfig{{
				Name:     "v1",
				LiveFork: &liveFork,
				Assets: map[string]map[string]atev1.AssetFile{
					runtime.GOARCH: {"gvisor": {URL: url, SHA256: sum}},
				},
			}},
		},
	}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("failed to create SandboxConfig %s: %v", sandboxConfigName, err)
	}
	// Registered before the fixture so it runs after the pool using it is gone.
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := clients.SubstrateK8s.AteV1().SandboxConfigs().Delete(cctx, sandboxConfigName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("failed to delete SandboxConfig %s: %v", sandboxConfigName, err)
		}
	})

	atespace, _ := e2e.DeploySubstrateFixture(t, ctx, clients, e2e.SubstrateFixtureManifests{
		Pool:     "internal/e2e/fixtures/probe/probe-livefork.yaml.tmpl",
		Template: "internal/e2e/fixtures/probe/probe-livefork-template.yaml.tmpl",
	}, "livefork", nil, e2e.WithGoldenSnapshotDisabled())
	// Registered after the fixture, so it runs while the workers still exist.
	t.Cleanup(func() {
		if t.Failed() {
			logWorkers(t, clients, atespace)
			logRouter(t, clients, atespace)
		}
	})

	actor := &ateapi.ObjectRef{Atespace: atespace, Name: "forked"}
	ref := resources.ActorRef{Atespace: atespace, Name: actor.GetName()}
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: actor.GetName()},
		ActorTemplate: &ateapi.ObjectRef{Atespace: atespace, Name: templateName},
	}}); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		// A failed test can leave branches, which refuse the suspend.
		for _, name := range []string{"one", "base", "leaf", "two"} {
			_, _ = clients.SubstrateAPI.DiscardActorBranch(cctx, &ateapi.DiscardActorBranchRequest{Actor: actor, Branch: name})
		}
		_, _ = clients.SubstrateAPI.SuspendActor(cctx, &ateapi.SuspendActorRequest{Actor: actor})
		_, _ = clients.SubstrateAPI.DeleteActor(cctx, &ateapi.DeleteActorRequest{Actor: actor})
	})
	resume := func() {
		t.Helper()
		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actor}); err != nil {
			t.Fatalf("ResumeActor: %v", err)
		}
	}
	resume()

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	// 1. A branch starts with the actor's state.
	write(t, ctx, rc, ref, "", "parent")
	fork(t, ctx, clients, actor, "one")
	if got := read(t, ctx, rc, ref, "one"); got != "parent" {
		t.Fatalf("branch one read %q, want the state its actor had when forked, %q", got, "parent")
	}

	// 2. The two diverge: neither sees the other's later writes.
	write(t, ctx, rc, ref, "one", "branch")
	write(t, ctx, rc, ref, "", "parent-later")
	if got := read(t, ctx, rc, ref, "one"); got != "branch" {
		t.Errorf("branch one read %q, want its own write %q", got, "branch")
	}
	if got := read(t, ctx, rc, ref, ""); got != "parent-later" {
		t.Errorf("the actor read %q, want its own write %q", got, "parent-later")
	}

	// 3. A name is taken while its branch lives.
	if _, err := clients.SubstrateAPI.ForkActor(ctx, &ateapi.ForkActorRequest{Actor: actor, Branch: "one"}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("forking a second branch named one: got %v, want AlreadyExists", err)
	}

	// 4. A deleted branch stops answering, and the actor carries on.
	if _, err := clients.SubstrateAPI.DiscardActorBranch(ctx, &ateapi.DiscardActorBranchRequest{Actor: actor, Branch: "one"}); err != nil {
		t.Fatalf("DiscardActorBranch one: %v", err)
	}
	if ok, what := answers(t, ctx, rc, ref, "one"); ok {
		t.Errorf("deleted branch one still answers: %s", what)
	}
	if got := read(t, ctx, rc, ref, ""); got != "parent-later" {
		t.Errorf("after deleting branch one the actor read %q, want %q", got, "parent-later")
	}

	// 5. A branch can be forked in turn, and outlives the branch it came from.
	fork(t, ctx, clients, actor, "base")
	write(t, ctx, rc, ref, "base", "base")
	if _, err := clients.SubstrateAPI.ForkActor(ctx, &ateapi.ForkActorRequest{Actor: actor, Branch: "leaf", SourceBranch: "base"}); err != nil {
		t.Fatalf("ForkActor leaf from base: %v", err)
	}
	if got := read(t, ctx, rc, ref, "leaf"); got != "base" {
		t.Errorf("branch leaf read %q, want the state of the branch it was forked from, %q", got, "base")
	}
	if _, err := clients.SubstrateAPI.DiscardActorBranch(ctx, &ateapi.DiscardActorBranchRequest{Actor: actor, Branch: "base"}); err != nil {
		t.Fatalf("DiscardActorBranch base: %v", err)
	}
	if got := read(t, ctx, rc, ref, "leaf"); got != "base" {
		t.Errorf("after discarding base, branch leaf read %q, want %q", got, "base")
	}
	if _, err := clients.SubstrateAPI.ForkActor(ctx, &ateapi.ForkActorRequest{Actor: actor, Branch: "orphan", SourceBranch: "base"}); status.Code(err) != codes.NotFound {
		t.Errorf("forking the discarded branch base: got %v, want NotFound", err)
	}

	// 6. An actor with branches is not suspended: a suspend keeps the actor's
	// work, and would end theirs. That holds for a branch of a branch too.
	// Discarding them is the caller's decision, and then the suspend goes
	// through and the actor's own state survives it.
	fork(t, ctx, clients, actor, "two")
	write(t, ctx, rc, ref, "two", "two")
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: actor}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("SuspendActor with branches leaf and two: got %v, want FailedPrecondition", err)
	}
	if got := read(t, ctx, rc, ref, "two"); got != "two" {
		t.Errorf("after the refused suspend, branch two read %q, want %q", got, "two")
	}
	if got := read(t, ctx, rc, ref, "leaf"); got != "base" {
		t.Errorf("after the refused suspend, branch leaf read %q, want %q", got, "base")
	}
	if _, err := clients.SubstrateAPI.DiscardActorBranch(ctx, &ateapi.DiscardActorBranchRequest{Actor: actor, Branch: "two"}); err != nil {
		t.Fatalf("DiscardActorBranch two: %v", err)
	}
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: actor}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("SuspendActor with branch leaf, forked from a branch: got %v, want FailedPrecondition", err)
	}
	if _, err := clients.SubstrateAPI.DiscardActorBranch(ctx, &ateapi.DiscardActorBranchRequest{Actor: actor, Branch: "leaf"}); err != nil {
		t.Fatalf("DiscardActorBranch leaf: %v", err)
	}
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: actor}); err != nil {
		t.Fatalf("SuspendActor with no branches: %v", err)
	}
	resume()
	if got := read(t, ctx, rc, ref, ""); got != "parent-later" {
		t.Errorf("after suspend and resume the actor read %q, want %q", got, "parent-later")
	}
	if ok, what := answers(t, ctx, rc, ref, "two"); ok {
		t.Errorf("branch two answers after it was discarded and its actor suspended: %s", what)
	}
}

// logWorkers logs what the workers in namespace said that was not routine:
// the runtime reports why it refused a sandbox there and nowhere else.
func logWorkers(t *testing.T, clients *e2e.Clients, namespace string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pods, err := clients.K8s.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Logf("listing pods in %s: %v", namespace, err)
		return
	}
	for _, pod := range pods.Items {
		raw, err := clients.K8s.CoreV1().Pods(namespace).GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
		if err != nil {
			t.Logf("reading logs of pod %s: %v", pod.Name, err)
			continue
		}
		var kept []string
		for _, line := range strings.Split(string(raw), "\n") {
			if line == "" || strings.Contains(line, `"level":"INFO"`) || strings.Contains(line, `"message":"I1`) || strings.HasPrefix(line, "I1") || strings.Contains(line, `"level":"info"`) {
				continue
			}
			kept = append(kept, line)
		}
		if len(kept) > 150 {
			kept = kept[len(kept)-150:]
		}
		t.Logf("pod %s, %d lines:\n%s", pod.Name, len(kept), strings.Join(kept, "\n"))
	}
}

// logRouter logs what the ingress router said about atespace.
func logRouter(t *testing.T, clients *e2e.Clients, atespace string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const namespace = "ate-system"
	pods, err := clients.K8s.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Logf("listing pods in %s: %v", namespace, err)
		return
	}
	for _, pod := range pods.Items {
		if !strings.HasPrefix(pod.Name, "atenet-router") {
			continue
		}
		for _, c := range pod.Spec.Containers {
			raw, err := clients.K8s.CoreV1().Pods(namespace).GetLogs(pod.Name, &corev1.PodLogOptions{Container: c.Name}).DoRaw(ctx)
			if err != nil {
				t.Logf("reading logs of %s/%s: %v", pod.Name, c.Name, err)
				continue
			}
			var kept []string
			for _, line := range strings.Split(string(raw), "\n") {
				if strings.Contains(line, atespace) {
					kept = append(kept, line)
				}
			}
			if len(kept) > 80 {
				kept = kept[len(kept)-80:]
			}
			t.Logf("router %s/%s, %d lines:\n%s", pod.Name, c.Name, len(kept), strings.Join(kept, "\n"))
		}
	}
}

func fork(t *testing.T, ctx context.Context, clients *e2e.Clients, actor *ateapi.ObjectRef, branch string) {
	t.Helper()
	if _, err := clients.SubstrateAPI.ForkActor(ctx, &ateapi.ForkActorRequest{Actor: actor, Branch: branch}); err != nil {
		t.Fatalf("ForkActor %s: %v", branch, err)
	}
}

// get issues GET path to branch of the actor, or to the actor itself when
// branch is empty. The caller must close the body.
func get(t *testing.T, ctx context.Context, rc *e2e.RouterClient, ref resources.ActorRef, branch, path string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rc.BaseURL()+path, nil)
	if err != nil {
		t.Fatalf("building request: %v", err)
	}
	req.Header.Set(atenet.TargetActorHeader, ref.String())
	if branch != "" {
		req.Header.Set(ingress.TargetBranchHeader, branch)
	}
	resp, err := rc.DoReq(req)
	if err != nil {
		t.Fatalf("GET %s (branch %q): %v", path, branch, err)
	}
	return resp
}

// answers reports whether branch of the actor answers, and what answered if
// it does.
func answers(t *testing.T, ctx context.Context, rc *e2e.RouterClient, ref resources.ActorRef, branch string) (bool, string) {
	t.Helper()
	resp := get(t, ctx, rc, ref, branch, "/readfile?path="+statePath)
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return resp.StatusCode == http.StatusOK, fmt.Sprintf("status %d, server %q, body %q", resp.StatusCode, resp.Header.Get("Server"), body)
}

func probe(t *testing.T, ctx context.Context, rc *e2e.RouterClient, ref resources.ActorRef, branch, path string) map[string]string {
	t.Helper()
	resp := get(t, ctx, rc, ref, branch, path)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s (branch %q): status %d, body %q", path, branch, resp.StatusCode, body)
	}
	var out map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decoding %s (branch %q): %v", path, branch, err)
	}
	if out["error"] != "" {
		t.Fatalf("GET %s (branch %q): %s", path, branch, out["error"])
	}
	return out
}

func write(t *testing.T, ctx context.Context, rc *e2e.RouterClient, ref resources.ActorRef, branch, content string) {
	t.Helper()
	probe(t, ctx, rc, ref, branch, "/writefile?path="+statePath+"&content="+content)
}

func read(t *testing.T, ctx context.Context, rc *e2e.RouterClient, ref resources.ActorRef, branch string) string {
	t.Helper()
	return probe(t, ctx, rc, ref, branch, "/readfile?path="+statePath)["content"]
}
