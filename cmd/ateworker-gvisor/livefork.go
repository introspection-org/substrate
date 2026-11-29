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
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/ateworkervalidation"
	"go.ate.dev/substrate/internal/atunnel/ingress"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// mainBranch is the branch a sandbox starts with.
const mainBranch = "main"

// firstForwardPort is the first port a forwarder listens on in the sandbox's
// network namespace. The worker cannot bind a port below 1024 there.
const firstForwardPort = 18080

// forwardListenTimeout bounds the wait for a new forwarder to listen.
const forwardListenTimeout = 5 * time.Second

const (
	// maxBranches is how many branches a sandbox may have besides main.
	maxBranches = 8
	// defaultBranchTTL is how long a branch lives without being used when
	// its fork names no TTL, and maxBranchTTL the longest it may name.
	defaultBranchTTL = 10 * time.Minute
	maxBranchTTL     = time.Hour
	// maxBranchLifetime is how long a branch lives however much it is used.
	// A branch holds memory under its actor's limit, and an actor cannot be
	// suspended with its branches, so none lives without end.
	maxBranchLifetime = time.Hour
	// forkMemoryFraction is the share of the actor's memory limit above
	// which it is not forked. Branches share the limit, and what they write
	// to the Sentry's own file systems gets the Sentry killed at it.
	forkMemoryFraction = 0.5
)

// checkLiveFork rejects a request for a forkable sandbox when the gate is off.
func checkLiveFork(liveFork bool) error {
	if liveFork && !preview.IsEnabled(preview.GateLiveFork) {
		return apierror.FailedPrecondition("live fork needs the %s preview gate", preview.GateLiveFork)
	}
	return nil
}

// forwardKey names one port of one branch of a sandbox.
type forwardKey struct {
	branch string
	port   int
}

// forwarder is a running `runsc port-forward`.
type forwarder struct {
	localPort int
	process   *os.Process
}

// liveForkSandbox is a forkable sandbox's link to the outside. On
// --network=ttc the sandbox is not on the actor's veth: a peer reaches a port
// of it through a `runsc port-forward` that listens in the sandbox's network
// namespace.
type liveForkSandbox struct {
	rcmd    *runsc
	session *actornet.SandboxSession
	// container is the container the forwarders name. All containers of a
	// sandbox share its network.
	container string

	mu         sync.Mutex
	forwarders map[forwardKey]*forwarder
	nextPort   int
	// branches holds each branch besides main.
	branches map[string]*liveBranch
}

// liveBranch is what the worker keeps of a branch: when to end it.
type liveBranch struct {
	// ttl is how long the branch lives without being used.
	ttl time.Duration
	// idle ends the branch ttl after its last use, and lifetime ends it
	// maxBranchLifetime after its fork.
	idle, lifetime *time.Timer
}

func (b *liveBranch) stop() {
	b.idle.Stop()
	b.lifetime.Stop()
}

// branchTTL returns the TTL that seconds asks for, fallback when it asks for
// none.
func branchTTL(seconds int64, fallback time.Duration) (time.Duration, error) {
	if seconds == 0 {
		return fallback, nil
	}
	if seconds < 0 || seconds > int64(maxBranchTTL/time.Second) {
		return 0, apierror.InvalidArgument("a branch's TTL is from 1 to %d seconds, not %d", int64(maxBranchTTL/time.Second), seconds)
	}
	return time.Duration(seconds) * time.Second, nil
}

func newLiveForkSandbox(rcmd *runsc, session *actornet.SandboxSession, containers []*ateworkerpb.Container) (*liveForkSandbox, error) {
	if len(containers) == 0 {
		return nil, fmt.Errorf("a forkable sandbox needs a container to forward to")
	}
	return &liveForkSandbox{
		rcmd:       rcmd,
		session:    session,
		container:  containers[0].GetName(),
		forwarders: map[forwardKey]*forwarder{},
		nextPort:   firstForwardPort,
		branches:   map[string]*liveBranch{},
	}, nil
}

// address returns where a peer in the gateway namespace reaches port of
// branch, starting its forwarder on first use.
func (l *liveForkSandbox) address(ctx context.Context, branch string, port int) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := forwardKey{branch: branch, port: port}
	if fw := l.forwarders[key]; fw != nil {
		return net.JoinHostPort(actornet.ActorVethIP, strconv.Itoa(fw.localPort)), nil
	}

	localPort := l.nextPort
	args := append(l.rcmd.buildArgs("port-forward", "", "-branch", branch), l.container, strconv.Itoa(localPort)+":"+strconv.Itoa(port))
	// Not CommandContext: the forwarder outlives the request that starts it.
	cmd := l.rcmd.command(context.WithoutCancel(ctx), args)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := l.session.StartInRuntimeNetNS(ctx, cmd); err != nil {
		return "", fmt.Errorf("while starting the port forwarder of branch %q port %d: %w", branch, port, err)
	}
	exited := make(chan struct{})
	go func() {
		// runsc port-forward exits 0 when it cannot listen, so its exit is
		// only ever reported here.
		err := cmd.Wait()
		close(exited)
		slog.Info("Port forwarder exited", slog.String("actorUID", l.rcmd.actorUID), slog.String("branch", branch), slog.Int("port", port), slog.Any("err", err))
	}()

	address := net.JoinHostPort(actornet.ActorVethIP, strconv.Itoa(localPort))
	deadline := time.Now().Add(forwardListenTimeout)
	for {
		conn, err := l.session.Dialer()(ctx, "tcp", address)
		if err == nil {
			_ = conn.Close()
			break
		}
		select {
		case <-exited:
			return "", fmt.Errorf("the port forwarder of branch %q port %d exited before it listened", branch, port)
		default:
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			_ = cmd.Process.Kill()
			return "", fmt.Errorf("the port forwarder of branch %q port %d did not listen: %w", branch, port, err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	l.nextPort++
	l.forwarders[key] = &forwarder{localPort: localPort, process: cmd.Process}
	return address, nil
}

// stop kills the sandbox's forwarders and forgets its branches. The branches
// go with the sandbox.
func (l *liveForkSandbox) stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for key, fw := range l.forwarders {
		_ = fw.process.Kill()
		delete(l.forwarders, key)
	}
	for name, b := range l.branches {
		b.stop()
		delete(l.branches, name)
	}
}

// dial connects to address in the sandbox through a forwarder. The host
// names a branch (see ingress.BranchHost) or, as the actor's own address
// does, the main branch.
func (l *liveForkSandbox) dial(ctx context.Context, network, address string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("port %q of a forkable sandbox: %w", portStr, err)
	}
	branch := mainBranch
	if named, ok := ingress.BranchFromHost(host); ok {
		l.mu.Lock()
		b, exists := l.branches[named]
		if exists {
			// A connection to a branch is a use of it.
			b.idle.Reset(b.ttl)
		}
		l.mu.Unlock()
		if !exists {
			return nil, fmt.Errorf("the actor has no branch %q", named)
		}
		branch = named
	}
	forwarded, err := l.address(ctx, branch, port)
	if err != nil {
		return nil, err
	}
	return l.session.Dialer()(ctx, network, forwarded)
}

// branchArgs builds the argv of `runsc timetravel <sandbox> <verb> <branch>`.
func (r *runsc) branchArgs(verb, branch string) []string {
	return append(r.buildArgs("timetravel", ocispec.SandboxID), verb, branch)
}

// forkArgs builds the argv of `runsc timetravel -source <source> <sandbox>
// fork <branch>`.
func (r *runsc) forkArgs(source, branch string) []string {
	return append(r.buildArgs("timetravel", ocispec.SandboxID, "-source", source), "fork", branch)
}

// fork makes branch from source, a branch of the sandbox or, when empty, its
// main branch. The new branch lives ttl without being used. memoryCurrent
// and memoryLimit are the actor's, in bytes; a limit of 0 is no limit.
func (l *liveForkSandbox) fork(ctx context.Context, name, source string, ttl time.Duration, memoryCurrent, memoryLimit int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	branch := name
	if branch == mainBranch {
		return apierror.InvalidArgument("%q is the sandbox's own branch", mainBranch)
	}
	if _, ok := l.branches[branch]; ok {
		return apierror.AlreadyExists("the actor has a branch %q", branch)
	}
	if source == "" {
		source = mainBranch
	} else if _, ok := l.branches[source]; !ok && source != mainBranch {
		return apierror.NotFound("the actor has no branch %q to fork", source)
	}
	if len(l.branches) >= maxBranches {
		return apierror.ResourceExhausted("the actor has %d branches, the most it may have", maxBranches)
	}
	if memoryLimit > 0 && float64(memoryCurrent) > forkMemoryFraction*float64(memoryLimit) {
		return apierror.ResourceExhausted("the actor uses %d of its %d bytes of memory, too much to fork", memoryCurrent, memoryLimit)
	}

	// Not the request's context: a fork cut short would leave a branch the
	// worker does not know.
	cmd := l.rcmd.command(context.WithoutCancel(ctx), l.rcmd.forkArgs(source, branch))
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("while forking branch %q: %w: %s", branch, err, lastLine(out))
	}
	b := &liveBranch{ttl: ttl}
	end := func(why string) func() {
		return func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			// A branch discarded and forked again under the name is another.
			if l.branches[branch] != b {
				return
			}
			if err := l.destroyLocked(context.Background(), branch); err != nil {
				slog.Warn("Failed to end a branch", slog.String("actorUID", l.rcmd.actorUID), slog.String("branch", branch), slog.String("reason", why), slog.Any("err", err))
			}
		}
	}
	b.idle = time.AfterFunc(ttl, end("unused for its TTL"))
	b.lifetime = time.AfterFunc(maxBranchLifetime, end("at its longest lifetime"))
	l.branches[branch] = b
	return nil
}

// extend starts branch's TTL anew, as a use of it does. A ttl of 0 keeps the
// one it has.
func (l *liveForkSandbox) extend(name string, ttl time.Duration) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.branches[name]
	if !ok {
		return apierror.NotFound("the actor has no branch %q", name)
	}
	if ttl > 0 {
		b.ttl = ttl
	}
	b.idle.Reset(b.ttl)
	return nil
}

// destroy ends branch and its forwarders.
func (l *liveForkSandbox) destroy(ctx context.Context, branch string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.destroyLocked(ctx, branch)
}

func (l *liveForkSandbox) destroyLocked(ctx context.Context, branch string) error {
	b, ok := l.branches[branch]
	if !ok {
		return apierror.NotFound("the actor has no branch %q", branch)
	}
	cmd := l.rcmd.command(context.WithoutCancel(ctx), l.rcmd.branchArgs("destroy", branch))
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("while destroying branch %q: %w: %s", branch, err, lastLine(out))
	}
	b.stop()
	delete(l.branches, branch)
	for key, fw := range l.forwarders {
		if key.branch == branch {
			_ = fw.process.Kill()
			delete(l.forwarders, key)
		}
	}
	return nil
}

// discardBranches destroys every branch besides main. `runsc checkpoint`
// saves main and drops the others without an error, so they are ended first,
// where a failure shows.
func (l *liveForkSandbox) discardBranches(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for branch := range l.branches {
		if err := l.destroyLocked(ctx, branch); err != nil {
			return err
		}
	}
	return nil
}

// lastLine returns the last non-empty line of out.
func lastLine(out []byte) string {
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	return lines[len(lines)-1]
}

// verifySandboxNetNS fails unless the Sentry of a forkable sandbox runs in the
// actor's network namespace. In any other namespace it would dial out around
// the actor's egress path, and nothing else would show it.
func verifySandboxNetNS(session *actornet.SandboxSession, actorDirs *ateworkerpb.ActorDirs) error {
	pid, err := sandboxPid(actorDirs)
	if err != nil {
		return fmt.Errorf("while reading the sandbox pid: %w", err)
	}
	ok, err := session.InRuntimeNetNS(pid)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("the sandbox (pid %d) is not in the actor's network namespace", pid)
	}
	return nil
}

// serveLiveFork routes the actor's ingress through forwarders once the
// sandbox's containers exist. It does nothing for a sandbox that cannot fork.
func (s *AteWorkerService) serveLiveFork(hosted *hostedActor, rcmd *runsc, containers []*ateworkerpb.Container) error {
	if !rcmd.liveFork {
		return nil
	}
	liveFork, err := newLiveForkSandbox(rcmd, hosted.network, containers)
	if err != nil {
		return err
	}
	s.actorsMu.Lock()
	hosted.liveFork = liveFork
	s.actorsMu.Unlock()
	return nil
}

// hostedLiveFork reports whether the actor hosted here runs a forkable
// sandbox, so that the commands on it carry the same flags it was created with.
func (s *AteWorkerService) hostedLiveFork(actorUID string) bool {
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	hosted := s.actors[actorUID]
	return hosted != nil && hosted.forkable
}

// liveForkOf returns the forkable sandbox of the actor hosted here and the
// actor's memory limit.
func (s *AteWorkerService) liveForkOf(actorUID string) (*liveForkSandbox, int64, error) {
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	hosted := s.actors[actorUID]
	if hosted == nil {
		return nil, 0, apierror.NotFound("actor %s is not running on this worker", actorUID)
	}
	if hosted.liveFork == nil {
		return nil, 0, apierror.FailedPrecondition("actor %s does not run on a runtime that can fork", actorUID)
	}
	return hosted.liveFork, hosted.memoryBytes, nil
}

// ForkWorkload forks a branch from the main branch of an actor's sandbox.
func (s *AteWorkerService) ForkWorkload(ctx context.Context, req *ateworkerpb.ForkWorkloadRequest) (*ateworkerpb.ForkWorkloadResponse, error) {
	if err := ateworkervalidation.ValidateForkWorkloadRequest(ctx, req); err != nil {
		return nil, err
	}
	if err := checkLiveFork(true); err != nil {
		return nil, err
	}
	if !s.locks.Lock(ctx, req.GetActorUid()) {
		return nil, fmt.Errorf("gave up waiting for the actor's lock: %w", ctx.Err())
	}
	defer s.locks.Unlock(req.GetActorUid())

	liveFork, memoryLimit, err := s.liveForkOf(req.GetActorUid())
	if err != nil {
		return nil, err
	}
	var memoryCurrent int64
	if memoryLimit > 0 {
		if memoryCurrent, err = cgroup.ActorLeafMemory(ocispec.GVisorCgroupLeaf(req.GetActorUid(), ocispec.SandboxID)); err != nil {
			return nil, fmt.Errorf("while reading the actor's memory: %w", err)
		}
	}
	ttl, err := branchTTL(req.GetTtlSeconds(), defaultBranchTTL)
	if err != nil {
		return nil, err
	}
	if err := liveFork.fork(ctx, req.GetBranch(), req.GetSourceBranch(), ttl, memoryCurrent, memoryLimit); err != nil {
		return nil, err
	}
	return &ateworkerpb.ForkWorkloadResponse{}, nil
}

// ExtendWorkloadBranch starts anew the TTL of a branch that ForkWorkload made.
func (s *AteWorkerService) ExtendWorkloadBranch(ctx context.Context, req *ateworkerpb.ExtendWorkloadBranchRequest) (*ateworkerpb.ExtendWorkloadBranchResponse, error) {
	if err := ateworkervalidation.ValidateExtendWorkloadBranchRequest(ctx, req); err != nil {
		return nil, err
	}
	liveFork, _, err := s.liveForkOf(req.GetActorUid())
	if err != nil {
		return nil, err
	}
	ttl, err := branchTTL(req.GetTtlSeconds(), 0)
	if err != nil {
		return nil, err
	}
	if err := liveFork.extend(req.GetBranch(), ttl); err != nil {
		return nil, err
	}
	return &ateworkerpb.ExtendWorkloadBranchResponse{}, nil
}

// DeleteWorkloadBranch destroys a branch that ForkWorkload made.
func (s *AteWorkerService) DeleteWorkloadBranch(ctx context.Context, req *ateworkerpb.DeleteWorkloadBranchRequest) (*ateworkerpb.DeleteWorkloadBranchResponse, error) {
	if err := ateworkervalidation.ValidateDeleteWorkloadBranchRequest(ctx, req); err != nil {
		return nil, err
	}
	if !s.locks.Lock(ctx, req.GetActorUid()) {
		return nil, fmt.Errorf("gave up waiting for the actor's lock: %w", ctx.Err())
	}
	defer s.locks.Unlock(req.GetActorUid())

	liveFork, _, err := s.liveForkOf(req.GetActorUid())
	if err != nil {
		return nil, err
	}
	if err := liveFork.destroy(ctx, req.GetBranch()); err != nil {
		return nil, err
	}
	return &ateworkerpb.DeleteWorkloadBranchResponse{}, nil
}

// discardBranches ends the branches of the actor's sandbox before it is
// checkpointed.
func (s *AteWorkerService) discardBranches(ctx context.Context, actorUID string) error {
	s.actorsMu.RLock()
	var liveFork *liveForkSandbox
	if hosted := s.actors[actorUID]; hosted != nil {
		liveFork = hosted.liveFork
	}
	s.actorsMu.RUnlock()
	if liveFork == nil {
		return nil
	}
	return liveFork.discardBranches(ctx)
}
