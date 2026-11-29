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
	"sync"
	"time"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateworker/actornet"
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

// stop kills the sandbox's forwarders.
func (l *liveForkSandbox) stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for key, fw := range l.forwarders {
		_ = fw.process.Kill()
		delete(l.forwarders, key)
	}
}

// dial connects to address in the sandbox's main branch through a forwarder.
func (l *liveForkSandbox) dial(ctx context.Context, network, address string) (net.Conn, error) {
	_, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("port %q of a forkable sandbox: %w", portStr, err)
	}
	forwarded, err := l.address(ctx, mainBranch, port)
	if err != nil {
		return nil, err
	}
	return l.session.Dialer()(ctx, network, forwarded)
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
