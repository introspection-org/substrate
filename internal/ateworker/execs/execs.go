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

// Package execs tracks the commands a worker started in an actor's running
// sandbox, and holds the output they have written until a client reads it.
// It starts no process itself: the worker's sandbox runtime does.
package execs

import (
	"context"
	"io"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"go.ate.dev/substrate/internal/apierror"
)

const (
	// MaxPerActor is how many commands an actor may have that are running or
	// that exited with output no client read.
	MaxPerActor = 128
	// Retention is how long an exited command and its unread output are kept.
	Retention = 5 * time.Minute
	// chunkBytes is the most output one chunk carries: half of sentBytes, so
	// that a reader cut off with two chunks on their way can ask for both
	// again.
	chunkBytes = sentBytes / 2
)

// Stream names an output stream of a command.
type Stream int

const (
	Stdout Stream = iota
	Stderr
)

// Chunk is a piece of one output stream. Offset counts the bytes the command
// wrote to the stream before Data. EOF marks the stream's last chunk.
type Chunk struct {
	Stream Stream
	Offset uint64
	Data   []byte
	EOF    bool
}

// Stdin is the write end of a command's stdin. A deadline in the past ends a
// Write in progress.
type Stdin interface {
	io.WriteCloser
	SetWriteDeadline(time.Time) error
}

// Process is a command the sandbox runtime started.
type Process struct {
	Stdin Stdin
	// Wait blocks until the command exited and all its output is written, and
	// returns the exit code.
	Wait func() int32
	// Kill sends SIGKILL to the command.
	Kill func(context.Context) error
}

// StartFunc starts a command that writes to stdout and stderr.
type StartFunc func(stdout, stderr io.Writer) (*Process, error)

// errGone is what every call gets once the actor's activation ended.
func errGone() error {
	return apierror.NotFound("the actor is no longer running on this worker")
}

// Exec is one command.
type Exec struct {
	id         string
	createTime time.Time
	process    *Process
	stdout     *buffer
	stderr     *buffer

	// done is closed once the command exited. exitCode and exitTime are set
	// before that.
	done     chan struct{}
	exitCode int32
	exitTime time.Time

	// gone is done when the actor's activation ended.
	gone context.Context

	mu sync.Mutex
	// stopReader ends the Read in progress, if any.
	stopReader context.CancelCauseFunc
	// writing is set while a Writer holds stdin.
	writing bool
	// stdinClosed is set once stdin was closed.
	stdinClosed bool
}

// ID returns the client's name for the command.
func (e *Exec) ID() string { return e.id }

// CreateTime returns when the command started.
func (e *Exec) CreateTime() time.Time { return e.createTime }

// ExitCode returns the command's exit code, and false while it runs.
func (e *Exec) ExitCode() (int32, bool) {
	select {
	case <-e.done:
		return e.exitCode, true
	default:
		return 0, false
	}
}

// Wait blocks until the command exited and returns its exit code. It fails
// with NotFound when the actor's activation ends first.
func (e *Exec) Wait(ctx context.Context) (int32, error) {
	select {
	case <-e.done:
		return e.exitCode, nil
	case <-e.gone.Done():
		return 0, errGone()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Kill sends SIGKILL to the command. It fails with FailedPrecondition when
// the command already exited.
func (e *Exec) Kill(ctx context.Context) error {
	if e.gone.Err() != nil {
		return errGone()
	}
	if _, exited := e.ExitCode(); exited {
		return apierror.FailedPrecondition("exec %q already exited", e.id)
	}
	if err := e.process.Kill(ctx); err != nil {
		// The command may have exited while the signal was on its way.
		if _, exited := e.ExitCode(); exited {
			return apierror.FailedPrecondition("exec %q already exited", e.id)
		}
		return err
	}
	return nil
}

// Read sends the command's output to send until both streams ended. A nil
// offset starts a stream at the first byte no reader received. An offset the
// worker no longer holds starts at the oldest byte it does hold, and the
// chunk's offset shows the gap. A command has one reader: a new Read ends the
// one in progress with Aborted.
func (e *Exec) Read(ctx context.Context, stdoutFrom, stderrFrom *uint64, send func(Chunk) error) error {
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	e.mu.Lock()
	if e.stopReader != nil {
		e.stopReader(apierror.Aborted("another client started reading the output of exec %q", e.id))
	}
	e.stopReader = stop
	e.mu.Unlock()
	unhook := context.AfterFunc(e.gone, func() { stop(errGone()) })
	defer unhook()

	var sendMu sync.Mutex
	g, ctx := errgroup.WithContext(ctx)
	for _, s := range []struct {
		stream Stream
		buf    *buffer
		from   *uint64
	}{{Stdout, e.stdout, stdoutFrom}, {Stderr, e.stderr, stderrFrom}} {
		g.Go(func() error {
			at := s.buf.cursor(s.from)
			for {
				data, offset, eof, err := s.buf.next(ctx, at, chunkBytes)
				if err != nil {
					return context.Cause(ctx)
				}
				sendMu.Lock()
				err = send(Chunk{Stream: s.stream, Offset: offset, Data: data, EOF: eof})
				sendMu.Unlock()
				if err != nil || eof {
					return err
				}
				at = offset + uint64(len(data))
			}
		})
	}
	return g.Wait()
}

// Writer claims the command's stdin. A command has one writer at a time: it
// fails with Aborted while another holds stdin. The caller calls Release when
// it is done.
func (e *Exec) Writer() (*Writer, error) {
	if e.gone.Err() != nil {
		return nil, errGone()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.writing {
		return nil, apierror.Aborted("another client is writing the input of exec %q", e.id)
	}
	e.writing = true
	return &Writer{exec: e}, nil
}

// Writer writes to the stdin of a command.
type Writer struct {
	exec *Exec
}

// Release gives up stdin for another writer to claim.
func (w *Writer) Release() {
	w.exec.mu.Lock()
	defer w.exec.mu.Unlock()
	w.exec.writing = false
}

// Write writes data to stdin, and blocks while the command does not read it.
// It fails with FailedPrecondition once stdin was closed or the command
// exited. A Write that ctx ends may have written part of data.
func (w *Writer) Write(ctx context.Context, data []byte) error {
	e := w.exec
	if err := e.stdinOpen(); err != nil {
		return err
	}
	stdin := e.process.Stdin
	if err := stdin.SetWriteDeadline(time.Time{}); err != nil {
		return e.stdinError(err)
	}
	// If the deadline cannot be set, the write goes on until the command
	// reads it or exits.
	unhook := context.AfterFunc(ctx, func() { _ = stdin.SetWriteDeadline(time.Now()) })
	defer unhook()
	if _, err := stdin.Write(data); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return e.stdinError(err)
	}
	return nil
}

// Close closes stdin, so that the command reads end of file.
func (w *Writer) Close() error {
	e := w.exec
	if err := e.stdinOpen(); err != nil {
		return err
	}
	return e.closeStdin()
}

// stdinOpen fails unless the command can still take input.
func (e *Exec) stdinOpen() error {
	if e.gone.Err() != nil {
		return errGone()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stdinClosed {
		return apierror.FailedPrecondition("the input of exec %q is closed", e.id)
	}
	return nil
}

// stdinError explains a failed write to stdin.
func (e *Exec) stdinError(err error) error {
	if _, exited := e.ExitCode(); exited {
		return apierror.FailedPrecondition("exec %q already exited", e.id)
	}
	return apierror.FailedPrecondition("exec %q does not take input: %v", e.id, err)
}

func (e *Exec) closeStdin() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stdinClosed {
		return nil
	}
	e.stdinClosed = true
	return e.process.Stdin.Close()
}

// retained reports whether the command still counts against MaxPerActor.
func (e *Exec) retained() bool {
	if _, exited := e.ExitCode(); !exited {
		return true
	}
	return e.stdout.unread() || e.stderr.unread()
}

// Set holds the commands of one activation of an actor.
type Set struct {
	now func() time.Time
	// gone is done when the activation ended.
	gone context.Context

	mu    sync.Mutex
	execs map[string]*Exec
}

// NewSet returns an empty set for an activation that lasts until
// activation is done. From then on every call on the set and on its commands
// fails with NotFound. The sandbox runtime ends the commands themselves when
// it stops the sandbox.
func NewSet(activation context.Context) *Set {
	return &Set{now: time.Now, gone: activation, execs: map[string]*Exec{}}
}

// Start records a command named id and starts it with start. It fails with
// AlreadyExists when the activation has a command of that name, and with
// ResourceExhausted when it has MaxPerActor commands that are running or
// hold unread output.
func (s *Set) Start(id string, start StartFunc) (*Exec, error) {
	if s.gone.Err() != nil {
		return nil, errGone()
	}
	e := &Exec{
		id:         id,
		createTime: s.now(),
		stdout:     newBuffer(),
		stderr:     newBuffer(),
		done:       make(chan struct{}),
		gone:       s.gone,
	}
	s.mu.Lock()
	s.expire()
	if _, ok := s.execs[id]; ok {
		s.mu.Unlock()
		return nil, apierror.AlreadyExists("exec %q already exists", id)
	}
	retained := 0
	for _, other := range s.execs {
		if other.retained() {
			retained++
		}
	}
	if retained >= MaxPerActor {
		s.mu.Unlock()
		return nil, apierror.ResourceExhausted("the actor has %d execs that are running or hold unread output", retained)
	}
	// Recorded before it starts, so a second Start of the same name fails.
	// Get does not return it until process is set.
	s.execs[id] = e
	s.mu.Unlock()

	process, err := start(e.stdout, e.stderr)
	if err != nil {
		s.mu.Lock()
		delete(s.execs, id)
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Lock()
	e.process = process
	s.mu.Unlock()
	go func() {
		code := process.Wait()
		e.stdout.close()
		e.stderr.close()
		// Nothing reads stdin any more. A close error says only that.
		_ = e.closeStdin()
		e.exitCode = code
		e.exitTime = s.now()
		close(e.done)
	}()
	return e, nil
}

// Get returns the command named id, or NotFound.
func (s *Set) Get(id string) (*Exec, error) {
	if s.gone.Err() != nil {
		return nil, errGone()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire()
	e, ok := s.execs[id]
	if !ok || e.process == nil {
		return nil, apierror.NotFound("exec %q not found", id)
	}
	return e, nil
}

// expire forgets the commands that exited more than Retention ago. Callers
// hold mu.
func (s *Set) expire() {
	for id, e := range s.execs {
		if _, exited := e.ExitCode(); exited && s.now().Sub(e.exitTime) > Retention {
			delete(s.execs, id)
		}
	}
}
