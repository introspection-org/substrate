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

package execs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"go.ate.dev/substrate/internal/apierror"
)

// command is a fake command the test drives.
type command struct {
	stdout, stderr io.Writer
	// stdin is what the command reads its input from.
	stdin *os.File
	exit  chan int32
	// killed is closed when the command is sent SIGKILL.
	killed chan struct{}
}

// newCommand returns a command that runs until the test sends its exit code,
// and the StartFunc that starts it.
func newCommand(t *testing.T) (*command, StartFunc) {
	t.Helper()
	c := &command{exit: make(chan int32, 1), killed: make(chan struct{})}
	return c, func(stdout, stderr io.Writer) (*Process, error) {
		r, w, err := os.Pipe()
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { r.Close() })
		c.stdout, c.stderr, c.stdin = stdout, stderr, r
		return &Process{
			Stdin: w,
			Wait:  func() int32 { return <-c.exit },
			Kill: func(context.Context) error {
				close(c.killed)
				return nil
			},
		}, nil
	}
}

func mustStart(t *testing.T, s *Set, id string) (*Exec, *command) {
	t.Helper()
	cmd, start := newCommand(t)
	e, err := s.Start(id, start)
	if err != nil {
		t.Fatalf("Start(%q): %v", id, err)
	}
	return e, cmd
}

// readAll reads the command's output to the end of both streams.
func readAll(t *testing.T, e *Exec, stdoutFrom, stderrFrom *uint64) (stdout, stderr []Chunk) {
	t.Helper()
	err := e.Read(t.Context(), stdoutFrom, stderrFrom, func(c Chunk) error {
		if c.Stream == Stdout {
			stdout = append(stdout, c)
		} else {
			stderr = append(stderr, c)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return stdout, stderr
}

func joined(chunks []Chunk) string {
	var b bytes.Buffer
	for _, c := range chunks {
		b.Write(c.Data)
	}
	return b.String()
}

func wantCode(t *testing.T, what string, err error, want codes.Code) {
	t.Helper()
	if apierror.Code(err) != want {
		t.Errorf("%s = %v, want %v", what, err, want)
	}
}

func TestOutputAndExitCode(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	fmt.Fprint(cmd.stdout, "out")
	fmt.Fprint(cmd.stderr, "err")
	if code, exited := e.ExitCode(); exited {
		t.Fatalf("ExitCode = %d before the command exited", code)
	}
	cmd.exit <- 7

	stdout, stderr := readAll(t, e, nil, nil)
	if got := joined(stdout); got != "out" {
		t.Errorf("stdout = %q, want %q", got, "out")
	}
	if got := joined(stderr); got != "err" {
		t.Errorf("stderr = %q, want %q", got, "err")
	}
	for name, chunks := range map[string][]Chunk{"stdout": stdout, "stderr": stderr} {
		if len(chunks) == 0 || !chunks[len(chunks)-1].EOF {
			t.Errorf("%s did not end with an EOF chunk: %+v", name, chunks)
		}
	}
	code, err := e.Wait(t.Context())
	if err != nil || code != 7 {
		t.Errorf("Wait = %d, %v, want 7", code, err)
	}
}

func TestReadFollowsARunningCommand(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	got := make(chan Chunk)
	done := make(chan error, 1)
	go func() {
		done <- e.Read(t.Context(), nil, nil, func(c Chunk) error {
			if c.Stream == Stdout {
				got <- c
			}
			return nil
		})
	}()
	for i, word := range []string{"one", "two"} {
		fmt.Fprint(cmd.stdout, word)
		c := <-got
		if string(c.Data) != word || c.Offset != uint64(3*i) || c.EOF {
			t.Fatalf("chunk %d = %+v, want %q at offset %d", i, c, word, 3*i)
		}
	}
	cmd.exit <- 0
	if c := <-got; !c.EOF || len(c.Data) != 0 || c.Offset != 6 {
		t.Errorf("last chunk = %+v, want an empty EOF chunk at offset 6", c)
	}
	if err := <-done; err != nil {
		t.Errorf("Read: %v", err)
	}
}

func TestReadFromAnOffset(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	fmt.Fprint(cmd.stdout, "0123456789")
	cmd.exit <- 0

	stdout, _ := readAll(t, e, nil, nil)
	if got := joined(stdout); got != "0123456789" {
		t.Fatalf("first read = %q", got)
	}
	// A reader that lost its connection asks again for bytes it was sent.
	from := uint64(4)
	stdout, _ = readAll(t, e, &from, nil)
	if got := joined(stdout); got != "456789" || stdout[0].Offset != 4 {
		t.Errorf("read from 4 = %q at offset %d, want %q at 4", got, stdout[0].Offset, "456789")
	}
	// Without an offset a reader gets only what no reader was sent.
	stdout, _ = readAll(t, e, nil, nil)
	if got := joined(stdout); got != "" || !stdout[0].EOF || stdout[0].Offset != 10 {
		t.Errorf("read of nothing new = %+v, want one empty EOF chunk at offset 10", stdout)
	}
}

func TestUnreadOutputBeyondTheBufferIsLost(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	block := bytes.Repeat([]byte("x"), 64<<10)
	for range 3 {
		cmd.stdout.Write(block)
	}
	cmd.exit <- 0

	stdout, _ := readAll(t, e, nil, nil)
	wantStart := uint64(3*len(block) - bufferBytes)
	if stdout[0].Offset != wantStart {
		t.Errorf("first chunk starts at %d, want %d: the oldest bytes are lost", stdout[0].Offset, wantStart)
	}
	if got := len(joined(stdout)); got != bufferBytes {
		t.Errorf("read %d bytes, want %d", got, bufferBytes)
	}
}

func TestSentOutputIsKeptForAReaderToAskAgain(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	cmd.stdout.Write(bytes.Repeat([]byte("x"), 100<<10))
	cmd.exit <- 0
	readAll(t, e, nil, nil)

	from := uint64(0)
	stdout, _ := readAll(t, e, &from, nil)
	wantStart := uint64(100<<10 - sentBytes)
	if stdout[0].Offset != wantStart {
		t.Errorf("reread starts at %d, want %d", stdout[0].Offset, wantStart)
	}
}

func TestAReaderCutOffGetsAgainTheTwoChunksOnTheirWay(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	cmd.stdout.Write(bytes.Repeat([]byte("x"), 100<<10))
	cmd.exit <- 0

	// The reader is handed three chunks of stdout and its connection is cut
	// before the last two arrive.
	var handed []Chunk
	cut := errors.New("the connection is cut")
	err := e.Read(t.Context(), nil, nil, func(c Chunk) error {
		if c.Stream != Stdout {
			return nil
		}
		handed = append(handed, c)
		if len(handed) == 3 {
			return cut
		}
		return nil
	})
	if err == nil {
		t.Fatal("Read = nil, want the reader's error")
	}
	if len(handed) != 3 {
		t.Fatalf("the reader was handed %d chunks, want 3", len(handed))
	}

	from := handed[1].Offset
	stdout, _ := readAll(t, e, &from, nil)
	if stdout[0].Offset != from {
		t.Errorf("the next read starts at %d, want %d: the two chunks on their way are lost", stdout[0].Offset, from)
	}
	if got, want := len(joined(stdout)), 100<<10-int(from); got != want {
		t.Errorf("the next read returned %d bytes, want %d", got, want)
	}
}

func TestASecondReaderEndsTheFirst(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	first := make(chan error, 1)
	reading := make(chan struct{})
	go func() {
		first <- e.Read(t.Context(), nil, nil, func(Chunk) error {
			close(reading)
			return nil
		})
	}()
	// The first reader holds the command once it was sent a chunk.
	fmt.Fprint(cmd.stdout, "x")
	<-reading

	ctx, cancel := context.WithCancel(t.Context())
	second := make(chan error, 1)
	go func() { second <- e.Read(ctx, nil, nil, func(Chunk) error { return nil }) }()
	wantCode(t, "the first Read", <-first, codes.Aborted)
	// The command runs on, so the second Read ends only when it is canceled.
	cancel()
	if err := <-second; !errors.Is(err, context.Canceled) {
		t.Errorf("the second Read = %v, want canceled", err)
	}
}

func TestInput(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	w, err := e.Writer()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Writer(); apierror.Code(err) != codes.Aborted {
		t.Errorf("a second Writer = %v, want Aborted", err)
	}
	if err := w.Write(t.Context(), []byte("in")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(cmd.stdin)
	if err != nil || string(got) != "in" {
		t.Errorf("the command read %q, %v, want %q then end of file", got, err, "in")
	}
	wantCode(t, "Write after Close", w.Write(t.Context(), []byte("x")), codes.FailedPrecondition)
	w.Release()
	if w, err := e.Writer(); err != nil {
		t.Errorf("Writer after Release: %v", err)
	} else {
		w.Release()
	}
}

func TestWriteEndsWithItsContext(t *testing.T) {
	s := NewSet(t.Context())
	e, _ := mustStart(t, s, "a")
	w, err := e.Writer()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Release()
	// The command reads nothing, so writes block once the pipe is full.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		for {
			if err := w.Write(ctx, make([]byte, 64<<10)); err != nil {
				done <- err
				return
			}
		}
	}()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("Write = %v, want canceled", err)
	}
	// A later Write is not ended by the earlier one's deadline.
	if err := w.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestInputOfAnExitedCommand(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	cmd.exit <- 0
	if _, err := e.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	w, err := e.Writer()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Release()
	wantCode(t, "Write", w.Write(t.Context(), []byte("x")), codes.FailedPrecondition)
}

func TestKill(t *testing.T) {
	s := NewSet(t.Context())
	e, cmd := mustStart(t, s, "a")
	if err := e.Kill(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-cmd.killed
	cmd.exit <- 137
	if code, err := e.Wait(t.Context()); err != nil || code != 137 {
		t.Fatalf("Wait = %d, %v, want 137", code, err)
	}
	wantCode(t, "Kill of an exited command", e.Kill(t.Context()), codes.FailedPrecondition)
}

func TestStartRefusals(t *testing.T) {
	s := NewSet(t.Context())
	mustStart(t, s, "a")
	_, start := newCommand(t)
	_, err := s.Start("a", start)
	wantCode(t, "Start of a used name", err, codes.AlreadyExists)

	failed := errors.New("no such program")
	if _, err := s.Start("b", func(_, _ io.Writer) (*Process, error) { return nil, failed }); !errors.Is(err, failed) {
		t.Errorf("Start = %v, want the start error", err)
	}
	// A command that did not start leaves its name free.
	mustStart(t, s, "b")
}

func TestLimitCountsRunningAndUnread(t *testing.T) {
	s := NewSet(t.Context())
	now := time.Now()
	s.now = func() time.Time { return now }

	var unread, read *Exec
	for i := range MaxPerActor {
		e, cmd := mustStart(t, s, fmt.Sprint(i))
		switch i {
		case 0: // exits with output nobody read
			fmt.Fprint(cmd.stdout, "x")
			cmd.exit <- 0
			unread = e
		case 1: // exits and is read to the end
			cmd.exit <- 0
			read = e
		}
	}
	for _, e := range []*Exec{unread, read} {
		if _, err := e.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	readAll(t, read, nil, nil)

	// The read one freed a slot, and only one.
	mustStart(t, s, "next")
	_, start := newCommand(t)
	_, err := s.Start("over", start)
	wantCode(t, "Start past the limit", err, codes.ResourceExhausted)

	// The unread one is forgotten after Retention.
	now = now.Add(Retention + time.Second)
	mustStart(t, s, "later")
	_, err = s.Get("0")
	wantCode(t, "Get of an expired exec", err, codes.NotFound)
}

func TestTheEndOfTheActivationEndsEveryCall(t *testing.T) {
	activation, end := context.WithCancel(t.Context())
	s := NewSet(activation)
	e, _ := mustStart(t, s, "a")
	waited := make(chan error, 1)
	read := make(chan error, 1)
	go func() {
		_, err := e.Wait(t.Context())
		waited <- err
	}()
	go func() { read <- e.Read(t.Context(), nil, nil, func(Chunk) error { return nil }) }()

	end()
	wantCode(t, "Wait", <-waited, codes.NotFound)
	wantCode(t, "Read", <-read, codes.NotFound)
	_, err := s.Get("a")
	wantCode(t, "Get", err, codes.NotFound)
	_, start := newCommand(t)
	_, err = s.Start("b", start)
	wantCode(t, "Start", err, codes.NotFound)
	_, err = e.Writer()
	wantCode(t, "Writer", err, codes.NotFound)
	wantCode(t, "Kill", e.Kill(t.Context()), codes.NotFound)
}
