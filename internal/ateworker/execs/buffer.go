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
	"context"
	"sync"
)

const (
	// bufferBytes is how much of one output stream the worker holds.
	bufferBytes = 128 << 10
	// sentBytes is how much of bufferBytes may hold bytes a reader already
	// received, so that a reader that lost its connection can ask for them
	// again.
	sentBytes = 16 << 10
)

// buffer holds the tail of one output stream of a command. It never blocks
// the writer: when the reader falls behind by more than the buffer holds, the
// oldest bytes are lost, and the offsets of the chunks the reader gets show
// the gap.
type buffer struct {
	mu sync.Mutex
	// changed is closed and replaced whenever data, sent, or eof changes.
	changed chan struct{}
	// data holds the stream's bytes from offset start.
	data  []byte
	start uint64
	// sent is the offset after the last byte given to a reader.
	sent uint64
	// eof is set once the command closed the stream.
	eof bool
}

func newBuffer() *buffer {
	return &buffer{changed: make(chan struct{})}
}

// Write appends p. It always succeeds.
func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data = append(b.data, p...)
	b.trim()
	b.notify()
	return len(p), nil
}

// trim drops already-sent bytes beyond sentBytes, then the oldest bytes
// beyond bufferBytes. Callers hold mu.
func (b *buffer) trim() {
	if b.sent > b.start+sentBytes {
		b.drop(b.sent - sentBytes - b.start)
	}
	if len(b.data) > bufferBytes {
		b.drop(uint64(len(b.data) - bufferBytes))
	}
}

func (b *buffer) drop(n uint64) {
	b.data = append(b.data[:0], b.data[n:]...)
	b.start += n
}

func (b *buffer) notify() {
	close(b.changed)
	b.changed = make(chan struct{})
}

// close marks the end of the stream.
func (b *buffer) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.eof = true
	b.notify()
}

// unread reports whether the buffer holds bytes no reader received.
func (b *buffer) unread() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sent < b.start+uint64(len(b.data))
}

// cursor returns where a reader that asks for offset from starts. A nil from
// is the first byte no reader received. An offset the buffer no longer holds
// becomes the oldest byte it does hold.
func (b *buffer) cursor(from *uint64) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	at := b.sent
	if from != nil {
		at = *from
	}
	return min(max(at, b.start), b.start+uint64(len(b.data)))
}

// next returns the bytes from offset at, at most limit of them, once there
// are any or the stream ended. The returned offset is where the bytes start:
// it is past at when the bytes at at were lost. eof is true when the returned
// bytes are the last of the stream.
func (b *buffer) next(ctx context.Context, at uint64, limit int) (data []byte, offset uint64, eof bool, err error) {
	for {
		b.mu.Lock()
		at = max(at, b.start)
		end := b.start + uint64(len(b.data))
		if at < end || b.eof {
			n := min(end-at, uint64(limit))
			data = append([]byte(nil), b.data[at-b.start:at-b.start+n]...)
			eof = b.eof && at+n == end
			if at+n > b.sent {
				b.sent = at + n
				b.trim()
				b.notify()
			}
			b.mu.Unlock()
			return data, at, eof, nil
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, 0, false, ctx.Err()
		}
	}
}
