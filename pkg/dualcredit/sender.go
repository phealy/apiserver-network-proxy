/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dualcredit

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"time"

	pb "sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
)

type sender struct {
	ready, finishing, stopped  bool
	offset, spent, grant       uint64
	drainSequence, windowSlots uint64
}

func (t *Tunnel) Handle(c *pb.FlowControl) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c == nil {
		return false
	}
	if c.Kind != pb.FlowControl_READY && !t.handleDual(c) {
		return false
	}
	if c.Kind == pb.FlowControl_READY {
		if f := t.flows[c.ConnectID]; f != nil {
			f.tx.ready = true
			t.watch(f)
			f.signal()
		}
	}
	if c.EchoSentAtUnixNano != 0 && c.EchoSentAtUnixNano == t.probeStamp && !t.probeStarted.IsZero() {
		t.observeResponse(time.Since(t.probeStarted))
		t.probeStamp = 0
		t.probeStarted = time.Time{}
	}
	if c.SentAtUnixNano != 0 {
		t.dual.echo = c.SentAtUnixNano
		t.queueDual(nil)
	}
	return true
}

func (t *Tunnel) sendSpace(ctx context.Context, f *flow) (int, <-chan struct{}, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if f == nil {
		return 0, nil, net.ErrClosed
	}
	if f.tx.finishing {
		// A peer CLOSE can overtake delivery feedback. Don't let the
		// endpoint copy loop abort the flow while the last ACK is pending.
		if f.rx.closing {
			return 0, f.done, nil
		}
		return 0, nil, net.ErrClosed
	}
	if !f.tx.ready {
		return 0, f.wait(), nil
	}
	_, space := t.dualSpace(&f.tx)
	if space == 0 {
		return 0, t.dualWait(f), nil
	}
	return int(min(frameLimit, space*Chunk)), nil, nil
}

// WaitRead gates the next endpoint read without reserving memory for an idle socket.
func (t *Tunnel) WaitRead(ctx context.Context, id int64) error {
	for {
		t.mu.Lock()
		f := t.flows[id]
		_, wake, err := t.sendSpace(ctx, f)
		t.mu.Unlock()
		if wake == nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.done:
			return net.ErrClosed
		case <-wake:
		}
	}
}

// CopyFrom stages one endpoint read at a time. A full read can start a burst,
// but an idle endpoint must not keep a borrowed buffer indefinitely.
func (t *Tunnel) CopyFrom(ctx context.Context, id int64, conn net.Conn, read func([]byte) (int, error)) error {
	small := make([]byte, Chunk)
	buf := small
	var borrowed uint64
	defer func() { t.releaseShared(borrowed) }()
	for {
		if err := t.WaitRead(ctx, id); err != nil {
			return err
		}
		n, err := read(buf)
		if n > 0 {
			if writeErr := t.Write(ctx, id, buf[:n]); writeErr != nil {
				return writeErr
			}
		}
		if len(buf) > Chunk && (n < len(buf) || errors.Is(err, os.ErrDeadlineExceeded)) {
			buf = small
			t.releaseShared(borrowed)
			borrowed = 0
			if resetErr := conn.SetReadDeadline(time.Time{}); resetErr != nil {
				return resetErr
			}
			if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
				continue
			}
		}
		if err != nil {
			return err
		}
		if n == Chunk && len(buf) == Chunk {
			const slots = MaxFrame / Chunk
			borrowed = t.budget.borrow(slots, slots)
			if borrowed == 0 {
				continue
			}
			if err := conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
				return err
			}
			buf = make([]byte, frameLimit)
		}
	}
}

func (t *Tunnel) Write(ctx context.Context, id int64, data []byte) error {
	return t.WriteCount(ctx, id, data, new(int))
}

// WriteCount records the committed prefix under the tunnel lock. CancelWrite
// is a barrier after which the caller can safely reuse its buffer.
func (t *Tunnel) WriteCount(ctx context.Context, id int64, data []byte, committed *int) error {
	for len(data) > 0 {
		before := *committed
		if err := t.send(ctx, id, data, committed); err != nil {
			return err
		}
		data = data[*committed-before:]
	}
	return nil
}

func slotsFor(data []byte) uint64 { return (uint64(len(data)) + Chunk - 1) / Chunk }

func (t *Tunnel) CancelWrite(cancel context.CancelFunc) {
	t.mu.Lock()
	cancel()
	t.mu.Unlock()
}

// Recheck available credit under the lock after acquiring the stream.
func (t *Tunnel) send(ctx context.Context, id int64, data []byte, committed *int) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.done:
			return net.ErrClosed
		case t.writer <- struct{}{}:
		}
		t.mu.Lock()
		f := t.flows[id]
		limit, wake, err := t.sendSpace(ctx, f)
		if err != nil || wake != nil {
			t.mu.Unlock()
			<-t.writer
			if err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-f.done:
				return net.ErrClosed
			case <-wake:
			}
			continue
		}
		s := &f.tx
		t.seq++
		n := min(len(data), limit)
		d := &pb.Data{ConnectID: id, Sequence: t.seq, Offset: s.offset, Data: bytes.Clone(data[:n])}
		*committed += n
		s.offset += uint64(len(d.Data))
		t.spendDual(s, d)
		if f.timer == nil {
			t.watch(f)
		}
		t.mu.Unlock()
		err = t.stream.Send(d)
		<-t.writer
		if err != nil {
			t.Close()
		}
		return err
	}
}
