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
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"k8s.io/klog/v2"

	pb "sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
)

type DataStream interface {
	Send(*pb.Data) error
	Recv() (*pb.Data, error)
}

type feedback struct {
	*pb.FlowControl
	abort int64
}

type Tunnel struct {
	mu            sync.Mutex
	budget        *Budget
	dual          dualWindow
	stream        DataStream
	control       func(*pb.Packet) error
	fail          func()
	flows         map[int64]*flow
	closed        bool
	done          chan struct{}
	writer        chan struct{}
	seq, received uint64
	feedback      []feedback
	agent         bool
	peerID        string
	probeStamp    uint64
	probeStarted  time.Time
	lastProbe     time.Time
	aborts        map[int64]bool
	overflow      bool
	wake          chan struct{}
}

type flow struct {
	id         int64
	done       chan struct{}
	changed    chan struct{}
	tx         sender
	rx         receiver
	deliver    func([]byte, <-chan struct{}) error
	endpoint   net.Conn
	sendQueue  func() (int, error)
	lastQueued int
	end        func(error, uint64)
	timer      *time.Timer
	deadline   time.Time
}

func (f *flow) signal() {
	if f.changed != nil {
		close(f.changed)
		f.changed = nil
	}
}

func (f *flow) wait() <-chan struct{} {
	if f.changed == nil {
		f.changed = make(chan struct{})
	}
	return f.changed
}

var errProtocol = errors.New("invalid dual-credit flow control")

func New(b *Budget, agent bool, peerID string, stream DataStream, control func(*pb.Packet) error, fail func()) *Tunnel {
	klog.V(2).InfoS("Paired dual-credit tunnel", "agent", agent, "sharedLimitSlots", b.sharedLimit, "windowReserveSlots", b.windowLimit)
	t := &Tunnel{
		budget: b, agent: agent, peerID: peerID, stream: stream, control: control, fail: fail,
		aborts: make(map[int64]bool), flows: make(map[int64]*flow),
		done: make(chan struct{}), writer: make(chan struct{}, 1), wake: make(chan struct{}, 1),
	}
	t.retainPeer()
	return t
}

func (t *Tunnel) Run() {
	go t.sendFeedback()
	for {
		d, err := t.stream.Recv()
		if err != nil || !t.receive(d) {
			if err == nil {
				klog.ErrorS(errProtocol, "Invalid DATA sequence or payload", "sequence", d.GetSequence())
			}
			t.Close()
			return
		}
	}
}

func (t *Tunnel) Open(id int64, ready bool, deliver func([]byte, <-chan struct{}) error, end func(error, uint64)) error {
	return t.open(id, ready, deliver, nil, end)
}

func (t *Tunnel) OpenEndpoint(id int64, ready bool, conn net.Conn, end func(error, uint64)) error {
	return t.open(id, ready, nil, conn, end)
}

var ErrWindowLimit = errors.New("flow-control receive window budget exhausted")

func (t *Tunnel) open(id int64, ready bool, deliver func([]byte, <-chan struct{}) error, endpoint net.Conn, end func(error, uint64)) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || id <= 0 || t.flows[id] != nil {
		return errProtocol
	}
	if b := t.budget; b.windowLimit != 0 {
		b.mu.Lock()
		if windowCost > b.freeSlots() {
			b.mu.Unlock()
			if !t.agent {
				t.queueAbort(id)
			}
			return ErrWindowLimit
		}
		b.windowSlots += windowCost
		b.mu.Unlock()
	}
	f := &flow{id: id, done: make(chan struct{}), deliver: deliver, endpoint: endpoint, end: end}
	f.rx.windowSlots = initialDualSlots
	f.tx.windowSlots = initialDualSlots
	if t.budget.stallTimeout > 0 && endpoint != nil {
		f.sendQueue = socketSendQueue(endpoint)
	}
	f.tx.ready = ready
	f.rx.queue = make(chan []byte, privateSlots)
	t.flows[id] = f
	if !ready {
		t.watch(f)
	}
	go t.drain(f)
	return nil
}

func (t *Tunnel) Ready(id int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.flows[id] != nil {
		t.push(feedback{FlowControl: &pb.FlowControl{Kind: pb.FlowControl_READY, ConnectID: id}})
	}
}

func (t *Tunnel) Close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	close(t.done)
	w := &t.dual
	if w.idle != nil {
		w.idle.Stop()
	}
	if w.flush != nil {
		w.flush.Stop()
	}
	t.releaseShared(w.available)
	w.available = 0
	for _, f := range t.flows {
		t.remove(f, io.ErrUnexpectedEOF)
	}
	t.forgetPeer()
	t.mu.Unlock()
	t.fail()
}

func (t *Tunnel) Abort(id int64, err error) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.flows[id]; f != nil {
		// Endpoint EOF can race the last write's completion. Keep the
		// receiver alive until it records the delivery the peer awaits.
		if err == nil && f.rx.occupied != 0 {
			f.rx.closing = true
			return true
		}
		t.remove(f, err)
		return true
	}
	return false
}

func (t *Tunnel) remove(f *flow, err error) {
	if err != nil && !t.closed {
		t.queueAbort(f.id)
	}
	if err != nil && !t.closed && !errors.Is(err, context.Canceled) {
		klog.V(2).InfoS("Dual-credit connection terminated", "err", err, "agent", t.agent, "id", f.id)
	}
	delete(t.flows, f.id)
	if f.rx.stopped {
		side, peer := t.metricLabels()
		demotedFlows.WithLabelValues(side, peer).Dec()
	}
	if f.rx.sample != nil {
		f.rx.sample.Stop()
	}
	// A gracefully closing peer still needs the last delivery to settle
	// its writes, even if CLOSE reaches it before the next batch.
	if f.rx.update != nil && err != nil {
		t.dual.dirty.Remove(f.rx.update)
	}
	// A write in progress can outlive the flow. Drop its backlog before
	// making the slots available to another connection.
	close(f.done)
	f.rx.burst = nil
	close(f.rx.queue)
	for range f.rx.queue {
	}
	t.releaseShared(f.rx.debt)
	if b := t.budget; b.windowLimit != 0 {
		b.mu.Lock()
		b.windowSlots -= windowCost
		b.mu.Unlock()
	}
	if f.timer != nil {
		f.timer.Stop()
	}
	go f.end(err, f.tx.offset)
}

// Only time out flows with pending work, never idle connections.
func (t *Tunnel) watch(f *flow) {
	timeout := t.budget.stallTimeout
	if timeout <= 0 {
		return
	}
	if f.tx.ready && f.tx.settled() && f.rx.occupied == 0 {
		if f.timer != nil {
			f.timer.Stop()
			f.timer = nil
		}
		return
	}
	f.deadline = time.Now().Add(timeout)
	if f.timer != nil {
		return
	}
	interval := timeout
	if f.sendQueue != nil {
		interval = min(5*time.Second, max(time.Nanosecond, timeout/6))
	}
	var timer *time.Timer
	timer = time.AfterFunc(interval, func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.flows[f.id] != f || f.timer != timer {
			return
		}
		// Sample only stalled writes. A completion during the ioctl invalidates
		// the comparison because the next write can refill the socket.
		if f.sendQueue != nil && f.rx.occupied != 0 && time.Until(f.deadline) <= timeout-interval {
			delivered := f.rx.delivered
			t.mu.Unlock()
			queued, err := f.sendQueue()
			t.mu.Lock()
			if t.flows[f.id] != f || f.timer != timer {
				return
			}
			if err != nil {
				klog.V(4).InfoS("Cannot sample socket send queue", "id", f.id, "err", err)
			} else if delivered == f.rx.delivered {
				if queued < f.lastQueued {
					f.rx.drainSequence++
					t.queueDual(f)
					f.deadline = time.Now().Add(timeout)
				}
				f.lastQueued = queued
			}
		}
		if left := time.Until(f.deadline); left > 0 {
			timer.Reset(min(interval, left))
			return
		}
		t.remove(f, context.DeadlineExceeded)
		side, peer := t.metricLabels()
		windowEvents.WithLabelValues(side, peer, "stall_timeout").Inc()
	})
	f.timer = timer
}

// Finish waits for delivery so CLOSE cannot overtake DATA.
func (t *Tunnel) Finish(id int64) (uint64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for {
		f := t.flows[id]
		if f == nil {
			return 0, net.ErrClosed
		}
		f.tx.finishing = true
		if f.tx.ready && f.tx.settled() {
			return f.tx.offset, nil
		}
		wake := f.wait()
		t.mu.Unlock()
		select {
		case <-wake:
		case <-f.done:
		}
		t.mu.Lock()
	}
}

func (t *Tunnel) RemoteClose(id int64, final *uint64, abort bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	f := t.flows[id]
	if f == nil {
		return
	}
	if abort || final == nil || f.rx.offset != *final {
		t.remove(f, io.ErrUnexpectedEOF)
		return
	}
	f.rx.closing = true
	if f.rx.occupied == 0 {
		t.drained(f)
	}
}

func (s *sender) settled() bool {
	return s.spent == s.grant
}

func (t *Tunnel) drained(f *flow) {
	f.tx.finishing = true
	f.signal()
	if f.tx.settled() {
		t.remove(f, nil)
	}
}

func (t *Tunnel) queueAbort(id int64) {
	if t.aborts[id] || t.overflow {
		return
	}
	t.aborts[id] = true
	t.push(feedback{abort: id})
}

func (t *Tunnel) push(c feedback) {
	if len(t.feedback) >= 1023 || t.overflow {
		if !t.overflow {
			klog.ErrorS(errProtocol, "Dual-credit feedback queue exhausted", "sequence", t.received)
			t.overflow = true
			go t.Close()
		}
		return
	}
	t.feedback = append(t.feedback, c)
	t.wakeFeedback()
}

func (t *Tunnel) wakeFeedback() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

func (t *Tunnel) sendFeedback() {
	for {
		select {
		case <-t.done:
			return
		case <-t.wake:
		}
		for {
			t.mu.Lock()
			if t.closed || t.overflow {
				t.mu.Unlock()
				return
			}
			var record feedback
			if len(t.feedback) > 0 {
				record = t.feedback[0]
				t.feedback[0] = feedback{}
				t.feedback = t.feedback[1:]
			} else if t.dual.ready {
				record.FlowControl = t.nextDual()
			} else {
				t.mu.Unlock()
				break
			}
			c := record.FlowControl
			if record.abort != 0 {
				delete(t.aborts, record.abort)
			}
			t.mu.Unlock()
			var pkt *pb.Packet
			switch {
			case c != nil:
				t.mu.Lock()
				now := time.Now()
				if t.probeStarted.IsZero() || now.Sub(t.probeStarted) >= 30*time.Second {
					if now.Sub(t.lastProbe) >= 5*time.Second {
						t.probeStamp = uint64(now.UnixNano())
						t.probeStarted = now
						t.lastProbe = now
						c.SentAtUnixNano = t.probeStamp
					}
				}
				t.mu.Unlock()
				pkt = &pb.Packet{Type: pb.PacketType_FLOW_CONTROL, Payload: &pb.Packet_FlowControl{FlowControl: c}}
			case t.agent:
				pkt = &pb.Packet{Type: pb.PacketType_CLOSE_RSP, Payload: &pb.Packet_CloseResponse{CloseResponse: &pb.CloseResponse{ConnectID: record.abort, Abort: true, Error: "dual-credit connection aborted"}}}
			default:
				pkt = &pb.Packet{Type: pb.PacketType_CLOSE_REQ, Payload: &pb.Packet_CloseRequest{CloseRequest: &pb.CloseRequest{ConnectID: record.abort, Abort: true}}}
			}
			timer := time.AfterFunc(30*time.Second, t.Close)
			err := t.control(pkt)
			timer.Stop()
			if err != nil {
				t.Close()
				return
			}
		}
	}
}
