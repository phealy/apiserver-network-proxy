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
	"container/list"
	"time"

	"k8s.io/klog/v2"

	pb "sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
)

const (
	initialDualSlots = (4 << 20) / Chunk
	maxDualSlots     = (16 << 20) / Chunk
	dualBatchSize    = 128
	idleLease        = 250 * time.Millisecond
	sampleInterval   = 125 * time.Millisecond
)

// All fields are protected by Tunnel.mu. The process charges grants before
// advertising them, including credits still in transit in either direction.
type dualWindow struct {
	granted, available, returned   uint64
	peerGrant, unused, surrendered uint64
	changed                        chan struct{}
	lastSpend                      time.Time
	idle, flush                    *time.Timer
	dirty                          list.List
	ready                          bool
	echo                           uint64
}

type dualReceiver struct {
	debt, delivered   uint64
	windowSlots       uint64
	drainSequence     uint64
	update            *list.Element
	sample            *time.Timer
	written, previous uint64
	fast, probeDelay  int
}

func (t *Tunnel) dualSpace(s *sender) (private, total uint64) {
	outstanding := s.spent - s.grant
	private = privateSlots - min(privateSlots, outstanding)
	if s.stopped {
		return private, private
	}
	// A smaller window cannot revoke slots already spent on in-flight DATA.
	if outstanding >= s.windowSlots {
		return private, 0
	}
	return private, min(s.windowSlots-outstanding, private+t.dual.unused)
}

func (t *Tunnel) dualWait(f *flow) <-chan struct{} {
	s := &f.tx
	if s.stopped || s.spent-s.grant >= s.windowSlots {
		return f.wait()
	}
	if t.dual.changed == nil {
		t.dual.changed = make(chan struct{})
	}
	return t.dual.changed
}

func (t *Tunnel) wakeBorrowers() {
	if t.dual.changed != nil {
		close(t.dual.changed)
		t.dual.changed = nil
	}
}

func (t *Tunnel) spendDual(s *sender, d *pb.Data) {
	cost := slotsFor(d.Data)
	private, _ := t.dualSpace(s)
	extra := cost - min(cost, private)
	d.SharedSlots = uint32(min(extra, MaxFrame/Chunk))
	s.spent += cost
	if extra > 0 {
		t.dual.unused -= extra
		t.dual.lastSpend = time.Now()
	}
}

func (t *Tunnel) returnIdle() {
	t.mu.Lock()
	defer t.mu.Unlock()
	w := &t.dual
	if t.closed {
		return
	}
	if left := idleLease - time.Since(w.lastSpend); left > 0 {
		w.idle.Reset(left)
		return
	}
	w.idle = nil
	if w.unused > 0 {
		w.surrendered += w.unused
		w.unused = 0
		t.queueDual(nil)
	}
}

// Borrow on first traffic, not at tunnel creation. No lease is needed for
// the private window, even when another tunnel holds the entire pool.
func (t *Tunnel) refillDual(target uint64) {
	w := &t.dual
	// Refill after spending one eighth, leaving the rest to cover the round trip.
	if w.available > target*7/8 {
		return
	}
	n := t.budget.borrow(target-w.available, 1)
	if n < target-w.available {
		side, peer := t.metricLabels()
		creditShortfalls.WithLabelValues(side, peer).Inc()
	}
	if n != 0 {
		w.available += n
		w.granted += n
		t.queueDual(nil)
	}
}

func (b *Budget) borrow(want, minimum uint64) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := min(want, b.sharedLimit-b.sharedUsed, b.freeSlots())
	if n < minimum {
		return 0
	}
	b.sharedUsed += n
	return n
}

func (t *Tunnel) releaseShared(n uint64) {
	if n != 0 {
		b := t.budget
		b.mu.Lock()
		b.sharedUsed -= n
		b.mu.Unlock()
	}
}

func (t *Tunnel) handleDual(c *pb.FlowControl) bool {
	w := &t.dual
	if c.Kind != pb.FlowControl_DUAL_CREDIT || len(c.Deliveries) > dualBatchSize ||
		c.GrantTotal < w.peerGrant || c.ReturnedTotal < w.returned ||
		c.ReturnedTotal-w.returned > w.available {
		return false
	}
	if n := c.ReturnedTotal - w.returned; n > 0 {
		w.returned = c.ReturnedTotal
		w.available -= n
		t.releaseShared(n)
	}
	if n := c.GrantTotal - w.peerGrant; n > 0 {
		if n > maxDualSlots-w.unused {
			return false
		}
		w.peerGrant = c.GrantTotal
		w.unused += n
		if w.idle == nil {
			w.lastSpend = time.Now()
			w.idle = time.AfterFunc(idleLease, t.returnIdle)
		}
		t.wakeBorrowers()
	}
	for _, u := range c.Deliveries {
		if u == nil || u.WindowSlots < privateSlots || u.WindowSlots > maxDualSlots {
			return false
		}
		f := t.flows[u.ConnectID]
		if f == nil {
			continue
		}
		s := &f.tx
		if u.DeliveredSlots < s.grant || u.DeliveredSlots > s.spent || u.DrainSequence < s.drainSequence {
			return false
		}
		progress := u.DeliveredSlots > s.grant || (u.DrainSequence > s.drainSequence && s.spent > s.grant)
		s.drainSequence = u.DrainSequence
		s.windowSlots = u.WindowSlots
		s.grant, s.stopped = u.DeliveredSlots, u.Demoted
		if progress {
			t.watch(f)
		}
		f.signal()
		if f.rx.closing && f.rx.occupied == 0 {
			t.drained(f)
		}
	}
	if len(c.Deliveries) > 0 {
		t.wakeBorrowers()
	}
	return true
}

// Repay borrowed slots first. Demotion changes future admission only;
// ordered DATA already in flight remains funded and needs no replay.
func (t *Tunnel) admitDual(f *flow, d *pb.Data) bool {
	w := &t.dual
	n, extra := slotsFor(d.Data), uint64(d.SharedSlots)
	if extra > n || n-extra > privateSlots || extra > w.available {
		return false
	}
	w.available -= extra
	if f == nil {
		t.releaseShared(extra)
		t.queueAbort(d.ConnectID)
		return true
	}
	r := &f.rx
	r.debt += extra
	if r.closing || d.Offset != r.offset ||
		r.occupied+n > maxDualSlots || r.occupied+n-r.debt > privateSlots {
		t.remove(f, errProtocol)
		return true
	}
	r.occupied += n
	if r.sample == nil {
		r.sample = time.AfterFunc(sampleInterval, func() { t.sampleDual(f) })
	}
	if !r.stopped {
		t.refillDual(r.windowSlots)
	}
	t.queueData(f, d)
	return true
}

func (t *Tunnel) completeDual(f *flow, cost uint64, bytes int) {
	r := &f.rx
	f.lastQueued = 0
	n := min(cost, r.debt)
	r.debt -= n
	t.releaseShared(n)
	r.occupied -= cost
	r.delivered += cost
	if bytes > 0 {
		r.written += uint64(bytes)
	}
	t.queueDual(f)
}

// Sample each reader independently. A shared downstream limiter can give
// one flow the entire allowance while another makes no progress at all.
func (t *Tunnel) sampleDual(f *flow) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.flows[f.id] != f {
		return
	}
	r := &f.rx
	previous := r.windowSlots
	wasStopped := r.stopped
	if r.stopped {
		// An empty backlog under one private slot only warrants a small probe.
		if r.written > 0 && r.occupied == 0 {
			r.fast++
		} else {
			r.fast = 0
		}
		if r.fast >= max(4, r.probeDelay) {
			r.stopped = false
			r.windowSlots = 2
			r.previous = r.written
			r.fast = 0
			klog.V(3).InfoS("Dual credit promotion", "agent", t.agent, "id", f.id, "windowSlots", r.windowSlots)
		}
	} else if previous < initialDualSlots {
		switch {
		case r.occupied != 0 && r.written <= r.previous:
			r.windowSlots = max(privateSlots, previous/2)
			if r.windowSlots == privateSlots {
				r.stopped = true
				r.probeDelay = min(64, max(4, r.probeDelay*2))
				r.fast = 0
			}
		case r.written > r.previous && r.written >= previous*Chunk:
			r.windowSlots = min(initialDualSlots, previous+min(previous, 4))
		}
		r.previous = r.written
	} else {
		// Start large for new flows; keep the existing bulk-transfer window
		// scaling once a recovering flow has earned its way back to 4 MiB.
		fast := r.written >= 64<<10
		if fast {
			r.fast++
		} else {
			r.fast = 0
		}
		switch {
		case !fast && r.occupied != 0:
			r.stopped = true
			r.windowSlots = privateSlots
			r.fast = 0
			r.probeDelay = 4
			klog.V(3).InfoS("Dual credit demotion", "agent", t.agent, "id", f.id, "occupiedSlots", r.occupied, "borrowedSlots", r.debt)
		case r.fast >= 2 && r.written >= previous*Chunk/2:
			r.windowSlots = min(previous*2, maxDualSlots)
		case r.written < previous*Chunk/8:
			r.windowSlots = max(previous/2, initialDualSlots)
		}
	}
	if r.windowSlots != previous {
		side, peer := t.metricLabels()
		switch {
		case !wasStopped && r.stopped && previous < initialDualSlots:
			demotedFlows.WithLabelValues(side, peer).Inc()
			t.observeWindow("probe_failed", r.windowSlots)
		case !wasStopped && r.stopped:
			demotedFlows.WithLabelValues(side, peer).Inc()
			t.observeWindow("demoted", r.windowSlots)
		case wasStopped && !r.stopped:
			demotedFlows.WithLabelValues(side, peer).Dec()
			t.observeWindow("probe_started", r.windowSlots)
		case r.windowSlots > previous && previous < initialDualSlots:
			t.observeWindow("probe_grew", r.windowSlots)
		case r.windowSlots < previous && previous < initialDualSlots:
			t.observeWindow("probe_shrank", r.windowSlots)
		case r.windowSlots > previous:
			t.observeWindow("bulk_grew", r.windowSlots)
		default:
			t.observeWindow("bulk_shrank", r.windowSlots)
		}
		t.queueDual(f)
		if !r.stopped && previous < initialDualSlots && r.windowSlots > previous {
			t.refillDual(r.windowSlots)
		}
	}
	keepSampling := r.windowSlots > initialDualSlots || r.written >= initialDualSlots*Chunk/2
	progress := r.written > 0
	r.written = 0
	if !keepSampling && r.occupied == 0 && (!r.stopped || !progress) {
		r.sample = nil
		r.fast = 0
		return
	}
	r.sample.Reset(sampleInterval)
}

// One pending update per live flow, independent of the mandatory feedback
// queue. Batch many readers into a single control-stream send.
func (t *Tunnel) queueDual(f *flow) {
	w := &t.dual
	if f != nil && f.rx.update == nil {
		f.rx.update = w.dirty.PushBack(f)
	}
	if w.ready {
		return
	}
	if w.dirty.Len() >= dualBatchSize {
		w.ready = true
		t.wakeFeedback()
	} else if w.flush == nil {
		w.flush = time.AfterFunc(time.Millisecond, func() {
			t.mu.Lock()
			defer t.mu.Unlock()
			w.flush = nil
			w.ready = true
			t.wakeFeedback()
		})
	}
}

func (t *Tunnel) nextDual() *pb.FlowControl {
	w := &t.dual
	c := &pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, GrantTotal: w.granted, ReturnedTotal: w.surrendered, EchoSentAtUnixNano: w.echo}
	w.echo = 0
	for w.dirty.Len() > 0 && len(c.Deliveries) < dualBatchSize {
		f := w.dirty.Remove(w.dirty.Front()).(*flow)
		f.rx.update = nil
		c.Deliveries = append(c.Deliveries, &pb.Delivery{
			ConnectID: f.id, DeliveredSlots: f.rx.delivered, Demoted: f.rx.stopped,
			DrainSequence: f.rx.drainSequence, WindowSlots: f.rx.windowSlots,
		})
	}
	w.ready = w.dirty.Len() > 0
	return c
}
