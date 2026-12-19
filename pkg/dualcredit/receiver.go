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
	"io"

	pb "sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
)

type receiver struct {
	dualReceiver
	queue            chan []byte
	burst            [][]byte
	offset, occupied uint64
	stopped, closing bool
}

func (t *Tunnel) receive(d *pb.Data) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || d == nil || d.Sequence != t.received+1 || d.Sequence == 0 || d.ConnectID <= 0 ||
		len(d.Data) == 0 || len(d.Data) > MaxFrame || d.Error != "" {
		return false
	}
	t.received = d.Sequence
	return t.admitDual(t.flows[d.ConnectID], d)
}

func (t *Tunnel) queueData(f *flow, d *pb.Data) {
	r := &f.rx
	r.offset += uint64(len(d.Data))
	if len(r.burst) != 0 || len(r.queue) == cap(r.queue) {
		r.burst = append(r.burst, d.Data)
	} else {
		r.queue <- d.Data
	}
	if f.timer == nil {
		t.watch(f)
	}
}

func (t *Tunnel) drain(f *flow) {
	for {
		select {
		case <-f.done:
			return
		case data := <-f.rx.queue:
			select {
			case <-f.done:
				return
			default:
			}
			written, err := f.write(data)
			if err != nil {
				t.Abort(f.id, err)
				return
			}
			t.mu.Lock()
			if t.flows[f.id] != f {
				t.mu.Unlock()
				return
			}
			t.complete(f, slotsFor(data), written)
			t.mu.Unlock()
		}
	}
}

func (f *flow) write(data []byte) (int, error) {
	if f.endpoint == nil {
		return len(data), f.deliver(data, f.done)
	}
	n, err := f.endpoint.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return n, err
}

func (t *Tunnel) complete(f *flow, cost uint64, written int) {
	r := &f.rx
	t.completeDual(f, cost, written)
	for len(r.burst) != 0 && len(r.queue) < cap(r.queue) {
		r.queue <- r.burst[0]
		r.burst[0] = nil
		r.burst = r.burst[1:]
	}
	if len(r.burst) == 0 {
		r.burst = nil
	}
	t.watch(f)
	if r.closing && r.occupied == 0 {
		t.drained(f)
	}
}
