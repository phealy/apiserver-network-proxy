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
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
	pb "sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
)

type capture chan *pb.Data

func (c capture) Send(d *pb.Data) error   { c <- d; return nil }
func (c capture) Recv() (*pb.Data, error) { return nil, io.EOF }

func testTunnel(t *testing.T, b *Budget, wire capture) *Tunnel {
	t.Helper()
	tun := New(b, false, wire, nil, func() {})
	t.Cleanup(tun.Close)
	require.NoError(t, tun.Open(1, true, func([]byte, <-chan struct{}) error { return nil }, func(error, uint64) {}))
	return tun
}

func TestFlowStallTimeoutDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := newOptions(nil)
		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		opts.AddFlags(flags)
		require.NoError(t, flags.Parse([]string{"--flow-stall-timeout=0"}))
		require.NoError(t, opts.Validate())
		tun := testTunnel(t, opts.Budget(), make(capture, 1))
		require.NoError(t, tun.Write(t.Context(), 1, []byte("pending")))
		time.Sleep(time.Hour)
		require.True(t, tun.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, Deliveries: []*pb.Delivery{{ConnectID: 1, DeliveredSlots: 1, WindowSlots: initialDualSlots}}}))
		n, err := tun.Finish(1)
		require.NoError(t, err)
		require.EqualValues(t, len("pending"), n)
	})
}

func TestDefaultStallTimeoutReclaimsBorrowedCredits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := newOptions(nil)
		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		opts.AddFlags(flags)
		require.NoError(t, flags.Parse(nil))
		require.NoError(t, opts.Validate())
		b := opts.Budget()
		tun := New(b, false, nil, nil, func() {})
		defer tun.Close()
		block := make(chan struct{})
		defer close(block)
		ended := make(chan error, 1)
		require.NoError(t, tun.Open(1, true, func([]byte, <-chan struct{}) error { <-block; return nil }, func(err error, _ uint64) { ended <- err }))
		f := tun.flows[1]
		require.True(t, tun.receive(&pb.Data{ConnectID: 1, Sequence: 1, Data: []byte{1}}))
		synctest.Wait()
		require.True(t, tun.receive(&pb.Data{ConnectID: 1, Sequence: 2, Offset: 1, SharedSlots: 1, Data: []byte{2}}))
		require.True(t, tun.receive(&pb.Data{ConnectID: 1, Sequence: 3, Offset: 2, SharedSlots: 1, Data: []byte{3}}))
		require.Len(t, f.rx.queue, 1)
		require.Len(t, f.rx.burst, 1)
		require.True(t, tun.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: tun.dual.available}))
		time.Sleep(59 * time.Second)
		synctest.Wait()
		require.Empty(t, ended)
		b.mu.Lock()
		held := b.sharedUsed
		b.mu.Unlock()
		require.EqualValues(t, 2, held)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Len(t, ended, 1)
		require.ErrorIs(t, <-ended, context.DeadlineExceeded)
		require.Empty(t, f.rx.queue)
		require.Nil(t, f.rx.burst)
		require.Zero(t, b.sharedUsed)
	})
}

func TestFlowStallTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := newOptions(nil)
		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		opts.AddFlags(flags)
		require.NoError(t, flags.Parse([]string{"--flow-stall-timeout=5s"}))
		require.NoError(t, opts.Validate())
		tun := New(opts.Budget(), false, nil, nil, func() {})
		defer tun.Close()
		deliver := make(chan struct{})
		defer close(deliver)
		ended := make(chan error, 1)
		require.NoError(t, tun.Open(1, true, func([]byte, <-chan struct{}) error { <-deliver; return nil }, func(err error, _ uint64) { ended <- err }))
		time.Sleep(time.Minute)
		require.Empty(t, ended, "idle connections should not expire")
		for i := range uint64(2) {
			require.True(t, tun.receive(&pb.Data{ConnectID: 1, Sequence: i + 1, Offset: i, SharedSlots: uint32(i), Data: []byte{1}}))
		}
		time.Sleep(4 * time.Second)
		deliver <- struct{}{}
		synctest.Wait()
		time.Sleep(4 * time.Second)
		require.Empty(t, ended, "delivery should extend the deadline")
		time.Sleep(time.Second)
		synctest.Wait()
		require.Len(t, ended, 1)
		require.ErrorIs(t, <-ended, context.DeadlineExceeded)
	})
}

func TestFlowStallTimeoutValidation(t *testing.T) {
	require.ErrorContains(t, (Options{Enabled: true, StallTimeout: -time.Second}).Validate(), "flow-stall-timeout")
}

func TestDualCreditOptions(t *testing.T) {
	t.Setenv(memoryEnv, "268435456")
	o := newOptions(nil)
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	o.AddFlags(flags)
	require.NoError(t, flags.Parse(nil))
	require.NoError(t, o.Validate())
	b := o.Budget()
	require.NotNil(t, b)
	require.EqualValues(t, 48<<20, b.sharedLimit*Chunk)
	require.EqualValues(t, 16<<20, b.windowLimit*Chunk)
	require.NoError(t, flags.Parse([]string{"--credit-based-transport=false"}))
	require.Nil(t, o.Budget())
}

func dualFeedback(tun *Tunnel) *pb.FlowControl {
	tun.mu.Lock()
	defer tun.mu.Unlock()
	return tun.nextDual()
}

func TestDualCloseBeforeFinalDeliveryBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 1)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := testTunnel(t, opts.Budget(), nil)
		require.NoError(t, tx.Write(t.Context(), 1, []byte("request")))
		require.True(t, rx.receive(<-wire))
		synctest.Wait()
		require.True(t, rx.Abort(1, nil))
		tx.RemoteClose(1, new(uint64(0)), false)
		require.True(t, tx.Handle(dualFeedback(rx)))
		require.Empty(t, tx.flows)
	})
}

func TestDualEndpointEOFWhileWriteCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 1)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := New(opts.Budget(), true, nil, nil, func() {})
		defer rx.Close()
		written := make(chan struct{})
		ended := make(chan error, 1)
		require.NoError(t, rx.Open(1, true, func([]byte, <-chan struct{}) error {
			<-written
			return nil
		}, func(err error, _ uint64) { ended <- err }))
		require.NoError(t, tx.Write(t.Context(), 1, []byte("request")))
		require.True(t, rx.receive(<-wire))
		synctest.Wait()

		offset, err := rx.Finish(1)
		require.NoError(t, err)
		require.True(t, rx.Abort(1, nil))
		synctest.Wait()
		closedEarly := len(ended) != 0
		close(written)
		synctest.Wait()
		require.False(t, closedEarly, "EOF overtook the pending write")
		require.Len(t, ended, 1)
		require.NoError(t, <-ended)
		tx.RemoteClose(1, &offset, false)
		require.True(t, tx.Handle(dualFeedback(rx)))
		require.Empty(t, tx.flows)
	})
}

func TestDualSharedBudgetAndIdleReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true, MemoryBytes: 1 << 20}.Budget()
		first := testTunnel(t, b, nil)
		second := testTunnel(t, b, nil)
		for _, tun := range []*Tunnel{first, second} {
			require.True(t, tun.receive(&pb.Data{ConnectID: 1, Sequence: 1, Data: []byte("private")}))
			synctest.Wait()
		}
		require.Equal(t, b.sharedLimit, b.sharedUsed)
		require.Zero(t, second.dual.available)
		tx := testTunnel(t, Options{Enabled: true}.Budget(), nil)
		go func() {
			tx.control = func(p *pb.Packet) error {
				if !first.Handle(p.GetFlowControl()) {
					t.Error("rejected idle credit return")
				}
				return nil
			}
			tx.sendFeedback()
		}()
		firstGrant := dualFeedback(first)
		firstGrant.Deliveries = nil
		require.True(t, tx.Handle(firstGrant))
		time.Sleep(idleLease + 2*time.Millisecond)
		synctest.Wait()
		require.Zero(t, b.sharedUsed)
		require.True(t, second.receive(&pb.Data{ConnectID: 1, Sequence: 2, Offset: 7, Data: []byte("borrow")}))
		synctest.Wait()
		require.Equal(t, b.sharedLimit, second.dual.available)
		second.Close()
		require.Zero(t, b.sharedUsed)
	})
}

func TestDualEarlyRefillSharesProcessBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true}.Budget()
		b.sharedLimit = initialDualSlots
		rx := testTunnel(t, b, nil)
		frame := make([]byte, MaxFrame)
		var seq, offset uint64
		send := func(data []byte, shared uint32) {
			t.Helper()
			seq++
			require.True(t, rx.receive(&pb.Data{
				ConnectID: 1, Sequence: seq, Offset: offset,
				Data: data, SharedSlots: shared,
			}))
			offset += uint64(len(data))
			synctest.Wait()
		}
		send(frame[:Chunk], 0)
		initial := dualFeedback(rx).GrantTotal
		for range 15 {
			send(frame, MaxFrame/Chunk)
		}
		require.Equal(t, initial, dualFeedback(rx).GrantTotal)
		// The last frame reaches 512 KiB spent but still holds its slots
		// when the receiver requests the refill.
		send(frame, MaxFrame/Chunk)
		require.Equal(t, initial+15*(MaxFrame/Chunk), dualFeedback(rx).GrantTotal)
		require.Equal(t, b.sharedLimit-MaxFrame/Chunk, b.sharedUsed)
	})
}

func TestDualWindowGrowthAndIdleDecay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 1)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := testTunnel(t, opts.Budget(), nil)
		require.NoError(t, tx.Open(2, true, nil, func(error, uint64) {}))
		frame := make([]byte, frameLimit)
		send := func(data []byte) {
			t.Helper()
			require.NoError(t, tx.Write(t.Context(), 1, data))
			require.True(t, rx.receive(<-wire))
		}
		feedback := func() {
			t.Helper()
			synctest.Wait()
			require.True(t, tx.Handle(dualFeedback(rx)))
		}
		sample := func(mib, want int) {
			t.Helper()
			for sent := 0; sent < mib<<20; sent += len(frame) {
				send(frame)
				feedback()
			}
			synctest.Wait()
			time.Sleep(sampleInterval)
			feedback()
			require.EqualValues(t, want<<20, tx.flows[1].tx.windowSlots*Chunk)
			require.EqualValues(t, 4<<20, tx.flows[2].tx.windowSlots*Chunk)
		}

		send(frame[:Chunk])
		feedback()
		require.EqualValues(t, 4<<20, rx.budget.sharedUsed*Chunk)
		sample(2, 4)
		sample(2, 8)
		sample(4, 16)
		sample(8, 16)
		require.LessOrEqual(t, rx.budget.sharedUsed, uint64(maxDualSlots))
		require.Greater(t, rx.budget.sharedUsed, uint64(maxDualSlots/2))
		sample(0, 8)
		sample(0, 4)
		require.True(t, rx.Handle(dualFeedback(tx)))
		require.Zero(t, rx.budget.sharedUsed)
	})
}

func TestDualWindowShrinkWhileFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := make(capture, 1)
		tx := testTunnel(t, Options{Enabled: true}.Budget(), wire)
		update := func(limit, delivered uint64) bool {
			return tx.Handle(&pb.FlowControl{
				Kind: pb.FlowControl_DUAL_CREDIT, GrantTotal: maxDualSlots,
				Deliveries: []*pb.Delivery{{ConnectID: 1, WindowSlots: limit, DeliveredSlots: delivered}},
			})
		}
		require.False(t, update(maxDualSlots+1, 0))
		require.True(t, update(maxDualSlots, 0))
		frame := make([]byte, frameLimit)
		for range 2 * initialDualSlots / (MaxFrame / Chunk) {
			require.NoError(t, tx.Write(t.Context(), 1, frame))
			<-wire
		}
		require.True(t, update(initialDualSlots, 0))
		done := make(chan error, 1)
		go func() { done <- tx.Write(t.Context(), 1, []byte("next")) }()
		synctest.Wait()
		require.Empty(t, wire)
		require.True(t, update(initialDualSlots, initialDualSlots))
		synctest.Wait()
		require.Empty(t, wire)
		require.True(t, update(initialDualSlots, initialDualSlots+1))
		require.NoError(t, <-done)
		require.Equal(t, []byte("next"), (<-wire).Data)
	})
}

func TestDualAdaptiveRead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shared uint64
		frame  int
	}{
		{"private only", 0, Chunk},
		{"borrowed", 8, MaxFrame - 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				opts := Options{Enabled: true, MemoryBytes: 1 << 20}
				wire := make(capture, 2)
				tx := testTunnel(t, opts.Budget(), wire)
				rx := testTunnel(t, opts.Budget(), nil)
				tx.budget.sharedLimit, rx.budget.sharedLimit = tc.shared, tc.shared
				conn, peer := net.Pipe()
				defer conn.Close()
				defer peer.Close()
				src := bytes.NewReader(bytes.Repeat([]byte{42}, Chunk+tc.frame))
				done := make(chan error, 1)
				go func() { done <- tx.CopyFrom(t.Context(), 1, conn, src.Read) }()
				synctest.Wait()
				require.Len(t, wire, 1)
				first := <-wire
				require.Len(t, first.Data, Chunk)
				require.Zero(t, first.SharedSlots)
				require.True(t, rx.receive(first))
				synctest.Wait()
				require.True(t, tx.Handle(dualFeedback(rx)))
				synctest.Wait()
				require.Len(t, wire, 1)
				next := <-wire
				require.Len(t, next.Data, tc.frame)
				require.EqualValues(t, slotsFor(next.Data)-1, next.SharedSlots)
				require.True(t, rx.receive(next))
				synctest.Wait()
				require.True(t, tx.Handle(dualFeedback(rx)))
				synctest.Wait()
				require.ErrorIs(t, <-done, io.EOF)
				require.Zero(t, tx.budget.sharedUsed)
				require.EqualValues(t, Chunk+tc.frame, rx.flows[1].rx.offset)
			})
		})
	}
}

func TestDualAdaptiveFrameRequiresSharedCredit(t *testing.T) {
	b := Options{Enabled: true}.Budget()
	rx := New(b, false, nil, nil, func() {})
	defer rx.Close()
	require.NoError(t, rx.Open(1, true, func([]byte, <-chan struct{}) error { return nil }, func(error, uint64) {}))
	require.False(t, rx.receive(&pb.Data{
		ConnectID: 1, Sequence: 1,
		Data: make([]byte, Chunk+1),
	}))
	require.Zero(t, b.sharedUsed)
}

func TestDualPrivateProgressWithSharedSlotsPinned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 2)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := New(opts.Budget(), true, nil, nil, func() {})
		defer rx.Close()
		rx.budget.sharedLimit = 1
		gate := make(chan struct{})
		defer close(gate)
		end := func(error, uint64) {}
		require.NoError(t, rx.Open(1, true, func([]byte, <-chan struct{}) error { <-gate; return nil }, end))
		for range 2 {
			require.NoError(t, tx.Write(t.Context(), 1, []byte("blocked")))
			require.True(t, rx.receive(<-wire))
			synctest.Wait()
			require.True(t, tx.Handle(dualFeedback(rx)))
		}
		require.EqualValues(t, 1, rx.flows[1].rx.debt)
		require.NoError(t, tx.Open(2, true, nil, end))
		var got bytes.Buffer
		require.NoError(t, rx.Open(2, true, func(p []byte, _ <-chan struct{}) error { _, err := got.Write(p); return err }, end))
		want := bytes.Repeat([]byte("a"), 2*Chunk+1)
		done := make(chan error, 1)
		go func() { done <- tx.Write(t.Context(), 2, want) }()
		for range 3 {
			synctest.Wait()
			require.Len(t, wire, 1)
			frame := <-wire
			require.Zero(t, frame.SharedSlots)
			require.True(t, rx.receive(frame))
			synctest.Wait()
			require.True(t, tx.Handle(dualFeedback(rx)))
		}
		require.NoError(t, <-done)
		require.Equal(t, want, got.Bytes())
		require.EqualValues(t, 1, rx.flows[1].rx.debt)
	})
}

func TestDualWindowsBorrowAcrossTunnels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true, MemoryBytes: 1 << 20}.Budget()
		first := New(b, true, nil, nil, func() {})
		second := New(b, true, nil, nil, func() {})
		defer first.Close()
		defer second.Close()
		open := func(tun *Tunnel, id int64) error {
			return tun.Open(id, true, func([]byte, <-chan struct{}) error { return nil }, func(error, uint64) {})
		}
		// Eight two-slot windows fit in the protected quarter of 64 slots.
		require.NoError(t, open(first, 1))
		for id := int64(2); id <= 9; id++ {
			require.NoError(t, open(second, id))
		}
		require.True(t, first.receive(&pb.Data{ConnectID: 1, Sequence: 1, Data: []byte("a")}))
		synctest.Wait()
		require.EqualValues(t, 46, dualFeedback(first).GrantTotal)
		require.ErrorIs(t, open(second, 10), ErrWindowLimit)

		require.True(t, first.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: 2}))
		require.NoError(t, open(second, 10))
		require.ErrorIs(t, open(second, 11), ErrWindowLimit)
		second.Close()
		require.True(t, first.receive(&pb.Data{ConnectID: 1, Sequence: 2, Offset: 1, Data: []byte("b")}))
		synctest.Wait()
		require.Equal(t, b.sharedLimit, first.dual.available)
		first.Close()
		require.Zero(t, b.sharedUsed)
		require.Zero(t, b.windowSlots)
	})
}

func TestDualDemotionKeepsInFlightData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 16)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := New(opts.Budget(), false, nil, nil, func() {})
		defer rx.Close()
		read := make(chan struct{})
		var delivered []byte
		require.NoError(t, rx.Open(1, true, func(p []byte, _ <-chan struct{}) error {
			<-read
			delivered = append(delivered, p...)
			return nil
		}, func(error, uint64) {}))
		require.NoError(t, tx.Write(t.Context(), 1, []byte{0}))
		require.True(t, rx.receive(<-wire))
		require.True(t, tx.Handle(dualFeedback(rx)))
		for i := range 3 {
			require.NoError(t, tx.Write(t.Context(), 1, []byte{byte(1 + i)}))
		}
		time.Sleep(sampleInterval)
		synctest.Wait()
		require.True(t, tx.Handle(dualFeedback(rx)))
		require.True(t, tx.flows[1].tx.stopped)
		for range 3 {
			d := <-wire
			require.EqualValues(t, 1, d.SharedSlots)
			require.True(t, rx.receive(d))
		}
		wait := make(chan error, 1)
		go func() { wait <- tx.Write(t.Context(), 1, []byte{4}) }()
		synctest.Wait()
		require.Empty(t, wait)
		for range 3 {
			read <- struct{}{}
		}
		synctest.Wait()
		require.True(t, tx.Handle(dualFeedback(rx)))
		synctest.Wait()
		require.Zero(t, rx.flows[1].rx.debt)
		require.Empty(t, wait, "the private window is still full")
		read <- struct{}{}
		synctest.Wait()
		require.True(t, tx.Handle(dualFeedback(rx)))
		require.NoError(t, <-wait)
		last := <-wire
		require.Zero(t, last.SharedSlots)
		require.True(t, rx.receive(last))
		close(read)
		synctest.Wait()
		require.Equal(t, []byte{0, 1, 2, 3, 4}, delivered)
		require.True(t, tx.Handle(dualFeedback(rx)))
		n, err := tx.Finish(1)
		require.NoError(t, err)
		require.EqualValues(t, 5, n)
	})
}

func TestDualUnfairAggregateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 1)
		tx := New(opts.Budget(), true, wire, nil, func() {})
		defer tx.Close()
		rx := New(opts.Budget(), false, nil, func(p *pb.Packet) error {
			if !tx.Handle(p.GetFlowControl()) {
				t.Error("invalid delivery batch")
			}
			return nil
		}, func() {})
		defer rx.Close()
		go rx.sendFeedback()
		end := func(error, uint64) {}
		var gates [4]chan struct{}
		var got [4][]byte
		for i := range gates {
			id := int64(i + 1)
			gates[i] = make(chan struct{})
			require.NoError(t, tx.Open(id, true, nil, end))
			require.NoError(t, rx.Open(id, true, func(p []byte, _ <-chan struct{}) error {
				<-gates[i]
				got[i] = append(got[i], p[0])
				return nil
			}, end))
		}
		send := func(id int64, value byte) {
			require.NoError(t, tx.Write(t.Context(), id, bytes.Repeat([]byte{value}, Chunk)))
			require.True(t, rx.receive(<-wire))
		}
		for i := range gates {
			send(int64(i+1), 0)
			gates[i] <- struct{}{}
		}
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		for j := 1; j <= 128; j++ {
			for i := range gates {
				send(int64(i+1), byte(j))
			}
		}
		// One 4 KiB token every 16 ms across all streams. The fourth
		// receives nothing, even while its siblings keep making progress.
		for tick := range 125 {
			time.Sleep(16 * time.Millisecond)
			i := 0
			switch tick % 25 {
			case 0, 5, 10, 15:
				i = 1
			case 20:
				i = 2
			}
			gates[i] <- struct{}{}
		}
		synctest.Wait()
		for i, frames := range []int{100, 20, 5, 0} {
			require.Len(t, got[i], 1+frames)
			tx.mu.Lock()
			demoted := tx.flows[int64(i+1)].tx.stopped
			tx.mu.Unlock()
			require.True(t, demoted)
		}
		// Return the idle lease. An unrelated connection still has
		// a protected private window.
		time.Sleep(idleLease + 2*time.Millisecond)
		synctest.Wait()
		require.Zero(t, tx.dual.unused)
		require.NoError(t, tx.Open(5, true, nil, end))
		healthy := make(chan byte, 1)
		require.NoError(t, rx.Open(5, true, func(p []byte, _ <-chan struct{}) error { healthy <- p[0]; return nil }, end))
		send(5, 42)
		require.EqualValues(t, 42, <-healthy)
		for _, gate := range gates {
			close(gate)
		}
		synctest.Wait()
		for _, data := range got {
			require.Len(t, data, 129)
			for j, value := range data {
				require.Equal(t, byte(j), value)
			}
		}
		rx.Close()
		require.Zero(t, rx.budget.sharedUsed)
	})
}

func TestDualPromotionAfterSustainedRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true}.Budget()
		rx := New(b, false, nil, nil, func() {})
		defer rx.Close()
		gate := make(chan struct{})
		require.NoError(t, rx.Open(1, true, func([]byte, <-chan struct{}) error { <-gate; return nil }, func(error, uint64) {}))
		var seq uint64
		send := func() {
			seq++
			require.True(t, rx.receive(&pb.Data{ConnectID: 1, Sequence: seq, Offset: (seq - 1) * Chunk, Data: make([]byte, Chunk)}))
		}
		send()
		time.Sleep(sampleInterval)
		synctest.Wait()
		require.True(t, dualFeedback(rx).Deliveries[0].Demoted)
		close(gate)
		synctest.Wait()
		for i := range 4 {
			// Only one private frame may arrive in a sample at high RTT.
			send()
			synctest.Wait()
			time.Sleep(sampleInterval)
			synctest.Wait()
			batch := dualFeedback(rx)
			require.Len(t, batch.Deliveries, 1)
			require.Equal(t, i < 3, batch.Deliveries[0].Demoted)
		}
	})
}

func TestDualAbortAndLateDataReleaseOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true}.Budget()
		rx := New(b, false, nil, nil, func() {})
		defer rx.Close()
		gate := make(chan struct{})
		defer close(gate)
		require.NoError(t, rx.Open(1, true, func([]byte, <-chan struct{}) error { <-gate; return nil }, func(error, uint64) {}))
		frame := func(seq uint64, shared uint32) bool {
			return rx.receive(&pb.Data{ConnectID: 1, Sequence: seq, Offset: seq - 1, Data: []byte{1}, SharedSlots: shared})
		}
		require.True(t, frame(1, 0))
		require.True(t, frame(2, 1))
		require.True(t, rx.Abort(1, context.Canceled))
		require.True(t, frame(3, 1))
		require.Equal(t, rx.dual.available, b.sharedUsed)
		unused := b.sharedUsed
		require.False(t, rx.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: unused + 1}))
		require.True(t, rx.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: unused}))
		require.True(t, rx.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: unused}))
		require.Zero(t, b.sharedUsed)
		require.False(t, frame(4, 1))
	})
}

func TestContainerMemoryLimit(t *testing.T) {
	for _, tc := range []struct {
		raw         string
		sharedBytes uint64
	}{
		{"", 64 << 20}, {"0", 64 << 20}, {"134217728", 24 << 20}, {"1073741824", 192 << 20},
		{"128Mi", 0}, {"-1", 0}, {"1024", 0}, {"18446744073709551616", 0},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			t.Setenv(memoryEnv, tc.raw)
			o := newOptions(nil)
			if tc.sharedBytes == 0 {
				require.ErrorContains(t, o.Validate(), memoryEnv)
				o.Enabled = false
				require.NoError(t, o.Validate())
				return
			}
			require.NoError(t, o.Validate())
			require.Equal(t, tc.sharedBytes, o.Budget().sharedLimit*Chunk)
		})
	}
}
