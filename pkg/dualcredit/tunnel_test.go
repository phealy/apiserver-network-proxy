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
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/spf13/pflag"
	"google.golang.org/protobuf/proto"
	pb "sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
)

func checkErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func checkValue[T comparable](t *testing.T, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
}

type capture chan *pb.Data

func (c capture) Send(d *pb.Data) error   { c <- d; return nil }
func (c capture) Recv() (*pb.Data, error) { return nil, io.EOF }

func controlSamples(t *testing.T, side, peer string) uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	checkErr(t, err)
	for _, family := range families {
		if family.GetName() != "konnectivity_network_proxy_dual_credit_control_response_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["side"] == side && labels["peer_id"] == peer {
				return metric.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

func TestDualCloseDropsPeerMetrics(t *testing.T) {
	for _, side := range []string{"server", "agent"} {
		peer := "metric-close-" + side
		tun := New(newOptions(nil).Budget(), side == "agent", peer, nil, nil, func() {})
		replacement := New(newOptions(nil).Budget(), side == "agent", peer, nil, nil, func() {})
		windowEvents.WithLabelValues(side, peer, "demoted").Inc()
		windowSlots.WithLabelValues(side, peer).Observe(1)
		demotedFlows.WithLabelValues(side, peer).Inc()
		creditShortfalls.WithLabelValues(side, peer).Inc()
		controlResponse.WithLabelValues(side, peer).Observe(0.01)
		tun.Close()
		if controlSamples(t, side, peer) != 1 {
			t.Errorf("closing one tunnel removed metrics for connected %s", peer)
		}
		replacement.Close()
		families, err := prometheus.DefaultGatherer.Gather()
		checkErr(t, err)
		for _, family := range families {
			if !strings.HasPrefix(family.GetName(), "konnectivity_network_proxy_dual_credit_") {
				continue
			}
			for _, metric := range family.Metric {
				for _, label := range metric.Label {
					if label.GetName() == "peer_id" && label.GetValue() == peer {
						t.Errorf("%s retained metrics for closed %s", family.GetName(), peer)
					}
				}
			}
		}
	}
}

func TestControlEchoMeasuresPeerResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		serverBefore := controlSamples(t, "server", "test-agent-echo")
		agentBefore := controlSamples(t, "agent", "test-server-echo")
		serverPackets := make(chan *pb.Packet, 2)
		agentPackets := make(chan *pb.Packet, 2)
		server := New(newOptions(nil).Budget(), false, "test-agent-echo", nil, func(p *pb.Packet) error {
			serverPackets <- p
			return nil
		}, func() {})
		agent := New(newOptions(nil).Budget(), true, "test-server-echo", nil, func(p *pb.Packet) error {
			agentPackets <- p
			return nil
		}, func() {})
		defer server.Close()
		defer agent.Close()
		go server.sendFeedback()
		go agent.sendFeedback()
		checkErr(t, server.Open(1, true, func([]byte, <-chan struct{}) error { return nil }, func(error, uint64) {}))
		server.Ready(1)
		first := <-serverPackets
		wire, err := proto.Marshal(first)
		checkErr(t, err)
		first = new(pb.Packet)
		checkErr(t, proto.Unmarshal(wire, first))
		if first.GetFlowControl().SentAtUnixNano == 0 || !agent.Handle(first.GetFlowControl()) {
			t.Fatal("agent did not accept timestamped READY")
		}
		echo := <-agentPackets
		wire, err = proto.Marshal(echo)
		checkErr(t, err)
		echo = new(pb.Packet)
		checkErr(t, proto.Unmarshal(wire, echo))
		if echo.GetFlowControl().EchoSentAtUnixNano != first.GetFlowControl().SentAtUnixNano {
			t.Fatal("agent did not echo the server timestamp")
		}
		if !server.Handle(echo.GetFlowControl()) {
			t.Fatal("server did not accept echo")
		}
		reply := <-serverPackets
		if reply.GetFlowControl().EchoSentAtUnixNano != echo.GetFlowControl().SentAtUnixNano ||
			reply.GetFlowControl().SentAtUnixNano != 0 || !agent.Handle(reply.GetFlowControl()) {
			t.Fatal("server did not echo the agent timestamp without starting another probe")
		}
		if !server.Handle(echo.GetFlowControl()) {
			t.Fatal("server rejected duplicate feedback")
		}
		checkValue(t, controlSamples(t, "server", "test-agent-echo"), serverBefore+1)
		checkValue(t, controlSamples(t, "agent", "test-server-echo"), agentBefore+1)
		agent.Close()
		checkValue(t, controlSamples(t, "agent", "test-server-echo"), uint64(0))
	})
}

func testTunnel(t *testing.T, b *Budget, wire capture) *Tunnel {
	t.Helper()
	tun := New(b, false, "test-peer", wire, nil, func() {})
	t.Cleanup(tun.Close)
	checkErr(t, tun.Open(1, true, func([]byte, <-chan struct{}) error { return nil }, func(error, uint64) {}))
	return tun
}

func TestFlowStallTimeoutDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := newOptions(nil)
		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		opts.AddFlags(flags)
		checkErr(t, flags.Parse([]string{"--flow-stall-timeout=0"}))
		checkErr(t, opts.Validate())
		tun := testTunnel(t, opts.Budget(), make(capture, 1))
		checkErr(t, tun.Write(t.Context(), 1, []byte("pending")))
		time.Sleep(time.Hour)
		if !tun.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, Deliveries: []*pb.Delivery{{ConnectID: 1, DeliveredSlots: 1, WindowSlots: initialDualSlots}}}) {
			t.Fatal("rejected valid flow control")
		}
		n, err := tun.Finish(1)
		checkErr(t, err)
		checkValue(t, n, uint64(len("pending")))
	})
}

func TestDefaultStallTimeoutReclaimsBorrowedCredits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := newOptions(nil)
		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		opts.AddFlags(flags)
		checkErr(t, flags.Parse(nil))
		checkErr(t, opts.Validate())
		b := opts.Budget()
		tun := New(b, false, "test-peer", nil, nil, func() {})
		defer tun.Close()
		block := make(chan struct{})
		defer close(block)
		ended := make(chan error, 1)
		checkErr(t, tun.Open(1, true, func([]byte, <-chan struct{}) error { <-block; return nil }, func(err error, _ uint64) { ended <- err }))
		f := tun.flows[1]
		if !tun.receive(&pb.Data{ConnectID: 1, Sequence: 1, Data: []byte{1}}) {
			t.Fatal("rejected valid DATA")
		}
		synctest.Wait()
		if !tun.receive(&pb.Data{ConnectID: 1, Sequence: 2, Offset: 1, SharedSlots: 1, Data: []byte{2}}) {
			t.Fatal("rejected valid DATA")
		}
		if !tun.receive(&pb.Data{ConnectID: 1, Sequence: 3, Offset: 2, SharedSlots: 1, Data: []byte{3}}) {
			t.Fatal("rejected valid DATA")
		}
		checkValue(t, len(f.rx.queue), 1)
		checkValue(t, len(f.rx.burst), 1)
		if !tun.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: tun.dual.available}) {
			t.Fatal("rejected valid flow control")
		}
		time.Sleep(59 * time.Second)
		synctest.Wait()
		checkValue(t, len(ended), 0)
		b.mu.Lock()
		held := b.sharedUsed
		b.mu.Unlock()
		checkValue(t, held, 2)
		time.Sleep(time.Second)
		synctest.Wait()
		checkValue(t, len(ended), 1)
		if err := <-ended; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want %v", err, context.DeadlineExceeded)
		}
		checkValue(t, len(f.rx.queue), 0)
		if f.rx.burst != nil {
			t.Fatal("expected f.rx.burst to be nil")
		}
		checkValue(t, b.sharedUsed, 0)
	})
}

func TestFlowStallTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := newOptions(nil)
		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		opts.AddFlags(flags)
		checkErr(t, flags.Parse([]string{"--flow-stall-timeout=5s"}))
		checkErr(t, opts.Validate())
		tun := New(opts.Budget(), false, "test-peer", nil, nil, func() {})
		defer tun.Close()
		deliver := make(chan struct{})
		defer close(deliver)
		ended := make(chan error, 1)
		checkErr(t, tun.Open(1, true, func([]byte, <-chan struct{}) error { <-deliver; return nil }, func(err error, _ uint64) { ended <- err }))
		time.Sleep(time.Minute)
		if len(ended) != 0 {
			t.Fatal("idle connections should not expire")
		}
		for i := range uint64(2) {
			if !tun.receive(&pb.Data{ConnectID: 1, Sequence: i + 1, Offset: i, SharedSlots: uint32(i), Data: []byte{1}}) {
				t.Fatal("rejected valid DATA")
			}
		}
		time.Sleep(4 * time.Second)
		deliver <- struct{}{}
		synctest.Wait()
		time.Sleep(4 * time.Second)
		if len(ended) != 0 {
			t.Fatal("delivery should extend the deadline")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		checkValue(t, len(ended), 1)
		if err := <-ended; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want %v", err, context.DeadlineExceeded)
		}
	})
}

func TestFlowStallTimeoutValidation(t *testing.T) {
	if err := (Options{Enabled: true, StallTimeout: -time.Second}).Validate(); err == nil || !strings.Contains(err.Error(), "flow-stall-timeout") {
		t.Fatalf("got %v, want error containing %q", err, "flow-stall-timeout")
	}
}

func TestDualCreditOptions(t *testing.T) {
	t.Setenv(memoryEnv, "268435456")
	o := newOptions(nil)
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	o.AddFlags(flags)
	checkErr(t, flags.Parse(nil))
	checkErr(t, o.Validate())
	b := o.Budget()
	if b == nil {
		t.Fatal("expected b to be non-nil")
	}
	checkValue(t, b.sharedLimit*Chunk, 48<<20)
	checkValue(t, b.windowLimit*Chunk, 16<<20)
	checkErr(t, flags.Parse([]string{"--credit-based-transport=false"}))
	if o.Budget() != nil {
		t.Fatal("expected o.Budget() to be nil")
	}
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
		checkErr(t, tx.Write(t.Context(), 1, []byte("request")))
		if !rx.receive(<-wire) {
			t.Fatal("rejected valid DATA")
		}
		synctest.Wait()
		if !rx.Abort(1, nil) {
			t.Fatal("rejected valid flow abort")
		}
		tx.RemoteClose(1, new(uint64(0)), false)
		if !tx.Handle(dualFeedback(rx)) {
			t.Fatal("rejected valid flow control")
		}
		checkValue(t, len(tx.flows), 0)
	})
}

func TestRemoteCloseWhileAwaitingDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true}.Budget()
		wire := make(capture, 1)
		tx := New(b, true, "test-peer", wire, nil, func() {})
		defer tx.Close()
		ended := make(chan error, 1)
		if err := tx.Open(1, true, nil, func(err error, _ uint64) { ended <- err }); err != nil {
			t.Fatal(err)
		}
		if err := tx.Write(t.Context(), 1, []byte("response")); err != nil {
			t.Fatal(err)
		}
		rx := testTunnel(t, b, nil)
		if !rx.receive(<-wire) {
			t.Fatal("peer rejected response")
		}
		synctest.Wait()

		// The peer's CLOSE overtakes its batched delivery update.
		tx.RemoteClose(1, new(uint64), false)
		copied := make(chan error, 1)
		go func() {
			err := tx.CopyFrom(t.Context(), 1, nil, bytes.NewReader(nil).Read)
			tx.Abort(1, err)
			copied <- err
		}()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		written := make(chan error, 1)
		go func() { written <- tx.Write(ctx, 1, []byte("late")) }()
		synctest.Wait()
		if len(copied) != 0 || len(ended) != 0 || len(tx.feedback) != 0 {
			t.Fatal("sender aborted before the final delivery update")
		}
		cancel()
		if err := <-written; !errors.Is(err, context.Canceled) {
			t.Fatalf("late write returned %v, want context.Canceled", err)
		}
		if !tx.Handle(dualFeedback(rx)) {
			t.Fatal("sender rejected final delivery")
		}
		synctest.Wait()
		if err := <-copied; !errors.Is(err, net.ErrClosed) {
			t.Fatalf("CopyFrom returned %v, want net.ErrClosed", err)
		}
		select {
		case err := <-ended:
			if err != nil {
				t.Fatalf("graceful close: %v", err)
			}
		default:
			t.Fatal("sender still open after final delivery")
		}
	})
}

func TestDualEndpointEOFWhileWriteCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 1)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := New(opts.Budget(), true, "test-peer", nil, nil, func() {})
		defer rx.Close()
		written := make(chan struct{})
		ended := make(chan error, 1)
		checkErr(t, rx.Open(1, true, func([]byte, <-chan struct{}) error {
			<-written
			return nil
		}, func(err error, _ uint64) { ended <- err }))
		checkErr(t, tx.Write(t.Context(), 1, []byte("request")))
		if !rx.receive(<-wire) {
			t.Fatal("rejected valid DATA")
		}
		synctest.Wait()

		offset, err := rx.Finish(1)
		checkErr(t, err)
		if !rx.Abort(1, nil) {
			t.Fatal("rejected valid flow abort")
		}
		synctest.Wait()
		closedEarly := len(ended) != 0
		close(written)
		synctest.Wait()
		if closedEarly {
			t.Fatal("EOF overtook the pending write")
		}
		checkValue(t, len(ended), 1)
		checkErr(t, <-ended)
		tx.RemoteClose(1, &offset, false)
		if !tx.Handle(dualFeedback(rx)) {
			t.Fatal("rejected valid flow control")
		}
		checkValue(t, len(tx.flows), 0)
	})
}

func TestDualSharedBudgetAndIdleReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true, MemoryBytes: 1 << 20}.Budget()
		first := testTunnel(t, b, nil)
		second := testTunnel(t, b, nil)
		for _, tun := range []*Tunnel{first, second} {
			if !tun.receive(&pb.Data{ConnectID: 1, Sequence: 1, Data: []byte("private")}) {
				t.Fatal("rejected valid DATA")
			}
			synctest.Wait()
		}
		checkValue(t, b.sharedUsed, b.sharedLimit)
		checkValue(t, second.dual.available, 0)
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
		if !tx.Handle(firstGrant) {
			t.Fatal("rejected valid flow control")
		}
		time.Sleep(idleLease + 2*time.Millisecond)
		synctest.Wait()
		checkValue(t, b.sharedUsed, 0)
		if !second.receive(&pb.Data{ConnectID: 1, Sequence: 2, Offset: 7, Data: []byte("borrow")}) {
			t.Fatal("rejected valid DATA")
		}
		synctest.Wait()
		checkValue(t, second.dual.available, b.sharedLimit)
		second.Close()
		checkValue(t, b.sharedUsed, 0)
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
			if !rx.receive(&pb.Data{
				ConnectID: 1, Sequence: seq, Offset: offset,
				Data: data, SharedSlots: shared,
			}) {
				t.Fatal("rejected valid DATA")
			}
			offset += uint64(len(data))
			synctest.Wait()
		}
		send(frame[:Chunk], 0)
		initial := dualFeedback(rx).GrantTotal
		for range 15 {
			send(frame, MaxFrame/Chunk)
		}
		checkValue(t, dualFeedback(rx).GrantTotal, initial)
		// The last frame reaches 512 KiB spent but still holds its slots
		// when the receiver requests the refill.
		send(frame, MaxFrame/Chunk)
		checkValue(t, dualFeedback(rx).GrantTotal, initial+15*(MaxFrame/Chunk))
		checkValue(t, b.sharedUsed, b.sharedLimit-MaxFrame/Chunk)
	})
}

func TestDualWindowGrowthAndIdleDecay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 1)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := testTunnel(t, opts.Budget(), nil)
		checkErr(t, tx.Open(2, true, nil, func(error, uint64) {}))
		frame := make([]byte, frameLimit)
		send := func(data []byte) {
			t.Helper()
			checkErr(t, tx.Write(t.Context(), 1, data))
			if !rx.receive(<-wire) {
				t.Fatal("rejected valid DATA")
			}
		}
		feedback := func() {
			t.Helper()
			synctest.Wait()
			if !tx.Handle(dualFeedback(rx)) {
				t.Fatal("rejected valid flow control")
			}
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
			checkValue(t, tx.flows[1].tx.windowSlots*Chunk, uint64(want<<20))
			checkValue(t, tx.flows[2].tx.windowSlots*Chunk, 4<<20)
		}

		send(frame[:Chunk])
		feedback()
		checkValue(t, rx.budget.sharedUsed*Chunk, 4<<20)
		sample(2, 4)
		sample(2, 8)
		sample(4, 16)
		sample(8, 16)
		if rx.budget.sharedUsed > uint64(maxDualSlots) {
			t.Fatalf("rx.budget.sharedUsed = %v, want <= %v", rx.budget.sharedUsed, uint64(maxDualSlots))
		}
		if rx.budget.sharedUsed <= uint64(maxDualSlots/2) {
			t.Fatalf("rx.budget.sharedUsed = %v, want > %v", rx.budget.sharedUsed, uint64(maxDualSlots/2))
		}
		sample(0, 8)
		sample(0, 4)
		if !rx.Handle(dualFeedback(tx)) {
			t.Fatal("rejected valid flow control")
		}
		checkValue(t, rx.budget.sharedUsed, 0)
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
		if update(maxDualSlots+1, 0) {
			t.Fatal("accepted invalid window update")
		}
		if update(0, 0) {
			t.Fatal("accepted a zero-sized window")
		}
		if !update(maxDualSlots, 0) {
			t.Fatal("rejected valid window update")
		}
		frame := make([]byte, frameLimit)
		for range 2 * initialDualSlots / (MaxFrame / Chunk) {
			checkErr(t, tx.Write(t.Context(), 1, frame))
			<-wire
		}
		if !update(privateSlots, 0) {
			t.Fatal("rejected a one-slot window with DATA in flight")
		}
		done := make(chan error, 1)
		go func() { done <- tx.Write(t.Context(), 1, []byte("next")) }()
		synctest.Wait()
		checkValue(t, len(wire), 0)
		if !update(initialDualSlots, initialDualSlots) {
			t.Fatal("rejected valid window update")
		}
		synctest.Wait()
		checkValue(t, len(wire), 0)
		if !update(initialDualSlots, initialDualSlots+1) {
			t.Fatal("rejected valid window update")
		}
		checkErr(t, <-done)
		if !bytes.Equal((<-wire).Data, []byte("next")) {
			t.Fatal("unexpected delivered bytes")
		}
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
				checkValue(t, len(wire), 1)
				first := <-wire
				checkValue(t, len(first.Data), Chunk)
				checkValue(t, first.SharedSlots, 0)
				if !rx.receive(first) {
					t.Fatal("rejected valid DATA")
				}
				synctest.Wait()
				if !tx.Handle(dualFeedback(rx)) {
					t.Fatal("rejected valid flow control")
				}
				synctest.Wait()
				checkValue(t, len(wire), 1)
				next := <-wire
				checkValue(t, len(next.Data), tc.frame)
				checkValue(t, uint64(next.SharedSlots), slotsFor(next.Data)-1)
				if !rx.receive(next) {
					t.Fatal("rejected valid DATA")
				}
				synctest.Wait()
				if !tx.Handle(dualFeedback(rx)) {
					t.Fatal("rejected valid flow control")
				}
				synctest.Wait()
				if err := <-done; !errors.Is(err, io.EOF) {
					t.Fatalf("got %v, want %v", err, io.EOF)
				}
				checkValue(t, tx.budget.sharedUsed, 0)
				checkValue(t, rx.flows[1].rx.offset, uint64(Chunk+tc.frame))
			})
		})
	}
}

func TestDualAdaptiveFrameRequiresSharedCredit(t *testing.T) {
	b := Options{Enabled: true}.Budget()
	rx := New(b, false, "test-peer", nil, nil, func() {})
	defer rx.Close()
	checkErr(t, rx.Open(1, true, func([]byte, <-chan struct{}) error { return nil }, func(error, uint64) {}))
	if rx.receive(&pb.Data{
		ConnectID: 1, Sequence: 1,
		Data: make([]byte, Chunk+1),
	}) {
		t.Fatal("accepted invalid DATA")
	}
	checkValue(t, b.sharedUsed, 0)
}

func TestDualPrivateProgressWithSharedSlotsPinned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 2)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := New(opts.Budget(), true, "test-peer", nil, nil, func() {})
		defer rx.Close()
		rx.budget.sharedLimit = 1
		gate := make(chan struct{})
		defer close(gate)
		end := func(error, uint64) {}
		checkErr(t, rx.Open(1, true, func([]byte, <-chan struct{}) error { <-gate; return nil }, end))
		for range 2 {
			checkErr(t, tx.Write(t.Context(), 1, []byte("blocked")))
			if !rx.receive(<-wire) {
				t.Fatal("rejected valid DATA")
			}
			synctest.Wait()
			if !tx.Handle(dualFeedback(rx)) {
				t.Fatal("rejected valid flow control")
			}
		}
		checkValue(t, rx.flows[1].rx.debt, 1)
		checkErr(t, tx.Open(2, true, nil, end))
		var got bytes.Buffer
		checkErr(t, rx.Open(2, true, func(p []byte, _ <-chan struct{}) error { _, err := got.Write(p); return err }, end))
		want := bytes.Repeat([]byte("a"), 2*Chunk+1)
		done := make(chan error, 1)
		go func() { done <- tx.Write(t.Context(), 2, want) }()
		for range 3 {
			synctest.Wait()
			checkValue(t, len(wire), 1)
			frame := <-wire
			checkValue(t, frame.SharedSlots, 0)
			if !rx.receive(frame) {
				t.Fatal("rejected valid DATA")
			}
			synctest.Wait()
			if !tx.Handle(dualFeedback(rx)) {
				t.Fatal("rejected valid flow control")
			}
		}
		checkErr(t, <-done)
		if !bytes.Equal(got.Bytes(), want) {
			t.Fatal("unexpected delivered bytes")
		}
		checkValue(t, rx.flows[1].rx.debt, 1)
	})
}

func TestDualWindowsBorrowAcrossTunnels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true, MemoryBytes: 1 << 20}.Budget()
		first := New(b, true, "test-peer", nil, nil, func() {})
		second := New(b, true, "test-peer", nil, nil, func() {})
		defer first.Close()
		defer second.Close()
		open := func(tun *Tunnel, id int64) error {
			return tun.Open(id, true, func([]byte, <-chan struct{}) error { return nil }, func(error, uint64) {})
		}
		// Eight two-slot windows fit in the protected quarter of 64 slots.
		checkErr(t, open(first, 1))
		for id := int64(2); id <= 9; id++ {
			checkErr(t, open(second, id))
		}
		if !first.receive(&pb.Data{ConnectID: 1, Sequence: 1, Data: []byte("a")}) {
			t.Fatal("rejected valid DATA")
		}
		synctest.Wait()
		checkValue(t, dualFeedback(first).GrantTotal, 46)
		if err := open(second, 10); !errors.Is(err, ErrWindowLimit) {
			t.Fatalf("got %v, want %v", err, ErrWindowLimit)
		}

		if !first.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: 2}) {
			t.Fatal("rejected valid flow control")
		}
		checkErr(t, open(second, 10))
		if err := open(second, 11); !errors.Is(err, ErrWindowLimit) {
			t.Fatalf("got %v, want %v", err, ErrWindowLimit)
		}
		second.Close()
		if !first.receive(&pb.Data{ConnectID: 1, Sequence: 2, Offset: 1, Data: []byte("b")}) {
			t.Fatal("rejected valid DATA")
		}
		synctest.Wait()
		checkValue(t, first.dual.available, b.sharedLimit)
		first.Close()
		checkValue(t, b.sharedUsed, 0)
		checkValue(t, b.windowSlots, 0)
	})
}

func TestDualDemotionKeepsInFlightData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 16)
		tx := testTunnel(t, opts.Budget(), wire)
		rx := New(opts.Budget(), false, "test-peer", nil, nil, func() {})
		defer rx.Close()
		read := make(chan struct{})
		var delivered []byte
		checkErr(t, rx.Open(1, true, func(p []byte, _ <-chan struct{}) error {
			<-read
			delivered = append(delivered, p...)
			return nil
		}, func(error, uint64) {}))
		checkErr(t, tx.Write(t.Context(), 1, []byte{0}))
		if !rx.receive(<-wire) {
			t.Fatal("rejected valid DATA")
		}
		if !tx.Handle(dualFeedback(rx)) {
			t.Fatal("rejected valid flow control")
		}
		for i := range 3 {
			checkErr(t, tx.Write(t.Context(), 1, []byte{byte(1 + i)}))
		}
		time.Sleep(sampleInterval)
		synctest.Wait()
		if !tx.Handle(dualFeedback(rx)) {
			t.Fatal("rejected valid flow control")
		}
		if !tx.flows[1].tx.stopped {
			t.Fatal("expected tx.flows[1].tx.stopped to be true")
		}
		for range 3 {
			d := <-wire
			checkValue(t, d.SharedSlots, 1)
			if !rx.receive(d) {
				t.Fatal("rejected valid DATA")
			}
		}
		wait := make(chan error, 1)
		go func() { wait <- tx.Write(t.Context(), 1, []byte{4}) }()
		synctest.Wait()
		checkValue(t, len(wait), 0)
		for range 3 {
			read <- struct{}{}
		}
		synctest.Wait()
		if !tx.Handle(dualFeedback(rx)) {
			t.Fatal("rejected valid flow control")
		}
		synctest.Wait()
		checkValue(t, rx.flows[1].rx.debt, 0)
		if len(wait) != 0 {
			t.Fatal("the private window is still full")
		}
		read <- struct{}{}
		synctest.Wait()
		if !tx.Handle(dualFeedback(rx)) {
			t.Fatal("rejected valid flow control")
		}
		checkErr(t, <-wait)
		last := <-wire
		checkValue(t, last.SharedSlots, 0)
		if !rx.receive(last) {
			t.Fatal("rejected valid DATA")
		}
		close(read)
		synctest.Wait()
		if !bytes.Equal(delivered, []byte{0, 1, 2, 3, 4}) {
			t.Fatal("unexpected delivered bytes")
		}
		if !tx.Handle(dualFeedback(rx)) {
			t.Fatal("rejected valid flow control")
		}
		n, err := tx.Finish(1)
		checkErr(t, err)
		checkValue(t, n, 5)
	})
}

func TestDualUnfairAggregateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true}
		wire := make(capture, 1)
		tx := New(opts.Budget(), true, "test-peer", wire, nil, func() {})
		defer tx.Close()
		rx := New(opts.Budget(), false, "test-peer", nil, func(p *pb.Packet) error {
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
			checkErr(t, tx.Open(id, true, nil, end))
			checkErr(t, rx.Open(id, true, func(p []byte, _ <-chan struct{}) error {
				<-gates[i]
				got[i] = append(got[i], p[0])
				return nil
			}, end))
		}
		send := func(id int64, value byte) {
			checkErr(t, tx.Write(t.Context(), id, bytes.Repeat([]byte{value}, Chunk)))
			if !rx.receive(<-wire) {
				t.Fatal("rejected valid DATA")
			}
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
			checkValue(t, len(got[i]), 1+frames)
			tx.mu.Lock()
			demoted := tx.flows[int64(i+1)].tx.stopped
			tx.mu.Unlock()
			if !demoted {
				t.Fatal("expected demoted to be true")
			}
		}
		// Return the idle lease. An unrelated connection still has
		// a protected private window.
		time.Sleep(idleLease + 2*time.Millisecond)
		synctest.Wait()
		checkValue(t, tx.dual.unused, 0)
		checkErr(t, tx.Open(5, true, nil, end))
		healthy := make(chan byte, 1)
		checkErr(t, rx.Open(5, true, func(p []byte, _ <-chan struct{}) error { healthy <- p[0]; return nil }, end))
		send(5, 42)
		checkValue(t, <-healthy, 42)
		for _, gate := range gates {
			close(gate)
		}
		synctest.Wait()
		for _, data := range got {
			checkValue(t, len(data), 129)
			for j, value := range data {
				checkValue(t, value, byte(j))
			}
		}
		rx.Close()
		checkValue(t, rx.budget.sharedUsed, 0)
	})
}

func TestDualGradualRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true}.Budget()
		rx := New(b, false, "test-peer", nil, nil, func() {})
		defer rx.Close()
		before := testutil.ToFloat64(windowEvents.WithLabelValues("server", "test-peer", "demoted"))
		beforeProbe := testutil.ToFloat64(windowEvents.WithLabelValues("server", "test-peer", "probe_started"))
		gate := make(chan struct{})
		checkErr(t, rx.Open(1, true, func([]byte, <-chan struct{}) error { <-gate; return nil }, func(error, uint64) {}))
		var seq uint64
		send := func() {
			seq++
			if !rx.receive(&pb.Data{ConnectID: 1, Sequence: seq, Offset: (seq - 1) * Chunk, Data: make([]byte, Chunk)}) {
				t.Fatal("rejected valid DATA")
			}
		}
		send()
		time.Sleep(sampleInterval)
		synctest.Wait()
		if !dualFeedback(rx).Deliveries[0].Demoted {
			t.Fatal("expected dualFeedback(rx).Deliveries[0].Demoted to be true")
		}
		checkValue(t, testutil.ToFloat64(windowEvents.WithLabelValues("server", "test-peer", "demoted")), before+1)
		checkValue(t, testutil.ToFloat64(demotedFlows.WithLabelValues("server", "test-peer")), float64(1))
		close(gate)
		synctest.Wait()
		for i := range 4 {
			// Only one private frame may arrive in a sample at high RTT.
			send()
			synctest.Wait()
			time.Sleep(sampleInterval)
			synctest.Wait()
			batch := dualFeedback(rx)
			checkValue(t, len(batch.Deliveries), 1)
			checkValue(t, batch.Deliveries[0].Demoted, i < 3)
			checkValue(t, batch.Deliveries[0].WindowSlots, uint64(1+i/3))
		}
		burst := func(count int, want uint64) {
			t.Helper()
			for range count {
				send()
				synctest.Wait()
			}
			synctest.Wait()
			time.Sleep(sampleInterval)
			synctest.Wait()
			batch := dualFeedback(rx)
			checkValue(t, len(batch.Deliveries), 1)
			checkValue(t, batch.Deliveries[0].WindowSlots, want)
			checkValue(t, batch.Deliveries[0].Demoted, false)
		}
		burst(2, 4)
		burst(4, 8)
		burst(8, 12)
		burst(4, 12) // No backlog, but no throughput gain: keep the current limit.
		checkValue(t, testutil.ToFloat64(windowEvents.WithLabelValues("server", "test-peer", "probe_started")), beforeProbe+1)
		checkValue(t, testutil.ToFloat64(demotedFlows.WithLabelValues("server", "test-peer")), float64(0))
	})
}

func TestDualThrottledReaderKeepsSmallWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true}.Budget()
		wire := make(capture, 2)
		tx := testTunnel(t, b, wire)
		rx := New(b, false, "test-peer", nil, nil, func() {})
		defer rx.Close()
		permit := make(chan struct{})
		defer close(permit)
		checkErr(t, rx.Open(1, true, func([]byte, <-chan struct{}) error {
			<-permit
			return nil
		}, func(error, uint64) {}))
		send := func(shared uint32) {
			t.Helper()
			checkErr(t, tx.Write(t.Context(), 1, make([]byte, Chunk)))
			d := <-wire
			checkValue(t, d.SharedSlots, shared)
			if !rx.receive(d) {
				t.Fatal("rejected DATA")
			}
			synctest.Wait()
		}
		feedback := func() {
			t.Helper()
			if !rx.Handle(dualFeedback(tx)) || !tx.Handle(dualFeedback(rx)) {
				t.Fatal("rejected feedback")
			}
		}
		sample := func(window uint64, demoted bool) {
			t.Helper()
			permit <- struct{}{}
			synctest.Wait()
			time.Sleep(sampleInterval)
			synctest.Wait()
			feedback()
			checkValue(t, tx.flows[1].tx.windowSlots, window)
			checkValue(t, tx.flows[1].tx.stopped, demoted)
		}
		send(0)
		feedback()
		send(1)
		sample(1, true)
		sample(1, true)
		for range 2 {
			send(0)
			sample(1, true)
		}
		send(0)
		sample(2, false)
		send(0)
		feedback()
		send(1)
		sample(1, true)
		sample(1, true)
		for range 6 {
			send(0)
			sample(1, true)
		}
		send(0)
		sample(2, false)
	})
}

func TestDualAbortAndLateDataReleaseOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := Options{Enabled: true}.Budget()
		rx := New(b, false, "test-peer", nil, nil, func() {})
		defer rx.Close()
		gate := make(chan struct{})
		defer close(gate)
		checkErr(t, rx.Open(1, true, func([]byte, <-chan struct{}) error { <-gate; return nil }, func(error, uint64) {}))
		frame := func(seq uint64, shared uint32) bool {
			return rx.receive(&pb.Data{ConnectID: 1, Sequence: seq, Offset: seq - 1, Data: []byte{1}, SharedSlots: shared})
		}
		if !frame(1, 0) {
			t.Fatal("rejected valid frame")
		}
		if !frame(2, 1) {
			t.Fatal("rejected valid frame")
		}
		if !rx.Abort(1, context.Canceled) {
			t.Fatal("rejected valid flow abort")
		}
		if !frame(3, 1) {
			t.Fatal("rejected valid frame")
		}
		checkValue(t, b.sharedUsed, rx.dual.available)
		unused := b.sharedUsed
		if rx.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: unused + 1}) {
			t.Fatal("accepted invalid flow control")
		}
		if !rx.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: unused}) {
			t.Fatal("rejected valid flow control")
		}
		if !rx.Handle(&pb.FlowControl{Kind: pb.FlowControl_DUAL_CREDIT, ReturnedTotal: unused}) {
			t.Fatal("rejected valid flow control")
		}
		checkValue(t, b.sharedUsed, 0)
		if frame(4, 1) {
			t.Fatal("accepted invalid frame")
		}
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
				if err := o.Validate(); err == nil || !strings.Contains(err.Error(), memoryEnv) {
					t.Fatalf("got %v, want error containing %q", err, memoryEnv)
				}
				o.Enabled = false
				checkErr(t, o.Validate())
				return
			}
			checkErr(t, o.Validate())
			checkValue(t, o.Budget().sharedLimit*Chunk, tc.sharedBytes)
		})
	}
}
