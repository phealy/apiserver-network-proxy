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

package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"k8s.io/apimachinery/pkg/util/wait"

	"sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
	"sigs.k8s.io/apiserver-network-proxy/pkg/agent"
	"sigs.k8s.io/apiserver-network-proxy/pkg/dualcredit"
	agentpb "sigs.k8s.io/apiserver-network-proxy/proto/agent"
	"sigs.k8s.io/apiserver-network-proxy/proto/header"
)

func checkErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func waitForTransport(t *testing.T, ready func() bool) {
	t.Helper()
	// The client shutdown check runs in Cleanup, after t.Context is canceled.
	err := wait.PollUntilContextTimeout(context.WithoutCancel(t.Context()), time.Millisecond, dialTestTimeout, true, func(context.Context) (bool, error) {
		return ready(), nil
	})
	checkErr(t, err)
}

func transportFixture(t *testing.T, serverMode, agentMode string) (*ProxyServer, *net.TCPListener) {
	t.Helper()
	return transportFixtureWithLimit(t, serverMode, agentMode, "")
}

func transportFixtureWithLimit(t *testing.T, serverMode, agentMode, limitedSide string) (*ProxyServer, *net.TCPListener) {
	t.Helper()
	s := newDialTestServer()
	budget := func(mode, side string) *dualcredit.Budget {
		opts := dualcredit.NewOptions()
		opts.Enabled = mode == "dual"
		opts.MemoryBytes = 0
		if side == limitedSide {
			opts.MemoryBytes = 1 << 20
		}
		checkErr(t, opts.Validate())
		return opts.Budget()
	}
	s.DualCreditBudget = budget(serverMode, "server")
	s.SetBackendDialTimeout(dialTestTimeout)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	checkErr(t, err)
	g := grpc.NewServer()
	agentpb.RegisterAgentServiceServer(g, s)
	go g.Serve(l)
	t.Cleanup(g.Stop)
	stop := make(chan struct{})
	cfg := agent.ClientSetConfig{
		Address: l.Addr().String(), AgentID: "dual-credit-test", DualCreditBudget: budget(agentMode, "agent"),
		ProbeInterval: time.Minute, SyncInterval: 10 * time.Millisecond, SyncIntervalCap: time.Second,
		XfrChannelSize: 10, DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
	}
	cs := cfg.NewAgentClientSet(nil, stop)
	cs.SetServerCounter(agent.NewResponseBasedCounter(cs))
	cs.Serve()
	t.Cleanup(func() {
		close(stop)
		waitForTransport(t, func() bool { return cs.ClientsCount() == 0 })
	})
	waitForTransport(t, func() bool {
		ready, _ := s.Readiness.Ready()
		return ready && cs.ClientsCount() == 1
	})
	b, err := s.getBackend("")
	checkErr(t, err)
	if (b.flow != nil) != (serverMode == agentMode && serverMode != "legacy") {
		t.Fatal("unexpected dual-credit negotiation result")
	}
	endpoint, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	checkErr(t, err)
	t.Cleanup(func() { endpoint.Close() })
	return s, endpoint
}

func TestDualCreditMemoryLimitRejectsOnlyNewDial(t *testing.T) {
	for _, side := range []string{"server", "agent"} {
		t.Run(side, func(t *testing.T) {
			s, l := transportFixtureWithLimit(t, "dual", "dual", side)
			conn, peer := dualCreditPair(t, s, l)
			// A 1 MiB limit allows 32 idle connections at two slots each.
			for range 31 {
				dualCreditPair(t, s, l)
			}
			_, err := s.DialContext(t.Context(), "tcp", l.Addr().String())
			if err == nil || !strings.Contains(err.Error(), dualcredit.ErrWindowLimit.Error()) {
				t.Fatalf("got %v, want error containing %q", err, dualcredit.ErrWindowLimit.Error())
			}
			rejected, err := l.AcceptTCP()
			checkErr(t, err)
			defer rejected.Close()
			checkErr(t, rejected.SetReadDeadline(time.Now().Add(dialTestTimeout)))
			_, err = rejected.Read(make([]byte, 1))
			if !errors.Is(err, io.EOF) {
				t.Fatalf("got %v, want %v", err, io.EOF)
			}
			if got := establishedCount(s); got != 32 {
				t.Fatalf("establishedCount(s) = %v, want %v", got, 32)
			}
			checkFlow(t, conn, peer, []byte("upload"))
			checkFlow(t, peer, conn, []byte("download"))
		})
	}
}

func dualCreditPair(t *testing.T, s *ProxyServer, l *net.TCPListener) (net.Conn, *net.TCPConn) {
	t.Helper()
	conn, err := s.DialContext(t.Context(), "tcp", l.Addr().String())
	checkErr(t, err)
	t.Cleanup(func() { conn.Close() })
	checkErr(t, l.SetDeadline(time.Now().Add(dialTestTimeout)))
	peer, err := l.AcceptTCP()
	checkErr(t, err)
	t.Cleanup(func() { peer.Close() })
	return conn, peer
}

func checkFlow(t *testing.T, src, dst net.Conn, payload []byte) {
	t.Helper()
	deadline := time.Now().Add(dialTestTimeout)
	checkErr(t, src.SetWriteDeadline(deadline))
	checkErr(t, dst.SetReadDeadline(deadline))
	n, err := src.Write(payload)
	checkErr(t, err)
	if n != len(payload) {
		t.Fatalf("wrote %d bytes, want %d", n, len(payload))
	}
	got := make([]byte, n)
	_, err = io.ReadFull(dst, got)
	checkErr(t, err)
	if !bytes.Equal(payload, got) {
		t.Fatal("received payload differs from sent payload")
	}
}

func TestDualCreditPairingRequiresSameTransport(t *testing.T) {
	s := newDialTestServer()
	s.DualCreditBudget = dualcredit.NewOptions().Budget()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	checkErr(t, err)
	g := grpc.NewServer()
	agentpb.RegisterAgentServiceServer(g, s)
	go g.Serve(l)
	t.Cleanup(g.Stop)
	dial := func() agentpb.AgentServiceClient {
		cc, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		checkErr(t, err)
		t.Cleanup(func() { cc.Close() })
		return agentpb.NewAgentServiceClient(cc)
	}
	ctx, cancel := context.WithTimeout(t.Context(), dialTestTimeout)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, header.AgentID, "test", header.FlowProtocol, header.DualCredit)
	first := dial()
	ctrl, err := first.Connect(ctx)
	checkErr(t, err)
	headers, err := ctrl.Header()
	checkErr(t, err)
	if got := len(headers.Get(header.TunnelID)); got != 1 {
		t.Fatalf("len(headers.Get(header.TunnelID)) = %v, want %v", got, 1)
	}
	ctx = metadata.AppendToOutgoingContext(ctx, header.TunnelID, headers.Get(header.TunnelID)[0])
	ready, _ := s.Readiness.Ready()
	if ready {
		t.Fatal("backend ready before DATA stream pairing")
	}
	reject := func(cl agentpb.AgentServiceClient) {
		stream, err := cl.ConnectData(ctx)
		checkErr(t, err)
		_, err = stream.Recv()
		if err == nil || !strings.Contains(err.Error(), "unmatched DATA stream") {
			t.Fatalf("got %v, want error containing %q", err, "unmatched DATA stream")
		}
	}
	reject(dial())
	stream, err := first.ConnectData(ctx)
	checkErr(t, err)
	reply, err := stream.Header()
	checkErr(t, err)
	if !slices.Equal(reply.Get(header.TunnelID), headers.Get(header.TunnelID)) {
		t.Fatal("DATA stream replied with a different tunnel ID")
	}
	waitForTransport(t, func() bool { ready, _ := s.Readiness.Ready(); return ready })
	reject(first)
	checkErr(t, stream.CloseSend())
	_, err = ctrl.Recv()
	if err == nil {
		t.Fatal("control stream remained open after DATA stream closed")
	}
	checkErr(t, ctx.Err())
}

func TestDualCreditNegotiation(t *testing.T) {
	for _, serverMode := range []string{"legacy", "dual"} {
		for _, agentMode := range []string{"legacy", "dual"} {
			t.Run(serverMode+"/"+agentMode, func(t *testing.T) {
				s, l := transportFixture(t, serverMode, agentMode)
				conn, peer := dualCreditPair(t, s, l)
				checkFlow(t, conn, peer, []byte("request"))
				checkFlow(t, peer, conn, []byte("response"))
				checkErr(t, peer.Close())
				_, err := conn.Read(make([]byte, 1))
				if !errors.Is(err, io.EOF) {
					t.Fatalf("got %v, want %v", err, io.EOF)
				}
			})
		}
	}
}

func dualCreditHTTPPair(t *testing.T, front *httptest.Server, l *net.TCPListener) (net.Conn, *net.TCPConn) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", front.Listener.Addr().String(), dialTestTimeout)
	checkErr(t, err)
	t.Cleanup(func() { conn.Close() })
	checkErr(t, conn.(*net.TCPConn).SetReadBuffer(64<<10))
	checkErr(t, conn.SetDeadline(time.Now().Add(dialTestTimeout)))
	_, err = fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", l.Addr(), l.Addr())
	checkErr(t, err)
	rsp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	checkErr(t, err)
	t.Cleanup(func() { rsp.Body.Close() })
	if got := rsp.StatusCode; got != http.StatusOK {
		t.Fatalf("rsp.StatusCode = %v, want %v", got, http.StatusOK)
	}
	checkErr(t, l.SetDeadline(time.Now().Add(dialTestTimeout)))
	peer, err := l.AcceptTCP()
	checkErr(t, err)
	t.Cleanup(func() { peer.Close() })
	return conn, peer
}

func TestDualCreditHTTPConnect(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	front := httptest.NewServer(&Tunnel{Server: s})
	t.Cleanup(front.Close)
	conn, peer := dualCreditHTTPPair(t, front, l)
	checkFlow(t, conn, peer, []byte("request"))
	checkFlow(t, peer, conn, []byte("response"))
	peer.Close()
	_, err := conn.Read(make([]byte, 1))
	if !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want %v", err, io.EOF)
	}
	waitForTransport(t, func() bool { return establishedCount(s) == 0 })
}

func TestDualCreditHTTPBlockedClient(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	s.SetBackendDialTimeout(time.Second)
	front := httptest.NewServer(&Tunnel{Server: s})
	t.Cleanup(front.Close)
	blocked, source := dualCreditHTTPPair(t, front, l)
	checkErr(t, source.SetWriteBuffer(32<<10))
	checkErr(t, source.SetWriteDeadline(time.Now().Add(time.Second)))
	n, err := source.Write(make([]byte, 16<<20))
	timeout, ok := errors.AsType[net.Error](err)
	if !ok || !timeout.Timeout() {
		t.Fatalf("wrote %d bytes: %v", n, err)
	}
	if n <= 10*dualcredit.Chunk {
		t.Fatalf("n = %v, want > %v", n, 10*dualcredit.Chunk)
	}
	conn, peer := dualCreditHTTPPair(t, front, l)
	checkFlow(t, peer, conn, []byte("new CONNECT"))
	checkErr(t, blocked.Close())
	waitForTransport(t, func() bool { return establishedCount(s) == 1 })
	checkFlow(t, conn, peer, []byte("healthy after abort"))
}

func TestDualCreditHTTPUploadEOF(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	front := httptest.NewServer(&Tunnel{Server: s})
	t.Cleanup(front.Close)
	conn, peer := dualCreditHTTPPair(t, front, l)
	want := bytes.Repeat([]byte("final upload block"), 8193)
	_, err := conn.Write(want)
	checkErr(t, err)
	checkErr(t, conn.(*net.TCPConn).CloseWrite())
	checkErr(t, peer.SetReadDeadline(time.Now().Add(dialTestTimeout)))
	got, err := io.ReadAll(peer)
	checkErr(t, err)
	if len(got) != len(want) {
		t.Fatalf("received %d bytes, want %d", len(got), len(want))
	}
	if !bytes.Equal(want, got) {
		t.Fatal("received payload differs from sent payload")
	}
	_, err = conn.Read(make([]byte, 1))
	if !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want %v", err, io.EOF)
	}
	if got := establishedCount(s); got != 0 {
		t.Fatalf("establishedCount(s) = %v, want %v", got, 0)
	}
}

func TestDualCreditGRPCDeliveryStopsWithFlow(t *testing.T) {
	for _, size := range []int{0, 1} {
		t.Run(fmt.Sprintf("queue-%d", size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := &grpcTestFrontend{ctx: t.Context(), sent: make(chan *client.Packet, 2)}
				g := &grpcFrontendStream{ProxyService_ProxyServer: stream, writeCh: make(chan frontendWrite, size), closed: make(chan struct{}), writerDone: make(chan struct{})}
				c := &ProxyClientConnection{frontend: &Frontend{stream: g}, backend: &Backend{}}
				p := &client.Packet{Type: client.PacketType_DATA}
				stopped := make(chan struct{})
				result := make(chan error, 1)
				go func() { result <- g.sendAndWait(c, p, stopped) }()
				synctest.Wait()
				if got := len(result); got != 0 {
					t.Fatalf("len(result) = %v, want %v", got, 0)
				}
				if got := len(g.writeCh); got != size {
					t.Fatalf("len(g.writeCh) = %v, want %v", got, size)
				}
				close(stopped)
				synctest.Wait()
				if got := len(result); got != 1 {
					t.Fatalf("len(result) = %v, want %v", got, 1)
				}
				if err := <-result; !errors.Is(err, net.ErrClosed) {
					t.Fatalf("got %v, want %v", err, net.ErrClosed)
				}
				if size > 0 {
					queued := <-g.writeCh
					if queued.delivery.packet.Load() != nil {
						t.Fatal("canceled delivery retained a packet")
					}
					g.writeCh <- queued
				}
				if g.isClosed() {
					t.Fatal("canceling one delivery closed the frontend")
				}
				go g.serveFrontendWrites()
				next := &client.Packet{Type: client.PacketType_DATA, Payload: &client.Packet_Data{Data: &client.Data{ConnectID: 2}}}
				checkErr(t, g.sendAndWait(c, next, make(chan struct{})))
				g.drain()
				if got := len(stream.sent); got != 1 {
					t.Fatalf("len(stream.sent) = %v, want %v", got, 1)
				}
				if <-stream.sent != next {
					t.Fatal("unexpected packet after canceled delivery")
				}
			})
		})
	}
}

func TestDualCreditGRPCStalledAndGracefulClose(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	ctx, cancel := context.WithCancel(metadata.NewIncomingContext(t.Context(), metadata.MD{}))
	f := &grpcTestFrontend{ctx: ctx, cancel: cancel, recv: make(chan *client.Packet, 1), sent: make(chan *client.Packet), done: make(chan struct{})}
	go func() { defer close(f.done); _ = s.Proxy(f) }()
	t.Cleanup(func() { cancel(); waitWriterSignal(t, f.done, "gRPC shutdown") })
	req := dialReqPkt(91)
	req.GetDialRequest().Address = l.Addr().String()
	f.recv <- req
	checkErr(t, l.SetDeadline(time.Now().Add(dialTestTimeout)))
	src, err := l.AcceptTCP()
	checkErr(t, err)
	defer src.Close()
	f.expect(t, client.PacketType_DIAL_RSP, "")
	payload := make([]byte, 64*dualcredit.Chunk)
	for i := range payload {
		payload[i] = byte(i >> 9)
	}
	checkErr(t, src.SetDeadline(time.Now().Add(dialTestTimeout)))
	_, err = src.Write(payload)
	checkErr(t, err)
	checkErr(t, src.CloseWrite())
	conn, peer := dualCreditPair(t, s, l)
	checkFlow(t, peer, conn, []byte("independent"))
	var got []byte
	for {
		select {
		case pkt := <-f.sent:
			if pkt.Type == client.PacketType_CLOSE_RSP {
				if msg := pkt.GetCloseResponse().Error; msg != "" {
					t.Fatalf("unexpected close error: %s", msg)
				}
				if pkt.GetCloseResponse().FinalOffset != nil {
					t.Fatal("forwarded a dual-credit final offset to the frontend")
				}
				if !bytes.Equal(payload, got) {
					t.Fatal("received payload differs from sent payload")
				}
				return
			}
			if got := pkt.Type; got != client.PacketType_DATA {
				t.Fatalf("pkt.Type = %v, want %v", got, client.PacketType_DATA)
			}
			if got := pkt.GetData().Sequence; got != 0 {
				t.Fatalf("pkt.GetData().Sequence = %v, want %v", got, 0)
			}
			got = append(got, pkt.GetData().Data...)
		case <-time.After(dialTestTimeout):
			t.Fatal("waiting for gRPC data or close")
		}
	}
}

func TestDualCreditUploadCloseDrains(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	conn, peer := dualCreditPair(t, s, l)
	want := make([]byte, 40*dualcredit.Chunk+7)
	for i := range want {
		want[i] = byte(i >> 8)
	}
	checkErr(t, conn.SetWriteDeadline(time.Now().Add(dialTestTimeout)))
	n, err := conn.Write(want)
	checkErr(t, err)
	if n != len(want) {
		t.Fatalf("wrote %d bytes, want %d", n, len(want))
	}
	checkErr(t, conn.Close())
	checkErr(t, peer.SetReadDeadline(time.Now().Add(dialTestTimeout)))
	got, err := io.ReadAll(peer)
	checkErr(t, err)
	if !bytes.Equal(want, got) {
		t.Fatal("received payload differs from sent payload")
	}
}

func TestDualCreditDisconnect(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	conn, peer := dualCreditPair(t, s, l)
	checkFlow(t, peer, conn, []byte("still healthy"))
	b, err := s.getBackend("")
	checkErr(t, err)
	b.Retire()
	waitForTransport(t, func() bool { return establishedCount(s) == 0 })
	checkErr(t, peer.SetReadDeadline(time.Now().Add(dialTestTimeout)))
	_, err = peer.Read(make([]byte, 1))
	if !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want %v", err, io.EOF)
	}
}

func establishedCount(s *ProxyServer) int {
	s.fmu.RLock()
	defer s.fmu.RUnlock()
	return s.getCount(s.established)
}

func TestDualCreditStalledReaders(t *testing.T) {
	for _, upload := range []bool{false, true} {
		t.Run(map[bool]string{false: "download", true: "upload"}[upload], func(t *testing.T) {
			count := 24
			if upload {
				count = 2
			}
			const probes = 64
			s, l := transportFixture(t, "dual", "dual")
			healthy, echo := dualCreditPair(t, s, l)
			type flow struct {
				src, dst net.Conn
				n        int
				err      error
			}
			flows := make([]flow, count)
			for i := range flows {
				conn, peer := dualCreditPair(t, s, l)
				if upload {
					checkErr(t, peer.SetReadBuffer(64<<10))
					flows[i] = flow{src: conn, dst: peer}
				} else {
					checkErr(t, peer.SetWriteBuffer(32<<10))
					flows[i] = flow{src: peer, dst: conn}
				}
			}
			payload := bytes.Repeat([]byte("0123456789abcdef"), 1<<20)
			for i := 0; i < len(payload); i += 8 {
				binary.LittleEndian.PutUint64(payload[i:], uint64(i))
			}
			var wg sync.WaitGroup
			for i := range flows {
				f := &flows[i]
				checkErr(t, f.src.SetWriteDeadline(time.Now().Add(time.Second)))
				wg.Go(func() { f.n, f.err = f.src.Write(payload) })
			}
			wg.Wait()
			for _, f := range flows {
				timeout, ok := errors.AsType[net.Error](f.err)
				if !ok || !timeout.Timeout() {
					t.Fatalf("expected backpressure, got %v after %d bytes", f.err, f.n)
				}
				if f.n < 10*dualcredit.Chunk {
					t.Fatalf("f.n = %v, want >= %v", f.n, 10*dualcredit.Chunk)
				}
			}
			checkFlow(t, healthy, echo, []byte("live"))
			checkFlow(t, echo, healthy, []byte("live"))
			for range probes {
				fresh, remote := dualCreditPair(t, s, l)
				checkFlow(t, remote, fresh, []byte("new dial"))
				checkFlow(t, fresh, remote, []byte("response"))
				checkErr(t, fresh.Close())
				checkErr(t, remote.Close())
			}
			for _, f := range flows {
				checkErr(t, f.dst.SetReadDeadline(time.Now().Add(dialTestTimeout)))
				got := make([]byte, f.n)
				_, err := io.ReadFull(f.dst, got)
				checkErr(t, err)
				if !bytes.Equal(payload[:f.n], got) {
					t.Fatal("received payload differs from sent payload")
				}
				checkFlow(t, f.src, f.dst, []byte("resumed"))
			}
		})
	}
}
