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
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
	"sigs.k8s.io/apiserver-network-proxy/pkg/agent"
	"sigs.k8s.io/apiserver-network-proxy/pkg/dualcredit"
	agentpb "sigs.k8s.io/apiserver-network-proxy/proto/agent"
	"sigs.k8s.io/apiserver-network-proxy/proto/header"
)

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
		require.NoError(t, opts.Validate())
		return opts.Budget()
	}
	s.DualCreditBudget = budget(serverMode, "server")
	s.SetBackendDialTimeout(dialTestTimeout)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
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
		require.Eventually(t, func() bool { return cs.ClientsCount() == 0 }, dialTestTimeout, time.Millisecond)
	})
	require.Eventually(t, func() bool {
		ready, _ := s.Readiness.Ready()
		return ready && cs.ClientsCount() == 1
	}, dialTestTimeout, time.Millisecond)
	b, err := s.getBackend("")
	require.NoError(t, err)
	require.Equal(t, serverMode == agentMode && serverMode != "legacy", b.flow != nil)
	endpoint, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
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
			require.ErrorContains(t, err, dualcredit.ErrWindowLimit.Error())
			rejected, err := l.AcceptTCP()
			require.NoError(t, err)
			defer rejected.Close()
			require.NoError(t, rejected.SetReadDeadline(time.Now().Add(dialTestTimeout)))
			_, err = rejected.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF)
			require.Equal(t, 32, establishedCount(s))
			checkFlow(t, conn, peer, []byte("upload"))
			checkFlow(t, peer, conn, []byte("download"))
		})
	}
}

func dualCreditPair(t *testing.T, s *ProxyServer, l *net.TCPListener) (net.Conn, *net.TCPConn) {
	t.Helper()
	conn, err := s.DialContext(t.Context(), "tcp", l.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	require.NoError(t, l.SetDeadline(time.Now().Add(dialTestTimeout)))
	peer, err := l.AcceptTCP()
	require.NoError(t, err)
	t.Cleanup(func() { peer.Close() })
	return conn, peer
}

func checkFlow(t *testing.T, src, dst net.Conn, payload []byte) {
	t.Helper()
	deadline := time.Now().Add(dialTestTimeout)
	require.NoError(t, src.SetWriteDeadline(deadline))
	require.NoError(t, dst.SetReadDeadline(deadline))
	n, err := src.Write(payload)
	require.NoError(t, err)
	require.Equal(t, len(payload), n)
	got := make([]byte, n)
	_, err = io.ReadFull(dst, got)
	require.NoError(t, err)
	require.True(t, bytes.Equal(payload, got))
}

func TestDualCreditPairingRequiresSameTransport(t *testing.T) {
	s := newDialTestServer()
	s.DualCreditBudget = dualcredit.NewOptions().Budget()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	g := grpc.NewServer()
	agentpb.RegisterAgentServiceServer(g, s)
	go g.Serve(l)
	t.Cleanup(g.Stop)
	dial := func() agentpb.AgentServiceClient {
		cc, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { cc.Close() })
		return agentpb.NewAgentServiceClient(cc)
	}
	ctx, cancel := context.WithTimeout(t.Context(), dialTestTimeout)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, header.AgentID, "test", header.FlowProtocol, header.DualCredit)
	first := dial()
	ctrl, err := first.Connect(ctx)
	require.NoError(t, err)
	headers, err := ctrl.Header()
	require.NoError(t, err)
	require.Len(t, headers.Get(header.TunnelID), 1)
	ctx = metadata.AppendToOutgoingContext(ctx, header.TunnelID, headers.Get(header.TunnelID)[0])
	ready, _ := s.Readiness.Ready()
	require.False(t, ready)
	reject := func(cl agentpb.AgentServiceClient) {
		stream, err := cl.ConnectData(ctx)
		require.NoError(t, err)
		_, err = stream.Recv()
		require.ErrorContains(t, err, "unmatched DATA stream")
	}
	reject(dial())
	stream, err := first.ConnectData(ctx)
	require.NoError(t, err)
	reply, err := stream.Header()
	require.NoError(t, err)
	require.Equal(t, headers.Get(header.TunnelID), reply.Get(header.TunnelID))
	require.Eventually(t, func() bool { ready, _ := s.Readiness.Ready(); return ready }, dialTestTimeout, time.Millisecond)
	reject(first)
	require.NoError(t, stream.CloseSend())
	_, err = ctrl.Recv()
	require.Error(t, err)
	require.ErrorIs(t, ctx.Err(), nil)
}

func TestDualCreditNegotiation(t *testing.T) {
	for _, serverMode := range []string{"legacy", "dual"} {
		for _, agentMode := range []string{"legacy", "dual"} {
			t.Run(serverMode+"/"+agentMode, func(t *testing.T) {
				s, l := transportFixture(t, serverMode, agentMode)
				conn, peer := dualCreditPair(t, s, l)
				checkFlow(t, conn, peer, []byte("request"))
				checkFlow(t, peer, conn, []byte("response"))
				require.NoError(t, peer.Close())
				_, err := conn.Read(make([]byte, 1))
				require.ErrorIs(t, err, io.EOF)
			})
		}
	}
}

func dualCreditHTTPPair(t *testing.T, front *httptest.Server, l *net.TCPListener) (net.Conn, *net.TCPConn) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", front.Listener.Addr().String(), dialTestTimeout)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	require.NoError(t, conn.(*net.TCPConn).SetReadBuffer(64<<10))
	require.NoError(t, conn.SetDeadline(time.Now().Add(dialTestTimeout)))
	_, err = fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", l.Addr(), l.Addr())
	require.NoError(t, err)
	rsp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	require.NoError(t, err)
	t.Cleanup(func() { rsp.Body.Close() })
	require.Equal(t, http.StatusOK, rsp.StatusCode)
	require.NoError(t, l.SetDeadline(time.Now().Add(dialTestTimeout)))
	peer, err := l.AcceptTCP()
	require.NoError(t, err)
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
	require.ErrorIs(t, err, io.EOF)
	require.Eventually(t, func() bool { return establishedCount(s) == 0 }, dialTestTimeout, time.Millisecond)
}

func TestDualCreditHTTPBlockedClient(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	s.SetBackendDialTimeout(time.Second)
	front := httptest.NewServer(&Tunnel{Server: s})
	t.Cleanup(front.Close)
	blocked, source := dualCreditHTTPPair(t, front, l)
	require.NoError(t, source.SetWriteBuffer(32<<10))
	require.NoError(t, source.SetWriteDeadline(time.Now().Add(time.Second)))
	n, err := source.Write(make([]byte, 16<<20))
	timeout, ok := errors.AsType[net.Error](err)
	require.True(t, ok && timeout.Timeout(), "wrote %d bytes: %v", n, err)
	require.Greater(t, n, 10*dualcredit.Chunk)
	conn, peer := dualCreditHTTPPair(t, front, l)
	checkFlow(t, peer, conn, []byte("new CONNECT"))
	require.NoError(t, blocked.Close())
	require.Eventually(t, func() bool { return establishedCount(s) == 1 }, dialTestTimeout, time.Millisecond)
	checkFlow(t, conn, peer, []byte("healthy after abort"))
}

func TestDualCreditHTTPUploadEOF(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	front := httptest.NewServer(&Tunnel{Server: s})
	t.Cleanup(front.Close)
	conn, peer := dualCreditHTTPPair(t, front, l)
	want := bytes.Repeat([]byte("final upload block"), 8193)
	_, err := conn.Write(want)
	require.NoError(t, err)
	require.NoError(t, conn.(*net.TCPConn).CloseWrite())
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(dialTestTimeout)))
	got, err := io.ReadAll(peer)
	require.NoError(t, err)
	require.Equal(t, len(want), len(got))
	require.True(t, bytes.Equal(want, got))
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, establishedCount(s))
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
				require.Empty(t, result)
				require.Len(t, g.writeCh, size)
				close(stopped)
				synctest.Wait()
				require.Len(t, result, 1)
				require.ErrorIs(t, <-result, net.ErrClosed)
				if size > 0 {
					queued := <-g.writeCh
					require.Nil(t, queued.delivery.packet.Load())
					g.writeCh <- queued
				}
				require.False(t, g.isClosed())
				go g.serveFrontendWrites()
				next := &client.Packet{Type: client.PacketType_DATA, Payload: &client.Packet_Data{Data: &client.Data{ConnectID: 2}}}
				require.NoError(t, g.sendAndWait(c, next, make(chan struct{})))
				g.drain()
				require.Len(t, stream.sent, 1)
				require.Same(t, next, <-stream.sent)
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
	require.NoError(t, l.SetDeadline(time.Now().Add(dialTestTimeout)))
	src, err := l.AcceptTCP()
	require.NoError(t, err)
	defer src.Close()
	f.expect(t, client.PacketType_DIAL_RSP, "")
	payload := make([]byte, 64*dualcredit.Chunk)
	for i := range payload {
		payload[i] = byte(i >> 9)
	}
	require.NoError(t, src.SetDeadline(time.Now().Add(dialTestTimeout)))
	_, err = src.Write(payload)
	require.NoError(t, err)
	require.NoError(t, src.CloseWrite())
	conn, peer := dualCreditPair(t, s, l)
	checkFlow(t, peer, conn, []byte("independent"))
	var got []byte
	for {
		select {
		case pkt := <-f.sent:
			if pkt.Type == client.PacketType_CLOSE_RSP {
				require.Empty(t, pkt.GetCloseResponse().Error)
				require.Nil(t, pkt.GetCloseResponse().FinalOffset)
				require.True(t, bytes.Equal(payload, got))
				return
			}
			require.Equal(t, client.PacketType_DATA, pkt.Type)
			require.Zero(t, pkt.GetData().Sequence)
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
	require.NoError(t, conn.SetWriteDeadline(time.Now().Add(dialTestTimeout)))
	n, err := conn.Write(want)
	require.NoError(t, err)
	require.Equal(t, len(want), n)
	require.NoError(t, conn.Close())
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(dialTestTimeout)))
	got, err := io.ReadAll(peer)
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, got))
}

func TestDualCreditDisconnect(t *testing.T) {
	s, l := transportFixture(t, "dual", "dual")
	conn, peer := dualCreditPair(t, s, l)
	checkFlow(t, peer, conn, []byte("still healthy"))
	b, err := s.getBackend("")
	require.NoError(t, err)
	b.Retire()
	require.Eventually(t, func() bool { return establishedCount(s) == 0 }, dialTestTimeout, time.Millisecond)
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(dialTestTimeout)))
	_, err = peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

func establishedCount(s *ProxyServer) int {
	s.fmu.RLock()
	defer s.fmu.RUnlock()
	return s.getCount(s.established)
}

func heapBytes() int64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

func sampleDualCredit(t *testing.T, phase string) {
	t.Helper()
	if dir := os.Getenv("ANP_DUAL_CREDIT_PROFILES"); dir != "" {
		for _, name := range []string{"heap", "goroutine", "allocs"} {
			f, err := os.Create(filepath.Join(dir, phase+"."+name))
			require.NoError(t, err)
			require.NoError(t, pprof.Lookup(name).WriteTo(f, 0))
			require.NoError(t, f.Close())
		}
	}
}

// Run each subtest in a fresh process when comparing peak RSS.
func TestDualCreditScale(t *testing.T) {
	if os.Getenv("ANP_DUAL_CREDIT_SCALE") != "1" {
		t.Skip("set ANP_DUAL_CREDIT_SCALE=1 to run the loopback load test")
	}
	for _, transport := range []string{"legacy", "dual"} {
		for _, count := range []int{1, 64, 256, 1024, 4096} {
			t.Run(fmt.Sprintf("%s/%d", transport, count), func(t *testing.T) {
				s, l := transportFixture(t, transport, transport)
				go func() {
					for {
						c, err := l.AcceptTCP()
						if err != nil {
							return
						}
						go func() {
							defer c.Close()
							_, _ = io.Copy(c, c)
						}()
					}
				}()
				conns := make([]net.Conn, count)
				dials := make([]time.Duration, count)
				errs := make([]error, count)
				t.Cleanup(func() {
					for _, conn := range conns {
						if conn != nil {
							conn.Close()
						}
					}
				})
				base := heapBytes()
				goroutines := runtime.NumGoroutine()
				start := time.Now()
				var wg sync.WaitGroup
				parallel := make(chan struct{}, 32)
				for i := range count {
					parallel <- struct{}{}
					wg.Go(func() {
						defer func() { <-parallel }()
						begin := time.Now()
						conns[i], errs[i] = s.DialContext(t.Context(), "tcp", l.Addr().String())
						dials[i] = time.Since(begin)
					})
				}
				wg.Wait()
				elapsed := time.Since(start)
				for _, err := range errs {
					require.NoError(t, err)
				}
				slices.Sort(dials)
				idle := heapBytes()
				workers := runtime.NumGoroutine() - goroutines
				sampleDualCredit(t, "idle")
				const size = 64 << 10
				rounds := max(2, 1024/count)
				start = time.Now()
				for i, conn := range conns {
					wg.Go(func() {
						payload := bytes.Repeat([]byte{byte(i), byte(i >> 8)}, size/2)
						buf := make([]byte, size)
						if err := conn.SetDeadline(time.Now().Add(45 * time.Second)); err != nil {
							errs[i] = err
							return
						}
						for round := range rounds {
							payload[2] = byte(round)
							if _, err := conn.Write(payload); err != nil {
								errs[i] = err
								return
							}
							if _, err := io.ReadFull(conn, buf); err != nil {
								errs[i] = err
								return
							}
							if !bytes.Equal(payload, buf) {
								errs[i] = fmt.Errorf("bad echo stream %d round %d", i, round)
								return
							}
						}
					})
				}
				wg.Wait()
				duration := time.Since(start)
				failed := 0
				for _, err := range errs {
					if err != nil {
						failed++
					}
				}
				if failed > 0 {
					t.Logf("%d failed, established=%d", failed, establishedCount(s))
				}
				for _, err := range errs {
					require.NoError(t, err)
				}
				warm := heapBytes()
				sampleDualCredit(t, "warm")
				for i, conn := range conns {
					require.NoError(t, conn.Close())
					conns[i] = nil
				}
				t.Logf("transport=%s streams=%d dial/s=%.0f dial_p95=%s idle_heap_MiB=%.2f warm_heap_MiB=%.2f goroutines=%d echo_MiB/s=%.1f",
					transport, count, float64(count)/elapsed.Seconds(), dials[(count*95-1)/100],
					float64(idle-base)/(1<<20), float64(warm-base)/(1<<20), workers,
					float64(size*count*rounds)/(1<<20)/duration.Seconds())
			})
		}
	}
}

func TestDualCreditStalledReaders(t *testing.T) {
	for _, upload := range []bool{false, true} {
		t.Run(map[bool]string{false: "download", true: "upload"}[upload], func(t *testing.T) {
			count := 24
			if upload {
				count = 2
			}
			timeout := time.Second
			if os.Getenv("ANP_DUAL_CREDIT_SCALE") == "1" {
				count *= 5
				timeout = 4 * time.Second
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
					require.NoError(t, peer.SetReadBuffer(64<<10))
					flows[i] = flow{src: conn, dst: peer}
				} else {
					require.NoError(t, peer.SetWriteBuffer(32<<10))
					flows[i] = flow{src: peer, dst: conn}
				}
			}
			payload := bytes.Repeat([]byte("0123456789abcdef"), 1<<20)
			for i := 0; i < len(payload); i += 8 {
				binary.LittleEndian.PutUint64(payload[i:], uint64(i))
			}
			before := heapBytes()
			var wg sync.WaitGroup
			for i := range flows {
				f := &flows[i]
				require.NoError(t, f.src.SetWriteDeadline(time.Now().Add(timeout)))
				wg.Go(func() { f.n, f.err = f.src.Write(payload) })
			}
			wg.Wait()
			for _, f := range flows {
				timeout, ok := errors.AsType[net.Error](f.err)
				require.True(t, ok && timeout.Timeout(), "expected backpressure, got %v after %d bytes", f.err, f.n)
				require.GreaterOrEqual(t, f.n, 10*dualcredit.Chunk)
			}
			stalled := heapBytes()
			t.Logf("%d stalled, retained heap delta %.2f MiB", count, float64(stalled-before)/(1<<20))
			checkFlow(t, healthy, echo, []byte("live"))
			checkFlow(t, echo, healthy, []byte("live"))
			var latencies []time.Duration
			for range probes {
				start := time.Now()
				fresh, remote := dualCreditPair(t, s, l)
				latencies = append(latencies, time.Since(start))
				checkFlow(t, remote, fresh, []byte("new dial"))
				checkFlow(t, fresh, remote, []byte("response"))
				require.NoError(t, fresh.Close())
				require.NoError(t, remote.Close())
			}
			slices.Sort(latencies)
			t.Logf("%d new dials while stalled, p95=%s max=%s", probes, latencies[(probes*95-1)/100], latencies[probes-1])
			for _, f := range flows {
				require.NoError(t, f.dst.SetReadDeadline(time.Now().Add(dialTestTimeout)))
				got := make([]byte, f.n)
				_, err := io.ReadFull(f.dst, got)
				require.NoError(t, err)
				require.True(t, bytes.Equal(payload[:f.n], got))
				checkFlow(t, f.src, f.dst, []byte("resumed"))
			}
		})
	}
}
