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
	"context"
	"errors"
	"net"
	"os"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	"sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
	"sigs.k8s.io/apiserver-network-proxy/pkg/dualcredit"
	"sigs.k8s.io/apiserver-network-proxy/pkg/server/metrics"
	"sigs.k8s.io/apiserver-network-proxy/proto/agent"
	"sigs.k8s.io/apiserver-network-proxy/proto/header"
)

type pendingPair struct {
	backend *Backend
	data    chan agent.AgentService_ConnectDataServer
}

func (s *ProxyServer) negotiate(b *Backend, h metadata.MD) error {
	ctx := b.Context()
	md, _ := metadata.FromIncomingContext(ctx)
	if s.DualCreditBudget == nil || !slices.Equal(md.Get(header.FlowProtocol), []string{header.DualCredit}) {
		return b.conn.SendHeader(h)
	}
	id := uuid.NewString()
	p := &pendingPair{backend: b, data: make(chan agent.AgentService_ConnectDataServer)}
	s.pairMu.Lock()
	if len(s.pairs) >= 1024 {
		s.pairMu.Unlock()
		return errors.New("dual-credit pairing unavailable")
	}
	if s.pairs == nil {
		s.pairs = make(map[string]*pendingPair)
	}
	s.pairs[id] = p
	s.pairMu.Unlock()
	defer func() { s.pairMu.Lock(); delete(s.pairs, id); s.pairMu.Unlock() }()
	h.Set(header.FlowProtocol, header.DualCredit)
	h.Set(header.TunnelID, id)
	if err := b.conn.SendHeader(h); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return errors.New("dual-credit pairing timed out")
	case data := <-p.data:
		b.tunnelID = id
		b.flow = dualcredit.New(s.DualCreditBudget, false, data, func(pkt *client.Packet) error { return b.sendControl(ctx, pkt) }, b.Retire)
		return nil
	}
}

func (s *ProxyServer) ConnectData(stream agent.AgentService_ConnectDataServer) error {
	ctx := stream.Context()
	md, _ := metadata.FromIncomingContext(ctx)
	ids := md.Get(header.TunnelID)
	if s.DualCreditBudget == nil || len(ids) != 1 || !slices.Equal(md.Get(header.FlowProtocol), []string{header.DualCredit}) {
		return errors.New("invalid DATA headers")
	}
	if s.AgentAuthenticationOptions.Enabled {
		if err := s.authenticateAgentViaToken(ctx); err != nil {
			return err
		}
	}
	s.pairMu.Lock()
	p := s.pairs[ids[0]]
	if p == nil || !samePeer(p.backend.Context(), ctx) {
		s.pairMu.Unlock()
		return errors.New("unmatched DATA stream")
	}
	delete(s.pairs, ids[0])
	s.pairMu.Unlock()
	control := p.backend.Context()
	if err := stream.SendHeader(metadata.Pairs(header.TunnelID, ids[0], header.FlowProtocol, header.DualCredit)); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-control.Done():
		return control.Err()
	case p.data <- stream:
	}
	select {
	case <-ctx.Done():
		p.backend.Retire()
		return ctx.Err()
	case <-control.Done():
		return control.Err()
	case <-p.backend.Done():
		return nil
	}
}

func samePeer(a, b context.Context) bool {
	x, ok := peer.FromContext(a)
	y, other := peer.FromContext(b)
	if !ok || !other || a.Err() != nil || x.Addr == nil || x.Addr != y.Addr || x.LocalAddr != y.LocalAddr {
		return false
	}
	left, _ := metadata.FromIncomingContext(a)
	right, _ := metadata.FromIncomingContext(b)
	for _, key := range []string{header.AgentID, header.AgentIdentifiers, header.AuthenticationTokenContextKey} {
		if !slices.Equal(left.Get(key), right.Get(key)) {
			return false
		}
	}
	return true
}

func (s *ProxyServer) openDualCredit(b *Backend, c *ProxyClientConnection, pkt *client.Packet) {
	id := c.connectID
	deliver := func(data []byte) error {
		if dst, ok := c.frontend.stream.(*serverConn); ok {
			return dst.consume(data)
		}
		p := &client.Packet{Type: client.PacketType_DATA, Payload: &client.Packet_Data{Data: &client.Data{ConnectID: id, Data: data}}}
		if dst, ok := c.frontend.stream.(*grpcFrontendStream); ok {
			done := make(chan struct{})
			dst.completed.Store(p, done)
			defer dst.completed.Delete(p)
			if err := c.send(p); err != nil {
				return err
			}
			select {
			case <-done:
				return nil
			case <-dst.closed:
				return net.ErrClosed
			case <-b.Done():
				return net.ErrClosed
			}
		}
		return c.send(p)
	}
	end := func(err error, _ uint64) {
		if s.removeEstablished(b.connectionKey(), id) == nil {
			return
		}
		metrics.Metrics.ObserveEstablishedConnectionsClosed(metrics.ConnectionClosedCloseResponse, 1)
		resp := &client.CloseResponse{ConnectID: id}
		if err != nil {
			resp.Error = err.Error()
			if h, ok := c.frontend.stream.(*httpConnectStream); ok {
				if tcp, ok := h.conn.(*net.TCPConn); ok {
					_ = tcp.SetLinger(0)
				}
				h.close()
				return
			}
		}
		_ = c.send(&client.Packet{Type: client.PacketType_CLOSE_RSP, Payload: &client.Packet_CloseResponse{CloseResponse: resp}})
	}
	var err error
	if h, ok := c.frontend.stream.(*httpConnectStream); ok {
		h.dual = b.flow
		err = b.flow.OpenEndpoint(id, true, h.conn, end)
	} else {
		err = b.flow.Open(id, true, deliver, end)
	}
	if err != nil {
		if !errors.Is(err, dualcredit.ErrWindowLimit) {
			b.Retire()
			return
		}
		if s.removeEstablished(b.connectionKey(), id) != nil {
			metrics.Metrics.ObserveDialFailure(metrics.DialFailureErrorResponse)
			resp := pkt.GetDialResponse()
			resp.ConnectID, resp.Error = 0, err.Error()
			go func() { _ = c.send(pkt) }()
		}
		return
	}
	go func() {
		if err := c.send(pkt); err != nil {
			b.flow.Abort(id, err)
			return
		}
		d := time.Since(c.start)
		b.observeDial(d, time.Now())
		metrics.Metrics.ObserveDialLatency(d)
		b.flow.Ready(id)
	}()
}

func (b *Backend) finishUpload(id int64) {
	offset, err := b.flow.Finish(id)
	if err != nil {
		return
	}
	pkt := newCloseRequestPacket(id)
	pkt.GetCloseRequest().FinalOffset = &offset
	if b.sendControl(b.Context(), pkt) != nil {
		b.Retire()
	}
}

func (sc *serverConn) consume(data []byte) error {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.closed {
		return net.ErrClosed
	}

	sc.rdata = data
	sc.cond.Broadcast()
	for !sc.closed && len(sc.rdata) > 0 {
		sc.cond.Wait()
	}
	if sc.closed {
		return net.ErrClosed
	}
	return nil
}

func (sc *serverConn) writeDualCredit(data []byte) (int, error) {
	ctx, cancel := context.WithCancel(sc.ctx)
	defer cancel()
	t := sc.backend.flow
	var n int
	done := make(chan error, 1)
	sc.mu.Lock()
	if sc.closed {
		sc.mu.Unlock()
		return 0, net.ErrClosed
	}
	if !sc.writeDeadline.IsZero() && !time.Now().Before(sc.writeDeadline) {
		sc.mu.Unlock()
		return 0, os.ErrDeadlineExceeded
	}
	id := sc.connID
	sc.mu.Unlock()
	go func() { done <- t.WriteCount(ctx, id, data, &n) }()
	for {
		sc.mu.Lock()
		deadline, changed := sc.writeDeadline, sc.writeDeadlineChanged
		sc.mu.Unlock()
		var expired <-chan time.Time
		if !deadline.IsZero() {
			expired = time.After(time.Until(deadline))
		}
		select {
		case err := <-done:
			return n, err
		case <-changed:
			continue
		case <-ctx.Done():
			t.CancelWrite(cancel)
			return n, net.ErrClosed
		case <-expired:
			t.CancelWrite(cancel)
			if n == len(data) {
				return n, nil
			}
			return n, os.ErrDeadlineExceeded
		}
	}
}
