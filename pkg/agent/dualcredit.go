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

package agent

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/metadata"

	"sigs.k8s.io/apiserver-network-proxy/konnectivity-client/proto/client"
	"sigs.k8s.io/apiserver-network-proxy/pkg/agent/metrics"
	"sigs.k8s.io/apiserver-network-proxy/pkg/dualcredit"
	"sigs.k8s.io/apiserver-network-proxy/proto/agent"
	"sigs.k8s.io/apiserver-network-proxy/proto/header"
)

func (a *Client) pair(ctx context.Context) error {
	h, err := a.stream.Header()
	if err != nil {
		return err
	}
	selected, ids := h.Get(header.FlowProtocol), h.Get(header.TunnelID)
	if len(selected) == 0 && len(ids) == 0 {
		return nil
	}
	if a.cs == nil || a.cs.dualCreditBudget == nil ||
		!slices.Equal(selected, []string{header.DualCredit}) || len(ids) != 1 || ids[0] == "" {
		return errors.New("invalid dual-credit selection")
	}
	timer := time.AfterFunc(dialTimeout, func() { a.conn.Close() })
	defer timer.Stop()
	data, err := agent.NewAgentServiceClient(a.conn).ConnectData(metadata.AppendToOutgoingContext(ctx, header.TunnelID, ids[0]))
	if err != nil {
		return err
	}
	reply, err := data.Header()
	if err != nil {
		return err
	}
	if !slices.Equal(reply.Get(header.TunnelID), ids) || !slices.Equal(reply.Get(header.FlowProtocol), selected) {
		return errors.New("missing dual-credit pairing confirmation")
	}
	a.flow = dualcredit.New(a.cs.dualCreditBudget, true, a.serverID, data, a.Send, func() { a.cs.removeClient(a) })
	return nil
}

func (a *Client) dualCreditControl(pkt *client.Packet) bool {
	switch pkt.Type {
	case client.PacketType_FLOW_CONTROL:
		return a.flow.Handle(pkt.GetFlowControl())
	case client.PacketType_DIAL_REQ:
		if pkt.GetDialRequest() == nil {
			return false
		}
		go a.dualCreditDial(pkt.GetDialRequest())
	case client.PacketType_CLOSE_REQ:
		c := pkt.GetCloseRequest()
		if c == nil {
			return false
		}
		a.flow.RemoteClose(c.ConnectID, c.FinalOffset, c.Abort)
	case client.PacketType_DIAL_CLS:
		// An unrecognized late DIAL_RSP receives an abort from the server.
	default:
		return false
	}
	return true
}

func (a *Client) dualCreditDial(req *client.DialRequest) {
	ctx := a.stream.Context()
	resp := &client.DialResponse{Random: req.Random}
	pkt := &client.Packet{Type: client.PacketType_DIAL_RSP, Payload: &client.Packet_DialResponse{DialResponse: resp}}
	start := time.Now()
	conn, err := (&net.Dialer{Timeout: dialTimeout}).DialContext(ctx, req.Protocol, req.Address)
	if err != nil {
		metrics.Metrics.ObserveDialFailure(dialFailureReason(err))
		resp.Error = err.Error()
		if a.Send(pkt) != nil {
			a.flow.Close()
		}
		return
	}
	metrics.Metrics.ObserveDialLatency(time.Since(start))
	metrics.Metrics.EndpointConnectionInc()
	id := atomic.AddInt64(&a.nextConnID, 1)
	resp.ConnectID = id
	end := func(err error, offset uint64) {
		conn.Close()
		metrics.Metrics.EndpointConnectionDec()
		if err != nil {
			return
		}
		c := &client.CloseResponse{ConnectID: id, FinalOffset: &offset}
		if ctx.Err() == nil && a.Send(&client.Packet{Type: client.PacketType_CLOSE_RSP, Payload: &client.Packet_CloseResponse{CloseResponse: c}}) != nil {
			a.flow.Close()
		}
	}
	if err := a.flow.OpenEndpoint(id, false, conn, end); err != nil {
		conn.Close()
		metrics.Metrics.EndpointConnectionDec()
		if errors.Is(err, dualcredit.ErrWindowLimit) {
			resp.ConnectID, resp.Error = 0, err.Error()
			if a.Send(pkt) != nil {
				a.flow.Close()
			}
		}
		return
	}
	if a.Send(pkt) != nil {
		a.flow.Close()
		return
	}
	err = a.flow.CopyFrom(ctx, id, conn, conn.Read)
	if errors.Is(err, io.EOF) {
		_, err = a.flow.Finish(id)
	}
	a.flow.Abort(id, err)
}
