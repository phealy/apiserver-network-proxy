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
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type blockedSocket struct {
	*net.UnixConn
	unblock chan struct{}
}

func (s *blockedSocket) Write(p []byte) (int, error) {
	<-s.unblock
	return len(p), nil
}

func TestDualSocketDrainExtendsBothDeadlinesWithoutReturningCredits(t *testing.T) {
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Net: "unix"})
	require.NoError(t, err)
	defer listener.Close()
	reader, err := net.DialUnix("unix", nil, listener.Addr().(*net.UnixAddr))
	require.NoError(t, err)
	defer reader.Close()
	writer, err := listener.AcceptUnix()
	require.NoError(t, err)
	defer writer.Close()
	_, err = writer.Write([]byte("queued"))
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true, StallTimeout: time.Minute}
		wire := make(capture, 1)
		tx := New(opts.Budget(), true, wire, nil, func() {})
		defer tx.Close()
		rx := New(opts.Budget(), false, nil, nil, func() {})
		defer rx.Close()
		socket := &blockedSocket{writer, make(chan struct{})}
		defer close(socket.unblock)
		ended := make(chan error, 2)
		end := func(err error, _ uint64) { ended <- err }
		require.NoError(t, tx.Open(1, true, nil, end))
		require.NoError(t, rx.OpenEndpoint(1, true, socket, end))
		for range 2 {
			require.NoError(t, tx.Write(t.Context(), 1, []byte("pending")))
			require.True(t, rx.receive(<-wire))
			require.True(t, tx.Handle(dualFeedback(rx)))
		}

		time.Sleep(30 * time.Second)
		synctest.Wait()
		_, err := io.ReadFull(reader, make([]byte, len("queued")))
		require.NoError(t, err)
		time.Sleep(6 * time.Second)
		synctest.Wait()
		update := dualFeedback(rx)
		require.Len(t, update.Deliveries, 1)
		require.NotZero(t, update.Deliveries[0].DrainSequence)
		require.Zero(t, update.Deliveries[0].DeliveredSlots)
		require.True(t, tx.Handle(update))
		time.Sleep(30 * time.Second)
		synctest.Wait()
		require.Empty(t, ended)
		rx.mu.Lock()
		debt := rx.flows[1].rx.debt
		rx.mu.Unlock()
		require.EqualValues(t, 1, debt)
		require.True(t, tx.Handle(update), "duplicate feedback must not extend the deadline")
		time.Sleep(31 * time.Second)
		synctest.Wait()
		require.Len(t, ended, 2)
		for range 2 {
			require.ErrorIs(t, <-ended, context.DeadlineExceeded)
		}
	})
}
