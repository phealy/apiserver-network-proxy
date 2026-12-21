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
	"testing"
	"testing/synctest"
	"time"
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
	checkErr(t, err)
	defer listener.Close()
	reader, err := net.DialUnix("unix", nil, listener.Addr().(*net.UnixAddr))
	checkErr(t, err)
	defer reader.Close()
	writer, err := listener.AcceptUnix()
	checkErr(t, err)
	defer writer.Close()
	_, err = writer.Write([]byte("queued"))
	checkErr(t, err)

	synctest.Test(t, func(t *testing.T) {
		opts := Options{Enabled: true, StallTimeout: time.Minute}
		wire := make(capture, 1)
		tx := New(opts.Budget(), true, "test-peer", wire, nil, func() {})
		defer tx.Close()
		rx := New(opts.Budget(), false, "test-peer", nil, nil, func() {})
		defer rx.Close()
		socket := &blockedSocket{writer, make(chan struct{})}
		defer close(socket.unblock)
		ended := make(chan error, 2)
		end := func(err error, _ uint64) { ended <- err }
		checkErr(t, tx.Open(1, true, nil, end))
		checkErr(t, rx.OpenEndpoint(1, true, socket, end))
		for range 2 {
			checkErr(t, tx.Write(t.Context(), 1, []byte("pending")))
			if !rx.receive(<-wire) {
				t.Fatal("rejected valid DATA")
			}
			if !tx.Handle(dualFeedback(rx)) {
				t.Fatal("rejected valid flow control")
			}
		}

		time.Sleep(30 * time.Second)
		synctest.Wait()
		_, err := io.ReadFull(reader, make([]byte, len("queued")))
		checkErr(t, err)
		time.Sleep(6 * time.Second)
		synctest.Wait()
		update := dualFeedback(rx)
		checkValue(t, len(update.Deliveries), 1)
		if update.Deliveries[0].DrainSequence == 0 {
			t.Fatal("expected a nonzero drain sequence")
		}
		checkValue(t, update.Deliveries[0].DeliveredSlots, 0)
		if !tx.Handle(update) {
			t.Fatal("rejected valid flow control")
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		checkValue(t, len(ended), 0)
		rx.mu.Lock()
		debt := rx.flows[1].rx.debt
		rx.mu.Unlock()
		checkValue(t, debt, 1)
		if !tx.Handle(update) {
			t.Fatal("duplicate feedback must not extend the deadline")
		}
		time.Sleep(31 * time.Second)
		synctest.Wait()
		checkValue(t, len(ended), 2)
		for range 2 {
			if err := <-ended; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("got %v, want %v", err, context.DeadlineExceeded)
			}
		}
	})
}
