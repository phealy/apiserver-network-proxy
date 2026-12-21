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
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	peerReferences = struct {
		sync.Mutex
		counts map[[2]string]int
	}{counts: make(map[[2]string]int)}
	windowEvents = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "konnectivity_network_proxy", Subsystem: "dual_credit",
		Name: "window_events_total", Help: "Flow window changes by peer, endpoint and reason.",
	}, []string{"side", "peer_id", "event"})
	windowSlots = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "konnectivity_network_proxy", Subsystem: "dual_credit",
		Name: "window_size_slots", Help: "Flow window in 4 KiB slots after a change.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 13),
	}, []string{"side", "peer_id"})
	demotedFlows = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "konnectivity_network_proxy", Subsystem: "dual_credit",
		Name: "demoted_flows", Help: "Current flows restricted to private credit.",
	}, []string{"side", "peer_id"})
	creditShortfalls = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "konnectivity_network_proxy", Subsystem: "dual_credit",
		Name: "shared_credit_shortfalls_total", Help: "Refills that received fewer shared slots than requested.",
	}, []string{"side", "peer_id"})
	controlResponse = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "konnectivity_network_proxy", Subsystem: "dual_credit",
		Name: "control_response_seconds", Help: "Elapsed time from a control packet send until its timestamp echo returns; includes peer processing and control-stream queuing.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
	}, []string{"side", "peer_id"})
)

func init() {
	prometheus.MustRegister(windowEvents, windowSlots, demotedFlows, creditShortfalls, controlResponse)
}

func (t *Tunnel) metricLabels() (string, string) {
	if t.agent {
		return "agent", t.peerID
	}
	return "server", t.peerID
}

func (t *Tunnel) observeWindow(event string, slots uint64) {
	side, peer := t.metricLabels()
	windowEvents.WithLabelValues(side, peer, event).Inc()
	windowSlots.WithLabelValues(side, peer).Observe(float64(slots))
}

func (t *Tunnel) observeResponse(elapsed time.Duration) {
	side, peer := t.metricLabels()
	controlResponse.WithLabelValues(side, peer).Observe(elapsed.Seconds())
}

func (t *Tunnel) retainPeer() {
	side, peer := t.metricLabels()
	peerReferences.Lock()
	peerReferences.counts[[2]string{side, peer}]++
	peerReferences.Unlock()
}

func (t *Tunnel) forgetPeer() {
	side, peer := t.metricLabels()
	peerReferences.Lock()
	defer peerReferences.Unlock()
	key := [2]string{side, peer}
	if peerReferences.counts[key] > 1 {
		peerReferences.counts[key]--
		return
	}
	delete(peerReferences.counts, key)
	labels := prometheus.Labels{"side": side, "peer_id": peer}
	windowEvents.DeletePartialMatch(labels)
	windowSlots.DeletePartialMatch(labels)
	demotedFlows.DeletePartialMatch(labels)
	creditShortfalls.DeletePartialMatch(labels)
	controlResponse.DeletePartialMatch(labels)
}
