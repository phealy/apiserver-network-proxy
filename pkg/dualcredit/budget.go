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

// Package dualcredit implements adaptive flow control for paired Konnectivity streams.
package dualcredit

import (
	"errors"
	"io/fs"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/spf13/pflag"
)

const (
	Chunk    = 4096
	MaxFrame = 8 * Chunk
	// Leave room for the protobuf envelope in grpc-go's 32 KiB buffer tier.
	frameLimit   = MaxFrame - 64
	privateSlots = 1
	// One receive slot and one staged read, per connection.
	windowCost          = privateSlots + 1
	memoryEnv           = "KONNECTIVITY_MEMORY_LIMIT_BYTES"
	defaultStallTimeout = time.Minute
)

type Options struct {
	Enabled      bool
	StallTimeout time.Duration
	MemoryBytes  uint64
	memoryErr    error
}

func NewOptions() Options {
	var root fs.FS
	if runtime.GOOS == "linux" {
		root = os.DirFS("/")
	}
	return newOptions(root)
}

func newOptions(root fs.FS) Options {
	limit, err := memoryLimit(root)
	return Options{Enabled: true, StallTimeout: defaultStallTimeout, MemoryBytes: limit, memoryErr: err}
}

func (o *Options) AddFlags(f *pflag.FlagSet) {
	f.BoolVar(&o.Enabled, "credit-based-transport", o.Enabled, "Negotiate adaptive dual credits with compatible peers. Set to false to use the legacy tunnel.")
	f.DurationVar(&o.StallTimeout, "flow-stall-timeout", o.StallTimeout, "Abort a flow-controlled connection if pending work makes no progress for this duration. 0 disables the timeout.")
}

func (o Options) Validate() error {
	if o.StallTimeout < 0 {
		return errors.New("flow-stall-timeout must be non-negative")
	}
	if o.Enabled {
		return o.memoryErr
	}
	return nil
}

func (o Options) Budget() *Budget {
	if !o.Enabled {
		return nil
	}
	b := &Budget{stallTimeout: o.StallTimeout, sharedLimit: (64 << 20) / Chunk}
	if o.MemoryBytes > 0 {
		quarter := o.MemoryBytes / 4 / Chunk
		b.windowLimit = quarter / 4
		b.sharedLimit = quarter - b.windowLimit
	}
	return b
}

// Budget belongs to one process. Take Tunnel.mu before Budget.mu, never the reverse.
type Budget struct {
	sharedLimit, sharedUsed  uint64
	stallTimeout             time.Duration
	mu                       sync.Mutex
	windowLimit, windowSlots uint64
}

// Caller holds b.mu. Dual windows may use ungranted shared slots, but
// shared grants cannot use the protected window reserve.
func (b *Budget) freeSlots() uint64 {
	return b.windowLimit + b.sharedLimit - b.windowSlots - b.sharedUsed
}
