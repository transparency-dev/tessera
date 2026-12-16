// Copyright 2024 The Tessera authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package loadtest

import (
	"context"
	"errors"
	"sync"
	"time"

	"log/slog"

	movingaverage "github.com/RobinUS2/golang-moving-average"
)

func NewHammerAnalyser(treeSizeFn func() uint64) *HammerAnalyser {
	leafSampleChan := make(chan LeafTime, 100)
	errChan := make(chan error, 20)
	return &HammerAnalyser{
		treeSizeFn:      treeSizeFn,
		SeqLeafChan:     leafSampleChan,
		ErrChan:         errChan,
		IntegrationTime: movingaverage.Concurrent(movingaverage.New(30)),
		QueueTime:       movingaverage.Concurrent(movingaverage.New(30)),
	}
}

// HammerAnalyser is responsible for measuring and interpreting the result of hammering.
type HammerAnalyser struct {
	treeSizeFn  func() uint64
	SeqLeafChan chan LeafTime
	ErrChan     chan error

	QueueTime       *movingaverage.ConcurrentMovingAverage
	IntegrationTime *movingaverage.ConcurrentMovingAverage

	// OnError, if not nil, is called with each error the analyser receives,
	// except pushback (ErrRetry). It is called from the analyser's goroutine
	// and must not block. Set it before calling Run.
	OnError func(error)

	wg sync.WaitGroup
}

// Run starts the analyser, which stops when ctx is done.
func (a *HammerAnalyser) Run(ctx context.Context) {
	a.wg.Go(func() { a.updateStatsLoop(ctx) })
	a.wg.Go(func() { a.errorLoop(ctx) })
}

// Wait waits for the analyser to stop once the context passed to Run is done.
// By the time it returns, the analyser has logged every error it received.
func (a *HammerAnalyser) Wait() {
	a.wg.Wait()
}

func (a *HammerAnalyser) updateStatsLoop(ctx context.Context) {
	tick := time.NewTicker(100 * time.Millisecond)
	size := a.treeSizeFn()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		newSize := a.treeSizeFn()
		if newSize <= size {
			continue
		}
		now := time.Now()
		totalLatency := time.Duration(0)
		queueLatency := time.Duration(0)
		numLeaves := 0
		var sample *LeafTime
	ReadLoop:
		for {
			if sample == nil {
				select {
				case l, ok := <-a.SeqLeafChan:
					if !ok {
						break ReadLoop
					}
					sample = &l
				default:
					break ReadLoop
				}
			}
			// Stop considering leaf times once we've caught up with that cross
			// either the current checkpoint or "now":
			// - leaves with indices beyond the tree size we're considering are not integrated yet, so we can't calculate their TTI
			// - leaves which were queued before "now", but not assigned by "now" should also be ignored as they don't fall into this epoch (and would contribute a -ve latency if they were included).
			if sample.Index >= newSize || sample.AssignedAt.After(now) {
				break
			}
			queueLatency += sample.AssignedAt.Sub(sample.QueuedAt)
			// totalLatency is skewed towards being higher than perhaps it may technically be by:
			// - the tick interval of this goroutine,
			// - the tick interval of the goroutine which updates the LogStateTracker,
			// - any latency in writes to the log becoming visible for reads.
			// But it's probably good enough for now.
			totalLatency += now.Sub(sample.QueuedAt)

			numLeaves++
			sample = nil
		}
		if numLeaves > 0 {
			a.IntegrationTime.Add(float64(totalLatency/time.Millisecond) / float64(numLeaves))
			a.QueueTime.Add(float64(queueLatency/time.Millisecond) / float64(numLeaves))
		}
	}
}

func (a *HammerAnalyser) errorLoop(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	pbCount := 0
	lastErr := ""
	lastErrCount := 0
	report := func() {
		if pbCount > 0 {
			slog.WarnContext(ctx, "received pushback from log", slog.Int("requests", pbCount))
			pbCount = 0
		}
		if lastErrCount > 0 {
			slog.WarnContext(ctx, "errors", slog.Int("count", lastErrCount), slog.String("lasterror", lastErr))
			lastErrCount = 0
		}
	}
	for {
		select {
		case <-ctx.Done(): //context cancelled
			report()
			return
		case <-tick.C:
			report()
		case err := <-a.ErrChan:
			if errors.Is(err, ErrRetry) {
				pbCount++
				continue
			}
			if a.OnError != nil {
				a.OnError(err)
			}
			es := err.Error()
			if es != lastErr && lastErrCount > 0 {
				slog.WarnContext(ctx, "errors", slog.Int("count", lastErrCount), slog.String("lasterror", lastErr))
				lastErr = es
				lastErrCount = 1 // this error
				continue
			}
			lastErr = es
			lastErrCount++
		}
	}
}
