/*
Copyright 2026 The llm-d Authors.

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

package controller

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts/mocks"
	fcregistry "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/registry"
	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/types"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkfcmocks "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol/mocks"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/bandselection"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/usagelimits"
)

type trackingDetector struct {
	name       string
	saturation atomic.Uint64 // float64 bits
	mu         sync.Mutex
	reserved   map[string]int
	released   map[string]int
}

func newTrackingDetector(name string, initialSat float64) *trackingDetector {
	d := &trackingDetector{
		name:     name,
		reserved: make(map[string]int),
		released: make(map[string]int),
	}
	d.setSaturation(initialSat)
	return d
}

func (d *trackingDetector) setSaturation(v float64) {
	if v <= 0 {
		d.saturation.Store(0)
		return
	}
	d.saturation.Store(1)
}

func (d *trackingDetector) TypedName() plugin.TypedName {
	return plugin.TypedName{Type: "tracking-detector", Name: d.name}
}

func (d *trackingDetector) Saturation(_ context.Context, _ []fwkdl.Endpoint) float64 {
	if d.saturation.Load() > 0 {
		return 1.0
	}
	return 0.0
}

func (d *trackingDetector) ReserveDispatch(requestID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reserved[requestID]++
	return true
}

func (d *trackingDetector) ReleaseDispatch(requestID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.released[requestID]++
	return true
}

func (d *trackingDetector) counts(requestID string) (int, int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reserved[requestID], d.released[requestID]
}

type stubInFlightEvictor struct {
	mu       sync.Mutex
	listener func(string)
}

func (e *stubInFlightEvictor) EvictN(_ context.Context, _ int, _ int) ([]string, error) {
	return nil, nil
}

func (e *stubInFlightEvictor) Stats() (int, int) { return 0, 0 }

func (e *stubInFlightEvictor) PeekVictimPriority() (int, bool) { return 0, false }

func (e *stubInFlightEvictor) SetEvictionTerminatedListener(fn func(string)) {
	e.mu.Lock()
	e.listener = fn
	e.mu.Unlock()
}

func TestFlowController_UpdateConfigAndPinnedReservationAcrossDetectorSwap(t *testing.T) {
	t.Parallel()

	defaults := fcregistry.PriorityBandPolicyDefaults{
		OrderingPolicy: &fwkfcmocks.MockOrderingPolicy{
			TypedNameV: plugin.TypedName{Type: "fcfs", Name: "fcfs"},
			LessFunc: func(a, b flowcontrol.QueueItemAccessor) bool {
				return a.EnqueueTime().Before(b.EnqueueTime())
			},
		},
		FairnessPolicy: &fwkfcmocks.MockFairnessPolicy{
			TypedNameV: plugin.TypedName{Type: "strict", Name: "strict"},
			PickFunc: func(_ context.Context, band flowcontrol.PriorityBandAccessor) (flowcontrol.FlowQueueAccessor, error) {
				var picked flowcontrol.FlowQueueAccessor
				band.IterateQueues(func(q flowcontrol.FlowQueueAccessor) bool {
					if q.Len() > 0 {
						picked = q
						return false
					}
					return true
				})
				return picked, nil
			},
		},
	}
	regCfg, err := fcregistry.NewConfig(defaults)
	require.NoError(t, err)
	fr := fcregistry.NewFlowRegistry(regCfg, logr.Discard())

	detectorA := newTrackingDetector("det-a", 1.0)
	detectorB := newTrackingDetector("det-b", 0.0)
	evictor := &stubInFlightEvictor{}

	ctrlCfg, err := NewConfig(
		WithDefaultRequestTTL(10*time.Second),
		WithNoEndpointRequestTTL(10*time.Second),
		WithExpiryCleanupInterval(20*time.Millisecond),
	)
	require.NoError(t, err)

	ep := fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{}, nil)
	fc := NewFlowController(t.Context(), "reload-pool", ctrlCfg, Deps{
		Registry:            fr,
		SaturationDetector:  detectorA,
		EndpointCandidates:  &mocks.MockEndpointCandidates{Candidates: []fwkdl.Endpoint{ep}},
		UsageLimitPolicy:    usagelimits.DefaultPolicy(),
		BandSelectionPolicy: bandselection.DefaultPolicy(),
	})

	type admitResult struct {
		outcome types.QueueOutcome
		tracker flowcontrol.DispatchReservationTracker
		err     error
	}
	resCh := make(chan admitResult, 1)
	req := &fwkfcmocks.MockFlowControlRequest{
		IDV:       "req-pinned-1",
		FlowKeyV:  flowcontrol.FlowKey{ID: "tenant-1", Priority: 0},
		ByteSizeV: 64,
	}
	go func() {
		out, tr, waitErr := fc.EnqueueAndWaitWithReservation(t.Context(), req)
		resCh <- admitResult{outcome: out, tracker: tr, err: waitErr}
	}()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		snap, snapErr := fr.CapacitySnapshot(0)
		assert.NoError(c, snapErr)
		assert.Equal(c, uint64(1), snap.Band.Len)
	}, 2*time.Second, 5*time.Millisecond)

	// Enable eviction online while request is queued under detectorA, then open saturation on detectorA.
	evictCfg, err := NewConfig(
		WithDefaultRequestTTL(5*time.Second),
		WithNoEndpointRequestTTL(5*time.Second),
		WithExpiryCleanupInterval(15*time.Millisecond),
		WithEnableEviction(true),
		WithEvictionConfirmationGrace(10*time.Millisecond),
	)
	require.NoError(t, err)
	require.NoError(t, fc.UpdateConfig(evictCfg, UpdateDeps{
		SaturationDetector:  detectorA,
		UsageLimitPolicy:    usagelimits.DefaultPolicy(),
		BandSelectionPolicy: bandselection.DefaultPolicy(),
		InFlightEvictor:     evictor,
	}))
	evictor.mu.Lock()
	assert.NotNil(t, evictor.listener)
	evictor.mu.Unlock()

	detectorA.setSaturation(0.0)
	res := <-resCh
	require.NoError(t, res.err)
	assert.Equal(t, types.QueueOutcomeDispatched, res.outcome)
	assert.Same(t, detectorA, res.tracker)

	// Swap controller to detectorB and disable eviction BEFORE releasing req-pinned-1's reservation.
	swapCfg, err := NewConfig(
		WithDefaultRequestTTL(8*time.Second),
		WithNoEndpointRequestTTL(8*time.Second),
		WithExpiryCleanupInterval(15*time.Millisecond),
		WithEnableEviction(false),
	)
	require.NoError(t, err)
	require.NoError(t, fc.UpdateConfig(swapCfg, UpdateDeps{
		SaturationDetector:  detectorB,
		UsageLimitPolicy:    usagelimits.DefaultPolicy(),
		BandSelectionPolicy: bandselection.DefaultPolicy(),
	}))

	// Releasing through the pinned tracker decrements detectorA, leaving detectorB untouched.
	res.tracker.ReleaseDispatch("req-pinned-1")
	resA, relA := detectorA.counts("req-pinned-1")
	assert.Equal(t, 1, resA)
	assert.Equal(t, 1, relA)
	resB, relB := detectorB.counts("req-pinned-1")
	assert.Equal(t, 0, resB)
	assert.Equal(t, 0, relB)
}

func TestFlowController_UpdateConfigRejectsInvalidInputs(t *testing.T) {
	t.Parallel()
	h := newUnitHarness(t.Context(), t, &Config{
		DefaultRequestTTL:           time.Minute,
		NoEndpointRequestTTL:        time.Minute,
		ExpiryCleanupInterval:       time.Second,
		MaxRevocationsPerDecision:   2,
		EvictionConfirmationTimeout: 10 * time.Second,
	}, nil, &mockProcessor{})

	validCfg, err := NewConfig()
	require.NoError(t, err)
	validDeps := UpdateDeps{
		SaturationDetector:  &mockSaturationDetector{},
		UsageLimitPolicy:    usagelimits.DefaultPolicy(),
		BandSelectionPolicy: bandselection.DefaultPolicy(),
	}

	badTTL := validCfg.Clone()
	badTTL.DefaultRequestTTL = -time.Second

	testCases := []struct {
		name string
		cfg  *Config
		deps UpdateDeps
	}{
		{
			name: "nil_config",
			cfg:  nil,
			deps: validDeps,
		},
		{
			name: "negative_default_ttl",
			cfg:  badTTL,
			deps: validDeps,
		},
		{
			name: "nil_saturation_detector",
			cfg:  validCfg,
			deps: UpdateDeps{
				UsageLimitPolicy:    validDeps.UsageLimitPolicy,
				BandSelectionPolicy: validDeps.BandSelectionPolicy,
			},
		},
		{
			name: "nil_usage_limit_policy",
			cfg:  validCfg,
			deps: UpdateDeps{
				SaturationDetector:  validDeps.SaturationDetector,
				BandSelectionPolicy: validDeps.BandSelectionPolicy,
			},
		},
		{
			name: "nil_band_selection_policy",
			cfg:  validCfg,
			deps: UpdateDeps{
				SaturationDetector: validDeps.SaturationDetector,
				UsageLimitPolicy:   validDeps.UsageLimitPolicy,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, h.fc.UpdateConfig(tc.cfg, tc.deps))
		})
	}
}
