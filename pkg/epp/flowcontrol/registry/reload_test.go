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

package registry

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	testclock "k8s.io/utils/clock/testing"

	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkfcmocks "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol/mocks"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

type statefulFairnessPolicy struct {
	name      plugin.TypedName
	stateTag  string
	pickQueue func(band flowcontrol.PriorityBandAccessor) (flowcontrol.FlowQueueAccessor, error)
}

func (p *statefulFairnessPolicy) TypedName() plugin.TypedName { return p.name }

func (p *statefulFairnessPolicy) NewState(_ context.Context) any {
	return &struct{ tag string }{tag: p.stateTag}
}

func (p *statefulFairnessPolicy) Pick(_ context.Context, band flowcontrol.PriorityBandAccessor) (flowcontrol.FlowQueueAccessor, error) {
	if p.pickQueue != nil {
		return p.pickQueue(band)
	}
	return nil, nil //nolint:nilnil // FairnessPolicy.Pick returns (nil, nil) when nothing is selectable
}

func TestFlowRegistry_UpdateConfigMutationsAndDrainingBandGC(t *testing.T) {
	t.Parallel()
	fakeClock := testclock.NewFakeClock(time.Now())

	fcfsOrder := &fwkfcmocks.MockOrderingPolicy{
		TypedNameV: plugin.TypedName{Type: "fcfs", Name: "fcfs"},
		LessFunc: func(a, b flowcontrol.QueueItemAccessor) bool {
			return a.EnqueueTime().Before(b.EnqueueTime())
		},
	}
	smallFirstOrder := &fwkfcmocks.MockOrderingPolicy{
		TypedNameV: plugin.TypedName{Type: "small-first", Name: "small-first"},
		LessFunc: func(a, b flowcontrol.QueueItemAccessor) bool {
			return a.OriginalRequest().ByteSize() < b.OriginalRequest().ByteSize()
		},
	}
	fairnessV1 := &statefulFairnessPolicy{
		name:     plugin.TypedName{Type: "wfs", Name: "tenant-wfs"},
		stateTag: "v1-state",
	}
	fairnessV1Reloaded := &statefulFairnessPolicy{
		name:     plugin.TypedName{Type: "wfs", Name: "tenant-wfs"},
		stateTag: "should-keep-v1-state",
	}
	fairnessAlt := &fwkfcmocks.MockFairnessPolicy{
		TypedNameV: plugin.TypedName{Type: "rr", Name: "alt-rr"},
		NewStateFunc: func(_ context.Context) any {
			return "alt-state"
		},
	}

	defaults := PriorityBandPolicyDefaults{
		OrderingPolicy: fcfsOrder,
		FairnessPolicy: fairnessV1,
	}
	band10, err := NewPriorityBandConfig(10, defaults,
		WithBandMaxRequests(50),
		WithBandMaxBytes(5000),
		WithBandDefaultRequestTTL(30*time.Second),
	)
	require.NoError(t, err)
	band20Idle, err := NewPriorityBandConfig(20, defaults, WithBandMaxRequests(25))
	require.NoError(t, err)
	band30Draining, err := NewPriorityBandConfig(30, defaults, WithBandMaxRequests(25))
	require.NoError(t, err)

	initCfg, err := NewConfig(defaults,
		WithMaxRequests(100),
		WithMaxBytes(10_000),
		WithFlowGCTimeout(10*time.Second),
		WithPriorityBandGCTimeout(20*time.Second),
		WithPriorityBand(band10),
		WithPriorityBand(band20Idle),
		WithPriorityBand(band30Draining),
	)
	require.NoError(t, err)

	fr := NewFlowRegistry(initCfg, logr.Discard(), withClock(fakeClock))
	fr.ApplyDesiredPriorities(map[int]struct{}{40: {}})
	assert.Equal(t, []int{40, 30, 20, 10, 0}, fr.AllOrderedPriorityLevels())

	band10Accessor, err := fr.PriorityBandAccessor(10)
	require.NoError(t, err)
	origState10 := band10Accessor.PolicyState()
	require.NotNil(t, origState10)

	// Enqueue two items into band 10 so in-place ordering policy swap is verified on live queues.
	key10 := flowcontrol.FlowKey{ID: "flow-a", Priority: 10}
	require.NoError(t, fr.WithConnection(key10, func(conn contracts.ActiveFlowConnection) error {
		mq, mqErr := conn.GetDataPlane().ManagedQueue(key10)
		require.NoError(t, mqErr)
		t0 := fakeClock.Now()
		it1 := fwkfcmocks.NewMockQueueItemAccessor(500, "req-large", key10)
		it1.EnqueueTimeV = t0
		it2 := fwkfcmocks.NewMockQueueItemAccessor(50, "req-small", key10)
		it2.EnqueueTimeV = t0.Add(time.Second)
		require.NoError(t, mq.Add(it1))
		require.NoError(t, mq.Add(it2))
		return nil
	}))

	// Enqueue one item into band 30 and release connection lease so band 30 is non-empty when removed from static config.
	key30 := flowcontrol.FlowKey{ID: "flow-drain", Priority: 30}
	var item30 flowcontrol.QueueItemAccessor
	require.NoError(t, fr.WithConnection(key30, func(conn contracts.ActiveFlowConnection) error {
		mq, mqErr := conn.GetDataPlane().ManagedQueue(key30)
		require.NoError(t, mqErr)
		item30 = fwkfcmocks.NewMockQueueItemAccessor(100, "req-drain", key30)
		require.NoError(t, mq.Add(item30))
		return nil
	}))

	// Build updated config:
	// - Band 10: updated capacities, TTL, OrderingPolicy -> smallFirstOrder, FairnessPolicy -> fairnessV1Reloaded (same Type/Name).
	// - Band 20: removed while completely idle -> must be deleted immediately.
	// - Band 30: removed while holding queued item -> must remain active until drained and GC'd.
	// - Band 50: newly added static band with fairnessAlt.
	nextDefaults := PriorityBandPolicyDefaults{
		OrderingPolicy: smallFirstOrder,
		FairnessPolicy: fairnessV1Reloaded,
	}
	nextDefaultTemplate, err := NewPriorityBandConfig(0, nextDefaults,
		WithBandMaxRequests(77),
		WithBandMaxBytes(7700),
	)
	require.NoError(t, err)
	nextBand10, err := NewPriorityBandConfig(10, nextDefaults,
		WithBandMaxRequests(200),
		WithBandMaxBytes(20_000),
		WithBandMaxRequestsPerFlow(15),
		WithBandMaxBytesPerFlow(4096),
		WithBandDefaultRequestTTL(5*time.Second),
	)
	require.NoError(t, err)
	nextBand50, err := NewPriorityBandConfig(50, nextDefaults,
		WithFairnessPolicy(fairnessAlt),
		WithBandMaxRequests(80),
	)
	require.NoError(t, err)

	nextCfg, err := NewConfig(nextDefaults,
		WithMaxRequests(500),
		WithMaxBytes(50_000),
		WithFlowGCTimeout(4*time.Second),
		WithPriorityBandGCTimeout(8*time.Second),
		WithDefaultPriorityBand(nextDefaultTemplate),
		WithPriorityBand(nextBand10),
		WithPriorityBand(nextBand50),
	)
	require.NoError(t, err)

	require.NoError(t, fr.UpdateConfig(nextCfg))

	// Band 20 (idle & undesired) removed immediately; Band 50 added; Band 40 (desired) & Band 30 (draining) retained.
	assert.Equal(t, []int{50, 40, 30, 10, 0}, fr.AllOrderedPriorityLevels())
	assert.Equal(t, 4*time.Second, fr.FlowGCTimeout())

	// Band 10 updated in place: capacities, TTL, preserved PolicyState, and re-heaped OrderingPolicy.
	snap10, err := fr.CapacitySnapshot(10)
	require.NoError(t, err)
	assert.Equal(t, uint64(500), snap10.Global.CapacityRequests)
	assert.Equal(t, uint64(50_000), snap10.Global.CapacityBytes)
	assert.Equal(t, uint64(200), snap10.Band.CapacityRequests)
	assert.Equal(t, uint64(20_000), snap10.Band.CapacityBytes)
	assert.Equal(t, uint64(15), snap10.MaxRequestsPerFlow)
	assert.Equal(t, uint64(4096), snap10.MaxBytesPerFlow)
	assert.Equal(t, uint64(2), snap10.Band.Len)
	assert.Equal(t, uint64(550), snap10.Band.ByteSize)
	assert.Same(t, origState10, band10Accessor.PolicyState(), "reloaded policy of same type/name must preserve PolicyState")

	mq10, err := fr.ManagedQueue(key10)
	require.NoError(t, err)
	assert.Same(t, smallFirstOrder, mq10.FlowQueueAccessor().OrderingPolicy())
	assert.Equal(t, "req-small", mq10.FlowQueueAccessor().Peek().OriginalRequest().ID())

	// Desired dynamic band 40 inherited updated DefaultPriorityBand limits.
	snap40, err := fr.CapacitySnapshot(40)
	require.NoError(t, err)
	assert.Equal(t, uint64(77), snap40.Band.CapacityRequests)

	// Switch Band 10 fairness policy type to fairnessAlt; PolicyState must be recreated via NewState.
	band10Alt := clonePriorityBandConfig(nextBand10)
	band10Alt.FairnessPolicy = fairnessAlt
	altCfg := nextCfg.Clone()
	altCfg.PriorityBands[10] = band10Alt
	require.NoError(t, fr.UpdateConfig(altCfg))
	assert.Equal(t, "alt-state", band10Accessor.PolicyState())

	// Drain Band 30's item and advance clock past updated FlowGCTimeout (4s) + PriorityBandGCTimeout (8s).
	mq30, err := fr.ManagedQueue(key30)
	require.NoError(t, err)
	_, err = mq30.Remove(item30.Handle())
	require.NoError(t, err)

	fakeClock.Step(5 * time.Second)
	fr.ExecuteGCCycle()
	fakeClock.Step(9 * time.Second)
	fr.ExecuteGCCycle()

	assert.Equal(t, []int{50, 40, 10, 0}, fr.AllOrderedPriorityLevels())
}

func TestFlowRegistry_UpdateConfigRejectsInvalidInputs(t *testing.T) {
	t.Parallel()
	defaults := PriorityBandPolicyDefaults{
		OrderingPolicy: &fwkfcmocks.MockOrderingPolicy{TypedNameV: plugin.TypedName{Type: "fcfs", Name: "fcfs"}},
		FairnessPolicy: &fwkfcmocks.MockFairnessPolicy{TypedNameV: plugin.TypedName{Type: "rr", Name: "rr"}},
	}
	validCfg, err := NewConfig(defaults, WithMaxRequests(42))
	require.NoError(t, err)
	fr := NewFlowRegistry(validCfg, logr.Discard())

	testCases := []struct {
		name string
		cfg  *Config
	}{
		{
			name: "nil_config",
			cfg:  nil,
		},
		{
			name: "missing_default_band",
			cfg: &Config{
				FlowGCTimeout:         time.Minute,
				PriorityBandGCTimeout: 2 * time.Minute,
			},
		},
		{
			name: "band_gc_shorter_than_flow_gc",
			cfg: &Config{
				DefaultPriorityBand:   validCfg.DefaultPriorityBand,
				FlowGCTimeout:         2 * time.Minute,
				PriorityBandGCTimeout: time.Minute,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := fr.UpdateConfig(tc.cfg)
			require.Error(t, err)
			snap, snapErr := fr.CapacitySnapshot(0)
			require.NoError(t, snapErr)
			assert.Equal(t, uint64(42), snap.Global.CapacityRequests)
		})
	}
}

func TestDynamicPriorityBandControlPlane(t *testing.T) {
	t.Parallel()
	defaults := PriorityBandPolicyDefaults{
		OrderingPolicy: &fwkfcmocks.MockOrderingPolicy{TypedNameV: plugin.TypedName{Type: "fcfs", Name: "fcfs"}},
		FairnessPolicy: &fwkfcmocks.MockFairnessPolicy{TypedNameV: plugin.TypedName{Type: "rr", Name: "rr"}},
	}
	cfg, err := NewConfig(defaults)
	require.NoError(t, err)

	plane := NewDynamicPriorityBandControlPlane()
	plane.SubmitDesiredPriorities(map[int]struct{}{15: {}, -5: {}})

	fr1 := NewFlowRegistry(cfg, logr.Discard())
	fr2 := NewFlowRegistry(cfg, logr.Discard())

	// Attaching fr1 synchronously seeds cached desired priorities.
	plane.SetBackend(fr1)
	assert.Equal(t, []int{15, 0, -5}, fr1.AllOrderedPriorityLevels())

	// DetachBackend with non-matching registry leaves fr1 attached.
	plane.DetachBackend(fr2)
	plane.SubmitDesiredPriorities(map[int]struct{}{25: {}})
	select {
	case desired := <-fr1.PriorityBandUpdateChannel():
		fr1.ApplyDesiredPriorities(desired)
	default:
		t.Fatal("expected desired priority update on attached fr1")
	}
	assert.Contains(t, fr1.AllOrderedPriorityLevels(), 25)

	// DetachBackend(fr1) detaches cleanly.
	plane.DetachBackend(fr1)
	plane.SubmitDesiredPriorities(map[int]struct{}{99: {}})
	select {
	case <-fr1.PriorityBandUpdateChannel():
		t.Fatal("detached registry must not receive updates")
	default:
	}

	// Attaching fr2 seeds the latest cached desired set ({99}).
	plane.SetBackend(fr2)
	assert.Equal(t, []int{99, 0}, fr2.AllOrderedPriorityLevels())
}
