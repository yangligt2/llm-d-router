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

package datalayer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/epp/datalayer/mocks"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	extmocks "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/extractor/mocks"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/notifications"
)

type reconfigurableTestPoller struct {
	name     string
	interval time.Duration
	calls    atomic.Int64
	mu       sync.RWMutex
	exts     []fwkplugin.Plugin
	reject   bool
}

func (p *reconfigurableTestPoller) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "reconf-poller", Name: p.name}
}

func (p *reconfigurableTestPoller) Interval() time.Duration { return p.interval }

func (p *reconfigurableTestPoller) ValidateExtractor(_ fwkplugin.Plugin) error {
	if p.reject {
		return errors.New("rejected extractor")
	}
	return nil
}

func (p *reconfigurableTestPoller) AppendExtractor(ext fwkplugin.Plugin) error {
	if p.reject {
		return errors.New("rejected extractor")
	}
	p.mu.Lock()
	p.exts = append(p.exts, ext)
	p.mu.Unlock()
	return nil
}

func (p *reconfigurableTestPoller) SetExtractors(exts []fwkplugin.Plugin) error {
	if p.reject {
		return errors.New("rejected extractor")
	}
	p.mu.Lock()
	p.exts = append([]fwkplugin.Plugin(nil), exts...)
	p.mu.Unlock()
	return nil
}

func (p *reconfigurableTestPoller) boundCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.exts)
}

func (p *reconfigurableTestPoller) Dispatch(_ context.Context, _ fwkdl.Endpoint) error {
	p.calls.Add(1)
	return nil
}

type localValue struct {
	val string
}

func (v *localValue) Clone() fwkdl.Cloneable {
	return &localValue{val: v.val}
}

type reloadableEndpointContributor struct {
	name       string
	attrKey    fwkplugin.DataKey
	stateKey   fwkdl.StateKey
	localVal   string
	extractCnt atomic.Int32
}

func (c *reloadableEndpointContributor) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "reload-contributor-" + c.name, Name: c.name}
}

func (c *reloadableEndpointContributor) Extract(_ context.Context, ev fwkdl.EndpointEvent) error {
	if ev.Type == fwkdl.EventAddOrUpdate {
		c.extractCnt.Add(1)
		v := c.localVal
		ev.Endpoint.GetAttributes().Put(c.attrKey, &fwkdl.DynamicAttribute{
			Get: func() fwkdl.Cloneable { return &localValue{val: v} },
		})
	}
	return nil
}

func (c *reloadableEndpointContributor) CrossReplicaState() fwkdl.CrossReplicaSpec {
	return fwkdl.CrossReplicaSpec{
		StateKey:     c.stateKey,
		AttributeKey: c.attrKey,
		Read:         func(string) fwkdl.Cloneable { return &localValue{val: c.localVal} },
		Aggregate:    func(vals []any) any { return vals[0] },
	}
}

type mapTestSyncer struct {
	mu      sync.Mutex
	values  map[string]any
	deleted []string
}

func newMapTestSyncer() *mapTestSyncer {
	return &mapTestSyncer{values: make(map[string]any)}
}

func (s *mapTestSyncer) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "map-syncer", Name: "map-syncer"}
}

func (s *mapTestSyncer) Set(_ context.Context, spec fwkdl.CrossReplicaSpec, endpointID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values[string(spec.StateKey)+"|"+endpointID] = &localValue{val: "synced:" + endpointID}
	return nil
}

func (s *mapTestSyncer) Get(_ context.Context, spec fwkdl.CrossReplicaSpec, endpointID string) (any, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.values[string(spec.StateKey)+"|"+endpointID]
	return v, ok, nil
}

func (s *mapTestSyncer) Delete(_ context.Context, key fwkdl.StateKey, endpointID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = append(s.deleted, string(key)+"|"+endpointID)
	delete(s.values, string(key)+"|"+endpointID)
	return nil
}

func (s *mapTestSyncer) GetOrSet(context.Context, fwkdl.StateKey, string, any) (any, bool, error) {
	return nil, false, fwkdl.ErrCoordinationUnsupported
}

func TestCollectorUpdate_PreservesFailureStatusAndResetsRemovedSource(t *testing.T) {
	ep := defaultEndpoint()
	ticker1 := mocks.NewTicker()
	ticker2 := mocks.NewTicker()

	failingA := &errSource{kind: "src-a", err: errors.New("boom")}
	failingB := &errSource{kind: "src-b", err: errors.New("boom-b")}
	healthyC := &errSource{kind: "src-c", err: nil}

	col := NewCollector()
	require.NoError(t, col.Start(t.Context(), ticker1, ep, []fwkdl.PollingDispatcher{failingA, failingB}))
	t.Cleanup(col.Stop)

	ticker1.Tick()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		rawA, okA := ep.GetAttributes().Get(fwkdl.PollStatusDataKey("src-a"))
		rawB, okB := ep.GetAttributes().Get(fwkdl.PollStatusDataKey("src-b"))
		if assert.True(c, okA) && assert.True(c, okB) {
			assert.Equal(c, 1, rawA.(*fwkdl.PollStatus).ConsecutiveFailures)
			assert.Equal(c, 1, rawB.(*fwkdl.PollStatus).ConsecutiveFailures)
		}
	}, time.Second, 10*time.Millisecond)

	// Update keeps src-a, drops failing src-b, adds healthy src-c, and swaps ticker1 -> ticker2.
	require.NoError(t, col.Update(ticker2, []fwkdl.PollingDispatcher{failingA, healthyC}))

	// Trigger collector wakeup and tick on ticker2.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ticker2.Tick()
		rawA, okA := ep.GetAttributes().Get(fwkdl.PollStatusDataKey("src-a"))
		rawB, okB := ep.GetAttributes().Get(fwkdl.PollStatusDataKey("src-b"))
		if assert.True(c, okA) && assert.True(c, okB) {
			assert.GreaterOrEqual(c, rawA.(*fwkdl.PollStatus).ConsecutiveFailures, 2)
			assert.Equal(c, 0, rawB.(*fwkdl.PollStatus).ConsecutiveFailures)
		}
		assert.GreaterOrEqual(c, atomic.LoadInt64(&healthyC.CallCount), int64(1))
	}, time.Second, 10*time.Millisecond)
}

func TestRuntimeReconfigure_PollingCrossReplicaAndExtractorReplay(t *testing.T) {
	logger := newTestLogger(t)
	r := NewRuntime(200 * time.Millisecond)

	epSrc := notifications.NewEndpointDataSource(notifications.EndpointNotificationSourceType, "ep-src")
	contribA := &reloadableEndpointContributor{
		name:     "contrib-a",
		attrKey:  fwkplugin.NewDataKey("test.contrib.a", "contrib-a"),
		stateKey: "state-a",
		localVal: "local-a",
	}
	contribB := &reloadableEndpointContributor{
		name:     "contrib-b",
		attrKey:  fwkplugin.NewDataKey("test.contrib.b", "contrib-b"),
		stateKey: "state-b",
		localVal: "local-b",
	}

	// Generation 1: 0 polling sources, endpoint contributor A only, no crossReplica.
	cfg1 := &Config{
		Sources: []DataSourceConfig{
			{Plugin: epSrc, Extractors: []fwkplugin.Plugin{contribA}},
		},
	}
	require.NoError(t, r.Configure(cfg1, logger))
	ownerTokens := func(name string) string { return name + "@core1" }
	r.RecordInitialOwnerTokens(cfg1, logger, ownerTokens)
	require.NoError(t, r.Start(t.Context(), nil))

	ep := r.NewEndpoint(t.Context(), &fwkdl.EndpointMetadata{
		ID:      types.NamespacedName{Namespace: "default", Name: "pod-1"},
		Address: "10.0.0.1:8000",
	})
	require.NotNil(t, ep)
	t.Cleanup(func() { r.ReleaseEndpoint(ep) })
	assert.Equal(t, int32(1), contribA.extractCnt.Load())

	readAttr := func(key fwkplugin.DataKey) string {
		raw, ok := ep.GetAttributes().Get(key)
		if !ok || raw == nil {
			return ""
		}
		return raw.(*localValue).val
	}
	assert.Equal(t, "local-a", readAttr(contribA.attrKey))

	// Invalid candidate with rejected extractor does not mutate live runtime.
	poller := &reconfigurableTestPoller{name: "poller-1", interval: 50 * time.Millisecond, reject: true}
	badCfg := &Config{
		Sources: []DataSourceConfig{
			{Plugin: poller, Extractors: []fwkplugin.Plugin{extmocks.NewEndpointExtractor("bad")}},
		},
	}
	_, err := r.Compile(badCfg, nil, logger, ownerTokens)
	require.Error(t, err)
	assert.Equal(t, 0, poller.boundCount())
	assert.Equal(t, 200*time.Millisecond, r.pollingInterval)

	// Generation 2: add 50ms polling source (0 -> 1 poller on live endpoint), add contribB, and enable crossReplica syncer.
	poller.reject = false
	syncer := newMapTestSyncer()
	cfg2 := &Config{
		Sources: []DataSourceConfig{
			{Plugin: poller},
			{Plugin: epSrc, Extractors: []fwkplugin.Plugin{contribA, contribB}},
		},
		Syncer:         syncer,
		SyncInterval:   20 * time.Millisecond,
		PublishTimeout: time.Second,
	}
	plan2, err := r.Compile(cfg2, nil, logger, ownerTokens)
	require.NoError(t, err)
	require.NoError(t, r.WarmAndVerifyPlan(t.Context(), plan2, time.Second))
	require.NoError(t, r.CommitPlan(t.Context(), plan2, logger))

	// Reused contribA was NOT re-extracted, while newly added contribB replayed once on live ep.
	assert.Equal(t, int32(1), contribA.extractCnt.Load())
	assert.Equal(t, int32(1), contribB.extractCnt.Load())
	assert.Equal(t, 50*time.Millisecond, r.pollingInterval)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, poller.calls.Load(), int64(1))
		assert.Equal(c, "synced:default/pod-1", readAttr(contribA.attrKey))
		assert.Equal(c, "synced:default/pod-1", readAttr(contribB.attrKey))
	}, 2*time.Second, 15*time.Millisecond)

	// Generation 3: drop polling source (1 -> 0 pollers, basePollingInterval restored to 200ms)
	// and disable crossReplica (DynamicAttribute on live ep reverts back to local producer value!).
	cfg3 := &Config{
		Sources: []DataSourceConfig{
			{Plugin: epSrc, Extractors: []fwkplugin.Plugin{contribA}},
		},
	}
	plan3, err := r.Compile(cfg3, nil, logger, ownerTokens)
	require.NoError(t, err)
	require.NoError(t, r.WarmAndVerifyPlan(t.Context(), plan3, time.Second))
	require.NoError(t, r.CommitPlan(t.Context(), plan3, logger))

	assert.Equal(t, 200*time.Millisecond, r.pollingInterval)
	assert.Equal(t, "local-a", readAttr(contribA.attrKey))
	_, hasCollector := r.collectors.Get(ep.GetMetadata().GetID())
	assert.False(t, hasCollector)
}
