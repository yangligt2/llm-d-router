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

package endpointhealth

import (
	"encoding/json"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func registerEndpointHealthForTest(t *testing.T) {
	t.Helper()
	fwkplugin.Register(EndpointHealthFilterType, fwkplugin.StabilityAlpha, Factory)
	t.Cleanup(func() {
		delete(fwkplugin.Registry, EndpointHealthFilterType)
		delete(fwkplugin.RegistryMetadata, EndpointHealthFilterType)
	})
}

func TestReloadValidation(t *testing.T) {
	f, _ := newTestFilter(t, parameters{})

	cases := []struct {
		name    string
		params  string
		wantErr string
	}{
		{name: "unknown_field", params: `{"unknownField": 1}`, wantErr: "failed to parse"},
		{name: "both_disabled", params: `{"pollFailureThreshold": 0, "responseFailureThreshold": 0}`, wantErr: "both zero"},
		{name: "non_5xx_code", params: `{"responseFailureCodes": [429]}`, wantErr: "must be 5xx statuses"},
		{name: "max_below_base", params: `{"ejectionDuration": "1m", "maxEjectionDuration": "30s"}`, wantErr: "must be at least ejectionDuration"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			next, commit, err := f.Reload(fwkplugin.StrictDecoder(json.RawMessage(tc.params)), nil)
			require.ErrorContains(t, err, tc.wantErr)
			assert.Nil(t, next)
			assert.Nil(t, commit)
		})
	}
}

func TestReloadPreservesTrackerAndUpdatesThresholds(t *testing.T) {
	ctx := t.Context()
	resetMetrics()
	t.Cleanup(resetMetrics)
	registerEndpointHealthForTest(t)

	promReg := prometheus.NewRegistry()
	metricsMgr := loader.NewMetricsManager(promReg)

	h1 := fwkplugin.NewEppHandle(ctx, nil)
	pool1 := loader.NewStagePool(ctx, 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve("health", EndpointHealthFilterType, json.RawMessage(`{"responseFailureThreshold":5}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()

	f1 := raw1.(*EndpointHealthFilter)
	candidates := []fwksched.Endpoint{endpoint("a", nil), endpoint("b", nil)}

	// Record 2 consecutive 502s on b (below Gen 1's threshold of 5).
	respond(f1, "b", "502")
	respond(f1, "b", "502")
	require.Equal(t, []string{"a", "b"}, names(f1.Filter(ctx, nil, candidates)))

	// Reload to threshold 3 and add 500 to responseFailureCodes plus custom pollSource.
	h2 := fwkplugin.NewEppHandle(ctx, nil)
	pool2 := loader.NewStagePool(ctx, 2, gen1, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve("health", EndpointHealthFilterType, json.RawMessage(`{"pollSource":"vllm-metrics","responseFailureThreshold":3,"responseFailureCodes":[500,502]}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	t.Cleanup(func() { loader.ReleaseManagedPlugins(gen2) })
	loader.ReleaseManagedPlugins(gen1)
	assert.Equal(t, []string{"health"}, diff2.Reloaded)

	f2 := raw2.(*EndpointHealthFilter)
	assert.Same(t, f1.tracker, f2.tracker)
	assert.Contains(t, f2.Consumes().Required, fwkdl.PollStatusDataKey("vllm-metrics"))

	// One 500 reaches threshold 3 on the preserved failure count and ejects b.
	respond(f2, "b", "500")
	assert.Equal(t, []string{"a"}, names(f2.Filter(ctx, nil, candidates)))
	assert.InDelta(t, 1, gaugeValue(t, excludedEndpoints, "health"), 0)
}

func TestReloadDisablingResponseHealthClearsEjectionsOnCommit(t *testing.T) {
	ctx := t.Context()
	resetMetrics()
	t.Cleanup(resetMetrics)
	registerEndpointHealthForTest(t)

	promReg := prometheus.NewRegistry()
	metricsMgr := loader.NewMetricsManager(promReg)

	h1 := fwkplugin.NewEppHandle(ctx, nil)
	pool1 := loader.NewStagePool(ctx, 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve("health", EndpointHealthFilterType, json.RawMessage(`{"responseFailureThreshold":2}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()

	f1 := raw1.(*EndpointHealthFilter)
	clock := &testClock{t: epoch}
	f1.now = clock.now

	since := clock.now().Add(-time.Minute)
	candidates := func() []fwksched.Endpoint {
		return []fwksched.Endpoint{
			endpoint("a", nil),
			endpoint("b", nil),
			endpoint("c", failing(5, since)),
		}
	}

	// Eject b via responses and exclude c via both poll and responses.
	respond(f1, "b", "502")
	respond(f1, "b", "502")
	respond(f1, "c", "502")
	respond(f1, "c", "502")
	require.Equal(t, []string{"a"}, names(f1.Filter(ctx, nil, candidates())))
	require.InDelta(t, 2, gaugeValue(t, excludedEndpoints, "health"), 0)

	// Aborted stage disabling response health must leave ejections and gauge untouched.
	hAbort := fwkplugin.NewEppHandle(ctx, nil)
	poolAbort := loader.NewStagePool(ctx, 2, gen1, metricsMgr.BeginStage())
	_, err = poolAbort.Resolve("health", EndpointHealthFilterType, json.RawMessage(`{"responseFailureThreshold":0}`), hAbort)
	require.NoError(t, err)
	assert.InDelta(t, 2, gaugeValue(t, excludedEndpoints, "health"), 0, "CommitFunc must not run before Commit")
	poolAbort.Abort()
	assert.InDelta(t, 2, gaugeValue(t, excludedEndpoints, "health"), 0)
	assert.Equal(t, []string{"a"}, names(f1.Filter(ctx, nil, candidates())))

	// Committed reload clears response ejections while keeping c excluded by poll health.
	h2 := fwkplugin.NewEppHandle(ctx, nil)
	pool2 := loader.NewStagePool(ctx, 2, gen1, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve("health", EndpointHealthFilterType, json.RawMessage(`{"responseFailureThreshold":0}`), h2)
	require.NoError(t, err)
	gen2, _ := pool2.Commit()
	t.Cleanup(func() { loader.ReleaseManagedPlugins(gen2) })
	loader.ReleaseManagedPlugins(gen1)

	f2 := raw2.(*EndpointHealthFilter)
	assert.InDelta(t, 1, gaugeValue(t, excludedEndpoints, "health"), 0)
	assert.Equal(t, []string{"a", "b"}, names(f2.Filter(ctx, nil, candidates())))
}

func TestReloadKeepsPruneLoopWithUpdatedPodList(t *testing.T) {
	origPrune := pruneInterval
	pruneInterval = 5 * time.Millisecond
	t.Cleanup(func() { pruneInterval = origPrune })

	ctx := t.Context()
	resetMetrics()
	t.Cleanup(resetMetrics)
	registerEndpointHealthForTest(t)

	h1 := fwkplugin.NewEppHandle(ctx, func() []fwkdl.ID {
		return []fwkdl.ID{id("a"), id("b")}
	})
	pool1 := loader.NewStagePool(ctx, 1, nil, nil)
	raw1, err := pool1.Resolve("health", EndpointHealthFilterType, json.RawMessage(`{"responseFailureThreshold":1}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()

	f1 := raw1.(*EndpointHealthFilter)
	respond(f1, "a", "502")
	respond(f1, "b", "502")
	require.InDelta(t, 2, gaugeValue(t, excludedEndpoints, "health"), 0)

	// Gen 2 removes pod b from PodList; StagePool updates the shared core runtime handle.
	h2 := fwkplugin.NewEppHandle(ctx, func() []fwkdl.ID {
		return []fwkdl.ID{id("a")}
	})
	pool2 := loader.NewStagePool(ctx, 2, gen1, nil)
	raw2, err := pool2.Resolve("health", EndpointHealthFilterType, json.RawMessage(`{"responseFailureThreshold":2}`), h2)
	require.NoError(t, err)
	gen2, _ := pool2.Commit()
	t.Cleanup(func() { loader.ReleaseManagedPlugins(gen2) })
	loader.ReleaseManagedPlugins(gen1)

	f2 := raw2.(*EndpointHealthFilter)
	require.Eventually(t, func() bool {
		f2.tracker.mu.Lock()
		_, hasB := f2.tracker.endpoints[id("b")]
		f2.tracker.mu.Unlock()
		return !hasB
	}, 2*time.Second, 5*time.Millisecond)
	assert.InDelta(t, 1, gaugeValue(t, excludedEndpoints, "health"), 0)
}

func TestReloadConcurrentAccess(t *testing.T) {
	ctx := t.Context()
	resetMetrics()
	t.Cleanup(resetMetrics)

	f1, _ := newTestFilter(t, parameters{
		ResponseFailureThreshold: intPtr(3),
		ResponseFailureCodes:     []int{502, 503},
	})
	raw2, commit, err := f1.Reload(
		fwkplugin.StrictDecoder(json.RawMessage(`{"responseFailureThreshold":0}`)),
		nil,
	)
	require.NoError(t, err)
	f2 := raw2.(*EndpointHealthFilter)

	candidates := []fwksched.Endpoint{endpoint("a", nil), endpoint("b", nil), endpoint("c", nil)}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 100 {
			respond(f1, "b", strconv.Itoa(500+(i%5)))
			_ = f1.Filter(ctx, nil, candidates)
		}
	}()
	go func() {
		defer wg.Done()
		if commit != nil {
			commit()
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 100 {
			respond(f2, "c", strconv.Itoa(500+(i%5)))
			_ = f2.Filter(ctx, nil, candidates)
		}
	}()
	wg.Wait()
}
