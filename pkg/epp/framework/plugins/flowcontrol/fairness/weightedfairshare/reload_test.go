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

package weightedfairshare

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

func TestReload_SharesVirtualServiceAndUpdatesWeightGaugesOnCommit(t *testing.T) {
	t.Parallel()

	gen1 := newPolicy(t, `{"flowWeights":{"alpha":2,"beta":1},"defaultFlowWeight":1,"costPerOutputToken":0}`)
	complete(gen1, "alpha", 0, 200, 0)
	complete(gen1, "alpha", 5, 100, 0)
	complete(gen1, "beta", 0, 100, 0)
	complete(gen1, "unlisted", 0, 50, 0)

	assert.InDelta(t, 100.0, virtualService(gen1, "alpha"), 1e-9)
	assert.InDelta(t, 2.0, testutil.ToFloat64(gen1.core.weightGauge.WithLabelValues("alpha", "0")), 1e-9)
	assert.InDelta(t, 2.0, testutil.ToFloat64(gen1.core.weightGauge.WithLabelValues("alpha", "5")), 1e-9)
	assert.InDelta(t, 1.0, testutil.ToFloat64(gen1.core.weightGauge.WithLabelValues("beta", "0")), 1e-9)
	assert.InDelta(t, 1.0, testutil.ToFloat64(gen1.core.weightGauge.WithLabelValues("unlisted", "0")), 1e-9)

	gen2Params := `{"flowWeights":{"alpha":8},"defaultFlowWeight":4,"costPerRequest":10,"costPerInputToken":2,"costPerOutputToken":0}`
	gen2Raw, commitFn, err := gen1.Reload(fwkplugin.StrictDecoder([]byte(gen2Params)), nil)
	require.NoError(t, err)
	require.NotNil(t, commitFn)

	gen2 := gen2Raw.(*weightedFairShare)
	assert.Same(t, gen1.core, gen2.core)
	assert.Same(t, gen1.core.vserviceGauge, gen2.core.vserviceGauge)
	assert.Same(t, gen1.core.weightGauge, gen2.core.weightGauge)

	// Defensively verify mutating gen2's FlowWeights map does not leak back into gen1.
	assert.Equal(t, 2.0, gen1.weightFor(flowcontrol.FlowKey{ID: "alpha"}))
	assert.Equal(t, 8.0, gen2.weightFor(flowcontrol.FlowKey{ID: "alpha"}))

	// Weight gauges must remain at Gen 1 values until CommitFunc runs.
	assert.InDelta(t, 2.0, testutil.ToFloat64(gen2.core.weightGauge.WithLabelValues("alpha", "0")), 1e-9)
	assert.InDelta(t, 1.0, testutil.ToFloat64(gen2.core.weightGauge.WithLabelValues("unlisted", "0")), 1e-9)

	commitFn()

	assert.InDelta(t, 8.0, testutil.ToFloat64(gen2.core.weightGauge.WithLabelValues("alpha", "0")), 1e-9)
	assert.InDelta(t, 8.0, testutil.ToFloat64(gen2.core.weightGauge.WithLabelValues("alpha", "5")), 1e-9)
	assert.InDelta(t, 4.0, testutil.ToFloat64(gen2.core.weightGauge.WithLabelValues("beta", "0")), 1e-9)
	assert.InDelta(t, 4.0, testutil.ToFloat64(gen2.core.weightGauge.WithLabelValues("unlisted", "0")), 1e-9)

	// Existing virtual service values are preserved on the shared core.
	assert.InDelta(t, 100.0, virtualService(gen2, "alpha"), 1e-9)
	assert.InDelta(t, 100.0, virtualService(gen2, "beta"), 1e-9)

	// Subsequent completions on Gen 2 apply the updated cost coefficients and weights:
	// cost = 10 + 2*35 = 80; divided by alpha weight 8 -> +10 virtual service (100 -> 110).
	complete(gen2, "alpha", 0, 35, 0)
	assert.InDelta(t, 110.0, virtualService(gen2, "alpha"), 1e-9)
	assert.InDelta(t, 110.0, testutil.ToFloat64(gen2.core.vserviceGauge.WithLabelValues("alpha", "0")), 1e-9)

	// Continued scheduling converges to the updated 8:4 (2:1) weight ratio.
	now := time.Now()
	b := band(&minVirtualService{}, queue("alpha", 0, now, nil), queue("beta", 0, now, nil))
	served := pickAndComplete(t, gen2, b, 300)
	assert.InDelta(t, 200, served["alpha"], 2)
	assert.InDelta(t, 100, served["beta"], 2)
}

func TestReload_InvalidParametersPreservesLivePolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		params string
	}{
		{name: "malformed_json", params: `{"defaultFlowWeight":`},
		{name: "unknown_field", params: `{"unknownField": 1}`},
		{name: "negative_idle_ttl", params: `{"idleTtlSeconds": -1}`},
		{name: "zero_sweep_interval", params: `{"sweepSeconds": 0}`},
		{name: "all_zero_costs", params: `{"costPerRequest": 0, "costPerInputToken": 0, "costPerOutputToken": 0}`},
		{name: "zero_flow_weight", params: `{"flowWeights": {"alpha": 0}}`},
		{name: "zero_default_weight", params: `{"defaultFlowWeight": 0}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			gen1 := newPolicy(t, `{"flowWeights":{"alpha":3},"defaultFlowWeight":1}`)
			complete(gen1, "alpha", 0, 90, 0)

			reloaded, commitFn, err := gen1.Reload(fwkplugin.StrictDecoder([]byte(tc.params)), nil)
			require.Error(t, err)
			assert.Nil(t, reloaded)
			assert.Nil(t, commitFn)
			assert.InDelta(t, 30.0, virtualService(gen1, "alpha"), 1e-9)
			assert.InDelta(t, 3.0, testutil.ToFloat64(gen1.core.weightGauge.WithLabelValues("alpha", "0")), 1e-9)
		})
	}
}

func TestReload_StagePoolRetainsCollectorsAbortAndConcurrentRace(t *testing.T) {
	const testPluginType = "test-wfs-reload"
	fwkplugin.Register(testPluginType, fwkplugin.StabilityBeta, WeightedFairShareFairnessPolicyFactory)
	t.Cleanup(func() {
		delete(fwkplugin.Registry, testPluginType)
		delete(fwkplugin.RegistryMetadata, testPluginType)
	})

	ctx := t.Context()
	promReg := prometheus.NewRegistry()
	metricsMgr := loader.NewMetricsManager(promReg)

	h1 := fwkplugin.NewEppHandle(ctx, nil)
	pool1 := loader.NewStagePool(ctx, 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve("wfs-band", testPluginType, json.RawMessage(`{"flowWeights":{"alpha":2},"defaultFlowWeight":1}`), h1)
	require.NoError(t, err)
	gen1Map, _ := pool1.Commit()
	p1 := raw1.(*weightedFairShare)

	complete(p1, "alpha", 0, 100, 0)
	complete(p1, "beta", 0, 100, 0)

	// Aborted stage must not execute CommitFunc or drop retained collectors.
	hAbort := fwkplugin.NewEppHandle(ctx, nil)
	poolAbort := loader.NewStagePool(ctx, 2, gen1Map, metricsMgr.BeginStage())
	_, err = poolAbort.Resolve("wfs-band", testPluginType, json.RawMessage(`{"flowWeights":{"alpha":9},"defaultFlowWeight":5}`), hAbort)
	require.NoError(t, err)
	poolAbort.Abort()
	assert.InDelta(t, 2.0, testutil.ToFloat64(p1.core.weightGauge.WithLabelValues("alpha", "0")), 1e-9)
	assert.InDelta(t, 1.0, testutil.ToFloat64(p1.core.weightGauge.WithLabelValues("beta", "0")), 1e-9)

	// Committed reload retains registered collectors without collision and updates weight gauges on commit.
	h2 := fwkplugin.NewEppHandle(ctx, nil)
	pool2 := loader.NewStagePool(ctx, 2, gen1Map, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve("wfs-band", testPluginType, json.RawMessage(`{"flowWeights":{"alpha":6},"defaultFlowWeight":3,"idleTtlSeconds":3600,"sweepSeconds":0.001}`), h2)
	require.NoError(t, err)
	gen2Map, diff2 := pool2.Commit()
	metricsMgr.PruneUnreferenced(map[string]bool{"wfs-band": true})
	assert.Equal(t, []string{"wfs-band"}, diff2.Reloaded)

	p2 := raw2.(*weightedFairShare)
	assert.Same(t, p1.core, p2.core)
	assert.InDelta(t, 6.0, testutil.ToFloat64(p2.core.weightGauge.WithLabelValues("alpha", "0")), 1e-9)
	assert.InDelta(t, 3.0, testutil.ToFloat64(p2.core.weightGauge.WithLabelValues("beta", "0")), 1e-9)

	families, err := promReg.Gather()
	require.NoError(t, err)
	assert.Len(t, families, 2, "both virtual_service and flow_weight GaugeVecs must remain registered")

	// Concurrent Pick and ResponseBody across p1 and p2 under -race.
	bandState := p2.NewState(ctx).(*minVirtualService)
	var wg sync.WaitGroup
	const workers = 8
	const ops = 50
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			fid := fmt.Sprintf("flow-%d", workerID%4)
			b := band(bandState, queue(fid, 0, time.Now().Add(-time.Millisecond), nil))
			for range ops {
				_, _ = p1.Pick(ctx, b)
				complete(p1, fid, 0, 10, 5)
				_, _ = p2.Pick(ctx, b)
				complete(p2, fid, 0, 10, 5)
			}
		}(w)
	}
	wg.Wait()

	loader.ReleaseManagedPlugins(gen1Map)
	loader.ReleaseManagedPlugins(gen2Map)
}
