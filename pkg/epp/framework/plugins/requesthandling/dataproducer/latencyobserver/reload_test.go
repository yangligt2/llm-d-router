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

package latencyobserver

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrlatency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/latency"
)

func registerLatencyObserverFactoryForTest(t *testing.T) {
	t.Helper()
	prevFactory, hadFactory := fwkplugin.Registry[LatencyObserverProducerType]
	prevMeta, hadMeta := fwkplugin.RegistryMetadata[LatencyObserverProducerType]
	fwkplugin.Register(LatencyObserverProducerType, fwkplugin.StabilityAlpha, LatencyObserverFactory)
	t.Cleanup(func() {
		if hadFactory {
			fwkplugin.Registry[LatencyObserverProducerType] = prevFactory
		} else {
			delete(fwkplugin.Registry, LatencyObserverProducerType)
		}
		if hadMeta {
			fwkplugin.RegistryMetadata[LatencyObserverProducerType] = prevMeta
		} else {
			delete(fwkplugin.RegistryMetadata, LatencyObserverProducerType)
		}
	})
}

func TestReloadValidationErrors(t *testing.T) {
	p := newObserver(t)

	tests := []struct {
		name   string
		params json.RawMessage
	}{
		{
			name:   "malformed_json",
			params: json.RawMessage(`{"minRequests":"bad"}`),
		},
		{
			name:   "unknown_field",
			params: json.RawMessage(`{"unknownField":1}`),
		},
		{
			name:   "inverted_percentiles",
			params: json.RawMessage(`{"lowPercentile":75,"typicalPercentile":25}`),
		},
		{
			name:   "bucket_history_below_two",
			params: json.RawMessage(`{"bucketHistorySize":1}`),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := p.Reload(fwkplugin.StrictDecoder(tc.params), nil)
			require.Error(t, err)
			assert.NotErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)
		})
	}
}

func TestReloadFallbackOnGeometryOrIntervalChange(t *testing.T) {
	p := newObserverWithConfig(t, flushConfig())

	tests := []struct {
		name   string
		params json.RawMessage
	}{
		{
			name:   "window_size_changed",
			params: json.RawMessage(`{"windowSize":128,"maxRequests":16,"minRequests":4}`),
		},
		{
			name:   "interval_changed",
			params: json.RawMessage(`{"windowSize":64,"maxRequests":16,"minRequests":4,"intervalDuration":"2s"}`),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := p.Reload(fwkplugin.StrictDecoder(tc.params), nil)
			require.ErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)
		})
	}
}

func TestReloadStagePoolSharesObservationsAndTrimsBuckets(t *testing.T) {
	registerLatencyObserverFactoryForTest(t)
	metricsMgr := loader.NewMetricsManager(prometheus.NewRegistry())

	// Gen 1: windowSize=64, interval=1s, minRequests=10, bucketDuration=1s, bucketHistorySize=6.
	h1 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool1 := loader.NewStagePool(t.Context(), 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve("obs", LatencyObserverProducerType, json.RawMessage(`{
		"windowSize": 64,
		"intervalDuration": "1s",
		"maxRequests": 32,
		"minRequests": 10,
		"lowPercentile": 25,
		"typicalPercentile": 50,
		"bucketDuration": "1s",
		"bucketHistorySize": 6
	}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()
	p1 := raw1.(*Observer)

	ep := newDataEndpoint()
	require.NoError(t, p1.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: ep}))

	// Accumulate 5 closed buckets with distinct P10s: 0.1, 0.2, 0.3, 0.8, 0.9.
	base := time.Now().Add(-10 * time.Second)
	flushAt(p1, base)
	for step, v := range []float64{0.1, 0.2, 0.3, 0.8, 0.9} {
		bucketEnd := base.Add(time.Duration(step+1) * time.Second)
		p1.record(testEndpointID, v, int64(step), bucketEnd.Add(-100*time.Millisecond))
		flushAt(p1, bucketEnd)
	}
	state := p1.stateFor(testEndpointID)
	state.mu.Lock()
	require.Len(t, state.bucketP10s, 5)
	state.mu.Unlock()

	// With minRequests=10 and 5 observations, Floor() is still withheld.
	rawAttr, ok := ep.GetAttributes().Get(p1.percentilesDataKey)
	require.True(t, ok)
	assert.Zero(t, rawAttr.(*attrlatency.TTFTPercentiles).Floor())

	// Aborted stage lowering minRequests to 3 must not alter core.cfg.
	hAbort := fwkplugin.NewEppHandle(t.Context(), nil)
	poolAbort := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	_, err = poolAbort.Resolve("obs", LatencyObserverProducerType, json.RawMessage(`{
		"windowSize": 64,
		"intervalDuration": "1s",
		"maxRequests": 32,
		"minRequests": 3,
		"lowPercentile": 20,
		"typicalPercentile": 80,
		"bucketDuration": "1s",
		"bucketHistorySize": 2
	}`), hAbort)
	require.NoError(t, err)
	poolAbort.Abort()
	assert.Equal(t, 10, p1.cfg.Load().minRequests)

	// Gen 2: lower minRequests=3, shrink bucketHistorySize=2, update percentiles and inFlightLoadProducerName.
	h2 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool2 := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve("obs", LatencyObserverProducerType, json.RawMessage(`{
		"inFlightLoadProducerName": "custom-inflight",
		"windowSize": 64,
		"intervalDuration": "1s",
		"maxRequests": 32,
		"minRequests": 3,
		"lowPercentile": 20,
		"typicalPercentile": 80,
		"bucketDuration": "1s",
		"bucketHistorySize": 2
	}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	assert.Equal(t, []string{"obs"}, diff2.Reloaded)
	assert.Same(t, gen1["obs"].Core, gen2["obs"].Core)

	p2 := raw2.(*Observer)
	assert.Same(t, p1.observerCore, p2.observerCore)
	assert.Contains(t, p2.inFlightLoadDataKey.String(), "custom-inflight")

	// Next bucket roll via Gen 1's Dispatch/publish trims bucketP10s to the 2 lowest buckets (0.1, 0.2)
	// and publishes CalibrationThreshold=3 so Floor() is immediately calibrated.
	nextBucket := base.Add(6 * time.Second)
	p2.record(testEndpointID, 0.5, 2, nextBucket.Add(-100*time.Millisecond))
	flushAt(p1, nextBucket)

	state.mu.Lock()
	trimmed := append([]float64(nil), state.bucketP10s...)
	state.mu.Unlock()
	assert.Equal(t, []float64{0.1, 0.2}, trimmed)

	rawAttr, ok = ep.GetAttributes().Get(p1.percentilesDataKey)
	require.True(t, ok)
	snap := rawAttr.(*attrlatency.TTFTPercentiles)
	assert.Equal(t, 3, snap.CalibrationThreshold)
	assert.Greater(t, snap.Floor(), 0.0)

	// Gen 3 changes windowSize -> falls back to Factory with isolated core.
	h3 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool3 := loader.NewStagePool(t.Context(), 3, gen2, metricsMgr.BeginStage())
	raw3, err := pool3.Resolve("obs", LatencyObserverProducerType, json.RawMessage(`{
		"windowSize": 128,
		"intervalDuration": "1s",
		"maxRequests": 32,
		"minRequests": 3
	}`), h3)
	require.NoError(t, err)
	gen3, _ := pool3.Commit()
	p3 := raw3.(*Observer)
	assert.NotSame(t, p2.observerCore, p3.observerCore)

	loader.ReleaseManagedPlugins(gen1)
	loader.ReleaseManagedPlugins(gen2)
	loader.ReleaseManagedPlugins(gen3)
}

func TestReloadConcurrentRecordDispatchAndConfigStoreRace(t *testing.T) {
	p1 := newObserverWithConfig(t, flushConfig())
	ep := newDataEndpoint()
	require.NoError(t, p1.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: ep}))

	raw2, commit2, err := p1.Reload(fwkplugin.StrictDecoder(json.RawMessage(`{
		"windowSize": 64,
		"intervalDuration": "1s",
		"maxRequests": 24,
		"minRequests": 2,
		"lowPercentile": 20,
		"typicalPercentile": 70,
		"bucketDuration": "500ms",
		"bucketHistorySize": 2
	}`)), nil)
	require.NoError(t, err)
	p2 := raw2.(*Observer)

	schedEP := fwksched.NewEndpoint(ep.GetMetadata(), fwkdl.NewMetrics(), ep.GetAttributes())
	schedRes := &fwksched.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults: map[string]*fwksched.ProfileRunResult{
			"default": {TargetEndpoints: []fwksched.Endpoint{schedEP}},
		},
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 50 {
			req := &fwksched.InferenceRequest{RequestID: fmt.Sprintf("r1-%d", i)}
			assert.NoError(t, p1.Produce(context.Background(), req, []fwksched.Endpoint{schedEP}))
			assert.NoError(t, p1.PreRequest(context.Background(), req, schedRes))
			p1.ResponseBody(context.Background(), req, &fwkrh.Response{StartOfStream: true}, ep.GetMetadata())
			p1.ResponseBody(context.Background(), req, &fwkrh.Response{EndOfStream: true}, ep.GetMetadata())
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 50 {
			req := &fwksched.InferenceRequest{RequestID: fmt.Sprintf("r2-%d", i)}
			assert.NoError(t, p2.Produce(context.Background(), req, []fwksched.Endpoint{schedEP}))
			assert.NoError(t, p2.PreRequest(context.Background(), req, schedRes))
			p2.ResponseBody(context.Background(), req, &fwkrh.Response{StartOfStream: true}, ep.GetMetadata())
			p2.ResponseBody(context.Background(), req, &fwkrh.Response{EndOfStream: true}, ep.GetMetadata())
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 40 {
			if i == 20 {
				commit2()
			}
			assert.NoError(t, p1.Dispatch(context.Background(), ep))
		}
	}()
	wg.Wait()
}
