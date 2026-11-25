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

package concurrency

import (
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
)

func TestDetector_Reload_SharesReservationsAndUpdatesConfig(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	handle := fwkplugin.NewEppHandle(ctx, func() []types.NamespacedName { return nil })
	gen1Raw, err := ConcurrencyDetectorFactory(
		"sat-det",
		fwkplugin.StrictDecoder([]byte(`{"maxConcurrency":4,"concurrencyMode":"requests"}`)),
		handle,
	)
	require.NoError(t, err)
	gen1 := gen1Raw.(*detector)

	reg := newLocalRegistry()
	candidates := []datalayer.Endpoint{newFakeEndpoint(reg, "ep-a")}

	require.True(t, gen1.ReserveDispatch("req-1"))
	require.True(t, gen1.ReserveDispatch("req-2"))
	require.InDelta(t, 0.5, gen1.Saturation(ctx, candidates), 1e-6)
	require.True(t, gen1.FailsOpen())

	gen2JSON := []byte(`{
		"maxConcurrency": 8,
		"maxTokenConcurrency": 200,
		"headroom": 0.25,
		"concurrencyMode": "hybrid",
		"inFlightLoadProducerName": "custom-load",
		"failOpen": false
	}`)
	gen2Raw, commitFn, err := gen1.Reload(fwkplugin.StrictDecoder(gen2JSON), handle)
	require.NoError(t, err)
	assert.Nil(t, commitFn)

	gen2 := gen2Raw.(*detector)
	assert.Same(t, gen1.reservations, gen2.reservations)
	assert.Equal(t, gen1.TypedName(), gen2.TypedName())
	assert.False(t, gen2.FailsOpen())

	wantLoadKey := attrconcurrency.InFlightLoadDataKey.WithNonEmptyProducerName("custom-load")
	wantTokKey := attrconcurrency.UncachedRequestTokensDataKey.WithNonEmptyProducerName("custom-load")
	deps := gen2.Consumes()
	assert.Contains(t, deps.Required, wantLoadKey)
	assert.Contains(t, deps.Required, wantTokKey)

	// Gen 2 immediately observes the 2 reservations made on Gen 1 against its updated capacity (2/8 = 0.25),
	// while Gen 1 retains its own immutable capacity (2/4 = 0.5).
	assert.InDelta(t, 0.25, gen2.Saturation(ctx, candidates), 1e-6)
	assert.InDelta(t, 0.5, gen1.Saturation(ctx, candidates), 1e-6)
	assert.False(t, gen2.ReserveDispatch("req-1"), "duplicate reservation across generations must be rejected")

	// Releasing on Gen 2 decrements the shared tracker for both generations.
	require.True(t, gen2.ReleaseDispatch("req-1"))
	assert.False(t, gen2.ReleaseDispatch("req-1"))
	assert.False(t, gen1.ReleaseDispatch("req-1"))
	assert.InDelta(t, 0.125, gen2.Saturation(ctx, candidates), 1e-6)
	assert.InDelta(t, 0.25, gen1.Saturation(ctx, candidates), 1e-6)

	require.True(t, gen2.ReleaseDispatch("req-2"))
	assert.Equal(t, int64(0), gen2.reservations.pendingDispatches.Load())
	assert.InDelta(t, 0.0, gen2.Saturation(ctx, candidates), 1e-6)
}

func TestDetector_Reload_NilParametersAppliesDefaults(t *testing.T) {
	t.Parallel()

	gen1Raw, err := ConcurrencyDetectorFactory(
		"sat-det",
		fwkplugin.StrictDecoder([]byte(`{"maxConcurrency":5,"failOpen":false}`)),
		nil,
	)
	require.NoError(t, err)
	gen1 := gen1Raw.(*detector)
	require.True(t, gen1.ReserveDispatch("req-keep"))

	gen2Raw, commitFn, err := gen1.Reload(nil, nil)
	require.NoError(t, err)
	assert.Nil(t, commitFn)

	gen2 := gen2Raw.(*detector)
	assert.Same(t, gen1.reservations, gen2.reservations)
	assert.Equal(t, defaultMaxConcurrency, gen2.config.maxConcurrency)
	assert.Equal(t, defaultConcurrencyMode, gen2.config.mode)
	assert.True(t, gen2.FailsOpen())
	assert.True(t, gen2.ReleaseDispatch("req-keep"))
}

func TestDetector_Reload_InvalidParametersPreservesState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		configJSON []byte
	}{
		{name: "malformed_json", configJSON: []byte(`{"maxConcurrency":`)},
		{name: "unknown_field", configJSON: []byte(`{"unknownField": 1}`)},
		{name: "non_positive_max_concurrency", configJSON: []byte(`{"maxConcurrency": 0}`)},
		{name: "negative_burst_multiplier", configJSON: []byte(`{"headroom": -0.1}`)},
		{name: "non_positive_token_concurrency", configJSON: []byte(`{"maxTokenConcurrency": -5}`)},
		{name: "unsupported_mode", configJSON: []byte(`{"concurrencyMode": "invalid"}`)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			gen1Raw, err := ConcurrencyDetectorFactory(
				"sat-det",
				fwkplugin.StrictDecoder([]byte(`{"maxConcurrency":10}`)),
				nil,
			)
			require.NoError(t, err)
			gen1 := gen1Raw.(*detector)
			require.True(t, gen1.ReserveDispatch("active-req"))

			reloaded, commitFn, err := gen1.Reload(fwkplugin.StrictDecoder(tc.configJSON), nil)
			require.Error(t, err)
			assert.Nil(t, reloaded)
			assert.Nil(t, commitFn)
			assert.Equal(t, int64(1), gen1.reservations.pendingDispatches.Load())
			assert.Equal(t, int64(10), gen1.config.maxConcurrency)
		})
	}
}

func TestDetector_Reload_StagePoolAndConcurrentCrossGenerationReservations(t *testing.T) {
	const testPluginType = "test-concurrency-detector-reload"
	fwkplugin.Register(testPluginType, fwkplugin.StabilityBeta, ConcurrencyDetectorFactory)
	t.Cleanup(func() {
		delete(fwkplugin.Registry, testPluginType)
		delete(fwkplugin.RegistryMetadata, testPluginType)
	})

	ctx := t.Context()
	h1 := fwkplugin.NewEppHandle(ctx, nil)
	pool1 := loader.NewStagePool(ctx, 1, nil, nil)
	raw1, err := pool1.Resolve("det", testPluginType, json.RawMessage(`{"maxConcurrency":20}`), h1)
	require.NoError(t, err)
	gen1Map, _ := pool1.Commit()
	det1 := raw1.(*detector)

	const numRequests = 200
	for i := range numRequests / 2 {
		require.True(t, det1.ReserveDispatch(fmt.Sprintf("pre-reload-%d", i)))
	}

	h2 := fwkplugin.NewEppHandle(ctx, nil)
	pool2 := loader.NewStagePool(ctx, 2, gen1Map, nil)
	raw2, err := pool2.Resolve("det", testPluginType, json.RawMessage(`{"maxConcurrency":40,"headroom":0.1}`), h2)
	require.NoError(t, err)
	gen2Map, diff2 := pool2.Commit()
	assert.Equal(t, []string{"det"}, diff2.Reloaded)
	assert.Same(t, gen1Map["det"].Core, gen2Map["det"].Core)
	det2 := raw2.(*detector)
	assert.Same(t, det1.reservations, det2.reservations)

	reg := newLocalRegistry()
	reg.update(fullEndpointName("ep-a"), func(load *attrconcurrency.InFlightLoad) { load.Requests = 5 })
	satEndpoints := []datalayer.Endpoint{newFakeEndpoint(reg, "ep-a")}
	schedEndpoints := []fwksched.Endpoint{newStubSchedulingEndpoint(reg, "ep-a")}

	var (
		wg            sync.WaitGroup
		releaseErrors atomic.Int64
	)

	// Concurrently release Gen 1 reservations via Gen 2 while reserving+releasing new requests across both.
	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := range numRequests / 2 {
			if !det2.ReleaseDispatch(fmt.Sprintf("pre-reload-%d", i)) {
				releaseErrors.Add(1)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := numRequests / 2; i < numRequests; i++ {
			id := fmt.Sprintf("cross-%d", i)
			if det1.ReserveDispatch(id) && !det2.ReleaseDispatch(id) {
				releaseErrors.Add(1)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range numRequests {
			_ = det1.Saturation(ctx, satEndpoints)
			_ = det2.Saturation(ctx, satEndpoints)
		}
	}()
	go func() {
		defer wg.Done()
		for range numRequests {
			_ = det1.Filter(ctx, nil, schedEndpoints)
			_ = det2.Filter(ctx, nil, schedEndpoints)
		}
	}()
	wg.Wait()

	assert.Zero(t, releaseErrors.Load())
	assert.Zero(t, det2.reservations.pendingDispatches.Load())

	loader.ReleaseManagedPlugins(gen1Map)
	loader.ReleaseManagedPlugins(gen2Map)
}
