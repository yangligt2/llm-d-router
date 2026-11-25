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

package nohitlru_test

import (
	"encoding/json"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/nohitlru"
)

func registerNoHitLRUForTest(t *testing.T) {
	t.Helper()
	plugin.Register(nohitlru.NoHitLRUType, plugin.StabilityStable, nohitlru.Factory)
	t.Cleanup(func() {
		delete(plugin.Registry, nohitlru.NoHitLRUType)
		delete(plugin.RegistryMetadata, nohitlru.NoHitLRUType)
	})
}

func TestNoHitLRUReloadValidation(t *testing.T) {
	ctx := t.Context()
	scorer := nohitlru.NewNoHitLRU(ctx, "lru", nil)

	t.Run("zero_value_falls_back_to_factory", func(t *testing.T) {
		var zero nohitlru.NoHitLRU
		_, _, err := zero.Reload(nil, nil)
		require.ErrorIs(t, err, plugin.ErrReloadFallbackToFactory)
	})

	t.Run("unknown_field_rejected", func(t *testing.T) {
		_, _, err := scorer.Reload(plugin.StrictDecoder(json.RawMessage(`{"unknown":1}`)), nil)
		require.Error(t, err)
	})

	t.Run("negative_size_rejected", func(t *testing.T) {
		_, _, err := scorer.Reload(plugin.StrictDecoder(json.RawMessage(`{"lruSize":-5}`)), nil)
		require.Error(t, err)
	})
}

func TestNoHitLRUReloadStagePoolShrinkGrowAndProducerUpdate(t *testing.T) {
	ctx := t.Context()
	registerNoHitLRUForTest(t)

	h1 := plugin.NewEppHandle(ctx, nil)
	pool1 := loader.NewStagePool(ctx, 1, nil, nil)
	raw1, err := pool1.Resolve("lru", nohitlru.NoHitLRUType, json.RawMessage(`{"lruSize":5}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()

	s1 := raw1.(*nohitlru.NoHitLRU)
	for _, name := range []string{"pod-a", "pod-b", "pod-c", "pod-d"} {
		seedCold(ctx, s1, newColdNS(name), "seed-"+name)
	}
	require.Equal(t, []string{"default/pod-a", "default/pod-b", "default/pod-c", "default/pod-d"}, dumpLRU(t, s1).Endpoints)

	// Aborted stage shrinking lruSize must not evict live cache entries.
	hAbort := plugin.NewEppHandle(ctx, nil)
	poolAbort := loader.NewStagePool(ctx, 2, gen1, nil)
	_, err = poolAbort.Resolve("lru", nohitlru.NoHitLRUType, json.RawMessage(`{"lruSize":2}`), hAbort)
	require.NoError(t, err)
	assert.Len(t, dumpLRU(t, s1).Endpoints, 4, "Resize must not fire before Commit")
	poolAbort.Abort()
	assert.Equal(t, []string{"default/pod-a", "default/pod-b", "default/pod-c", "default/pod-d"}, dumpLRU(t, s1).Endpoints)

	// Committed reload shrinks lruSize to 2 and updates producer data key.
	h2 := plugin.NewEppHandle(ctx, nil)
	pool2 := loader.NewStagePool(ctx, 2, gen1, nil)
	raw2, err := pool2.Resolve("lru", nohitlru.NoHitLRUType, json.RawMessage(`{"lruSize":2,"prefixMatchInfoProducerName":"custom-prefix"}`), h2)
	require.NoError(t, err)
	assert.Len(t, dumpLRU(t, s1).Endpoints, 4, "Resize deferred until Commit")
	gen2, diff2 := pool2.Commit()
	loader.ReleaseManagedPlugins(gen1)
	assert.Equal(t, []string{"lru"}, diff2.Reloaded)

	s2 := raw2.(*nohitlru.NoHitLRU)
	assert.Contains(t, s2.Consumes().Required, attrprefix.PrefixCacheMatchInfoDataKey.WithNonEmptyProducerName("custom-prefix"))
	assert.Equal(t, []string{"default/pod-c", "default/pod-d"}, dumpLRU(t, s2).Endpoints)

	// Grow lruSize to 4 in Gen 3 and verify additional entries fit without evicting pod-c/pod-d.
	h3 := plugin.NewEppHandle(ctx, nil)
	pool3 := loader.NewStagePool(ctx, 3, gen2, nil)
	raw3, err := pool3.Resolve("lru", nohitlru.NoHitLRUType, json.RawMessage(`{"lruSize":4,"prefixMatchInfoProducerName":"custom-prefix"}`), h3)
	require.NoError(t, err)
	gen3, _ := pool3.Commit()
	t.Cleanup(func() { loader.ReleaseManagedPlugins(gen3) })
	loader.ReleaseManagedPlugins(gen2)

	s3 := raw3.(*nohitlru.NoHitLRU)
	seedCold(ctx, s3, newColdNS("pod-e"), "seed-pod-e")
	assert.Equal(t, []string{"default/pod-c", "default/pod-d", "default/pod-e"}, dumpLRU(t, s3).Endpoints)
}

func TestNoHitLRUReloadConcurrentRace(t *testing.T) {
	ctx := t.Context()
	s1 := nohitlru.NewNoHitLRU(ctx, "lru", &nohitlru.Parameters{LRUSize: 16})
	raw2, commit, err := s1.Reload(plugin.StrictDecoder(json.RawMessage(`{"lruSize":4,"prefixMatchInfoProducerName":"p2"}`)), nil)
	require.NoError(t, err)
	s2 := raw2.(*nohitlru.NoHitLRU)

	candidates := []scheduling.Endpoint{newColdNS("pod-a"), newColdNS("pod-b"), newColdNS("pod-c")}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 100 {
			req := &scheduling.InferenceRequest{RequestID: "g1-" + strconv.Itoa(i)}
			_ = s1.Score(ctx, req, candidates)
			_ = s1.PreRequest(ctx, req, &scheduling.SchedulingResult{
				PrimaryProfileName: "p",
				ProfileResults:     map[string]*scheduling.ProfileRunResult{"p": {TargetEndpoints: []scheduling.Endpoint{candidates[i%3]}}},
			})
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
			req := &scheduling.InferenceRequest{RequestID: "g2-" + strconv.Itoa(i)}
			_ = s2.Score(ctx, req, candidates)
			_ = s2.PreRequest(ctx, req, &scheduling.SchedulingResult{
				PrimaryProfileName: "p",
				ProfileResults:     map[string]*scheduling.ProfileRunResult{"p": {TargetEndpoints: []scheduling.Endpoint{candidates[(i+1)%3]}}},
			})
			_, _ = s2.DumpState()
		}
	}()
	wg.Wait()
}
